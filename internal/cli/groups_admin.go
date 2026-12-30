package cli

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type resetFlags struct {
	topics     []string
	allTopics  bool
	partitions []int32
	earliest   bool
	latest     bool
	offset     int64
	at         string
	execute    bool
}

func newGroupsResetOffsetsCmd() *cobra.Command {
	f := &resetFlags{}
	cmd := &cobra.Command{
		Use:   "reset-offsets <group>",
		Short: "Move the committed offsets of an inactive group",
		Long: `Move the committed offsets of an inactive group.

Shows the planned change by default. Add --execute to apply it. Stop every
consumer in the group first.`,
		Example: `  kafko groups reset-offsets reader -t orders --to-earliest
  kafko groups reset-offsets reader -t orders --to-time 2026-12-01T00:00:00Z --execute
  kafko groups reset-offsets reader -t orders -p 0 --to-offset 1234 --execute`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			group := args[0]
			if cmd.Flags().Changed("to-offset") && f.offset < 0 {
				return errors.New("--to-offset must be non-negative")
			}
			var atMS int64
			if f.at != "" {
				var err error
				if atMS, err = parseTimestamp(f.at); err != nil {
					return err
				}
			}
			ctx, cancel := adminContext()
			defer cancel()
			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			exists, err := requireInactive(ctx, adm, group)
			if err != nil {
				return err
			}
			commits := kadm.OffsetResponses{}
			if exists {
				if commits, err = adm.FetchOffsets(ctx, group); err == nil {
					err = commits.Error()
				}
				if err != nil {
					return fmt.Errorf("fetch offsets: %w", err)
				}
			}
			topics := f.topics
			if f.allTopics {
				if topics = commits.Partitions().Topics(); len(topics) == 0 {
					return fmt.Errorf("group %q has no committed offsets, use --topic", group)
				}
			}
			plan, err := f.plan(ctx, adm, topics, atMS)
			if err != nil {
				return err
			}

			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "TOPIC\tPARTITION\tCURRENT-OFFSET\tNEW-OFFSET")
			for _, o := range plan.Sorted() {
				current := "-"
				if c, ok := commits.Lookup(o.Topic, o.Partition); ok && c.At >= 0 {
					current = strconv.FormatInt(c.At, 10)
				}
				fmt.Fprintf(tw, "%s\t%d\t%s\t%d\n", o.Topic, o.Partition, current, o.At)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if !exists {
				fmt.Fprintf(cmd.ErrOrStderr(), "kafko: group %q does not exist and would be created\n", group)
			}
			if !f.execute {
				fmt.Fprintln(cmd.ErrOrStderr(), "kafko: dry run, nothing changed. Add --execute to apply")
				return nil
			}

			// The broker also refuses this commit if a consumer joined meanwhile.
			res, err := adm.CommitOffsets(ctx, group, plan)
			if err != nil {
				return fmt.Errorf("commit offsets: %w", err)
			}
			var done int
			var failed []error
			for _, o := range res.Sorted() {
				if o.Err == nil {
					done++
					continue
				}
				err := o.Err
				if errors.Is(err, kerr.UnknownMemberID) {
					err = fmt.Errorf("group became active: %w", err)
				}
				failed = append(failed, fmt.Errorf("%s/%d: %w", o.Topic, o.Partition, err))
			}
			if len(failed) > 0 {
				return fmt.Errorf("%d partitions reset, %d failed: %w", done, len(failed), errors.Join(failed...))
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "kafko: reset %d partitions of group %q\n", done, group)
			return nil
		},
	}
	pf := cmd.Flags()
	pf.StringSliceVarP(&f.topics, "topic", "t", nil, "topic to reset (repeatable)")
	pf.BoolVar(&f.allTopics, "all-topics", false, "reset every topic the group has committed")
	pf.Int32SliceVarP(&f.partitions, "partition", "p", nil, "only these partitions, with a single --topic (repeatable)")
	pf.BoolVar(&f.earliest, "to-earliest", false, "move to the oldest available record")
	pf.BoolVar(&f.latest, "to-latest", false, "move to the end, skipping existing records")
	pf.Int64Var(&f.offset, "to-offset", 0, "move to an exact offset")
	pf.StringVar(&f.at, "to-time", "", "move to the first record at or after a time (RFC 3339 or Unix milliseconds)")
	pf.BoolVar(&f.execute, "execute", false, "apply the change instead of only showing it")
	cmd.MarkFlagsMutuallyExclusive("topic", "all-topics")
	cmd.MarkFlagsOneRequired("topic", "all-topics")
	cmd.MarkFlagsMutuallyExclusive("partition", "all-topics")
	cmd.MarkFlagsMutuallyExclusive("to-earliest", "to-latest", "to-offset", "to-time")
	cmd.MarkFlagsOneRequired("to-earliest", "to-latest", "to-offset", "to-time")
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		if len(f.partitions) > 0 && len(f.topics) != 1 {
			return errors.New("--partition requires exactly one --topic")
		}
		// --to-earliest=false would satisfy the group check above.
		if !f.earliest && !f.latest && f.at == "" && !cmd.Flags().Changed("to-offset") {
			return errors.New("choose --to-earliest, --to-latest, --to-offset or --to-time")
		}
		return nil
	}
	return cmd
}

// plan resolves the new offset of every selected partition.
func (f *resetFlags) plan(ctx context.Context, adm *kadm.Client, topics []string, atMS int64) (kadm.Offsets, error) {
	list := func(what string, fn func() (kadm.ListedOffsets, error)) (kadm.ListedOffsets, error) {
		l, err := fn()
		if err != nil {
			return nil, fmt.Errorf("list %s offsets: %w", what, err)
		}
		for _, t := range topics {
			if len(l[t]) == 0 {
				return nil, fmt.Errorf("topic %q not found", t)
			}
			for p, o := range l[t] {
				if o.Err != nil && (p < 0 || f.selected(p)) {
					return nil, fmt.Errorf("list %s offsets of %s: %w", what, t, o.Err)
				}
			}
		}
		return l, nil
	}
	start := func() (kadm.ListedOffsets, error) { return adm.ListStartOffsets(ctx, topics...) }
	end := func() (kadm.ListedOffsets, error) { return adm.ListEndOffsets(ctx, topics...) }

	var target, ends kadm.ListedOffsets
	var err error
	exact := false
	switch {
	case f.earliest:
		target, err = list("start", start)
	case f.latest:
		target, err = list("end", end)
	case f.at != "":
		target, err = list("timestamp", func() (kadm.ListedOffsets, error) { return adm.ListOffsetsAfterMilli(ctx, atMS, topics...) })
	default:
		exact = true
		if target, err = list("start", start); err == nil {
			ends, err = list("end", end)
		}
	}
	if err != nil {
		return nil, err
	}

	plan := make(kadm.Offsets)
	for _, t := range topics {
		for p, o := range target[t] {
			if !f.selected(p) {
				continue
			}
			at := o.Offset
			if exact {
				e, ok := ends.Lookup(t, p)
				if !ok || f.offset < o.Offset || f.offset > e.Offset {
					return nil, fmt.Errorf("offset %d is outside %s/%d, which holds %d to %d", f.offset, t, p, o.Offset, e.Offset)
				}
				at = f.offset
			}
			if at < 0 {
				return nil, fmt.Errorf("no offset available for %s/%d", t, p)
			}
			plan.AddOffset(t, p, at, -1)
		}
		for _, p := range f.partitions {
			if _, ok := target.Lookup(t, p); !ok {
				return nil, fmt.Errorf("topic %q has no partition %d", t, p)
			}
		}
	}
	return plan, nil
}

func (f *resetFlags) selected(p int32) bool {
	if len(f.partitions) == 0 {
		return true
	}
	for _, want := range f.partitions {
		if p == want {
			return true
		}
	}
	return false
}

// requireInactive fails if group has members and reports whether it exists.
// Listing covers both classic groups and the newer consumer protocol.
func requireInactive(ctx context.Context, adm *kadm.Client, group string) (bool, error) {
	groups, err := adm.ListGroups(ctx)
	if err != nil {
		return false, fmt.Errorf("list groups: %w", err)
	}
	g, ok := groups[group]
	if !ok {
		return false, nil
	}
	state := g.State
	if state == "" { // brokers before Kafka 2.6
		described, err := adm.DescribeGroups(ctx, group)
		if err == nil {
			err = described.Error()
		}
		if err != nil {
			return false, fmt.Errorf("describe group %q: %w", group, err)
		}
		state = described[group].State
	}
	if state != "Empty" && state != "Dead" {
		return false, fmt.Errorf("group %q is active (state %s), stop its consumers first", group, state)
	}
	return true, nil
}

func parseTimestamp(s string) (int64, error) {
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil && ms >= 0 {
		return ms, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil || t.UnixMilli() < 0 {
		return 0, fmt.Errorf("invalid time %q (use RFC 3339 such as 2026-12-01T00:00:00Z, or Unix milliseconds)", s)
	}
	return t.UnixMilli(), nil
}

func newGroupsDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <group>...",
		Aliases: []string{"rm"},
		Short:   "Delete inactive groups and their committed offsets",
		Args:    cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := adminContext()
			defer cancel()
			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			res, err := adm.DeleteGroups(ctx, args...)
			names := make([]string, 0, len(res))
			for name := range res {
				names = append(names, name)
			}
			sort.Strings(names)
			var failed bool
			for _, name := range names {
				if r := res[name]; r.Err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "kafko: failed to delete group %q: %v\n", name, r.Err)
					failed = true
					continue
				}
				fmt.Fprintf(cmd.OutOrStdout(), "group %q deleted\n", name)
			}
			if err != nil {
				return err
			}
			if failed {
				return errors.New("one or more deletes failed")
			}
			return nil
		},
	}
}
