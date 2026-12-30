package cli

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func newGroupsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "groups",
		Aliases: []string{"group"},
		Short:   "Inspect, reset and delete consumer groups",
	}
	cmd.AddCommand(
		newGroupsListCmd(),
		newGroupsDescribeCmd(),
		newGroupsResetOffsetsCmd(),
		newGroupsDeleteCmd(),
	)
	return cmd
}

func newGroupsListCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List consumer groups",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := adminContext()
			defer cancel()

			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			gs, err := adm.ListGroups(ctx)
			if err != nil {
				return err
			}
			names := make([]string, 0, len(gs))
			for n := range gs {
				names = append(names, n)
			}
			sort.Strings(names)

			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "GROUP\tSTATE\tPROTOCOL")
			for _, n := range names {
				g := gs[n]
				fmt.Fprintf(tw, "%s\t%s\t%s\n", n, g.State, g.ProtocolType)
			}
			return tw.Flush()
		},
	}
}

func newGroupsDescribeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "describe <group>",
		Short: "Show group members, committed offsets, log ends and lag",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := adminContext()
			defer cancel()

			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			gs, err := adm.DescribeGroups(ctx, args[0])
			if err != nil {
				return err
			}
			g, ok := gs[args[0]]
			if !ok {
				return fmt.Errorf("group %q not found", args[0])
			}

			if g.Err != nil {
				return fmt.Errorf("describe group %q: %w", g.Group, g.Err)
			}
			commits, err := adm.FetchOffsets(ctx, g.Group)
			if err != nil {
				return fmt.Errorf("fetch offsets: %w", err)
			}
			parts := g.AssignedPartitions()
			parts.Merge(commits.Partitions())
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Group:    %s\n", g.Group)
			fmt.Fprintf(out, "State:    %s\n", g.State)
			fmt.Fprintf(out, "Protocol: %s/%s\n", g.ProtocolType, g.Protocol)
			fmt.Fprintf(out, "Members:  %d\n\n", len(g.Members))

			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "MEMBER\tCLIENT-ID\tHOST")
			for _, m := range g.Members {
				fmt.Fprintf(tw, "%s\t%s\t%s\n", m.MemberID, m.ClientID, m.ClientHost)
			}
			if err := tw.Flush(); err != nil || len(parts) == 0 {
				return err
			}
			ends, err := adm.ListEndOffsets(ctx, parts.Topics()...)
			if err != nil {
				return fmt.Errorf("list end offsets: %w", err)
			}
			fmt.Fprintln(tw, "\nTOPIC\tPARTITION\tCURRENT-OFFSET\tLOG-END-OFFSET\tLAG")
			for _, t := range parts.Sorted() {
				for _, p := range t.Partitions {
					current, end, lag := "-", "-", "-"
					co, hasCommit := commits.Lookup(t.Topic, p)
					e, hasEnd := ends.Lookup(t.Topic, p)
					if hasCommit && co.Err == nil && co.At >= 0 {
						current = strconv.FormatInt(co.At, 10)
					}
					if hasEnd && e.Err == nil && e.Offset >= 0 {
						end = strconv.FormatInt(e.Offset, 10)
						if current != "-" {
							lag = strconv.FormatInt(max(0, e.Offset-co.At), 10)
						}
					}
					fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\n", t.Topic, p, current, end, lag)
				}
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			// Kafka may retain commits briefly after a topic is deleted.
			var first error
			check := func(err error) {
				if first == nil && err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
					first = err
				}
			}
			commits.Each(func(o kadm.OffsetResponse) { check(o.Err) })
			ends.Each(func(o kadm.ListedOffset) { check(o.Err) })
			return first
		},
	}
}
