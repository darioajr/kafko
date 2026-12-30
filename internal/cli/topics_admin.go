package cli

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func newTopicsConfigCmd() *cobra.Command {
	var set, unset []string
	var all bool
	cmd := &cobra.Command{
		Use:   "config <topic>",
		Short: "Show or change topic settings",
		Example: `  kafko topics config orders
  kafko topics config orders --set retention.ms=86400000 --set cleanup.policy=compact,delete
  kafko topics config orders --unset retention.ms`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			changes, err := parseConfigChanges(set, unset)
			if err != nil {
				return err
			}
			ctx, cancel := adminContext()
			defer cancel()
			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			if len(changes) > 0 {
				res, err := adm.AlterTopicConfigs(ctx, changes, args[0])
				if err != nil {
					return err
				}
				r, err := res.On(args[0], nil)
				if err != nil {
					return err
				}
				if r.Err != nil {
					return withDetail(r.Err, r.ErrMessage)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "topic %q updated (%d settings)\n", args[0], len(changes))
				return nil
			}

			res, err := adm.DescribeTopicConfigs(ctx, args[0])
			if err != nil {
				return err
			}
			r, err := res.On(args[0], nil)
			if err != nil {
				return err
			}
			if r.Err != nil {
				return withDetail(r.Err, r.ErrMessage)
			}
			sort.Slice(r.Configs, func(i, j int) bool { return r.Configs[i].Key < r.Configs[j].Key })
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "NAME\tVALUE\tSOURCE")
			for _, c := range r.Configs {
				if !all && c.Source != kmsg.ConfigSourceDynamicTopicConfig {
					continue
				}
				value := c.MaybeValue()
				if c.Sensitive {
					value = "(sensitive)"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\n", c.Key, value, c.Source)
			}
			return tw.Flush()
		},
	}
	// StringArray keeps commas, which are part of values such as compact,delete.
	cmd.Flags().StringArrayVar(&set, "set", nil, "setting to change, as name=value (repeatable)")
	cmd.Flags().StringArrayVar(&unset, "unset", nil, "setting to return to its default (repeatable)")
	cmd.Flags().BoolVar(&all, "all", false, "also show inherited and default settings")
	cmd.MarkFlagsMutuallyExclusive("all", "set")
	cmd.MarkFlagsMutuallyExclusive("all", "unset")
	return cmd
}

func parseConfigChanges(set, unset []string) ([]kadm.AlterConfig, error) {
	var changes []kadm.AlterConfig
	seen := make(map[string]bool)
	add := func(op kadm.IncrementalOp, name string, value *string) error {
		if name == "" {
			return errors.New("setting name cannot be empty")
		}
		if seen[name] {
			return fmt.Errorf("setting %q given more than once", name)
		}
		seen[name] = true
		changes = append(changes, kadm.AlterConfig{Op: op, Name: name, Value: value})
		return nil
	}
	for _, s := range set {
		name, value, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("invalid setting %q (expected name=value)", s)
		}
		if err := add(kadm.SetConfig, name, &value); err != nil {
			return nil, err
		}
	}
	for _, name := range unset {
		if err := add(kadm.DeleteConfig, name, nil); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

func newTopicsSetPartitionsCmd() *cobra.Command {
	var execute bool
	cmd := &cobra.Command{
		Use:   "set-partitions <topic> <count>",
		Short: "Increase the number of partitions of a topic",
		Long: `Increase the number of partitions of a topic.

Shows the planned change by default. Add --execute to apply it. Kafka cannot
reduce the number of partitions afterwards.`,
		Example: `  kafko topics set-partitions orders 12
  kafko topics set-partitions orders 12 --execute`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			topic := args[0]
			count, err := strconv.ParseInt(args[1], 10, 32)
			if err != nil || count < 1 {
				return fmt.Errorf("invalid partition count %q", args[1])
			}
			ctx, cancel := adminContext()
			defer cancel()
			adm, closeFn, err := newAdminClient(cmd)
			if err != nil {
				return err
			}
			defer closeFn()

			topics, err := adm.ListTopics(ctx, topic)
			if err != nil {
				return err
			}
			t, ok := topics[topic]
			if !ok {
				return fmt.Errorf("topic %q not found", topic)
			}
			if t.Err != nil {
				return fmt.Errorf("topic %q: %w", topic, t.Err)
			}
			current := len(t.Partitions)
			if int(count) <= current {
				return fmt.Errorf("topic %q already has %d partitions, the new count must be higher", topic, current)
			}

			update := adm.ValidateUpdatePartitions
			if execute {
				update = adm.UpdatePartitions
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "kafko: warning: new records may go to a different partition than earlier records with the same key, and partitions cannot be removed\n")
			res, err := update(ctx, int(count), topic)
			if err != nil {
				return err
			}
			r, err := res.On(topic, nil)
			if err != nil {
				return err
			}
			if r.Err != nil {
				return withDetail(r.Err, r.ErrMessage)
			}
			if !execute {
				fmt.Fprintf(cmd.OutOrStdout(), "topic %q would go from %d to %d partitions\n", topic, current, count)
				fmt.Fprintln(cmd.ErrOrStderr(), "kafko: dry run, nothing changed. Add --execute to apply")
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "topic %q changed from %d to %d partitions\n", topic, current, count)
			return nil
		},
	}
	cmd.Flags().BoolVar(&execute, "execute", false, "apply the change instead of only checking it")
	return cmd
}

// withDetail adds the broker's explanation, such as which value is invalid.
func withDetail(err error, message string) error {
	if message == "" {
		return err
	}
	return fmt.Errorf("%w: %s", err, message)
}
