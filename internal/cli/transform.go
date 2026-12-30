package cli

import (
	"context"
	"errors"
	"time"

	"github.com/darioajr/kafko/internal/transform"
	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kgo"
)

type transformFlags struct {
	path    string
	timeout time.Duration
}

func (f *transformFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.path, "transform", "", "WebAssembly module that changes or drops each record (see docs/transforms.md)")
	cmd.Flags().DurationVar(&f.timeout, "transform-timeout", transform.DefaultTimeLimit, "stop if the module needs longer for one record (0 removes the limit and is faster, for trusted modules)")
}

// load returns nil without --transform.
func (f *transformFlags) load(ctx context.Context, cmd *cobra.Command) (*transform.Module, error) {
	if f.timeout < 0 {
		return nil, errors.New("--transform-timeout cannot be negative")
	}
	if f.path == "" {
		if cmd.Flags().Changed("transform-timeout") {
			return nil, errors.New("--transform-timeout requires --transform")
		}
		return nil, nil
	}
	// Standard output belongs to the records.
	return transform.Load(ctx, f.path, cmd.ErrOrStderr(), f.timeout)
}

// transformFetches changes the fetched records in place and removes dropped
// ones. It stops between two records when ctx is canceled.
func transformFetches(ctx context.Context, module *transform.Module, fetches kgo.Fetches) error {
	if module == nil {
		return nil
	}
	for i := range fetches {
		for j := range fetches[i].Topics {
			partitions := fetches[i].Topics[j].Partitions
			for k := range partitions {
				kept := partitions[k].Records[:0]
				for _, r := range partitions[k].Records {
					if err := ctx.Err(); err != nil {
						return err
					}
					keep, err := module.Apply(r)
					if err != nil {
						return err
					}
					if keep {
						kept = append(kept, r)
					}
				}
				partitions[k].Records = kept
			}
		}
	}
	return nil
}
