package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ConsumeOptions configures NewConsumer. When Partition is set (>= 0), the
// consumer reads only that partition of every topic and cannot join a group.
// It starts at Offset if that is set (>= 0). In all other cases FromBeginning
// decides between the start and the end.
type ConsumeOptions struct {
	Topics        []string
	Group         string
	FromBeginning bool
	Partition     int32 // -1 = unset
	Offset        int64 // -1 = unset
}

// NewConsumer builds a *kgo.Client wired for consumption. The caller closes it.
func NewConsumer(client ClientOptions, c ConsumeOptions) (*kgo.Client, error) {
	if len(c.Topics) == 0 {
		return nil, errors.New("no topics specified")
	}

	var extra []kgo.Opt

	start := kgo.NewOffset().AtEnd()
	if c.FromBeginning {
		start = kgo.NewOffset().AtStart()
	}
	if c.Partition >= 0 {
		if c.Offset >= 0 {
			start = kgo.NewOffset().At(c.Offset)
		}
		pinned := make(map[string]map[int32]kgo.Offset, len(c.Topics))
		for _, t := range c.Topics {
			pinned[t] = map[int32]kgo.Offset{c.Partition: start}
		}
		extra = append(extra, kgo.ConsumePartitions(pinned))
	} else {
		if c.Offset >= 0 {
			return nil, errors.New("an offset requires a partition")
		}
		extra = append(extra, kgo.ConsumeTopics(c.Topics...), kgo.ConsumeResetOffset(start))
	}

	if c.Group != "" {
		extra = append(extra, kgo.ConsumerGroup(c.Group), kgo.DisableAutoCommit())
	}

	client.ExtraOpts = append(client.ExtraOpts, extra...)
	return NewClient(client)
}

// Message is the unit emitted by PollLoop. Exactly one of Record or Err is
// populated per message: Record for a successful fetch, Err for a per-partition
// fetch error surfaced by the underlying client.
type Message struct {
	Record *kgo.Record
	Err    error
}

// PollLoop pumps fetches into out until ctx is cancelled. Closes out on exit.
func PollLoop(ctx context.Context, c *kgo.Client, out chan<- Message) {
	defer close(out)
	for {
		fetches := c.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(_ string, _ int32, err error) {
			select {
			case out <- Message{Err: err}:
			case <-ctx.Done():
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			select {
			case out <- Message{Record: r}:
			case <-ctx.Done():
			}
		})
	}
}
