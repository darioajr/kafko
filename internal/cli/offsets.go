package cli

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type partition struct {
	topic string
	id    int32
}

// Store positions only. Polling can return much more than the user prints,
// and the record pool invalidates each record as soon as we recycle it.
type outputOffsets struct {
	auto bool
	mu   sync.Mutex
	last map[partition]*kgo.Record
}

func newOutputOffsets(auto bool) *outputOffsets {
	return &outputOffsets{auto: auto, last: make(map[partition]*kgo.Record)}
}

func (o *outputOffsets) options() []kgo.Opt {
	return []kgo.Opt{kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsRevoked(o.forget), kgo.OnPartitionsLost(o.forget)}
}

// A manual checkpoint cannot follow a partition to a different owner.
// Uncommitted output may be replayed after a rebalance.
func (o *outputOffsets) forget(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for t, ps := range parts {
		for _, p := range ps {
			delete(o.last, partition{t, p})
		}
	}
}

// Called only between a nonempty poll and AllowRebalance, so partition
// callbacks cannot run while this map is being updated.
func (o *outputOffsets) record(r *kgo.Record) {
	k := partition{r.Topic, r.Partition}
	pos := o.last[k]
	if pos == nil {
		pos = &kgo.Record{Topic: r.Topic, Partition: r.Partition}
		o.last[k] = pos
	}
	pos.Offset, pos.LeaderEpoch = r.Offset, r.LeaderEpoch
}

func (o *outputOffsets) commit(c *kgo.Client) error {
	if o == nil {
		return nil
	}
	// A signal can also interrupt an idle poll, outside the rebalance block.
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.last) == 0 {
		return nil
	}
	rs := make([]*kgo.Record, 0, len(o.last))
	for _, r := range o.last {
		rs = append(rs, r)
	}
	// The signal context is already canceled on Ctrl+C. CommitRecords waits
	// synchronously, checks partition errors and commits each offset plus one.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.CommitRecords(ctx, rs...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	clear(o.last)
	return nil
}
