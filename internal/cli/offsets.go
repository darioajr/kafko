package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	commitAttempt = 10 * time.Second
	// After a crash the cluster first notices that the broker is gone, then
	// moves the group to another one. That can take longer than one attempt.
	commitRetryLimit = time.Minute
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

	attempt, retryLimit time.Duration
}

func newOutputOffsets(auto bool) *outputOffsets {
	return &outputOffsets{auto: auto, last: make(map[partition]*kgo.Record), attempt: commitAttempt, retryLimit: commitRetryLimit}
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

// commit retries temporary failures, such as the loss of the group coordinator.
// Once ctx is canceled by a signal, only the current or one last attempt runs.
func (o *outputOffsets) commit(ctx context.Context, c *kgo.Client, stderr io.Writer) error {
	if o == nil {
		return nil
	}
	deadline := time.Now().Add(o.retryLimit)
	for warned := false; ; {
		err := o.tryCommit(c)
		if err == nil {
			return nil
		}
		err = fmt.Errorf("commit offsets: %w", err)
		if ctx.Err() != nil || !commitRetriable(err) || !time.Now().Before(deadline) {
			return err
		}
		if !warned {
			fmt.Fprintf(stderr, "kafko: %v, retrying for up to %v\n", err, o.retryLimit)
			warned = true
		}
		select {
		case <-ctx.Done():
		case <-time.After(min(time.Second, o.attempt)):
		}
	}
}

func (o *outputOffsets) tryCommit(c *kgo.Client) error {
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
	ctx, cancel := context.WithTimeout(context.Background(), o.attempt)
	defer cancel()
	if err := c.CommitRecords(ctx, rs...); err != nil {
		return err
	}
	clear(o.last)
	return nil
}

// sessionRetriable reports whether the client lost its group session to a
// coordinator failover. The client joins again by itself, and no position moves
// past unread records, so consumption can continue.
func sessionRetriable(err error) bool {
	var session *kgo.ErrGroupSession
	return errors.As(err, &session) && commitRetriable(session.Err)
}

// commitRetriable accepts only errors that a coordinator failover causes. A
// deleted topic or a lost group membership does not heal by waiting.
func commitRetriable(err error) bool {
	for _, temporary := range []error{
		context.DeadlineExceeded, kerr.CoordinatorNotAvailable, kerr.CoordinatorLoadInProgress,
		kerr.NotCoordinator, kerr.RequestTimedOut,
	} {
		if errors.Is(err, temporary) {
			return true
		}
	}
	var op *net.OpError
	return errors.As(err, &op) || kgo.IsRetryableBrokerErr(err)
}
