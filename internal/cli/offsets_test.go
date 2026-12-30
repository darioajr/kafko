package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/darioajr/kafko/internal/format"
	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// consumeOne reads one record with short commit limits.
func consumeOne(ctx context.Context, t *testing.T, addrs []string, attempt, limit time.Duration, extra ...kgo.Opt) (string, error) {
	t.Helper()
	offsets := newOutputOffsets(true)
	offsets.attempt, offsets.retryLimit = attempt, limit
	c, err := kafka.NewConsumer(kafka.ClientOptions{Brokers: addrs, ExtraOpts: append(offsets.options(), extra...)},
		kafka.ConsumeOptions{Topics: []string{"orders"}, Group: "g", FromBeginning: true, Partition: -1, Offset: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseAllowingRebalance()
	f, err := format.New(format.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	err = consumeRecords(ctx, c, nil, f, io.Discard, &stderr, 1, offsets, nil)
	return stderr.String(), err
}

// stallCommits leaves commits unanswered, like a coordinator that is gone.
func stallCommits(t *testing.T, cluster *kfake.Cluster, stalled func() bool) {
	t.Helper()
	if _, _, err := runCLI(t, cluster.ListenAddrs(), "one\n", "produce", "-t", "orders"); err != nil {
		t.Fatal(err)
	}
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if !stalled() {
			return nil, nil, false
		}
		cluster.SleepControl(func() { time.Sleep(300 * time.Millisecond) })
		return nil, errors.New("coordinator is gone"), true
	})
}

func TestCommitOutlastsOneAttempt(t *testing.T) {
	cluster := newKfakeCluster(t, "orders")
	start := time.Now()
	stallCommits(t, cluster, func() bool { return time.Since(start) < 1500*time.Millisecond })
	stderr, err := consumeOne(t.Context(), t, cluster.ListenAddrs(), 200*time.Millisecond, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(stderr, "retrying") != 1 {
		t.Fatalf("want one warning, got %q", stderr)
	}
	if got := committed(t, cluster.ListenAddrs(), "g"); got != 1 {
		t.Fatalf("committed %d", got)
	}
}

func TestCommitRetriesEnd(t *testing.T) {
	cluster := newKfakeCluster(t, "orders")
	stallCommits(t, cluster, func() bool { return true })
	stderr, err := consumeOne(t.Context(), t, cluster.ListenAddrs(), 200*time.Millisecond, time.Second)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(stderr, "retrying") {
		t.Fatalf("error %v, stderr %q", err, stderr)
	}
}

func TestSignalStopsCommitRetries(t *testing.T) {
	cluster := newKfakeCluster(t, "orders")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var commits atomic.Int32
	stallCommits(t, cluster, func() bool {
		if commits.Add(1) == 2 {
			cancel()
		}
		return true
	})
	start := time.Now()
	_, err := consumeOne(ctx, t, cluster.ListenAddrs(), 500*time.Millisecond, time.Hour)
	if err == nil || time.Since(start) > 15*time.Second {
		t.Fatalf("error %v after %v", err, time.Since(start))
	}
}

func TestCommitRetriable(t *testing.T) {
	for err, want := range map[error]bool{
		context.DeadlineExceeded:      true,
		kerr.NotCoordinator:           true,
		io.EOF:                        true,
		kerr.GroupAuthorizationFailed: false,
		kerr.UnknownTopicOrPartition:  false,
		kerr.IllegalGeneration:        false,
		kgo.ErrClientClosed:           false,
	} {
		if commitRetriable(err) != want {
			t.Errorf("%v: want %t", err, want)
		}
	}
}

func TestGroupSessionErrors(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&kgo.ErrGroupSession{Err: refused}, true},
		{&kgo.ErrGroupSession{Err: kerr.GroupAuthorizationFailed}, false},
		{&kgo.ErrDataLoss{}, false},
		{refused, false},
	} {
		if sessionRetriable(tc.err) != tc.want {
			t.Errorf("%v: want %t", tc.err, tc.want)
		}
	}
}

// A coordinator that refuses to answer the join must not end the consumer.
func TestConsumerSurvivesLostSession(t *testing.T) {
	cluster := newKfakeCluster(t, "orders")
	if _, _, err := runCLI(t, cluster.ListenAddrs(), "one\n", "produce", "-t", "orders"); err != nil {
		t.Fatal(err)
	}
	var joins atomic.Int32
	cluster.ControlKey(int16(kmsg.JoinGroup), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if joins.Add(1) > 2 {
			return nil, nil, false
		}
		resp := request.ResponseKind().(*kmsg.JoinGroupResponse)
		resp.ErrorCode = kerr.CoordinatorNotAvailable.Code
		return resp, nil, true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	// Without retries in the client, every refusal reaches the consumer.
	stderr, err := consumeOne(ctx, t, cluster.ListenAddrs(), commitAttempt, commitRetryLimit, kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr, "unable to join group session") {
		t.Fatalf("the lost session was not reported: %q", stderr)
	}
	if got := committed(t, cluster.ListenAddrs(), "g"); got != 1 {
		t.Fatalf("committed %d", got)
	}
}
