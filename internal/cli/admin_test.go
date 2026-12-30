package cli

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// seedTimed writes 5 records at 1000, 2000 ... 5000 ms.
func seedTimed(t *testing.T, addrs []string) {
	t.Helper()
	for i := int64(1); i <= 5; i++ {
		produceRaw(t, addrs, &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(i * 1000)})
	}
}

func committed(t *testing.T, addrs []string, group string) int64 {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	res, err := kadm.NewClient(c).FetchOffsets(context.Background(), group)
	if err != nil {
		t.Fatal(err)
	}
	if o, ok := res.Lookup("orders", 0); ok {
		return o.At
	}
	return -1
}

func TestCLI_ResetOffsets(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	seedTimed(t, addrs)
	reset := func(args ...string) (string, string, error) {
		return runCLI(t, addrs, "", append([]string{"groups", "reset-offsets", "g"}, args...)...)
	}

	out, stderr, err := reset("-t", "orders", "--to-latest")
	if err != nil || !strings.Contains(stderr, "dry run") || !strings.Contains(stderr, "does not exist") || !strings.Contains(out, "NEW-OFFSET") {
		t.Fatalf("%v %q %q", err, out, stderr)
	}
	if got := committed(t, addrs, "g"); got != -1 {
		t.Fatalf("dry run committed %d", got)
	}

	for _, tc := range []struct {
		args []string
		want int64
	}{
		{[]string{"-t", "orders", "--to-latest"}, 5},
		{[]string{"-t", "orders", "--to-earliest"}, 0},
		{[]string{"-t", "orders", "-p", "0", "--to-offset", "2"}, 2},
		{[]string{"-t", "orders", "--to-time", "3500"}, 3},
		{[]string{"-t", "orders", "--to-time", "1970-01-01T00:00:02Z"}, 1},
		{[]string{"-t", "orders", "--to-time", "9000"}, 5},
		{[]string{"--all-topics", "--to-offset", "0"}, 0},
	} {
		if _, _, err := reset(append(tc.args, "--execute")...); err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if got := committed(t, addrs, "g"); got != tc.want {
			t.Errorf("%v: committed %d, want %d", tc.args, got, tc.want)
		}
	}

	for want, args := range map[string][]string{
		"holds 0 to 5":              {"-t", "orders", "--to-offset", "6"},
		"non-negative":              {"-t", "orders", "--to-offset", "-1"},
		"no partition 7":            {"-t", "orders", "-p", "7", "--to-latest"},
		"invalid time":              {"-t", "orders", "--to-time", "yesterday"},
		"exactly one --topic":       {"-t", "orders", "-t", "x", "-p", "0", "--to-latest"},
		"choose --to-earliest":      {"-t", "orders", "--to-earliest=false"},
		"at least one of the flags": {"--to-latest"},
		"none of the others can be": {"-t", "orders", "--to-latest", "--to-earliest"},
		"missing":                   {"-t", "missing", "--to-latest"},
	} {
		if _, _, err := reset(append(args, "--execute")...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
	if got := committed(t, addrs, "g"); got != 0 {
		t.Errorf("failed commands changed the offset to %d", got)
	}
}

func TestCLI_ActiveGroupIsProtected(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	seedTimed(t, addrs)
	c, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.ConsumerGroup("g"), kgo.ConsumeTopics("orders"), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if fetches := c.PollFetches(ctx); fetches.Err() != nil {
		t.Fatal(fetches.Err())
	}
	if _, _, err := runCLI(t, addrs, "", "groups", "reset-offsets", "g", "-t", "orders", "--to-latest", "--execute"); err == nil || !strings.Contains(err.Error(), "is active") {
		t.Errorf("reset: %v", err)
	}
	if _, stderr, err := runCLI(t, addrs, "", "groups", "delete", "g"); err == nil || !strings.Contains(stderr, "NON_EMPTY_GROUP") {
		t.Errorf("delete: %v %q", err, stderr)
	}
	c.Close()
	if out, stderr, err := runCLI(t, addrs, "", "groups", "delete", "g"); err != nil || !strings.Contains(out, `"g" deleted`) {
		t.Errorf("delete after close: %v %q", err, stderr)
	}
}

func TestCLI_TopicConfig(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	config := func(args ...string) (string, error) {
		out, _, err := runCLI(t, addrs, "", append([]string{"topics", "config", "orders"}, args...)...)
		return out, err
	}
	if out, err := config("--set", "retention.ms=86400000", "--set", "cleanup.policy=compact,delete"); err != nil || !strings.Contains(out, "2 settings") {
		t.Fatalf("%v %q", err, out)
	}
	out, err := config()
	if err != nil || !strings.Contains(out, "86400000") || !strings.Contains(out, "compact,delete") || strings.Contains(out, "DEFAULT_CONFIG") {
		t.Errorf("%v %q", err, out)
	}
	if out, err = config("--all"); err != nil || !strings.Contains(out, "DEFAULT_CONFIG") {
		t.Errorf("%v %q", err, out)
	}
	if _, err = config("--unset", "retention.ms"); err != nil {
		t.Error(err)
	}
	if out, err = config(); err != nil || strings.Contains(out, "retention.ms") {
		t.Errorf("%v %q", err, out)
	}
	for want, args := range map[string][]string{
		"expected name=value": {"--set", "retention.ms"},
		"more than once":      {"--set", "a=1", "--unset", "a"},
		"cannot be empty":     {"--set", "=1"},
	} {
		if _, err := config(args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}

func TestCLI_SetPartitions(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	set := func(args ...string) (string, string, error) {
		return runCLI(t, addrs, "", append([]string{"topics", "set-partitions"}, args...)...)
	}
	if out, stderr, err := set("orders", "3"); err != nil || !strings.Contains(out, "would go from 1 to 3") || !strings.Contains(stderr, "different partition") {
		t.Fatalf("%v %q %q", err, out, stderr)
	}
	// Still 1 after the dry run.
	if out, _, err := set("orders", "3", "--execute"); err != nil || !strings.Contains(out, "changed from 1 to 3") {
		t.Fatalf("%v %q", err, out)
	}
	for want, args := range map[string][]string{
		"must be higher":          {"orders", "3", "--execute"},
		"invalid partition count": {"orders", "x"},
		"missing":                 {"missing", "3"},
	} {
		if _, _, err := set(args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}
