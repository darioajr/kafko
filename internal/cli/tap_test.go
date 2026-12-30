package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type tapEnv struct {
	t        *testing.T
	src, dst *kfake.Cluster
	config   string
}

func newTapEnv(t *testing.T, srcPartitions, dstPartitions int32) *tapEnv {
	t.Helper()
	e := &tapEnv{t: t, config: t.TempDir()}
	start := func(partitions int32) *kfake.Cluster {
		c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.ClusterID("shared"), kfake.SeedTopics(partitions, "orders"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	e.src, e.dst = start(srcPartitions), start(dstPartitions)
	toml := fmt.Sprintf("[profiles.a]\nbrokers = [%q]\n[profiles.b]\nbrokers = [%q]\n", e.src.ListenAddrs()[0], e.dst.ListenAddrs()[0])
	if err := os.WriteFile(filepath.Join(e.config, "config.toml"), []byte(toml), 0o600); err != nil {
		t.Fatal(err)
	}
	return e
}

// start runs a tap and returns a function that interrupts it and waits.
func (e *tapEnv) start(args ...string) (stop func() (string, error), done <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(func() { cancel(); *globalOpts = globalOptions{} })
	root := NewRootCmd()
	var stderr syncBuffer
	root.SetOut(&stderr)
	root.SetErr(&stderr)
	root.SetArgs(append([]string{"--config-dir", e.config, "tap", "--from", "a", "--to", "b", "-t", "orders", "-G", "g"}, args...))
	finished := make(chan struct{})
	var err error
	go func() { defer close(finished); err = root.ExecuteContext(ctx) }()
	return func() (string, error) {
		cancel()
		select {
		case <-finished:
			return stderr.String(), err
		case <-time.After(30 * time.Second):
			e.t.Fatal("tap did not stop")
			return "", nil
		}
	}, finished
}

func (e *tapEnv) produce(c *kfake.Cluster, records ...*kgo.Record) {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		e.t.Fatal(err)
	}
}

func numbered(from, to int, partitions int32) []*kgo.Record {
	var out []*kgo.Record
	for i := from; i < to; i++ {
		out = append(out, &kgo.Record{Partition: int32(i) % partitions, Value: []byte(fmt.Sprint(i))})
	}
	return out
}

// read waits for n records and returns them by partition.
func (e *tapEnv) read(c *kfake.Cluster, n int) map[int32][]*kgo.Record {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ConsumeTopics("orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out := make(map[int32][]*kgo.Record)
	for got := 0; got < n; {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			e.t.Fatalf("read %d of %d records", got, n)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			out[r.Partition] = append(out[r.Partition], r)
			got++
		})
	}
	return out
}

func (e *tapEnv) offsets(c *kfake.Cluster, committed bool) map[int32]int64 {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	out := make(map[int32]int64)
	if committed {
		res, err := kadm.NewClient(cl).FetchOffsets(context.Background(), "g")
		if err != nil {
			e.t.Fatal(err)
		}
		res.Each(func(o kadm.OffsetResponse) { out[o.Partition] = o.At })
		return out
	}
	res, err := kadm.NewClient(cl).ListEndOffsets(context.Background(), "orders")
	if err != nil {
		e.t.Fatal(err)
	}
	res.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out
}

func (e *tapEnv) waitCommitted(want map[int32]int64) {
	e.t.Helper()
	// Compiling a WebAssembly module under the race detector can take most of
	// this on a slow machine.
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(20 * time.Millisecond) {
		got := e.offsets(e.src, true)
		if reflect.DeepEqual(got, want) {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("committed %v, want %v", got, want)
		}
	}
}

func TestTap_PreservesRecords(t *testing.T) {
	e := newTapEnv(t, 3, 4)
	at := time.UnixMilli(1600000000123)
	records := []*kgo.Record{
		{Partition: 0, Key: []byte("k"), Value: []byte{0, 0xff, '\n'}, Timestamp: at, Headers: []kgo.RecordHeader{
			{Key: "a", Value: []byte("1")}, {Key: "b", Value: nil}, {Key: "a", Value: []byte{0xfe}}, {Key: "c", Value: []byte{}}}},
		{Partition: 0, Key: []byte("k"), Value: nil, Timestamp: time.UnixMilli(0)},
		{Partition: 0, Key: nil, Value: []byte{}, Timestamp: at.Add(-time.Hour)},
		{Partition: 2, Key: []byte{}, Value: []byte("last"), Timestamp: at},
	}
	e.produce(e.src, records...)
	stop, _ := e.start("--stats", "json", "--compression", "zstd")
	got := e.read(e.dst, len(records))
	e.waitCommitted(map[int32]int64{0: 3, 2: 1})
	if stderr, err := stop(); err != nil || !strings.Contains(stderr, `"records":4`) {
		t.Fatalf("%v %q", err, stderr)
	}

	want := e.read(e.src, len(records))
	if len(got) != 2 || len(got[0]) != 3 || len(got[2]) != 1 {
		t.Fatalf("wrong partitions: %v", got)
	}
	for p := range want {
		for i, w := range want[p] {
			g := got[p][i]
			if !reflect.DeepEqual(g.Key, w.Key) || !reflect.DeepEqual(g.Value, w.Value) || !reflect.DeepEqual(g.Headers, w.Headers) || !g.Timestamp.Equal(w.Timestamp) {
				t.Errorf("partition %d record %d: got %+v, want %+v", p, i, g, w)
			}
		}
	}
}

func TestTap_ResumesAfterRestart(t *testing.T) {
	e := newTapEnv(t, 2, 2)
	e.produce(e.src, numbered(0, 100, 2)...)
	stop, _ := e.start()
	e.waitCommitted(map[int32]int64{0: 50, 1: 50})
	if stderr, err := stop(); err != nil {
		t.Fatalf("%v %q", err, stderr)
	}
	e.produce(e.src, numbered(100, 200, 2)...)
	stop, _ = e.start()
	e.waitCommitted(map[int32]int64{0: 100, 1: 100})
	if stderr, err := stop(); err != nil {
		t.Fatalf("%v %q", err, stderr)
	}
	// A clean stop neither loses nor repeats records.
	if end := e.offsets(e.dst, false); end[0] != 100 || end[1] != 100 {
		t.Fatalf("destination holds %v", end)
	}
	for p, records := range e.read(e.dst, 200) {
		for i, r := range records {
			if want := fmt.Sprint(i*2 + int(p)); string(r.Value) != want {
				t.Fatalf("partition %d position %d: got %s, want %s", p, i, r.Value, want)
			}
		}
	}
}

func TestTap_DestinationFailureKeepsSourceOffsets(t *testing.T) {
	e := newTapEnv(t, 2, 2)
	e.produce(e.src, numbered(0, 20, 2)...)
	// Reject partition 1 only. Partition 0 must not be committed either.
	e.dst.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		e.dst.KeepControl()
		produce := req.(*kmsg.ProduceRequest)
		resp := produce.ResponseKind().(*kmsg.ProduceResponse)
		for _, rt := range produce.Topics {
			st := kmsg.NewProduceResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewProduceResponseTopicPartition()
				sp.Partition = rp.Partition
				if rp.Partition == 1 {
					sp.ErrorCode = kerr.MessageTooLarge.Code
				}
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	stop, done := e.start()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("tap kept running after a rejected record")
	}
	if _, err := stop(); err == nil || !strings.Contains(err.Error(), "MESSAGE_TOO_LARGE") || !strings.Contains(err.Error(), "not committed") {
		t.Fatalf("got %v", err)
	}
	if got := e.offsets(e.src, true); len(got) != 0 {
		t.Fatalf("source offsets advanced to %v", got)
	}

	// The next run copies everything once the destination accepts it.
	e2 := &tapEnv{t: t, src: e.src, config: e.config}
	fresh, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.Close)
	toml := fmt.Sprintf("[profiles.a]\nbrokers = [%q]\n[profiles.b]\nbrokers = [%q]\n", e.src.ListenAddrs()[0], fresh.ListenAddrs()[0])
	if err := os.WriteFile(filepath.Join(e.config, "config.toml"), []byte(toml), 0o600); err != nil {
		t.Fatal(err)
	}
	stop, _ = e2.start()
	e.waitCommitted(map[int32]int64{0: 10, 1: 10})
	if _, err := stop(); err != nil {
		t.Fatal(err)
	}
	e2.read(fresh, 20)
}

func TestTap_RebalanceLosesNothing(t *testing.T) {
	e := newTapEnv(t, 4, 4)
	e.produce(e.src, numbered(0, 40, 4)...)
	stop, _ := e.start()
	e.waitCommitted(map[int32]int64{0: 10, 1: 10, 2: 10, 3: 10})

	// Another member takes partitions, reads without committing and leaves.
	other, err := kgo.NewClient(kgo.SeedBrokers(e.src.ListenAddrs()...), kgo.ConsumerGroup("g"), kgo.ConsumeTopics("orders"), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	total := 40
	for polled := 0; polled == 0; total += 40 {
		if ctx.Err() != nil {
			t.Fatal("the second member received nothing")
		}
		e.produce(e.src, numbered(total, total+40, 4)...)
		pollCtx, cancelPoll := context.WithTimeout(ctx, time.Second)
		polled = other.PollFetches(pollCtx).NumRecords()
		cancelPoll()
	}
	other.Close()

	want := int64(total / 4)
	e.waitCommitted(map[int32]int64{0: want, 1: want, 2: want, 3: want})
	if stderr, err := stop(); err != nil {
		t.Fatalf("%v %q", err, stderr)
	}
	seen := make(map[string]bool)
	for p, records := range e.read(e.dst, total) {
		for _, r := range records {
			seen[fmt.Sprintf("%d/%s", p, r.Value)] = true
		}
	}
	for i := range total {
		if key := fmt.Sprintf("%d/%d", i%4, i); !seen[key] {
			t.Errorf("missing %s", key)
		}
	}
}

func TestTap_Validation(t *testing.T) {
	e := newTapEnv(t, 3, 2)
	run := func(args ...string) error {
		t.Helper()
		t.Cleanup(func() { *globalOpts = globalOptions{} })
		root := NewRootCmd()
		root.SetOut(&syncBuffer{})
		root.SetErr(&syncBuffer{})
		root.SetArgs(append([]string{"--config-dir", e.config}, args...))
		return root.Execute()
	}
	for want, args := range map[string][]string{
		"has 2 partitions and the source has 3": {"tap", "--from", "a", "--to", "b", "-t", "orders", "-G", "g"},
		"are the same topic":                    {"tap", "--from", "a", "--to", "a", "-t", "orders", "-G", "g"},
		"destination b: topic \"copy\" not":     {"tap", "--from", "a", "--to", "b", "-t", "orders", "--to-topic", "copy", "-G", "g"},
		"source a: topic \"nope\" not found":    {"tap", "--from", "a", "--to", "b", "-t", "nope", "-G", "g"},
		"\"group\" not set":                     {"tap", "--from", "a", "--to", "b", "-t", "orders"},
		"exactly one --topic":                   {"tap", "--from", "a", "--to", "b", "-t", "orders", "-t", "x", "--to-topic", "y", "-G", "g"},
		"unsupported partitioning":              {"tap", "--from", "a", "--to", "b", "-t", "orders", "-G", "g", "--partitioning", "x"},
		"remove --brokers":                      {"tap", "-b", "x:1", "--from", "a", "--to", "b", "-t", "orders", "-G", "g"},
		"destination: profile \"zz\" not found": {"tap", "--from", "a", "--to", "zz", "-t", "orders", "-G", "g"},
	} {
		if err := run(args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}

func TestTap_KeyPartitioning(t *testing.T) {
	e := newTapEnv(t, 3, 2)
	var records []*kgo.Record
	for i := range 30 {
		records = append(records, &kgo.Record{Partition: int32(i % 3), Key: []byte(fmt.Sprint("k", i%3)), Value: []byte(fmt.Sprint(i))})
	}
	e.produce(e.src, records...)
	stop, _ := e.start("--partitioning", "key")
	got := e.read(e.dst, 30)
	if _, err := stop(); err != nil {
		t.Fatal(err)
	}
	next := map[string]int{"k0": 0, "k1": 1, "k2": 2}
	for _, records := range got {
		for _, r := range records {
			if key := string(r.Key); string(r.Value) != fmt.Sprint(next[key]) {
				t.Fatalf("key %s out of order: got %s, want %d", key, r.Value, next[key])
			} else {
				next[key] += 3
			}
		}
	}
}

func TestTapClientOptions_SeparatePasswords(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte("[profiles.a]\nbrokers=[\"a:1\"]\n[profiles.b]\nbrokers=[\"b:1\"]\nsasl_password=\"file\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { *globalOpts = globalOptions{} })
	*globalOpts = globalOptions{ConfigDir: dir, SASLPassword: "global"}
	t.Setenv("KAFKO_FROM_SASL_PASSWORD", "from")
	t.Setenv("KAFKO_TO_SASL_PASSWORD", "to")
	a, err := tapClientOptions(newTapCmd(), "a", "KAFKO_FROM_SASL_PASSWORD")
	if err != nil || a.Auth.SASLPassword != "from" {
		t.Errorf("%v %q", err, a.Auth.SASLPassword)
	}
	b, err := tapClientOptions(newTapCmd(), "b", "KAFKO_TO_SASL_PASSWORD")
	if err != nil || b.Auth.SASLPassword != "file" {
		t.Errorf("%v %q", err, b.Auth.SASLPassword)
	}
}

func TestTapClientOptions_MSKIAMBesidePassword(t *testing.T) {
	dir := t.TempDir()
	config := "[profiles.scram]\nbrokers=[\"a:1\"]\nsasl_mechanism=\"SCRAM-SHA-512\"\nsasl_username=\"app\"\n" +
		"[profiles.iam]\nbrokers=[\"b:1\"]\ntls=true\nsasl_mechanism=\"AWS_MSK_IAM\"\naws_profile=\"dest\"\n"
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	aws := filepath.Join(dir, "aws")
	if err := os.WriteFile(aws, []byte("[profile dest]\naws_access_key_id=AKIDTEST\naws_secret_access_key=x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", aws)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "none"))
	t.Setenv("KAFKO_SASL_PASSWORD", "for-scram")
	t.Cleanup(func() { *globalOpts = globalOptions{} })
	*globalOpts = globalOptions{ConfigDir: dir}
	for _, profile := range []string{"scram", "iam"} {
		opts, err := tapClientOptions(newTapCmd(), profile, "KAFKO_UNSET")
		if err != nil {
			t.Fatal(err)
		}
		cl, err := kafka.NewClient(opts)
		if err != nil {
			t.Fatalf("%s: %v", profile, err)
		}
		cl.Close()
	}
}
