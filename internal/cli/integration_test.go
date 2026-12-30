package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/darioajr/kafko/internal/format"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func newKfakeCluster(t *testing.T, topics ...string) *kfake.Cluster {
	t.Helper()
	opts := []kfake.Opt{kfake.NumBrokers(1), kfake.AllowAutoTopicCreation()}
	if len(topics) > 0 {
		opts = append(opts, kfake.SeedTopics(1, topics...))
	}
	c, err := kfake.NewCluster(opts...)
	if err != nil {
		t.Fatalf("kfake.NewCluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func runCLI(t *testing.T, brokers []string, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	t.Cleanup(func() { *globalOpts = globalOptions{} })

	root := NewRootCmd()
	var out, errBuf bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errBuf)
	root.SetIn(strings.NewReader(stdin))

	full := append([]string{"--brokers", strings.Join(brokers, ",")}, args...)
	root.SetArgs(full)

	err = root.Execute()
	return out.String(), errBuf.String(), err
}

func TestCLI_TopicsCreateAndList(t *testing.T) {
	cluster := newKfakeCluster(t)
	addrs := cluster.ListenAddrs()

	out, _, err := runCLI(t, addrs, "", "topics", "create", "orders", "--partitions", "3")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !strings.Contains(out, `"orders" created`) {
		t.Errorf("unexpected create output: %q", out)
	}

	out, _, err = runCLI(t, addrs, "", "topics", "list")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if !strings.Contains(out, "orders") {
		t.Errorf("list output missing 'orders': %q", out)
	}
	if !strings.Contains(out, "PARTITIONS") {
		t.Errorf("list output missing header: %q", out)
	}
}

func TestCLI_TopicsDelete(t *testing.T) {
	const topic = "to-delete"
	cluster := newKfakeCluster(t, topic)
	addrs := cluster.ListenAddrs()

	if _, _, err := runCLI(t, addrs, "", "topics", "delete", topic); err != nil {
		t.Fatalf("delete: %v", err)
	}

	out, _, err := runCLI(t, addrs, "", "topics", "list")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if strings.Contains(out, topic) {
		t.Errorf("topic still listed after delete: %q", out)
	}
}

func TestCLI_Produce_PipesStdinToTopic(t *testing.T) {
	const topic = "produced"
	cluster := newKfakeCluster(t, topic)
	addrs := cluster.ListenAddrs()

	stdin := "alpha\nbeta\ngamma\n"
	if _, _, err := runCLI(t, addrs, stdin, "produce", "-t", topic); err != nil {
		t.Fatalf("produce: %v", err)
	}

	c, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("verifier client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var values []string
	for len(values) < 3 {
		f := c.PollFetches(ctx)
		if errs := f.Errors(); len(errs) > 0 {
			t.Fatalf("fetch errors: %v", errs)
		}
		f.EachRecord(func(r *kgo.Record) {
			values = append(values, string(r.Value))
		})
	}
	want := []string{"alpha", "beta", "gamma"}
	for i, v := range want {
		if values[i] != v {
			t.Errorf("[%d] got %q, want %q", i, values[i], v)
		}
	}
}

func TestCLI_Consume_FromBeginningWithLimit(t *testing.T) {
	const topic = "to-consume"
	cluster := newKfakeCluster(t, topic)
	addrs := cluster.ListenAddrs()

	producer, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatalf("seed producer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, v := range []string{"one", "two"} {
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(v)}).FirstErr(); err != nil {
			t.Fatalf("ProduceSync %q: %v", v, err)
		}
	}

	out, _, err := runCLI(t, addrs, "",
		"consume", "-t", topic, "--from-beginning", "-n", "2")
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if !strings.Contains(out, "one") || !strings.Contains(out, "two") {
		t.Errorf("consume output missing values: %q", out)
	}
}

func TestCLI_Metadata(t *testing.T) {
	cluster := newKfakeCluster(t)
	addrs := cluster.ListenAddrs()

	out, _, err := runCLI(t, addrs, "", "metadata")
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	for _, frag := range []string{"Cluster:", "Controller:", "BROKER", "HOST", "PORT", "127.0.0.1"} {
		if !strings.Contains(out, frag) {
			t.Errorf("metadata output missing %q\n---\n%s", frag, out)
		}
	}
}

func TestCLI_BatchedRoundTrip(t *testing.T) {
	cluster := newKfakeCluster(t)
	brokers := cluster.ListenAddrs()
	if _, _, err := runCLI(t, brokers, "", "topics", "create", "events", "-p", "3"); err != nil {
		t.Fatal(err)
	}
	// Cross scanner and Kafka batch boundaries. The last line has no LF.
	var input, want strings.Builder
	for i := range 3000 {
		fmt.Fprintf(&input, "k%d::message-%05d::payload\r\n", i, i)
		if i < 2999 {
			fmt.Fprintf(&want, "events/2@%d k%d\tmessage-%05d::payload\t[source=test]\n", i, i, i)
		}
	}
	_, stderr, err := runCLI(t, brokers, strings.TrimSuffix(input.String(), "\r\n"),
		"produce", "-t", "events", "-p", "2", "-K", "--key-separator=::", "-H", "source=test",
		"--compression=lz4", "--batch-size=4096", "--linger-ms=5")
	if err != nil || !strings.Contains(stderr, "produced 3000 messages") {
		t.Fatalf("produce: %v, stderr %q", err, stderr)
	}
	out, _, err := runCLI(t, brokers, "", "consume", "-t", "events", "--from-beginning", "-n", "2999", "-K", "-H", "-M")
	if err != nil {
		t.Fatal(err)
	}
	if out != want.String() {
		t.Fatalf("unexpected order, partition, payload or count (%d lines)", strings.Count(out, "\n"))
	}
}

func TestCLI_ProducerRejectsInvalidLimits(t *testing.T) {
	for _, arg := range []string{"--batch-size=0", "--batch-size=511", "--linger-ms=-1", "--linger-ms=60001"} {
		_, _, err := runCLI(t, []string{"localhost:9092"}, "", "produce", "-t", "events", arg)
		if err == nil || !strings.Contains(err.Error(), strings.Split(arg, "=")[0]) {
			t.Errorf("%s: %v", arg, err)
		}
	}
}

func TestCLI_ProducerDeliveryFailure(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	_, stderr, err := runCLI(t, cluster.ListenAddrs(), strings.Repeat("x", 1024),
		"produce", "-t", "events", "--batch-size=512", "--linger-ms=0")
	if err == nil || !strings.Contains(err.Error(), "0 of 1 messages delivered") || strings.Contains(stderr, "produced") {
		t.Fatalf("expected failed delivery, got %v, stderr %q", err, stderr)
	}
}

type batchCounter struct{ largest atomic.Int64 }

func (b *batchCounter) OnProduceBatchWritten(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.ProduceBatchMetrics) {
	if n := int64(m.NumRecords); n > b.largest.Load() {
		b.largest.Store(n)
	}
}

func TestProduceInputDrainsOnReadError(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	counter := new(batchCounter)
	c, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.WithHooks(counter), kgo.ProducerLinger(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	readErr := errors.New("stdin failed")
	in := io.MultiReader(strings.NewReader(strings.Repeat("hello\n", 100)), iotest.ErrReader(readErr))
	n, err := produceInput(ctx, c, in, &produceFlags{topic: "events", partition: -1}, nil)
	if !errors.Is(err, readErr) || n != 100 || counter.largest.Load() < 2 {
		t.Fatalf("delivered %d, largest batch %d, error %v", n, counter.largest.Load(), err)
	}
}

func TestConsumeFlushError(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	c, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics("events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.ProduceSync(ctx, &kgo.Record{Topic: "events", Value: []byte("one")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	formatter, err := format.New(format.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r, w := io.Pipe()
	r.Close()
	defer w.Close()
	if err := consumeRecords(ctx, c, nil, formatter, w, io.Discard, 1, nil, nil); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("expected output failure, got %v", err)
	}
}

func TestProduceInputWhilePipeOpen(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	c, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics("events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	done := make(chan error, 1)
	go func() {
		_, err := produceInput(ctx, c, reader, &produceFlags{topic: "events", partition: -1}, nil)
		done <- err
	}()
	// A partial line after the newline must not hold up the first record.
	if _, err := io.WriteString(writer, "first\r\nsec"); err != nil {
		t.Fatal(err)
	}
	fetch := c.PollFetches(ctx)
	if errs := fetch.Errors(); len(errs) > 0 {
		t.Fatal(errs)
	}
	if records := fetch.Records(); len(records) != 1 || string(records[0].Value) != "first" {
		t.Fatal("expected one complete line before EOF")
	}
	if _, err := io.WriteString(writer, "ond"); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	fetch = c.PollFetches(ctx)
	if records := fetch.Records(); len(records) != 1 || string(records[0].Value) != "second" {
		t.Fatal("missing final unterminated line")
	}
}
