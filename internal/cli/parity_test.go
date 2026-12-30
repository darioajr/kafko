package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/darioajr/kafko/internal/format"
	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestTimestampAndHeaders(t *testing.T) {
	for i, codec := range []string{"none", "gzip", "snappy", "lz4", "zstd"} {
		t.Run(codec, func(t *testing.T) {
			addrs := newKfakeCluster(t, "events").ListenAddrs()
			flag := []string{"--timestamp-ms", "--timestamp"}[i%2]
			args := []string{"produce", "-t", "events", "--compression", codec, "-H", "a=1", "-H", "b=x", "-H", "a=2"}
			if _, _, err := runCLI(t, addrs, "one\ntwo\n", append(args, flag, "0")...); err != nil {
				t.Fatal(err)
			}
			before := time.Now().UnixMilli()
			if _, _, err := runCLI(t, addrs, "three\n", args...); err != nil {
				t.Fatal(err)
			}
			out, _, err := runCLI(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-n", "3", "-H", "-f", "json")
			if err != nil {
				t.Fatal(err)
			}
			d := json.NewDecoder(strings.NewReader(out))
			for j := range 3 {
				var r struct {
					Timestamp int64           `json:"timestamp_ms"`
					Headers   json.RawMessage `json:"headers"`
					Entries   json.RawMessage `json:"header_entries"`
				}
				if err := d.Decode(&r); err != nil {
					t.Fatal(err)
				}
				if j < 2 && r.Timestamp != 0 || j == 2 && r.Timestamp < before {
					t.Errorf("bad timestamp: %d", r.Timestamp)
				}
				if string(r.Headers) != `{"a":["1","2"],"b":"x"}` || string(r.Entries) != `[{"key":"a","value_base64":"MQ=="},{"key":"b","value_base64":"eA=="},{"key":"a","value_base64":"Mg=="}]` {
					t.Fatal(out)
				}
			}
		})
	}
}

func TestInvalidGroupAndTimestampFlags(t *testing.T) {
	for _, args := range []string{"produce --timestamp-ms=-1", "consume --commit", "consume --auto-commit", "consume --auto-commit -G g -p 0", "consume -G g --commit --auto-commit"} {
		if _, _, err := runCLI(t, []string{"127.0.0.1:9092"}, "", append(strings.Fields(args), "-t", "events")...); err == nil {
			t.Errorf("accepted %s", args)
		}
	}
}

func TestPartialFetchCommitAndResume(t *testing.T) {
	addrs := newKfakeCluster(t, "events").ListenAddrs()
	var data strings.Builder
	for i := 1; i <= 100; i++ {
		fmt.Fprintln(&data, i)
	}
	if _, _, err := runCLI(t, addrs, data.String(), "produce", "-t", "events"); err != nil {
		t.Fatal(err)
	}
	consume := func(want string, args ...string) {
		t.Helper()
		out, _, err := runCLI(t, addrs, "", append([]string{"consume", "-t", "events", "-G", "checkpoint", "--from-beginning", "-n", "1"}, args...)...)
		if err != nil || out != want+"\n" {
			t.Fatalf("expected %q, got %q, %v", want, out, err)
		}
	}
	lag := func(want string) {
		t.Helper()
		out, _, err := runCLI(t, addrs, "", "groups", "describe", "checkpoint")
		if err != nil || !strings.Contains(strings.Join(strings.Fields(out), " "), want) {
			t.Fatalf("%v: %s", err, out)
		}
	}
	consume("1")
	consume("1", "--commit")
	lag("events 0 1 100 99")
	consume("2")
	lag("events 0 1 100 99")
	consume("2", "--auto-commit")
	lag("events 0 2 100 98")
	if _, _, err := runCLI(t, addrs, "", "consume", "-t", "events", "-G", "checkpoint", "--commit", "-n", "98"); err != nil {
		t.Fatal(err)
	}
	lag("events 0 100 100 0")
}

func TestFailedOutputNeverCommits(t *testing.T) {
	for _, auto := range []bool{false, true} {
		addrs := newKfakeCluster(t, "events").ListenAddrs()
		if _, _, err := runCLI(t, addrs, "one\ntwo\n", "produce", "-t", "events"); err != nil {
			t.Fatal(err)
		}
		offsets := newOutputOffsets(auto)
		c, err := kafka.NewConsumer(kafka.ClientOptions{Brokers: addrs, ExtraOpts: offsets.options()}, kafka.ConsumeOptions{Topics: []string{"events"}, Group: "broken", FromBeginning: true, Partition: -1, Offset: -1})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		r, w := io.Pipe()
		r.Close()
		f, _ := format.New(format.Options{})
		err = consumeRecords(ctx, c, nil, f, w, io.Discard, 1, offsets, nil)
		c.CloseAllowingRebalance()
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		admin, err := kadm.NewOptClient(kgo.SeedBrokers(addrs...))
		if err != nil {
			t.Fatal(err)
		}
		got, err := admin.FetchOffsets(ctx, "broken")
		admin.Close()
		if err != nil || len(got) != 0 {
			t.Fatalf("auto=%t unexpected commit %v: %v", auto, got, err)
		}
	}
}

func TestRevocationDropsOnlyRevokedPositions(t *testing.T) {
	o := newOutputOffsets(false)
	for p := range int32(2) {
		o.record(&kgo.Record{Topic: "topic", Partition: p, Offset: 70})
	}
	o.forget(t.Context(), nil, map[string][]int32{"topic": {1}})
	if len(o.last) != 1 || o.last[partition{"topic", 0}].Offset != 70 {
		t.Fatal(o.last)
	}
}

func TestRejectedOffsetCommit(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	addrs := cluster.ListenAddrs()
	if _, _, err := runCLI(t, addrs, "one\ntwo\n", "produce", "-t", "events"); err != nil {
		t.Fatal(err)
	}
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		req := request.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, topic := range req.Topics {
			r := kmsg.NewOffsetCommitResponseTopic()
			r.Topic, r.TopicID = topic.Topic, topic.TopicID
			for _, part := range topic.Partitions {
				p := kmsg.NewOffsetCommitResponseTopicPartition()
				p.Partition, p.ErrorCode = part.Partition, kerr.GroupAuthorizationFailed.Code
				r.Partitions = append(r.Partitions, p)
			}
			resp.Topics = append(resp.Topics, r)
		}
		return resp, nil, true
	})
	for _, mode := range []string{"--commit", "--auto-commit"} {
		out, _, err := runCLI(t, addrs, "", "consume", "-t", "events", "-G", "denied", "--from-beginning", mode, "-n", "1")
		if !errors.Is(err, kerr.GroupAuthorizationFailed) || out != "one\n" {
			t.Fatalf("%s: output %q, commit error %v", mode, out, err)
		}
	}
}

func TestBinaryHeadersRoundTrip(t *testing.T) {
	addrs := newKfakeCluster(t, "events").ListenAddrs()
	c, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := &kgo.Record{Topic: "events", Headers: []kgo.RecordHeader{
		{Key: "a"}, {Key: "b", Value: []byte{}}, {Key: "a", Value: []byte{0xff}},
	}}
	if err := c.ProduceSync(t.Context(), r).FirstErr(); err != nil {
		t.Fatal(err)
	}
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-n", "1", "-H", "-f", "json")
	if err != nil || !strings.Contains(out, `"header_entries":[{"key":"a","value_base64":null},{"key":"b","value_base64":""},{"key":"a","value_base64":"/w=="}]`) {
		t.Fatalf("headers: %s, %v", out, err)
	}
}

type cancelOnBuffer struct{ cancel context.CancelFunc }

func (hook cancelOnBuffer) OnProduceRecordBuffered(*kgo.Record) { hook.cancel() }

func TestInterruptedProducerDrainsSubmittedRecords(t *testing.T) {
	addrs := newKfakeCluster(t, "events").ListenAddrs()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.WithHooks(cancelOnBuffer{cancel}), kgo.ProducerLinger(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	n, err := produceInput(ctx, c, strings.NewReader("submitted\nunread\n"), &produceFlags{topic: "events", partition: -1}, nil)
	if n != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("delivered %d records, err %v", n, err)
	}
}
