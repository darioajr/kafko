package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeRegistry serves fixed responses and counts requests by path.
type fakeRegistry struct {
	*httptest.Server
	mu   sync.Mutex
	hits map[string]int
}

func (r *fakeRegistry) count(path string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hits[path]
}

func newFakeRegistry(t *testing.T, responses map[string]any) *fakeRegistry {
	t.Helper()
	t.Setenv("KAFKO_SCHEMA_REGISTRY_PASSWORD", "")
	t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", "")
	r := &fakeRegistry{hits: make(map[string]int)}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.hits[req.URL.Path]++
		r.mu.Unlock()
		body, ok := responses[req.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error_code":40403,"message":"Schema not found"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(r.Close)
	return r
}

const (
	orderV1 = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}`
	orderV2 = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"],"default":null}]}`
)

func orderRegistry(t *testing.T) *fakeRegistry {
	return newFakeRegistry(t, map[string]any{
		"/schemas/ids/1": map[string]any{"schema": orderV1},
		"/schemas/ids/2": map[string]any{"schema": orderV2},
		"/schemas/ids/3": map[string]any{"schema": `"string"`},
		"/schemas/ids/4": map[string]any{"schema": `syntax = "proto3";`, "schemaType": "PROTOBUF"},
		"/subjects/orders-value/versions/latest": map[string]any{
			"subject": "orders-value", "version": 2, "id": 2, "schema": orderV2,
		},
	})
}

func produceRaw(t *testing.T, addrs []string, records ...*kgo.Record) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.DefaultProduceTopic("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func TestCLI_AvroRoundTrip(t *testing.T) {
	reg := orderRegistry(t)
	addrs := newKfakeCluster(t, "orders").ListenAddrs()

	// 2^53+1 is not representable as a float64.
	in := "a:{\"id\":9007199254740993,\"note\":\"hi\"}\nb:{\"id\":2}\nc:\n"
	_, stderr, err := runCLI(t, addrs, in, "produce", "-t", "orders", "-K", "--key-separator", ":", "-f", "avro", "--schema-registry", reg.URL)
	if err != nil || !strings.Contains(stderr, "produced 3 messages") {
		t.Fatalf("produce: %v %q", err, stderr)
	}
	// Mix in the older schema version.
	produceRaw(t, addrs, &kgo.Record{Value: []byte{0, 0, 0, 0, 1, 14}})

	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "4", "-f", "avro", "--schema-registry", reg.URL)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	want := []string{
		`"key":"a","value":{"id":9007199254740993,"note":"hi"}}`,
		`"key":"b","value":{"id":2,"note":null}}`,
		`"key":"c","value":null}`,
		`"value":{"id":7}}`,
	}
	if len(lines) != len(want) {
		t.Fatalf("got %d lines: %s", len(lines), out)
	}
	for i := range want {
		if !strings.HasSuffix(lines[i], want[i]) {
			t.Errorf("line %d: got %s, want suffix %s", i, lines[i], want[i])
		}
	}
	if n := reg.count("/schemas/ids/2"); n != 1 {
		t.Errorf("schema 2 fetched %d times, want 1", n)
	}
}

func TestCLI_AvroKey(t *testing.T) {
	reg := orderRegistry(t)
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	produceRaw(t, addrs, &kgo.Record{Key: []byte("\x00\x00\x00\x00\x03\x04k1"), Value: []byte{0, 0, 0, 0, 1, 2}})

	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro", "--avro-key", "--schema-registry", reg.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `"key":"k1","value":{"id":1}`) {
		t.Errorf("unexpected output: %s", out)
	}
}

func TestCLI_AvroDecodeErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		value []byte
		want  string
	}{
		"unframed":       {[]byte(`{"id":1}`), "no Confluent schema header"},
		"empty":          {[]byte{}, "no Confluent schema header"},
		"unknown ID":     {[]byte{0, 0, 0, 0, 9, 2}, "schema ID 9: HTTP 404: Schema not found"},
		"truncated":      {[]byte{0, 0, 0, 0, 1}, "schema ID 1"},
		"trailing bytes": {[]byte{0, 0, 0, 0, 1, 2, 2}, "1 unexpected trailing bytes"},
		"protobuf":       {[]byte{0, 0, 0, 0, 4, 2}, "expected an Avro schema, got PROTOBUF"},
	} {
		t.Run(name, func(t *testing.T) {
			reg := orderRegistry(t)
			addrs := newKfakeCluster(t, "orders").ListenAddrs()
			produceRaw(t, addrs, &kgo.Record{Value: tc.value})
			_, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro", "--schema-registry", reg.URL)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "orders/0@0") {
				t.Fatalf("got %v, want %q with the record position", err, tc.want)
			}
		})
	}
}

func TestCLI_AvroProduceInvalidLine(t *testing.T) {
	reg := orderRegistry(t)
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	in := "{\"id\":1}\n{\"id\":\"x\"}\n{\"id\":3}\n"
	_, _, err := runCLI(t, addrs, in, "produce", "-t", "orders", "-f", "avro", "--schema-id", "1", "--schema-registry", reg.URL)
	if err == nil || !strings.Contains(err.Error(), "line 2") || !strings.Contains(err.Error(), "(1 messages delivered)") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCLI_AvroFlagValidation(t *testing.T) {
	t.Setenv("KAFKO_CONFIG_DIR", t.TempDir())
	for want, args := range map[string][]string{
		"requires --schema-registry":       {"consume", "-t", "orders", "-f", "avro"},
		"--avro-key requires":              {"consume", "-t", "orders", "--avro-key"},
		"unsupported input format":         {"produce", "-t", "orders", "-f", "json"},
		"require --format avro":            {"produce", "-t", "orders", "--schema-id", "1"},
		"--schema-id must be positive":     {"produce", "-t", "orders", "-f", "avro", "--schema-id", "0"},
		"[schema-id schema-subject] were ": {"produce", "-t", "orders", "-f", "avro", "--schema-id", "1", "--schema-subject", "x"},
	} {
		if _, _, err := runCLI(t, []string{"127.0.0.1:1"}, "", args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}
