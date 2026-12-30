package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kfake"
)

// syncBuffer accepts log lines from franz-go's goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func runDiagnostics(t *testing.T, addrs []string, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	t.Cleanup(func() { *globalOpts = globalOptions{} })
	root := NewRootCmd()
	var out, errBuf syncBuffer
	root.SetOut(&out)
	root.SetErr(&errBuf)
	root.SetIn(strings.NewReader(stdin))
	root.SetArgs(append([]string{"--brokers", strings.Join(addrs, ",")}, args...))
	err = root.Execute()
	return out.String(), errBuf.String(), err
}

func TestCLI_VerboseHidesSecretsAndRecords(t *testing.T) {
	const password, wrong, token = "right-pass-7d1", "wrong-pass-9c2", "registry-token-5e3"
	reg := orderRegistry(t)
	t.Setenv("KAFKO_SCHEMA_REGISTRY_TOKEN", token)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"),
		kfake.EnableSASL(), kfake.Superuser("PLAIN", "app", password))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	addrs := cluster.ListenAddrs()
	auth := []string{"-v", "--sasl-mechanism", "PLAIN", "--sasl-username", "app", "--sasl-password"}

	_, produceLog, err := runDiagnostics(t, addrs, "secret-key:{\"id\":1,\"note\":\"secret-value\"}\n",
		append(auth, password, "produce", "-t", "orders", "-K", "--key-separator", ":", "-H", "h=secret-header", "-f", "avro", "--schema-registry", reg.URL)...)
	if err != nil {
		t.Fatal(err)
	}
	out, consumeLog, err := runDiagnostics(t, addrs, "",
		append(auth, password, "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro", "--schema-registry", reg.URL)...)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(out, "\n") != 1 || !json.Valid([]byte(out)) || !strings.Contains(out, "secret-value") {
		t.Errorf("stdout must hold only the record: %q", out)
	}
	_, failedLog, err := runDiagnostics(t, addrs, "", append(auth, wrong, "--timeout", "2", "topics", "list")...)
	if err == nil {
		t.Fatal("expected an authentication error")
	}

	for name, log := range map[string]string{"produce": produceLog, "consume": consumeLog, "failed": failedLog} {
		if !strings.Contains(log, "opening connection to broker") || !strings.Contains(log, "beginning sasl authentication") {
			t.Errorf("%s: missing client activity: %s", name, log)
		}
		for _, secret := range []string{password, wrong, token, "secret-key", "secret-value", "secret-header"} {
			if strings.Contains(log, secret) {
				t.Errorf("%s: log exposes %q", name, secret)
			}
		}
	}
	if !strings.Contains(consumeLog, "schema registry: sending request") {
		t.Errorf("missing registry activity: %s", consumeLog)
	}
	if !strings.Contains(failedLog, "unable to initialize sasl") {
		t.Errorf("missing authentication failure: %s", failedLog)
	}
}

func TestCLI_Stats(t *testing.T) {
	addrs := newKfakeCluster(t, "events").ListenAddrs()
	parse := func(stderr string) statsSummary {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(stderr), "\n")
		var s statsSummary
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &s); err != nil {
			t.Fatalf("%v in %q", err, stderr)
		}
		return s
	}

	_, stderr, err := runDiagnostics(t, addrs, "k:abc\nk:de\n", "produce", "-t", "events", "-K", "--key-separator", ":", "--stats", "json")
	if err != nil {
		t.Fatal(err)
	}
	if s := parse(stderr); s.Command != "produce" || s.Records != 2 || s.Bytes != 7 || s.Errors != 0 || s.FailedRequests != 0 || s.FailedConnections != 0 {
		t.Errorf("unexpected produce stats: %+v", s)
	}

	// Only printed records count, not everything that was fetched.
	out, stderr, err := runDiagnostics(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-n", "1", "--stats", "json", "-v")
	if err != nil || out != "abc\n" {
		t.Fatalf("%q, %v", out, err)
	}
	if s := parse(stderr); s.Command != "consume" || s.Records != 1 || s.Bytes != 4 {
		t.Errorf("unexpected consume stats: %+v", s)
	}

	// A failed run still prints its summary. The values are not Avro.
	reg := orderRegistry(t)
	_, stderr, err = runDiagnostics(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-f", "avro", "--schema-registry", reg.URL, "--stats", "text")
	if err == nil || !strings.Contains(stderr, "consume stats: 0 records") || !strings.Contains(stderr, "1 errors") {
		t.Errorf("unexpected text stats: %v %q", err, stderr)
	}

	if _, stderr, err = runDiagnostics(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-n", "1"); err != nil || stderr != "" {
		t.Errorf("stderr without flags: %q, %v", stderr, err)
	}
	if _, _, err = runDiagnostics(t, addrs, "", "consume", "-t", "events", "--stats", "xml"); err == nil || !strings.Contains(err.Error(), "text|json") {
		t.Errorf("expected a stats format error, got %v", err)
	}
}

func TestRunStats_CountsFailedConnections(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("PLAIN", "app", "right"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	stats, err := newRunStats("consume", "json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := kafka.NewClient(kafka.ClientOptions{
		Brokers:   cluster.ListenAddrs(),
		Auth:      kafka.AuthOptions{SASLMechanism: "PLAIN", SASLUsername: "app", SASLPassword: "wrong"},
		ExtraOpts: stats.options(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx); err == nil {
		t.Fatal("expected an authentication error")
	}
	if stats.failedConnections.Load() == 0 {
		t.Error("failed connection was not counted")
	}
}
