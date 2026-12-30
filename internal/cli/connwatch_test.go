package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestCLI_RejectedCredentialsStopAtOnce(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "events"), kfake.EnableSASL(),
		kfake.Superuser("PLAIN", "app", "right"), kfake.Superuser("SCRAM-SHA-256", "app", "right"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	for _, mechanism := range []string{"PLAIN", "SCRAM-SHA-256"} {
		for _, command := range []string{"produce", "consume"} {
			t.Run(mechanism+"/"+command, func(t *testing.T) {
				start := time.Now()
				_, stderr, err := runDiagnostics(t, cluster.ListenAddrs(), "x\n",
					"--sasl-mechanism", mechanism, "--sasl-username", "app", "--sasl-password", "wrong-pass", command, "-t", "events")
				if !errors.Is(err, errAuthRejected) || !strings.Contains(err.Error(), "SASL_AUTHENTICATION_FAILED") {
					t.Fatalf("got %v", err)
				}
				if command == "produce" && !strings.Contains(err.Error(), "(0 messages delivered)") {
					t.Errorf("missing delivered count: %v", err)
				}
				if elapsed := time.Since(start); elapsed > 5*time.Second {
					t.Errorf("took %s", elapsed)
				}
				if strings.Contains(err.Error()+stderr, "wrong-pass") {
					t.Error("output exposes the password")
				}
			})
		}
	}
}

func TestCLI_DeliveryTimeout(t *testing.T) {
	const unused = "127.0.0.1:1"
	_, stderr, err := runDiagnostics(t, []string{unused}, "a\nb\n", "produce", "-t", "events", "--delivery-timeout", "1s")
	if !errors.Is(err, kgo.ErrRecordTimeout) || !strings.Contains(err.Error(), "(0 of 2 messages delivered)") {
		t.Fatalf("got %v", err)
	}
	if strings.Count(stderr, "cannot connect to broker "+unused) != 1 {
		t.Errorf("expected one connection message: %q", stderr)
	}
	for _, value := range []string{"-1s", "10ms"} {
		if _, _, err := runDiagnostics(t, []string{unused}, "", "produce", "-t", "events", "--delivery-timeout", value); err == nil || !strings.Contains(err.Error(), "at least 1s") {
			t.Errorf("%s: got %v", value, err)
		}
	}
}

// The broker receives the records but its replies are lost, as when it dies.
func TestCLI_DeliveryTimeoutInFlight(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		return nil, errors.New("connection lost"), true
	})
	_, _, err := runDiagnostics(t, cluster.ListenAddrs(), "a\n", "produce", "-t", "events", "--delivery-timeout", "1s")
	if err == nil || !strings.Contains(err.Error(), "(0 of 1 messages delivered)") {
		t.Fatalf("got %v", err)
	}
}

func TestCLI_ProduceRecoversWithinTimeout(t *testing.T) {
	cluster := newKfakeCluster(t, "events")
	failures := 0
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		if failures++; failures > 1 {
			return nil, nil, false
		}
		cluster.KeepControl()
		return nil, errors.New("connection lost"), true
	})
	addrs := cluster.ListenAddrs()
	if _, stderr, err := runDiagnostics(t, addrs, "a\nb\nc\n", "produce", "-t", "events", "--delivery-timeout", "20s"); err != nil || !strings.Contains(stderr, "produced 3 messages") {
		t.Fatalf("%v %q", err, stderr)
	}
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "events", "--from-beginning", "-n", "3")
	if err != nil || out != "a\nb\nc\n" {
		t.Errorf("got %q, %v", out, err)
	}
}

func TestConnWatch(t *testing.T) {
	var stderr strings.Builder
	ctx, w, unwatch := watchConnections(context.Background(), &stderr)
	defer unwatch()
	meta := kgo.BrokerMetadata{Host: "broker", Port: 9092}
	report := func(err error) { w.OnBrokerConnect(meta, 0, nil, err) }

	report(io.EOF)
	report(io.EOF)
	report(context.Canceled)
	if got := stderr.String(); got != "kafko: cannot connect to broker broker:9092, retrying: EOF\n" {
		t.Errorf("got %q", got)
	}
	report(nil)
	// Once connected, a rejection is retried like any other failure.
	report(kerr.SaslAuthenticationFailed)
	if ctx.Err() != nil || strings.Count(stderr.String(), "\n") != 2 {
		t.Errorf("ctx %v, stderr %q", ctx.Err(), stderr.String())
	}

	ctx, w, unwatch = watchConnections(context.Background(), &stderr)
	defer unwatch()
	report(&net.OpError{Op: "dial", Err: io.EOF})
	if authRejection(ctx) != nil {
		t.Error("network failure treated as a rejection")
	}
	report(kerr.SaslAuthenticationFailed)
	if authRejection(ctx) == nil {
		t.Error("rejection did not cancel the context")
	}
}

func TestConnWatch_SilentAfterCommandEnds(t *testing.T) {
	var stderr bytes.Buffer
	_, w, unwatch := watchConnections(context.Background(), &stderr)
	unwatch()
	w.OnBrokerConnect(kgo.BrokerMetadata{}, 0, nil, errors.New("connection refused"))
	if stderr.Len() > 0 {
		t.Errorf("wrote %q after the command ended", stderr.String())
	}
}
