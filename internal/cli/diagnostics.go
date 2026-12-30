package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync/atomic"
	"time"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kgo"
)

// verboseLogger returns nil unless --verbose is set. Log lines carry client
// state such as brokers, topics and offsets, never credentials or records.
func verboseLogger(cmd *cobra.Command) kgo.Logger {
	if !globalOpts.Verbose {
		return nil
	}
	return kgo.BasicLogger(cmd.ErrOrStderr(), kgo.LogLevelDebug, func() string {
		return "kafko: " + time.Now().Format("15:04:05.000") + " "
	})
}

// clientOptions resolves the connection settings and attaches the logger.
func clientOptions(cmd *cobra.Command) (kafka.ClientOptions, error) {
	opts, err := resolveClientOptions()
	opts.Logger = verboseLogger(cmd)
	return opts, err
}

// runStats collects the --stats summary. A nil *runStats records nothing.
// Records and bytes are updated by one goroutine at a time, while franz-go
// calls the hooks concurrently.
type runStats struct {
	command string
	format  string
	start   time.Time

	records, bytes, errors            int64
	failedRequests, failedConnections atomic.Int64
	elapsed                           time.Duration
	summary                           statsSummary
}

var (
	_ kgo.HookBrokerE2E     = (*runStats)(nil)
	_ kgo.HookBrokerConnect = (*runStats)(nil)
)

func addStatsFlag(cmd *cobra.Command, dst *string) {
	cmd.Flags().StringVar(dst, "stats", "", "print a summary to stderr at exit: text|json")
}

// newRunStats returns nil when format is empty.
func newRunStats(command, format string) (*runStats, error) {
	switch format {
	case "":
		return nil, nil
	case "text", "json":
		return &runStats{command: command, format: format, start: time.Now()}, nil
	default:
		return nil, fmt.Errorf("unsupported stats format %q (use text|json)", format)
	}
}

func (s *runStats) options() []kgo.Opt {
	if s == nil {
		return nil
	}
	return []kgo.Opt{kgo.WithHooks(s)}
}

func (s *runStats) addRecord(r *kgo.Record) {
	if s != nil {
		s.records++
		s.bytes += int64(len(r.Key) + len(r.Value))
	}
}

func (s *runStats) addError() {
	if s != nil {
		s.errors++
	}
}

// OnBrokerE2E counts requests that failed on the wire.
func (s *runStats) OnBrokerE2E(_ kgo.BrokerMetadata, _ int16, e2e kgo.BrokerE2E) {
	if err := e2e.Err(); err != nil && !errors.Is(err, context.Canceled) {
		s.failedRequests.Add(1)
	}
}

// OnBrokerConnect counts failed connection attempts, including TLS and SASL.
func (s *runStats) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		s.failedConnections.Add(1)
	}
}

type statsSummary struct {
	Command           string  `json:"command"`
	Records           int64   `json:"records"`
	Bytes             int64   `json:"bytes"`
	ElapsedMS         int64   `json:"elapsed_ms"`
	RecordsPerSecond  float64 `json:"records_per_second"`
	BytesPerSecond    float64 `json:"bytes_per_second"`
	Errors            int64   `json:"errors"`
	FailedRequests    int64   `json:"failed_requests"`
	FailedConnections int64   `json:"failed_connections"`
}

// finish takes the final numbers. Call it before closing the client, which
// aborts requests that are still waiting for records.
func (s *runStats) finish() {
	if s == nil {
		return
	}
	elapsed := max(time.Since(s.start), time.Microsecond)
	s.elapsed = elapsed
	s.summary = statsSummary{
		Command:           s.command,
		Records:           s.records,
		Bytes:             s.bytes,
		ElapsedMS:         elapsed.Milliseconds(),
		RecordsPerSecond:  math.Round(float64(s.records) / elapsed.Seconds()),
		BytesPerSecond:    math.Round(float64(s.bytes) / elapsed.Seconds()),
		Errors:            s.errors,
		FailedRequests:    s.failedRequests.Load(),
		FailedConnections: s.failedConnections.Load(),
	}
}

// print writes the summary. Call it after closing the client, so that it
// follows the last --verbose line.
func (s *runStats) print(w io.Writer) {
	if s == nil {
		return
	}
	sum := s.summary
	if s.format == "json" {
		_ = json.NewEncoder(w).Encode(sum)
		return
	}
	fmt.Fprintf(w, "kafko: %s stats: %d records, %d bytes in %s (%.0f records/s, %.2f MB/s), %d errors, %d failed requests, %d failed connections\n",
		sum.Command, sum.Records, sum.Bytes, s.elapsed.Round(time.Millisecond), sum.RecordsPerSecond, sum.BytesPerSecond/1e6,
		sum.Errors, sum.FailedRequests, sum.FailedConnections)
}
