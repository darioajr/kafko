package cli

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/spf13/cobra"
	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

type produceFlags struct {
	topic       string
	includeKey  bool
	keySep      string
	headers     []string
	acks        string
	compression string
	partition   int32
	lingerMS    int
	batchSize   int32
	timestamp   time.Time

	deliveryTimeout time.Duration
	stats           *runStats
	statsFormat     string
	format          string
	registry        registryFlags
	schemaSubject   string
	schemaID        int
	encode          func([]byte) ([]byte, error) // nil sends values unchanged
}

func newProduceCmd() *cobra.Command {
	var timestampMS int64
	f := &produceFlags{partition: -1, acks: "all"}
	cmd := &cobra.Command{
		Use:     "produce",
		Aliases: []string{"p"},
		Short:   "Produce messages to a topic from stdin (one record per line)",
		Example: `  echo "hello" | kafko produce -t orders
  echo hello | kafko produce -t orders --timestamp-ms 0 -H a=1 -H b=x -H a=2
  cat events.jsonl | kafko produce -t events --acks=all
  kafko produce -t users -K --key-separator=":" <<< "u1:{\"name\":\"alice\"}"
  kafko produce -t logs -H trace-id=abc -H source=web < lines.txt
  echo '{"id":1}' | kafko produce -t orders -f avro --schema-registry=http://localhost:8081`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.topic == "" {
				return fmt.Errorf("--topic is required")
			}

			if cmd.Flags().Changed("timestamp-ms") || cmd.Flags().Changed("timestamp") {
				if timestampMS < 0 {
					return fmt.Errorf("--timestamp-ms must be non-negative")
				}
				f.timestamp = time.UnixMilli(timestampMS)
			}
			if f.batchSize < 512 {
				return fmt.Errorf("--batch-size must be at least 512 bytes")
			}
			if f.deliveryTimeout < 0 || (f.deliveryTimeout > 0 && f.deliveryTimeout < time.Second) {
				return fmt.Errorf("--delivery-timeout must be 0 or at least 1s")
			}
			if f.lingerMS < 0 || f.lingerMS > 60_000 {
				return fmt.Errorf("--linger-ms must be between 0 and 60000")
			}

			switch f.format {
			case "raw", "avro":
			default:
				return fmt.Errorf("unsupported input format %q (use raw|avro)", f.format)
			}
			if f.format != "avro" && (f.schemaSubject != "" || cmd.Flags().Changed("schema-id")) {
				return fmt.Errorf("--schema-subject and --schema-id require --format avro")
			}
			if cmd.Flags().Changed("schema-id") && f.schemaID <= 0 {
				return fmt.Errorf("--schema-id must be positive")
			}

			var err error
			if f.stats, err = newRunStats("produce", f.statsFormat); err != nil {
				return err
			}
			ctx, cancel := signalContext()
			defer cancel()
			ctx, watch, unwatch := watchConnections(ctx, cmd.ErrOrStderr())
			defer unwatch()

			clientOpts, err := clientOptions(cmd)
			if err != nil {
				return err
			}
			clientOpts.ExtraOpts = append(clientOpts.ExtraOpts, f.stats.options()...)
			clientOpts.ExtraOpts = append(clientOpts.ExtraOpts, kgo.WithHooks(watch))
			c, err := kafka.NewProducer(clientOpts, kafka.ProducerOptions{
				RequiredAcks:    f.acks,
				Compression:     f.compression,
				Linger:          time.Duration(f.lingerMS) * time.Millisecond,
				BatchBytes:      f.batchSize,
				ManualPartition: f.partition >= 0,
				DeliveryTimeout: f.deliveryTimeout,
			})
			if err != nil {
				return err
			}
			defer func() { f.stats.print(cmd.ErrOrStderr()) }()
			defer c.Close()
			defer f.stats.finish()

			hdrs, err := parseHeaders(f.headers)
			if err != nil {
				return err
			}

			// Resolve the schema first so a registry failure consumes no input.
			if f.format == "avro" {
				if f.encode, err = avroEncoder(ctx, cmd, f); err != nil {
					return err
				}
			}

			lines, err := produceInput(ctx, c, cmd.InOrStdin(), f, hdrs)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "kafko: produced %d messages to %s\n", lines, f.topic)
			return nil
		},
	}

	pf := cmd.Flags()
	pf.StringVarP(&f.topic, "topic", "t", "", "topic to produce to (required)")
	pf.BoolVarP(&f.includeKey, "key", "K", false, "extract key from each line using --key-separator")
	pf.StringVar(&f.keySep, "key-separator", "\t", "separator splitting key and value in input")
	pf.StringSliceVarP(&f.headers, "header", "H", nil, "header in key=value form (repeatable)")
	pf.StringVar(&f.acks, "acks", "all", "required acks: all|leader|none")
	pf.StringVar(&f.compression, "compression", "", "compression: none|gzip|snappy|lz4|zstd")
	pf.Int64Var(&timestampMS, "timestamp-ms", 0, "record creation time in Unix milliseconds (default: now)")
	pf.Int64Var(&timestampMS, "timestamp", 0, "alias for --timestamp-ms")
	pf.IntVar(&f.lingerMS, "linger-ms", 5, "maximum wait for more records in a batch, in milliseconds (0 disables waiting)")
	pf.Int32Var(&f.batchSize, "batch-size", 1_000_000, "maximum uncompressed batch size per partition in bytes (minimum 512)")
	pf.DurationVar(&f.deliveryTimeout, "delivery-timeout", 0, "give up on records not delivered within this time, for example 30s (0 retries without limit)")
	pf.Int32VarP(&f.partition, "partition", "p", -1, "force partition (default: hash by key)")
	pf.StringVarP(&f.format, "format", "f", "raw", "input value format: raw|avro (avro reads one JSON value per line)")
	pf.StringVar(&f.schemaSubject, "schema-subject", "", "registry subject, latest version (default: <topic>-value)")
	pf.IntVar(&f.schemaID, "schema-id", 0, "exact registry schema ID")
	cmd.MarkFlagsMutuallyExclusive("schema-subject", "schema-id")
	f.registry.register(cmd)
	addStatsFlag(cmd, &f.statsFormat)

	return cmd
}

// avroEncoder returns a function that turns a JSON value into Avro with the
// Confluent header.
func avroEncoder(ctx context.Context, cmd *cobra.Command, f *produceFlags) (func([]byte) ([]byte, error), error) {
	registry, err := f.registry.open(cmd)
	if err != nil {
		return nil, err
	}
	if registry.Apicurio() {
		return nil, fmt.Errorf("-f avro produces with the Confluent-compatible API, use a registry URL ending in /apis/ccompat/v7")
	}
	id := f.schemaID
	var schema *avro.Schema
	if id > 0 {
		schema, err = registry.Avro(ctx, kafka.SchemaRef{ID: id})
	} else {
		subject := f.schemaSubject
		if subject == "" {
			subject = f.topic + "-value"
		}
		id, schema, err = registry.LatestAvro(ctx, subject)
	}
	if err != nil {
		return nil, err
	}
	header, err := new(sr.ConfluentHeader).AppendEncode(nil, id, nil)
	if err != nil {
		return nil, err
	}
	return func(line []byte) ([]byte, error) {
		var native any
		if err := schema.DecodeJSON(line, &native); err != nil {
			return nil, err
		}
		return schema.AppendEncode(bytes.Clone(header), native)
	}, nil
}

// Read complete lines together without holding back interactive input. The
// scanner may reuse its backing array while Kafka still owns earlier records.
func scanLines(data []byte, atEOF bool) (int, []byte, error) {
	if n := bytes.LastIndexByte(data, '\n') + 1; n > 0 {
		return n, data[:n], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func produceInput(ctx context.Context, c *kgo.Client, in io.Reader, f *produceFlags, hdrs []kgo.RecordHeader) (int, error) {
	// A delivery failure or signal must be able to stop a producer waiting
	// on a still-open pipe. Only the reader goroutine touches stdin.
	readCtx, stop := context.WithCancel(ctx)
	defer stop()
	// Canceling the Produce context can discard an entire pending batch.
	// Stop reading immediately on a signal, but give records already handed
	// to franz-go a bounded opportunity to finish, even under backpressure.
	deliveryCtx, cancelDelivery := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelDelivery()
	stopGrace := context.AfterFunc(ctx, func() {
		// Nothing was sent if the credentials never worked.
		if authRejection(ctx) != nil {
			cancelDelivery()
			return
		}
		select {
		case <-time.After(10 * time.Second):
			cancelDelivery()
		case <-deliveryCtx.Done():
		}
	})
	defer stopGrace()
	chunks := make(chan []byte, 2)
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	scanner.Split(scanLines)
	go func() {
		defer close(chunks)
		for scanner.Scan() {
			select {
			case chunks <- bytes.Clone(scanner.Bytes()):
			case <-readCtx.Done():
				return
			}
		}
	}()

	var sent, delivered int
	var pending sync.WaitGroup
	var deliveryErr error
	// franz-go serializes callbacks, including errors before buffering
	// (which Flush alone does not wait for).
	onDelivery := func(r *kgo.Record, err error) {
		if err == nil {
			delivered++
			f.stats.addRecord(r)
		} else {
			f.stats.addError()
			if deliveryErr == nil {
				deliveryErr = err
				stop()
			}
		}
		pending.Done()
	}
	var inputErr, encodeErr error
read:
	for {
		select {
		case <-readCtx.Done():
			break read
		case chunk, ok := <-chunks:
			if !ok {
				inputErr = scanner.Err()
				break read
			}
			for line := range bytes.Lines(chunk) {
				if readCtx.Err() != nil {
					break read
				}
				line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
				rec := buildRecord(line, f, hdrs)
				if f.encode != nil && rec.Value != nil {
					value, err := f.encode(rec.Value)
					if err != nil {
						// Every earlier line was submitted.
						encodeErr = fmt.Errorf("avro encode line %d: %w", sent+1, err)
						stop()
						break read
					}
					rec.Value = value
				}
				sent++
				pending.Add(1)
				c.Produce(deliveryCtx, rec, onDelivery)
			}
		}
	}

	// Even a failed read must drain records already submitted.
	if err := c.Flush(deliveryCtx); err != nil {
		if rejected := authRejection(ctx); rejected != nil {
			return 0, fmt.Errorf("produce: %w (0 messages delivered)", rejected)
		}
		return 0, fmt.Errorf("flush: %w", err)
	}
	pending.Wait()
	if deliveryErr != nil {
		return delivered, fmt.Errorf("produce: %w (%d of %d messages delivered)", deliveryErr, delivered, sent)
	}
	if encodeErr != nil {
		return delivered, fmt.Errorf("%w (%d messages delivered)", encodeErr, delivered)
	}
	if inputErr != nil {
		return delivered, fmt.Errorf("read stdin: %w (%d messages delivered)", inputErr, delivered)
	}
	if err := ctx.Err(); err != nil {
		return delivered, fmt.Errorf("produce interrupted: %w (%d messages delivered)", err, delivered)
	}
	return delivered, nil
}

// buildRecord borrows line from an immutable input chunk until delivery.
func buildRecord(line []byte, f *produceFlags, hdrs []kgo.RecordHeader) *kgo.Record {
	rec := &kgo.Record{Topic: f.topic, Headers: hdrs, Timestamp: f.timestamp}
	if f.partition >= 0 {
		rec.Partition = f.partition
	}
	if f.includeKey {
		sep := f.keySep
		if sep == "" {
			sep = "\t"
		}
		if key, value, found := bytes.Cut(line, []byte(sep)); found {
			if len(key) > 0 {
				rec.Key = key
			}
			line = value
		}
	}
	// Preserve null values for empty lines and keyed tombstones.
	if len(line) > 0 {
		rec.Value = line
	}
	return rec
}

func parseHeaders(in []string) ([]kgo.RecordHeader, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]kgo.RecordHeader, 0, len(in))
	for _, s := range in {
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("invalid header %q (expected key=value)", s)
		}
		out = append(out, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return out, nil
}
