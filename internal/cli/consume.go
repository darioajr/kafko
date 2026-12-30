package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/darioajr/kafko/internal/format"
	"github.com/darioajr/kafko/internal/kafka"
	"github.com/darioajr/kafko/internal/transform"
	"github.com/spf13/cobra"
	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type consumeFlags struct {
	topics             []string
	group              string
	commit, autoCommit bool
	fromBeginning      bool
	partition          int32
	offset             int64
	format             string
	pretty             bool
	includeKey         bool
	keySep             string
	headers            bool
	metadata           bool
	limit              int64
	protoFile          string
	protoMessage       string
	registry           registryFlags
	avroKey            bool
	stats              string
	transform          transformFlags
}

func newConsumeCmd() *cobra.Command {
	f := &consumeFlags{partition: -1, offset: -1}
	cmd := &cobra.Command{
		Use:     "consume",
		Aliases: []string{"c"},
		Short:   "Consume messages from one or more topics",
		Example: `  kafko consume -t orders --from-beginning
  kafko consume -t orders -t payments -G my-app --auto-commit
  kafko consume -t orders -G checkpoint --from-beginning -n 1 --commit
  kafko consume -t orders -p 0 --from-beginning
  kafko consume -t orders -p 0 -o 1234 -n 10
  kafko consume -t orders -f json --pretty
  kafko consume -t binary -f hex
  kafko consume -t events -f msgpack --pretty
  kafko consume -t orders -f proto --proto-file=order.desc --proto-message=Order
  kafko consume -t orders -f avro --schema-registry=http://localhost:8081
  kafko consume -t orders -f proto --schema-registry=http://localhost:8081
  kafko consume -t orders --transform=mask.wasm`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if len(f.topics) == 0 {
				return fmt.Errorf("at least one --topic is required")
			}

			if (f.commit || f.autoCommit) && (f.group == "" || f.partition >= 0) {
				return fmt.Errorf("offset commits require --group without --partition")
			}
			if f.partition < -1 || f.offset < -1 {
				return fmt.Errorf("--partition and --offset cannot be negative")
			}
			if f.offset >= 0 && f.partition < 0 {
				return fmt.Errorf("--offset requires --partition")
			}
			if f.group != "" && f.partition >= 0 {
				return fmt.Errorf("--partition cannot be combined with --group, which assigns the partitions")
			}
			if f.avroKey && f.format != "avro" {
				return fmt.Errorf("--avro-key requires --format avro")
			}
			if f.format == "proto" && f.protoFile == "" && f.protoMessage != "" {
				return fmt.Errorf("--proto-message requires --proto-file, with a registry the record selects the message")
			}
			stats, err := newRunStats("consume", f.stats)
			if err != nil {
				return err
			}
			ctx, cancel := signalContext()
			defer cancel()
			ctx, watch, unwatch := watchConnections(ctx, cmd.ErrOrStderr())
			defer unwatch()

			module, err := f.transform.load(ctx, cmd)
			if err != nil {
				return err
			}
			defer module.Close()

			clientOpts, err := clientOptions(cmd)
			if err != nil {
				return err
			}
			// The TUI keeps records for display. Only this streaming path
			// can recycle them immediately after formatting.
			clientOpts.ExtraOpts = append(clientOpts.ExtraOpts,
				kgo.WithPools(make(recordPool, 4)), kgo.FetchMaxBytes(1<<20))
			clientOpts.ExtraOpts = append(clientOpts.ExtraOpts, stats.options()...)
			clientOpts.ExtraOpts = append(clientOpts.ExtraOpts, kgo.WithHooks(watch))
			var offsets *outputOffsets
			if f.commit || f.autoCommit {
				offsets = newOutputOffsets(f.autoCommit)
				clientOpts.ExtraOpts = append(clientOpts.ExtraOpts, offsets.options()...)
			}
			c, err := kafka.NewConsumer(clientOpts, kafka.ConsumeOptions{
				Topics:        f.topics,
				Group:         f.group,
				FromBeginning: f.fromBeginning,
				Partition:     f.partition,
				Offset:        f.offset,
			})
			if err != nil {
				return err
			}
			defer func() { stats.print(cmd.ErrOrStderr()) }()
			defer c.CloseAllowingRebalance()
			defer stats.finish()
			if f.partition >= 0 {
				if err := checkPartition(ctx, c, f.topics, f.partition); err != nil {
					return err
				}
			}

			fmtOpts := format.Options{
				Format:       f.format,
				Pretty:       f.pretty,
				IncludeKey:   f.includeKey,
				KeySeparator: f.keySep,
				Headers:      f.headers,
				Metadata:     f.metadata,
				ProtoFile:    f.protoFile,
				ProtoMessage: f.protoMessage,
				AvroKey:      f.avroKey,
			}
			if f.format == "avro" || (f.format == "proto" && f.protoFile == "") {
				registry, err := f.registry.open(cmd)
				if err != nil {
					if f.format == "proto" {
						return fmt.Errorf("-f proto without --proto-file: %w", err)
					}
					return err
				}
				fmtOpts.SchemaIDType = f.registry.idType
				fmtOpts.AvroSchema = func(ref kafka.SchemaRef) (*avro.Schema, error) {
					return registry.Avro(ctx, ref)
				}
				fmtOpts.ProtoSchema = func(ref kafka.SchemaRef) (protoreflect.FileDescriptor, error) {
					return registry.Proto(ctx, ref)
				}
			}
			fmtter, err := format.New(fmtOpts)
			if err != nil {
				return err
			}

			err = consumeRecords(ctx, c, module, fmtter, cmd.OutOrStdout(), cmd.ErrOrStderr(), f.limit, offsets, stats)
			if rejected := authRejection(ctx); rejected != nil {
				return rejected
			}
			return err
		},
	}

	pf := cmd.Flags()
	pf.StringSliceVarP(&f.topics, "topic", "t", nil, "topic(s) to consume from (repeatable)")
	pf.StringVarP(&f.group, "group", "G", "", "consumer group ID")
	pf.BoolVar(&f.commit, "commit", false, "commit flushed records on normal exit or signal (requires -G)")
	pf.BoolVar(&f.autoCommit, "auto-commit", false, "commit after each successfully flushed fetch (requires -G)")
	cmd.MarkFlagsMutuallyExclusive("commit", "auto-commit")
	pf.BoolVar(&f.fromBeginning, "from-beginning", false, "start at the earliest offset")
	pf.Int32VarP(&f.partition, "partition", "p", -1, "read only this partition, which every topic must have (default: all)")
	pf.Int64VarP(&f.offset, "offset", "o", -1, "starting offset, requires --partition (default: the end, or the start with --from-beginning)")
	pf.StringVarP(&f.format, "format", "f", "raw", "output format: raw|json|hex|base64|msgpack|proto|avro")
	pf.BoolVar(&f.pretty, "pretty", false, "pretty-print + colorize JSON output (json/msgpack/proto/avro)")
	pf.BoolVarP(&f.includeKey, "key", "K", false, "include record key in output")
	pf.StringVar(&f.keySep, "key-separator", "\t", "separator between key and value")
	pf.BoolVarP(&f.headers, "headers", "H", false, "include record headers")
	pf.BoolVarP(&f.metadata, "metadata", "M", false, "prefix each line with topic/partition@offset")
	pf.Int64VarP(&f.limit, "limit", "n", 0, "stop after N messages (0 = unlimited)")
	pf.StringVar(&f.protoFile, "proto-file", "", "descriptor set to use instead of a registry (for -f proto)")
	pf.StringVar(&f.protoMessage, "proto-message", "", "fully-qualified protobuf message name (with --proto-file)")
	pf.BoolVar(&f.avroKey, "avro-key", false, "decode the key as registry-framed Avro too (for -f avro)")
	f.registry.register(cmd)
	pf.StringVar(&f.registry.idType, "schema-id-type", "", "what schema IDs in Apicurio records number: content|global (default content)")
	f.transform.register(cmd)
	addStatsFlag(cmd, &f.stats)

	return cmd
}

// checkPartition returns an error if any topic lacks the partition. The client
// would wait for it without a message.
func checkPartition(ctx context.Context, c *kgo.Client, topics []string, partition int32) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(globalOpts.Timeout)*time.Second)
	defer cancel()
	// This request never creates a topic.
	md, err := kadm.NewClient(c).Metadata(ctx, topics...)
	if err != nil {
		// Nothing is known about the topics. Consuming reports connection
		// problems and waits for the brokers, as it does without a partition.
		return nil
	}
	var problems []string
	for _, t := range topics {
		d, ok := md.Topics[t]
		switch {
		case !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition):
			problems = append(problems, fmt.Sprintf("topic %q not found", t))
		case d.Err != nil && !kerr.IsRetriable(d.Err):
			problems = append(problems, fmt.Sprintf("topic %q: %v", t, d.Err))
		case d.Err == nil:
			if _, ok := d.Partitions[partition]; !ok {
				problems = append(problems, fmt.Sprintf("topic %q has no partition %d, the last one is %d", t, partition, len(d.Partitions)-1))
			}
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// Keep a bounded number of decoded batches available for the next fetch.
// Large outliers are left to the garbage collector.
type recordPool chan []kgo.Record

func (p recordPool) GetRecords(n int) []kgo.Record {
	select {
	case records := <-p:
		if cap(records) >= n {
			return records[:n]
		}
	default:
	}
	return make([]kgo.Record, n)
}

func (p recordPool) PutRecords(records []kgo.Record) {
	if cap(records) <= 16_384 {
		select {
		case p <- records:
		default:
		}
	}
}

func consumeRecords(ctx context.Context, c *kgo.Client, module *transform.Module, formatter format.Formatter, out, stderr io.Writer, limit int64, offsets *outputOffsets, stats *runStats) error {
	buf := bufio.NewWriterSize(out, 64<<10)
	var w io.Writer = buf
	if format.ShouldColorize(out) {
		// Keep the terminal file descriptor visible to pretty formatters.
		w = out
	}
	var count int64
	for {
		fetches := c.PollFetches(ctx)
		if ctx.Err() != nil {
			return offsets.commit(ctx, c, stderr)
		}
		if offsets != nil {
			for _, e := range fetches.Errors() {
				if !sessionRetriable(e.Err) {
					stats.addError()
					return fmt.Errorf("fetch: %w", e.Err)
				}
			}
		}
		fetches.EachError(func(_ string, _ int32, err error) {
			stats.addError()
			fmt.Fprintf(stderr, "kafko: %v\n", err)
		})
		for r := range fetches.RecordsAll() {
			if module != nil {
				keep, err := module.Apply(r)
				if err != nil {
					stats.addError()
					return errors.Join(err, buf.Flush())
				}
				if !keep {
					// A dropped record is done, so its offset can be committed.
					if offsets != nil {
						offsets.record(r)
					}
					r.Recycle()
					if ctx.Err() != nil {
						break
					}
					continue
				}
			}
			err := formatter.WriteRecord(w, r)
			if err == nil && offsets != nil {
				offsets.record(r)
			}
			if err == nil {
				stats.addRecord(r)
			} else {
				stats.addError()
			}
			r.Recycle()
			if err != nil {
				return errors.Join(err, buf.Flush())
			}
			count++
			if count == limit || ctx.Err() != nil {
				break
			}
		}
		// Make even a single record visible before blocking on the next poll.
		if err := buf.Flush(); err != nil {
			return err
		}
		if (limit > 0 && count == limit) || ctx.Err() != nil {
			return offsets.commit(ctx, c, stderr)
		}
		if offsets != nil {
			if offsets.auto {
				if err := offsets.commit(ctx, c, stderr); err != nil {
					return err
				}
			}
			c.AllowRebalance()
		}
	}
}
