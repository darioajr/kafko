package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/darioajr/kafko/internal/transform"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type tapFlags struct {
	from, to     string
	topics       []string
	toTopic      string
	group        string
	partitioning string
	compression  string
	batchSize    int32
	stats        string
	transform    transformFlags
}

func newTapCmd() *cobra.Command {
	f := &tapFlags{}
	cmd := &cobra.Command{
		Use:   "tap",
		Short: "Copy topics continuously from one cluster to another",
		Long: `Copy topics continuously from one cluster to another.

Both clusters come from config profiles. Keys, values, headers, timestamps and
the order within each partition are preserved. Offsets are committed on the
source only after the destination acknowledges the records, so a restart
continues where it stopped. Records can be copied more than once after a crash
or rebalance.

A new group starts at the oldest available record.`,
		Example: `  kafko tap --from staging --to local -t orders -G orders-to-local
  kafko tap --from prod --to dr -t orders -t payments -G prod-to-dr --compression lz4
  kafko tap --from local --to local -t orders --to-topic orders-copy -G copy
  kafko tap --from prod --to staging -t orders -G masked --transform mask.wasm`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return f.run(cmd)
		},
	}
	pf := cmd.Flags()
	pf.StringVar(&f.from, "from", "", "source profile (required)")
	pf.StringVar(&f.to, "to", "", "destination profile (required)")
	pf.StringSliceVarP(&f.topics, "topic", "t", nil, "topic to copy (required, repeatable)")
	pf.StringVar(&f.toTopic, "to-topic", "", "destination topic name, with a single --topic (default: same name)")
	pf.StringVarP(&f.group, "group", "G", "", "source consumer group that stores progress, unique to this copy (required)")
	pf.StringVar(&f.partitioning, "partitioning", "same", "same: keep partition numbers, key: choose the partition by key hash")
	pf.StringVar(&f.compression, "compression", "", "destination compression: none|gzip|snappy|lz4|zstd")
	pf.Int32Var(&f.batchSize, "batch-size", 1_000_000, "maximum uncompressed batch size per partition in bytes (minimum 512)")
	f.transform.register(cmd)
	addStatsFlag(cmd, &f.stats)
	for _, name := range []string{"from", "to", "topic", "group"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}

// Connection flags would be ambiguous with two clusters.
var tapGlobalFlags = map[string]bool{"config-dir": true, "timeout": true, "verbose": true, "tls-fips": true}

func (f *tapFlags) validate(cmd *cobra.Command) error {
	var rejected []string
	cmd.InheritedFlags().VisitAll(func(flag *pflag.Flag) {
		if flag.Changed && !tapGlobalFlags[flag.Name] {
			rejected = append(rejected, "--"+flag.Name)
		}
	})
	if len(rejected) > 0 {
		return fmt.Errorf("tap takes connection settings from the --from and --to profiles, remove %s", strings.Join(rejected, ", "))
	}
	if f.from == "" || f.to == "" || f.group == "" || len(f.topics) == 0 {
		return errors.New("--from, --to, --topic and --group cannot be empty")
	}
	if f.toTopic != "" && len(f.topics) != 1 {
		return errors.New("--to-topic requires exactly one --topic")
	}
	if f.partitioning != "same" && f.partitioning != "key" {
		return fmt.Errorf("unsupported partitioning %q (use same|key)", f.partitioning)
	}
	if f.batchSize < 512 {
		return errors.New("--batch-size must be at least 512 bytes")
	}
	return nil
}

func (f *tapFlags) destination(topic string) string {
	if f.toTopic != "" {
		return f.toTopic
	}
	return topic
}

func (f *tapFlags) run(cmd *cobra.Command) error {
	if err := f.validate(cmd); err != nil {
		return err
	}
	stats, err := newRunStats("tap", f.stats)
	if err != nil {
		return err
	}
	parent := cmd.Context()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ctx, srcWatch, unwatchSrc := watchConnections(ctx, cmd.ErrOrStderr())
	defer unwatchSrc()
	ctx, dstWatch, unwatchDst := watchConnections(ctx, cmd.ErrOrStderr())
	defer unwatchDst()

	module, err := f.transform.load(ctx, cmd)
	if err != nil {
		return err
	}
	defer module.Close()

	srcOpts, err := tapClientOptions(cmd, f.from, "KAFKO_FROM_SASL_PASSWORD")
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	dstOpts, err := tapClientOptions(cmd, f.to, "KAFKO_TO_SASL_PASSWORD")
	if err != nil {
		return fmt.Errorf("destination: %w", err)
	}
	if err := f.check(ctx, srcOpts, dstOpts); err != nil {
		return err
	}

	srcOpts.ExtraOpts = append(stats.options(), kgo.WithHooks(srcWatch),
		// Rebalances wait until polled records are delivered and committed.
		kgo.BlockRebalanceOnPoll(),
		// Skip records from aborted transactions.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	dstOpts.ExtraOpts = append(stats.options(), kgo.WithHooks(dstWatch))
	src, err := kafka.NewConsumer(srcOpts, kafka.ConsumeOptions{
		Topics: f.topics, Group: f.group, FromBeginning: true, Partition: -1, Offset: -1,
	})
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	defer func() { stats.print(cmd.ErrOrStderr()) }()
	defer src.CloseAllowingRebalance()
	dst, err := kafka.NewProducer(dstOpts, kafka.ProducerOptions{
		Compression:     f.compression,
		Linger:          5 * time.Millisecond,
		BatchBytes:      f.batchSize,
		ManualPartition: f.partitioning == "same",
	})
	if err != nil {
		return fmt.Errorf("destination: %w", err)
	}
	defer dst.Close()
	defer stats.finish()

	fmt.Fprintf(cmd.ErrOrStderr(), "kafko: copying %s from %s to %s\n", strings.Join(f.topics, ", "), f.from, f.to)
	err = f.copyRecords(ctx, src, dst, module, cmd.ErrOrStderr(), stats)
	if rejected := authRejection(ctx); rejected != nil {
		return rejected
	}
	return err
}

// tapClientOptions resolves one profile without the global connection flags.
// The two clusters can need different passwords, so each has its own variable.
func tapClientOptions(cmd *cobra.Command, profile, passwordEnv string) (kafka.ClientOptions, error) {
	opts, err := resolveOptions(globalOptions{
		Profile: profile, ConfigDir: globalOpts.ConfigDir, TLSFIPS: globalOpts.TLSFIPS,
	})
	if err != nil {
		return opts, err
	}
	if opts.Auth.SASLPassword == "" {
		opts.Auth.SASLPassword = os.Getenv(passwordEnv)
	}
	opts.Logger = verboseLogger(cmd)
	return opts, nil
}

// check rejects setups that would loop or lose the partition layout.
func (f *tapFlags) check(ctx context.Context, srcOpts, dstOpts kafka.ClientOptions) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(globalOpts.Timeout)*time.Second)
	defer cancel()
	targets := make([]string, len(f.topics))
	for i, t := range f.topics {
		targets[i] = f.destination(t)
	}
	src, err := tapMetadata(ctx, srcOpts, f.topics)
	if err != nil {
		return fmt.Errorf("source %s: %w", f.from, err)
	}
	dst, err := tapMetadata(ctx, dstOpts, targets)
	if err != nil {
		return fmt.Errorf("destination %s: %w", f.to, err)
	}
	for i, t := range f.topics {
		// Cluster IDs are not reliable here: the official Kafka image gives
		// every cluster the same default ID.
		same := src.Topics[t].ID == dst.Topics[targets[i]].ID
		if src.Topics[t].ID == (kadm.TopicID{}) { // brokers before Kafka 2.8
			same = t == targets[i] && src.Cluster == dst.Cluster
		}
		if same {
			return fmt.Errorf("source and destination are the same topic, copying %q to itself would never end (use --to-topic)", t)
		}
		from, to := len(src.Topics[t].Partitions), len(dst.Topics[targets[i]].Partitions)
		if f.partitioning == "same" && to < from {
			return fmt.Errorf("destination topic %q has %d partitions and the source has %d: add partitions, or use --partitioning key", targets[i], to, from)
		}
	}
	return nil
}

func tapMetadata(ctx context.Context, opts kafka.ClientOptions, topics []string) (kadm.Metadata, error) {
	c, err := kafka.NewClient(opts)
	if err != nil {
		return kadm.Metadata{}, err
	}
	defer c.Close()
	md, err := kadm.NewClient(c).Metadata(ctx, topics...)
	if err != nil {
		return md, err
	}
	for _, t := range topics {
		d, ok := md.Topics[t]
		if !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
			return md, fmt.Errorf("topic %q not found", t)
		}
		if d.Err != nil {
			return md, fmt.Errorf("topic %q: %w", t, d.Err)
		}
	}
	return md, nil
}

func (f *tapFlags) copyRecords(ctx context.Context, src, dst *kgo.Client, module *transform.Module, stderr io.Writer, stats *runStats) error {
	var lastWarning string
	warn := func(err error) {
		if msg := err.Error(); msg != lastWarning {
			lastWarning = msg
			fmt.Fprintf(stderr, "kafko: source: %v, continuing\n", err)
		}
	}
	batch := 0 // everything fetched
	if module != nil {
		// Rebalances wait while the module runs, and a compressed fetch can
		// hold very many records.
		batch = 5000
	}
	for {
		fetches := src.PollRecords(ctx, batch)
		if ctx.Err() != nil {
			// Records of an interrupted poll are not committed.
			return nil
		}
		for _, e := range fetches.Errors() {
			stats.addError()
			if !tapRecoverable(e.Err) {
				return fmt.Errorf("source: %w", e.Err)
			}
			warn(e.Err)
		}
		last := lastRecords(fetches)
		// Transform the whole batch first, so that a failing module leaves
		// nothing of it on the destination.
		if err := transformFetches(ctx, module, fetches); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			stats.addError()
			return fmt.Errorf("%w (nothing of this batch was copied)", err)
		}
		err := f.deliver(ctx, dst, fetches, stats)
		if err != nil {
			return fmt.Errorf("destination: %w (source offsets of this batch were not committed)", err)
		}
		if len(last) > 0 {
			// The signal context may be canceled already. The records are on
			// the destination, so record that before exiting.
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			err := src.CommitRecords(commitCtx, last...)
			cancel()
			if err != nil {
				err = fmt.Errorf("commit offsets: %w", err)
				// Records are never skipped by a failed commit, only repeated.
				if ctx.Err() != nil || !tapRecoverable(err) {
					return fmt.Errorf("source: %w (records may be copied again)", err)
				}
				stats.addError()
				warn(err)
			} else {
				lastWarning = ""
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		src.AllowRebalance()
	}
}

// lastRecords returns the last fetched record of each source partition.
func lastRecords(fetches kgo.Fetches) []*kgo.Record {
	var last []*kgo.Record
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) > 0 {
			last = append(last, p.Records[len(p.Records)-1])
		}
	})
	return last
}

// deliver writes every fetched record and waits for all acknowledgements. It
// returns an error if any record was not acknowledged.
func (f *tapFlags) deliver(ctx context.Context, dst *kgo.Client, fetches kgo.Fetches, stats *runStats) error {
	// After a signal, give records already read ten seconds to finish.
	deliveryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	stopGrace := context.AfterFunc(ctx, func() {
		if authRejection(ctx) != nil {
			cancel()
			return
		}
		select {
		case <-time.After(10 * time.Second):
			cancel()
		case <-deliveryCtx.Done():
		}
	})
	defer stopGrace()
	// A failed record stops the rest of the batch.
	sendCtx, stopSending := context.WithCancel(deliveryCtx)
	defer stopSending()

	var pending sync.WaitGroup
	var firstErr error // callbacks are serialized, read after pending.Wait
	onDelivery := func(r *kgo.Record, err error) {
		if err == nil {
			stats.addRecord(r)
		} else {
			stats.addError()
			if firstErr == nil {
				firstErr = err
				stopSending()
			}
		}
		pending.Done()
	}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		for _, r := range p.Records {
			if sendCtx.Err() != nil {
				return
			}
			pending.Add(1)
			dst.Produce(sendCtx, &kgo.Record{
				Topic: f.destination(r.Topic), Partition: r.Partition,
				Key: r.Key, Value: r.Value, Headers: r.Headers, Timestamp: r.Timestamp,
			}, onDelivery)
		}
	})
	flushErr := dst.Flush(sendCtx)
	if flushErr != nil {
		// Fail records that are still queued so that every callback runs.
		// A broker that never answers can prevent that, so do not wait long.
		abortCtx, cancelAbort := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := dst.AbortBufferedRecords(abortCtx)
		cancelAbort()
		if err != nil {
			return fmt.Errorf("no answer for records already sent: %w", flushErr)
		}
	}
	pending.Wait()
	if firstErr != nil {
		return firstErr
	}
	if flushErr != nil {
		return flushErr
	}
	return sendCtx.Err()
}

// tapRecoverable reports whether the source client can continue by itself.
// Copying again after a lost group session is safe.
func tapRecoverable(err error) bool {
	for _, group := range []error{kerr.UnknownMemberID, kerr.IllegalGeneration, kerr.RebalanceInProgress} {
		if errors.Is(err, group) {
			return true
		}
	}
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return ke.Retriable
	}
	return !errors.Is(err, kgo.ErrClientClosed)
}
