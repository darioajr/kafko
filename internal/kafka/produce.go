package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ProducerOptions configures NewProducer. The "leader" and "none" ack modes
// disable idempotent writes (kgo's idempotent producer requires AllISRAcks).
type ProducerOptions struct {
	RequiredAcks    string // all|leader|none (default: all)
	Compression     string // none|gzip|snappy|lz4|zstd (default: none)
	Linger          time.Duration
	BatchBytes      int32
	ManualPartition bool
	DeliveryTimeout time.Duration // 0 retries without limit
}

// NewProducer builds a *kgo.Client tuned for producing. It returns an error
// for unknown RequiredAcks or Compression values, or for any error surfaced
// by NewClient.
func NewProducer(client ClientOptions, p ProducerOptions) (*kgo.Client, error) {
	extra := []kgo.Opt{
		kgo.ProducerLinger(p.Linger),
		// Bound large inputs as well as franz-go's default 50,000 record limit.
		kgo.MaxBufferedBytes(64 << 20),
	}
	if p.BatchBytes != 0 {
		extra = append(extra, kgo.ProducerBatchMaxBytes(p.BatchBytes))
	}
	if p.DeliveryTimeout > 0 {
		// Without the second option, a record already sent to a broker that
		// disappears would still be retried forever.
		extra = append(extra, kgo.RecordDeliveryTimeout(p.DeliveryTimeout), kgo.AllowIdempotentProduceCancellation())
	}
	if p.ManualPartition {
		extra = append(extra, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	}

	switch p.RequiredAcks {
	case "", "all":
		extra = append(extra, kgo.RequiredAcks(kgo.AllISRAcks()))
	case "leader":
		extra = append(extra, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	case "none":
		extra = append(extra, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	default:
		return nil, fmt.Errorf("invalid acks %q (use all|leader|none)", p.RequiredAcks)
	}

	switch p.Compression {
	case "", "none":
		extra = append(extra, kgo.ProducerBatchCompression(kgo.NoCompression()))
	case "gzip":
		extra = append(extra, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	case "snappy":
		extra = append(extra, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	case "lz4":
		extra = append(extra, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	case "zstd":
		extra = append(extra, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
	default:
		return nil, fmt.Errorf("invalid compression %q (use none|gzip|snappy|lz4|zstd)", p.Compression)
	}

	client.ExtraOpts = append(client.ExtraOpts, extra...)
	return NewClient(client)
}

// ProduceSync sends a single record and waits for the broker ack.
func ProduceSync(ctx context.Context, c *kgo.Client, r *kgo.Record) error {
	return c.ProduceSync(ctx, r).FirstErr()
}
