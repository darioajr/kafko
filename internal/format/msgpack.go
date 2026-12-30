package format

import (
	"fmt"
	"io"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/vmihailenco/msgpack/v5"
)

// msgpackFormatter decodes MessagePack record values to JSON for display.
type msgpackFormatter struct{ opts Options }

func (f *msgpackFormatter) WriteRecord(w io.Writer, r *kgo.Record) error {
	var decoded any
	if err := msgpack.Unmarshal(r.Value, &decoded); err != nil {
		return fmt.Errorf("msgpack decode (offset %d): %w", r.Offset, err)
	}
	rec := jsonRecord{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp.UnixMilli(),
		Key:       keyAsJSON(r.Key),
	}
	rec.Value = decoded
	if f.opts.Headers {
		rec.setHeaders(r.Headers)
	}
	return writeJSON(w, rec, f.opts.Pretty)
}
