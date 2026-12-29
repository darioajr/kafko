package format

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

// avroFormatter decodes values framed with the Confluent wire format: a zero
// byte, a 4-byte schema ID and the Avro binary encoding.
type avroFormatter struct{ opts Options }

func newAvroFormatter(opts Options) (Formatter, error) {
	if opts.AvroSchema == nil {
		return nil, errors.New("a schema registry is required for -f avro")
	}
	return &avroFormatter{opts: opts}, nil
}

func (f *avroFormatter) WriteRecord(w io.Writer, r *kgo.Record) error {
	rec := jsonRecord{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp.UnixMilli(),
		Key:       keyAsJSON(r.Key),
	}
	// Leave tombstones as null.
	if r.Value != nil {
		value, err := f.decode(r.Value)
		if err != nil {
			return fmt.Errorf("avro decode value (%s/%d@%d): %w", r.Topic, r.Partition, r.Offset, err)
		}
		rec.Value = value
	}
	if f.opts.AvroKey && r.Key != nil {
		key, err := f.decode(r.Key)
		if err != nil {
			return fmt.Errorf("avro decode key (%s/%d@%d): %w", r.Topic, r.Partition, r.Offset, err)
		}
		rec.Key = key
	}
	if f.opts.Headers {
		rec.setHeaders(r.Headers)
	}
	return writeJSON(w, rec, f.opts.Pretty)
}

func (f *avroFormatter) decode(b []byte) (json.RawMessage, error) {
	id, payload, err := new(sr.ConfluentHeader).DecodeID(b)
	if err != nil {
		return nil, fmt.Errorf("no Confluent schema header: %w", err)
	}
	schema, err := f.opts.AvroSchema(id)
	if err != nil {
		return nil, err
	}
	var native any
	rest, err := schema.Decode(payload, &native)
	if err != nil {
		return nil, fmt.Errorf("schema ID %d: %w", id, err)
	}
	if len(rest) > 0 {
		return nil, fmt.Errorf("schema ID %d: %d unexpected trailing bytes", id, len(rest))
	}
	return schema.EncodeJSON(native)
}
