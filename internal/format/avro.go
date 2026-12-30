package format

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/twmb/franz-go/pkg/kgo"
)

// avroFormatter decodes records written with a Confluent-compatible registry
// or Apicurio Registry.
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
		value, err := f.decode(r, false)
		if err != nil {
			return fmt.Errorf("avro decode value (%s/%d@%d): %w", r.Topic, r.Partition, r.Offset, err)
		}
		rec.Value = value
	}
	if f.opts.AvroKey && r.Key != nil {
		key, err := f.decode(r, true)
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

func (f *avroFormatter) decode(r *kgo.Record, key bool) (json.RawMessage, error) {
	framed, err := parseFraming(r, key, false, f.opts.SchemaIDType)
	if err != nil {
		return nil, err
	}
	schema, err := f.opts.AvroSchema(framed.schema)
	if err != nil {
		return nil, err
	}
	var native any
	if framed.json {
		if err := schema.DecodeJSON(framed.payload, &native); err != nil {
			return nil, fmt.Errorf("%s: %w", framed.schema, err)
		}
		return schema.EncodeJSON(native)
	}
	rest, err := schema.Decode(framed.payload, &native)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", framed.schema, err)
	}
	if len(rest) > 0 {
		return nil, fmt.Errorf("%s: %d unexpected trailing bytes", framed.schema, len(rest))
	}
	return schema.EncodeJSON(native)
}
