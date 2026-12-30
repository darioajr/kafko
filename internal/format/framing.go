package format

import (
	"fmt"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

// framing is what a Confluent-compatible serializer adds to a payload.
type framing struct {
	schema  kafka.SchemaRef
	index   []int // position of the Protobuf message in its file
	payload []byte
}

// parseFraming reads the schema reference from the record header that newer
// serializers write, or else from the front of the key or value.
func parseFraming(r *kgo.Record, key, protobuf bool) (framing, error) {
	name, body := "__value_schema_id", r.Value
	if key {
		name, body = "__key_schema_id", r.Key
	}
	var h sr.ConfluentHeader
	for i := len(r.Headers) - 1; i >= 0; i-- { // the last header wins, as in Kafka's lastHeader
		if r.Headers[i].Key != name {
			continue
		}
		id, guid, rest, err := h.DecodeIDOrGUID(r.Headers[i].Value)
		if err != nil {
			return framing{}, fmt.Errorf("record header %s: %w", name, err)
		}
		f := framing{schema: kafka.SchemaRef{ID: id, GUID: guid}, payload: body}
		if protobuf {
			if f.index, _, err = h.DecodeIndex(rest, 0); err != nil {
				return framing{}, fmt.Errorf("record header %s: message index: %w", name, err)
			}
		}
		return f, nil
	}
	id, rest, err := h.DecodeID(body)
	if err != nil {
		return framing{}, fmt.Errorf("no Confluent schema header: %w", err)
	}
	f := framing{schema: kafka.SchemaRef{ID: id}, payload: rest}
	if protobuf {
		if f.index, f.payload, err = h.DecodeIndex(rest, 0); err != nil {
			return framing{}, fmt.Errorf("%s: message index: %w", f.schema, err)
		}
	}
	return f, nil
}
