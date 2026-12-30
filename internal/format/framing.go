package format

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
)

// framing is what a Confluent-compatible serializer adds to a payload.
type framing struct {
	schema  kafka.SchemaRef
	index   []int // position of the Protobuf message in its file
	json    bool  // the Avro payload uses the JSON encoding
	payload []byte
}

// parseFraming reads the schema reference from the record header that newer
// serializers write, or else from the front of the key or value.
func parseFraming(r *kgo.Record, key, protobuf bool, idType string) (framing, error) {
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
	if f, ok, err := apicurioFraming(r, key, idType); ok || err != nil {
		if err == nil && protobuf {
			err = errors.New("the Apicurio framing is supported for Avro only")
		}
		return f, err
	}
	id, rest, err := h.DecodeID(body)
	if err != nil {
		return framing{}, fmt.Errorf("no Confluent schema header: %w", err)
	}
	f := framing{schema: kafka.SchemaRef{ID: id, Global: idType == "global"}, payload: rest}
	if protobuf {
		if f.index, f.payload, err = h.DecodeIndex(rest, 0); err != nil {
			return framing{}, fmt.Errorf("%s: message index: %w", f.schema, err)
		}
	}
	return f, nil
}

// apicurioFraming reads the forms that only Apicurio serializers write: the ID
// in record headers, or an 8-byte ID in front of the payload.
func apicurioFraming(r *kgo.Record, key bool, idType string) (framing, bool, error) {
	prefix, body := "apicurio.value.", r.Value
	if key {
		prefix, body = "apicurio.key.", r.Key
	}
	headers := make(map[string][]byte, 2)
	for _, h := range r.Headers {
		if name, ok := strings.CutPrefix(h.Key, prefix); ok {
			headers[name] = h.Value
		}
	}
	for _, name := range []string{"contentId", "globalId"} {
		raw, ok := headers[name]
		if !ok {
			continue
		}
		if len(raw) != 8 || binary.BigEndian.Uint64(raw) > math.MaxInt {
			return framing{}, false, fmt.Errorf("record header %s%s is not an 8-byte ID", prefix, name)
		}
		return framing{
			schema:  kafka.SchemaRef{ID: int(binary.BigEndian.Uint64(raw)), Global: name == "globalId"},
			json:    string(headers["encoding"]) == "JSON",
			payload: body,
		}, true, nil
	}
	// Registries do not assign ID 0, so four zero bytes start an 8-byte ID.
	if len(body) < 9 || body[0] != 0 || binary.BigEndian.Uint32(body[1:]) != 0 {
		return framing{}, false, nil
	}
	if idType == "" {
		// Apicurio 2 writes global IDs by default and Apicurio 3 content IDs.
		// The wrong choice can decode with another schema.
		return framing{}, false, errors.New("the record has an 8-byte Apicurio ID, set --schema-id-type to content or global as in the serializer")
	}
	return framing{
		schema:  kafka.SchemaRef{ID: int(binary.BigEndian.Uint32(body[5:])), Global: idType == "global"},
		payload: body[9:],
	}, true, nil
}
