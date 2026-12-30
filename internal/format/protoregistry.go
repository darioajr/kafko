package format

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/darioajr/kafko/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// registryProtoFormatter decodes Protobuf values with registry schemas. Each
// record names its schema and message.
type registryProtoFormatter struct {
	opts  Options
	types map[kafka.SchemaRef]*dynamicpb.Types
}

func newRegistryProtoFormatter(opts Options) (Formatter, error) {
	return &registryProtoFormatter{opts: opts, types: make(map[kafka.SchemaRef]*dynamicpb.Types)}, nil
}

func (f *registryProtoFormatter) WriteRecord(w io.Writer, r *kgo.Record) error {
	value := json.RawMessage("null") // tombstone
	if r.Value != nil {
		var err error
		if value, err = f.decode(r); err != nil {
			return fmt.Errorf("proto decode value (%s/%d@%d): %w", r.Topic, r.Partition, r.Offset, err)
		}
	}
	return writeProto(w, r, f.opts, value)
}

func (f *registryProtoFormatter) decode(r *kgo.Record) (json.RawMessage, error) {
	framed, err := parseFraming(r, false, true, f.opts.SchemaIDType)
	if err != nil {
		return nil, err
	}
	file, err := f.opts.ProtoSchema(framed.schema)
	if err != nil {
		return nil, err
	}
	desc, err := messageAt(file, framed.index)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", framed.schema, err)
	}
	types, ok := f.types[framed.schema]
	if !ok {
		// Extensions and Any values can use every file of the schema.
		files := new(protoregistry.Files)
		if err := registerFiles(files, file); err != nil {
			return nil, fmt.Errorf("%s: %w", framed.schema, err)
		}
		types = dynamicpb.NewTypes(files)
		f.types[framed.schema] = types
	}
	msg := dynamicpb.NewMessage(desc)
	if err := (proto.UnmarshalOptions{Resolver: types}).Unmarshal(framed.payload, msg); err != nil {
		return nil, fmt.Errorf("%s: %w", framed.schema, err)
	}
	value, err := protojson.MarshalOptions{UseProtoNames: true, Resolver: types}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", framed.schema, err)
	}
	return value, nil
}

// messageAt follows a path such as [1 0], the first message nested in the
// second message of the file.
func messageAt(file protoreflect.FileDescriptor, index []int) (protoreflect.MessageDescriptor, error) {
	var desc protoreflect.MessageDescriptor
	messages := file.Messages()
	for _, i := range index {
		if i < 0 || i >= messages.Len() {
			return nil, fmt.Errorf("message index %v is not in the schema", index)
		}
		desc = messages.Get(i)
		messages = desc.Messages()
	}
	return desc, nil
}

func registerFiles(files *protoregistry.Files, file protoreflect.FileDescriptor) error {
	if _, err := files.FindFileByPath(file.Path()); err == nil {
		return nil
	}
	for i := range file.Imports().Len() {
		if err := registerFiles(files, file.Imports().Get(i)); err != nil {
			return err
		}
	}
	return files.RegisterFile(file)
}
