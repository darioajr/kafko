package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/bufbuild/protocompile/parser"
	"github.com/bufbuild/protocompile/reporter"
	"github.com/twmb/franz-go/pkg/sr"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Confluent serializers treat these imports as built in and do not register
// them as references.
var confluentProtos = map[string]string{
	"confluent/meta.proto": `syntax = "proto3";
package confluent;
import "google/protobuf/descriptor.proto";
message Meta {
  string doc = 1;
  map<string, string> params = 2;
  repeated string tags = 3;
  repeated Rule rules = 4;
}
message Rule {
  string name = 1;
  string doc = 2;
  string expr = 3;
  string sql = 4;
}
extend google.protobuf.FileOptions { Meta file_meta = 1088; }
extend google.protobuf.MessageOptions { Meta message_meta = 1088; }
extend google.protobuf.FieldOptions { Meta field_meta = 1088; }
extend google.protobuf.EnumOptions { Meta enum_meta = 1088; }
extend google.protobuf.EnumValueOptions { Meta enum_value_meta = 1088; }
`,
	"confluent/type/decimal.proto": `syntax = "proto3";
package confluent.type;
message Decimal {
  bytes value = 1;
  uint32 precision = 2;
  int32 scale = 3;
}
`,
	"confluent/type/variant.proto": `syntax = "proto3";
package confluent.type;
message Variant {
  bytes metadata = 1;
  bytes value = 2;
}
`,
	"confluent/types/decimal.proto": `syntax = "proto3";
import public "confluent/type/decimal.proto";
`,
}

// Proto returns the compiled Protobuf file registered under ref.
func (r *Registry) Proto(ctx context.Context, ref SchemaRef) (protoreflect.FileDescriptor, error) {
	if file, ok := r.proto[ref]; ok {
		return file, nil
	}
	if r.apicurio != "" {
		return nil, errConfluentOnly
	}
	registered, err := r.fetch(ctx, ref)
	if err != nil {
		return nil, err
	}
	file, err := r.compileProto(ctx, registered)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ref, err)
	}
	r.proto[ref] = file
	return file, nil
}

func (r *Registry) compileProto(ctx context.Context, registered sr.Schema) (protoreflect.FileDescriptor, error) {
	const root = "kafko-registry-schema.proto"
	sources := map[string]string{root: registered.Schema}
	if err := r.protoImports(ctx, sources, make(map[string]bool), registered); err != nil {
		return nil, err
	}
	for name, text := range confluentProtos {
		if _, ok := sources[name]; !ok {
			sources[name] = text
		}
	}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(protocompile.ResolverFunc(
		func(path string) (protocompile.SearchResult, error) {
			text, ok := sources[path]
			if !ok {
				return protocompile.SearchResult{}, protoregistry.NotFound
			}
			return parseProto(path, text)
		}))}
	files, err := compiler.Compile(ctx, root)
	if err != nil {
		return nil, fmt.Errorf("compile Protobuf schema: %w", err)
	}
	return files[0], nil
}

// parseProto accepts the text that Confluent Schema Registry generates. It
// writes map fields as repeated messages with an explicit map_entry option,
// which protoc and the compiler's own source validation reject.
func parseProto(path, text string) (protocompile.SearchResult, error) {
	handler := reporter.NewHandler(nil)
	file, err := parser.Parse(path, strings.NewReader(text), handler)
	if err != nil {
		return protocompile.SearchResult{}, err
	}
	const validate = false // the registry has validated the schema
	result, err := parser.ResultFromAST(file, validate, handler)
	if err != nil {
		return protocompile.SearchResult{}, err
	}
	return protocompile.SearchResult{ParseResult: result}, nil
}

// protoImports adds the referenced files to sources under their import paths.
func (r *Registry) protoImports(ctx context.Context, sources map[string]string, seen map[string]bool, registered sr.Schema) error {
	if registered.Type != sr.TypeProtobuf {
		return fmt.Errorf("expected a Protobuf schema, got %s", registered.Type)
	}
	for _, ref := range registered.References {
		key := fmt.Sprintf("%s\n%s/%d", ref.Name, ref.Subject, ref.Version)
		if seen[key] {
			continue
		}
		seen[key] = true
		dep, err := r.client.SchemaByVersion(ctx, ref.Subject, ref.Version)
		if err != nil {
			return registryError(fmt.Sprintf("reference %q version %d", ref.Subject, ref.Version), err)
		}
		if text, ok := sources[ref.Name]; ok && text != dep.Schema.Schema {
			return errors.New("the references contain different versions of " + ref.Name)
		}
		sources[ref.Name] = dep.Schema.Schema
		if err := r.protoImports(ctx, sources, seen, dep.Schema); err != nil {
			return fmt.Errorf("reference %q version %d: %w", ref.Subject, ref.Version, err)
		}
	}
	return nil
}
