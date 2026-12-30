package cli

import (
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	protoGUID    = "89791762-2336-4186-9674-299b90a802e2"
	protoGUIDRaw = "\x01\x89\x79\x17\x62\x23\x36\x41\x86\x96\x74\x29\x9b\x90\xa8\x02\xe2"
)

func protoRegistry(t *testing.T) *fakeRegistry {
	ref := func(name, subject string) map[string]any {
		return map[string]any{"name": name, "subject": subject, "version": 1}
	}
	order := map[string]any{
		"schemaType": "PROTOBUF",
		"schema": `syntax = "proto3";
package shop;
import "common/money.proto";
import "common/labels.proto";
import "google/protobuf/timestamp.proto";
import "google/protobuf/any.proto";
import "confluent/meta.proto";
import "confluent/types/decimal.proto";
import "confluent/type/variant.proto";
message Ping { int64 id = 1; }
message Order {
  message Line { string sku = 1; int32 quantity = 2; }
  int64 order_id = 1 [(confluent.field_meta) = {doc: "id", rules: [{name: "r", expr: "this > 0"}]}];
  repeated Line lines = 2;
  common.Money total = 3;
  google.protobuf.Timestamp at = 4;
  google.protobuf.Any extra = 5;
  confluent.type.Decimal tax = 6;
  common.Labels labels = 7;
  confluent.type.Variant variant = 8;
}`,
		"references": []any{ref("common/money.proto", "money"), ref("common/labels.proto", "labels")},
	}
	return newFakeRegistry(t, map[string]any{
		"/schemas/ids/1":              order,
		"/schemas/guids/" + protoGUID: order,
		"/subjects/money/versions/1": map[string]any{"schemaType": "PROTOBUF", "references": []any{ref("common/currency.proto", "currency")},
			"schema": `syntax = "proto3"; package common; import "common/currency.proto"; message Money { int64 cents = 1; Currency currency = 2; }`},
		"/subjects/labels/versions/1": map[string]any{"schemaType": "PROTOBUF", "references": []any{ref("common/currency.proto", "currency")},
			"schema": `syntax = "proto3"; package common; import "common/currency.proto"; message Labels { map<string, string> values = 1; Currency currency = 2; }`},
		"/subjects/currency/versions/1": map[string]any{"schemaType": "PROTOBUF",
			"schema": `syntax = "proto3"; package common; enum Currency { NONE = 0; BRL = 1; }`},
		"/schemas/ids/2": map[string]any{"schema": orderV1},
		"/schemas/ids/3": map[string]any{"schemaType": "PROTOBUF", "schema": `syntax = "proto3"; import "missing.proto"; message A {}`},
	})
}

func TestCLI_ProtoRegistry(t *testing.T) {
	reg := protoRegistry(t)
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	const ping = "\x0a\x1dtype.googleapis.com/shop.Ping\x12\x02\x08\x05"
	order := "\x08\x07" + // order_id
		"\x12\x05\x0a\x01a\x10\x02" + // lines
		"\x1a\x04\x08\x63\x10\x01" + // total
		"\x22\x02\x08\x01" + // at
		"\x2a" + string(rune(len(ping))) + ping + // extra
		"\x3a\x08\x0a\x06\x0a\x01k\x12\x01v" // labels
	header := []kgo.RecordHeader{{Key: "__value_schema_id", Value: []byte(protoGUIDRaw + "\x02\x02")}}
	produceRaw(t, addrs,
		&kgo.Record{Key: []byte("k"), Value: []byte("\x00\x00\x00\x00\x01\x02\x02" + order)}, // index [1]
		&kgo.Record{Value: []byte("\x00\x00\x00\x00\x01\x00\x08\x09")},                       // short form of index [0]
		&kgo.Record{Value: []byte("\x00\x00\x00\x00\x01\x04\x02\x00\x0a\x01z")},              // index [1 0]
		&kgo.Record{Value: []byte("\x08\x0b"), Headers: header},
		&kgo.Record{Value: nil},
	)
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "5", "-f", "proto", "--schema-registry", reg.URL)
	if err != nil {
		t.Fatal(err)
	}
	// protojson randomly adds spaces, which writeJSON removes.
	want := []string{
		`"key":"k","value":{"order_id":"7","lines":[{"sku":"a","quantity":2}],"total":{"cents":"99","currency":"BRL"},"at":"1970-01-01T00:00:01Z","extra":{"@type":"type.googleapis.com/shop.Ping","id":"5"},"labels":{"values":{"k":"v"}}}}`,
		`"value":{"id":"9"}}`,
		`"value":{"sku":"z"}}`,
		`"value":{"order_id":"11"}}`,
		`"value":null}`,
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != len(want) {
		t.Fatalf("got %d lines: %s", len(lines), out)
	}
	for i := range want {
		if !strings.HasSuffix(lines[i], want[i]) {
			t.Errorf("line %d:\n got %s\nwant %s", i, lines[i], want[i])
		}
	}
	for path, n := range map[string]int{"/schemas/ids/1": 1, "/schemas/guids/" + protoGUID: 1} {
		if got := reg.count(path); got != n {
			t.Errorf("%s fetched %d times, want %d", path, got, n)
		}
	}
}

func TestCLI_ProtoRegistryErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		record *kgo.Record
		want   string
	}{
		"unframed":       {&kgo.Record{Value: []byte("\x08\x01")}, "no Confluent schema header"},
		"index range":    {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x01\x02\x08")}, "message index [4] is not in the schema"},
		"no index":       {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x01")}, "message index"},
		"truncated":      {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x01\x00\x08")}, "schema ID 1"},
		"Avro schema":    {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x02\x00\x02")}, "expected a Protobuf schema, got AVRO"},
		"missing import": {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x03\x00")}, "missing.proto"},
		"unknown ID":     {&kgo.Record{Value: []byte("\x00\x00\x00\x00\x09\x00")}, "HTTP 404"},
		"bad header": {&kgo.Record{Value: []byte("\x08\x01"),
			Headers: []kgo.RecordHeader{{Key: "__value_schema_id", Value: []byte("x")}}}, "record header __value_schema_id"},
	} {
		t.Run(name, func(t *testing.T) {
			reg := protoRegistry(t)
			addrs := newKfakeCluster(t, "orders").ListenAddrs()
			produceRaw(t, addrs, tc.record)
			_, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "proto", "--schema-registry", reg.URL)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "orders/0@0") {
				t.Fatalf("got %v, want %q with the record position", err, tc.want)
			}
		})
	}
}

func TestCLI_ProtoFlagValidation(t *testing.T) {
	t.Setenv("KAFKO_CONFIG_DIR", t.TempDir())
	for want, args := range map[string][]string{
		"-f proto without --proto-file: this format requires --schema-registry": {"consume", "-t", "orders", "-f", "proto"},
		"--proto-message requires --proto-file":                                 {"consume", "-t", "orders", "-f", "proto", "--proto-message", "X", "--schema-registry", "http://localhost"},
		"--proto-message is required":                                           {"consume", "-t", "orders", "-f", "proto", "--proto-file", "x", "--schema-registry", "http://localhost"},
	} {
		if _, _, err := runCLI(t, []string{"127.0.0.1:1"}, "", args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}

func TestCLI_AvroSchemaGUIDHeaders(t *testing.T) {
	reg := newFakeRegistry(t, map[string]any{
		"/schemas/guids/" + protoGUID: map[string]any{"schema": orderV1},
		"/schemas/ids/3":              map[string]any{"schema": `"string"`},
	})
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	produceRaw(t, addrs, &kgo.Record{Key: []byte("\x04k1"), Value: []byte("\x0e"), Headers: []kgo.RecordHeader{
		{Key: "__value_schema_id", Value: []byte(protoGUIDRaw)},
		{Key: "__key_schema_id", Value: []byte("\x00\x00\x00\x00\x03")}, // an ID is allowed too
	}})
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro", "--avro-key", "--schema-registry", reg.URL)
	if err != nil || !strings.Contains(out, `"key":"k1","value":{"id":7}`) {
		t.Fatalf("%v %s", err, out)
	}
}

func TestCLI_JSONSchemaHeader(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	const h = "\x00\x00\x00\x00\x01"
	records := []*kgo.Record{
		{Key: []byte(h + `{"k":1}`), Value: []byte(h + `{"id":9007199254740993}`)},
		{Value: []byte("\x00\x00\x00\x00" + h + `"text"`)}, // 8-byte Apicurio ID
		{Value: []byte(`{"id":2}`)},
		{Value: []byte(h + `{broken`)},
		{Value: []byte(h + `12`)}, // could be Avro
	}
	produceRaw(t, addrs, records...)
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "5", "-f", "json")
	if err != nil {
		t.Fatal(err)
	}
	const escaped = `\u0000\u0000\u0000\u0000\u0001`
	for i, want := range []string{
		`"key":{"k":1},"value":{"id":9007199254740993}}`, `"value":"text"}`, `"value":{"id":2}}`,
		`"value":"` + escaped + `{broken"}`, `"value":"` + escaped + `12"}`,
	} {
		if line := strings.Split(out, "\n")[i]; !strings.HasSuffix(line, want) {
			t.Errorf("line %d: got %s, want suffix %s", i, line, want)
		}
	}
}

// Confluent Schema Registry 8.4.1 returned this text for a schema with a map.
// The bytes come from the Python client's Protobuf serializer.
func TestCLI_ProtoRegistryGeneratedMap(t *testing.T) {
	reg := newFakeRegistry(t, map[string]any{"/schemas/ids/2": map[string]any{"schemaType": "PROTOBUF",
		"schema": "syntax = \"proto3\";\npackage shop;\n\nmessage Order {\n  repeated .shop.Order.LabelsEntry labels = 1;\n\n  message LabelsEntry {\n    option map_entry = true;\n  \n    string key = 1;\n    string value = 2;\n  }\n  message Line {\n    string sku = 1;\n  }\n}\n"}})
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	produceRaw(t, addrs,
		&kgo.Record{Value: []byte("\x00\x00\x00\x00\x02\x00\x0a\x06\x0a\x01k\x12\x01v")},
		&kgo.Record{Value: []byte("\x00\x00\x00\x00\x02\x04\x00\x02\x0a\x06nested")}, // the map entry has index 0
	)
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--from-beginning", "-n", "2", "-f", "proto", "--schema-registry", reg.URL)
	if err != nil || !strings.Contains(out, `"value":{"labels":{"k":"v"}}`) || !strings.Contains(out, `"value":{"sku":"nested"}`) {
		t.Fatalf("%v %s", err, out)
	}
}
