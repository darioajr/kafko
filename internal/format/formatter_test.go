package format

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func sampleRecord() *kgo.Record {
	return &kgo.Record{
		Topic:     "orders",
		Partition: 3,
		Offset:    42,
		Timestamp: time.UnixMilli(1700000000000),
		Key:       []byte("user-1"),
		Value:     []byte(`{"id":1}`),
		Headers: []kgo.RecordHeader{
			{Key: "trace-id", Value: []byte("abc")},
		},
	}
}

func TestRawFormatter_ValueOnly(t *testing.T) {
	f, err := New(Options{Format: "raw"})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := f.WriteRecord(&buf, sampleRecord()); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"id":1}`+"\n" {
		t.Fatalf("unexpected output: %q", got)
	}
}

func TestRawFormatter_KeyAndMetadata(t *testing.T) {
	f, err := New(Options{Format: "raw", IncludeKey: true, Metadata: true})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := f.WriteRecord(&buf, sampleRecord()); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	if !strings.HasPrefix(got, "orders/3@42 ") {
		t.Fatalf("missing metadata prefix: %q", got)
	}
	if !strings.Contains(got, "user-1\t{\"id\":1}") {
		t.Fatalf("missing key/value: %q", got)
	}
}

func TestJSONFormatter(t *testing.T) {
	f, err := New(Options{Format: "json", Headers: true})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := f.WriteRecord(&buf, sampleRecord()); err != nil {
		t.Fatal(err)
	}
	var rec jsonRecord
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rec.Topic != "orders" || rec.Partition != 3 || rec.Offset != 42 {
		t.Fatalf("metadata wrong: %+v", rec)
	}
	if v, ok := rec.Value.(map[string]any); rec.Key != "user-1" || !ok || v["id"] != float64(1) {
		t.Fatalf("payload wrong: %+v", rec)
	}
	if rec.Headers["trace-id"] != "abc" {
		t.Fatalf("headers wrong: %+v", rec.Headers)
	}
}

func TestHexFormatter(t *testing.T) {
	f, err := New(Options{Format: "hex"})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := f.WriteRecord(&buf, &kgo.Record{Value: []byte{0xde, 0xad, 0xbe, 0xef}}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != "deadbeef\n" {
		t.Fatalf("got %q", got)
	}
}

func TestBase64Formatter(t *testing.T) {
	f, err := New(Options{Format: "base64"})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := f.WriteRecord(&buf, &kgo.Record{Value: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != "aGk=\n" {
		t.Fatalf("got %q", got)
	}
}

func TestNew_Unknown(t *testing.T) {
	if _, err := New(Options{Format: "yaml"}); err == nil {
		t.Fatal("expected error for unknown format")
	}
}

func TestColorizeJSON(t *testing.T) {
	var plain bytes.Buffer
	data := json.RawMessage(`{"message":"escaped \"quote\" and \\ slash ☃","values":[true,null,-2.5e+3]}`)
	if err := writeJSON(&plain, data, true); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(plain.Bytes(), []byte("\x1b")) {
		t.Fatal("redirected pretty output contains ANSI escapes")
	}
	colored := colorizeJSON(plain.Bytes())
	if !bytes.Contains(colored, []byte("\x1b[38;2;249;38;114m\"message\"")) {
		t.Fatal("expected colored JSON key")
	}
	ansi := regexp.MustCompile(`\x1b\[[0-9;]+m`)
	if got := ansi.ReplaceAll(colored, nil); !bytes.Equal(got, plain.Bytes()) {
		t.Fatalf("highlighting changed JSON: %s", got)
	}
}

func TestLosslessHeaders(t *testing.T) {
	headers := []kgo.RecordHeader{{Key: "a"}, {Key: "b", Value: []byte{}}, {Key: "a", Value: []byte{0xff}}, {Key: "a", Value: []byte("end")}}
	var rec jsonRecord
	rec.setHeaders(headers)
	if got, _ := json.Marshal(rec.Headers); string(got) != `{"a":[null,null,"end"],"b":""}` {
		t.Fatal(string(got))
	}
	if got, _ := json.Marshal(rec.HeaderEntries); string(got) != `[{"key":"a","value_base64":null},{"key":"b","value_base64":""},{"key":"a","value_base64":"/w=="},{"key":"a","value_base64":"ZW5k"}]` {
		t.Fatal(string(got))
	}
	var out bytes.Buffer
	f, _ := New(Options{Headers: true})
	if err := f.WriteRecord(&out, &kgo.Record{Headers: headers}); err != nil || out.String() != "\t[a=,b=,a=\xff,a=end]\n" {
		t.Fatalf("%q %v", out.String(), err)
	}
}

func TestStructuredHeaders(t *testing.T) {
	// A generated descriptor gives the protobuf formatter an empty valid message.
	md := (&descriptorpb.FileDescriptorProto{}).ProtoReflect().Descriptor()
	for _, tc := range []struct {
		f       Formatter
		payload []byte
	}{
		{&jsonFormatter{opts: Options{Headers: true}}, []byte("plain text")},
		{&msgpackFormatter{opts: Options{Headers: true}}, []byte{0x81, 0xa1, 'n', 1}},
		{&protoFormatter{opts: Options{Headers: true}, msgType: dynamicpb.NewMessageType(md)}, nil},
	} {
		r := &kgo.Record{Value: tc.payload, Headers: []kgo.RecordHeader{{Key: "a", Value: []byte("v")}, {Key: "b"}, {Key: "a", Value: []byte{0xff}}}}
		var out bytes.Buffer
		if err := tc.f.WriteRecord(&out, r); err != nil {
			t.Fatal(err)
		}
		var v jsonRecord
		if err := json.Unmarshal(out.Bytes(), &v); err != nil {
			t.Fatal(err)
		}
		if len(v.HeaderEntries) != 3 || v.HeaderEntries[1].Value != nil || !bytes.Equal(v.HeaderEntries[2].Value, []byte{0xff}) || !strings.Contains(out.String(), `"a":["v",null]`) {
			t.Fatal(out.String())
		}
	}
}
