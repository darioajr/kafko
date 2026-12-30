package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The replies follow Apicurio Registry 3.4.1. Content and versions are numbered
// separately: global ID 5 is the order, and content ID 5 is another schema.
// tests/apicurio covers the real server and Java serializers.
func apicurioRegistry(t *testing.T) *fakeRegistry {
	order := json.RawMessage(`{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"]},{"name":"total","type":"Money"}]}`)
	money := json.RawMessage(`{"type":"record","name":"Money","namespace":"shop","fields":[{"name":"cents","type":"long"}]}`)
	refs := json.RawMessage(`[{"artifactId":"shop.Money","version":"1","name":"shop.Money"}]`)
	none := json.RawMessage(`[]`)
	const base = "/apis/registry/v3"
	return newFakeRegistry(t, map[string]any{
		base + "/ids/contentIds/3":                                          order,
		base + "/ids/contentIds/3/references":                               refs,
		base + "/ids/globalIds/5":                                           order,
		base + "/ids/globalIds/5/references":                                refs,
		base + "/ids/contentIds/5":                                          json.RawMessage(`"bytes"`),
		base + "/ids/contentIds/5/references":                               none,
		base + "/groups/default/artifacts/shop.Money/versions/1/content":    money,
		base + "/groups/default/artifacts/shop.Money/versions/1/references": none,
	})
}

func TestCLI_ApicurioAvro(t *testing.T) {
	const payload, want = "\x0e\x02\x04hi\xc6\x01", `"value":{"id":7,"note":"hi","total":{"cents":99}}`
	id := func(kind, value, encoding string) []kgo.RecordHeader {
		return []kgo.RecordHeader{{Key: "apicurio.value.encoding", Value: []byte(encoding)}, {Key: "apicurio.value." + kind, Value: []byte(value)}}
	}
	for name, tc := range map[string]struct {
		record *kgo.Record
		flags  []string
		path   string
		want   string // expected error
	}{
		"4-byte content":  {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x03" + payload)}},
		"4-byte global":   {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x05" + payload)}, flags: []string{"--schema-id-type", "global"}},
		"8-byte content":  {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x00\x00\x00\x00\x03" + payload)}, flags: []string{"--schema-id-type", "content"}},
		"8-byte global":   {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x00\x00\x00\x00\x05" + payload)}, flags: []string{"--schema-id-type", "global"}},
		"content header":  {record: &kgo.Record{Value: []byte(payload), Headers: id("contentId", "\x00\x00\x00\x00\x00\x00\x00\x03", "BINARY")}},
		"global header":   {record: &kgo.Record{Value: []byte(payload), Headers: id("globalId", "\x00\x00\x00\x00\x00\x00\x00\x05", "BINARY")}, flags: []string{"--schema-id-type", "content"}},
		"JSON encoding":   {record: &kgo.Record{Value: []byte(`{"id":7,"note":{"string":"hi"},"total":{"cents":99}}`), Headers: id("contentId", "\x00\x00\x00\x00\x00\x00\x00\x03", "JSON")}},
		"8-byte unknown":  {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x00\x00\x00\x00\x03" + payload)}, want: "set --schema-id-type"},
		"unknown ID":      {record: &kgo.Record{Value: []byte("\x00\x00\x00\x00\x09" + payload)}, want: "schema ID 9: HTTP 404"},
		"short header":    {record: &kgo.Record{Value: []byte(payload), Headers: id("globalId", "\x05", "BINARY")}, want: "is not an 8-byte ID"},
		"global, ccompat": {record: &kgo.Record{Value: []byte(payload), Headers: id("globalId", "\x00\x00\x00\x00\x00\x00\x00\x05", "BINARY")}, path: "/apis/ccompat/v7", want: "global schema IDs need the Apicurio API"},
	} {
		t.Run(name, func(t *testing.T) {
			reg := apicurioRegistry(t)
			addrs := newKfakeCluster(t, "orders").ListenAddrs()
			produceRaw(t, addrs, tc.record)
			if tc.path == "" {
				tc.path = "/apis/registry/v3"
			}
			args := append([]string{"consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro", "--schema-registry", reg.URL + tc.path}, tc.flags...)
			out, _, err := runCLI(t, addrs, "", args...)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("got %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil || !strings.Contains(out, want) {
				t.Fatalf("%v %s", err, out)
			}
		})
	}
}

func TestCLI_ApicurioValidation(t *testing.T) {
	t.Setenv("KAFKO_CONFIG_DIR", t.TempDir())
	const native, ccompat = "http://localhost/apis/registry/v3/", "http://localhost/apis/ccompat/v7"
	for want, args := range map[string][]string{
		"invalid schema ID type": {"consume", "-t", "orders", "-f", "avro", "--schema-registry", native, "--schema-id-type", "x"},
		"need the Apicurio API":  {"consume", "-t", "orders", "-f", "avro", "--schema-registry", ccompat, "--schema-id-type", "global"},
		"/apis/ccompat/v7":       {"produce", "-t", "orders", "-f", "avro", "--schema-registry", native},
	} {
		if _, _, err := runCLI(t, []string{"127.0.0.1:1"}, "", args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}

func TestCLI_ApicurioProfile(t *testing.T) {
	reg := apicurioRegistry(t)
	dir := t.TempDir()
	config := "default_profile = \"a\"\n[profiles.a]\nschema_registry_url = \"" + reg.URL + "/apis/registry/v3\"\nschema_registry_id_type = \"global\"\n"
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	produceRaw(t, addrs, &kgo.Record{Value: []byte("\x00\x00\x00\x00\x05\x0e\x02\x04hi\xc6\x01")})
	out, _, err := runCLI(t, addrs, "", "--config-dir", dir, "consume", "-t", "orders", "--from-beginning", "-n", "1", "-f", "avro")
	if err != nil || !strings.Contains(out, `"cents":99`) {
		t.Fatalf("%v %s", err, out)
	}
}
