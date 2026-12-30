package transform

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/twmb/franz-go/pkg/kgo"
)

func build(t *testing.T, dir string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "module.wasm")
	cmd := exec.Command("go", "build", "-buildmode=c-shared", "-o", out, dir)
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0", "GOFLAGS=")
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, msg)
	}
	return out
}

func TestFailures(t *testing.T) {
	t.Parallel()
	path := build(t, "./testdata/module")
	// Compiling the module takes long under the race detector.
	cache := wazero.NewCompilationCache()
	defer cache.Close(context.Background())
	for _, tc := range []struct{ value, want string }{
		{"loop", "ran longer than 5s"},
		{"panic", "unreachable"},
		{"hoard", "unreachable"},
		{"outside", "outside the module's memory"},
		{"short", "ends too early"},
		{"trailing", "1 bytes follow it"},
		{"headers", "headers do not fit"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			var output bytes.Buffer
			m, err := load(t.Context(), path, &output, 32<<20, 5*time.Second, cache)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			r := &kgo.Record{Topic: "orders", Partition: 2, Offset: 7, Value: []byte(tc.value)}
			_, err = m.Apply(r)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.HasPrefix(err.Error(), "transform orders/2@7: ") || strings.Contains(err.Error(), "\n") {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if string(r.Value) != tc.value {
				t.Fatal("a failed module changed the record")
			}
			if tc.value == "panic" && !strings.Contains(output.String(), "deliberate") {
				t.Fatalf("the panic message is missing: %q", output.String())
			}
			// A module that was stopped must not run again.
			if tc.value == "loop" {
				if _, err := m.Apply(&kgo.Record{}); err == nil {
					t.Fatal("the module kept running")
				}
			}
		})
	}
}

func TestModuleIsIsolated(t *testing.T) {
	t.Setenv("KAFKO_SASL_PASSWORD", "secret")
	var output bytes.Buffer
	m, err := Load(t.Context(), build(t, "./testdata/module"), &output, DefaultTimeLimit)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	r := &kgo.Record{Value: []byte("access")}
	if keep, err := m.Apply(r); err != nil || !keep || string(r.Value) != "access" {
		t.Fatal(keep, err, r)
	}
	if got := output.String(); got != "read=false write=false dial=false env=0 args=0\n" {
		t.Fatal(got)
	}
	r = &kgo.Record{Key: []byte("k"), Value: []byte("nulls"), Headers: []kgo.RecordHeader{{Key: "h"}}}
	if keep, err := m.Apply(r); err != nil || !keep || r.Key != nil || r.Value != nil || r.Headers != nil {
		t.Fatal(keep, err, r)
	}
}

func TestExample(t *testing.T) {
	t.Parallel()
	m, err := Load(context.Background(), build(t, "../../examples/transform"), os.Stderr, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	headers := []kgo.RecordHeader{{Key: "a", Value: []byte{0xff}}, {Key: "a"}, {Key: "", Value: []byte{}}}
	for _, tc := range []struct {
		value, want string
		keep        bool
	}{
		{`{"id":12345678901234567890,"email":"a@b.c"}`, `{"email":"***","id":12345678901234567890}`, true},
		{`{"id":1,"test":true}`, "", false},
		{`{"id": 1}`, `{"id": 1}`, true},
		{"\x00\xff", "\x00\xff", true},
		{`{"email":"` + strings.Repeat("x", 3<<20) + `"}`, `{"email":"***"}`, true},
	} {
		r := &kgo.Record{Topic: "orders", Key: []byte{}, Value: []byte(tc.value), Headers: headers}
		keep, err := m.Apply(r)
		if err != nil || keep != tc.keep {
			t.Fatalf("%.40q: keep %t, error %v", tc.value, keep, err)
		}
		if !keep {
			continue
		}
		want := headers
		if tc.want != tc.value {
			want = append(headers[:3:3], kgo.RecordHeader{Key: "masked", Value: []byte("email")})
		}
		if string(r.Value) != tc.want || r.Key == nil || !reflect.DeepEqual(r.Headers, want) {
			t.Fatalf("got %.80q %q %v", r.Value, r.Key, r.Headers)
		}
	}
	// A tombstone stays null.
	r := &kgo.Record{Key: []byte("k")}
	if keep, err := m.Apply(r); err != nil || !keep || r.Value != nil {
		t.Fatal(keep, err, r)
	}
}

// module assembles a small module. Bodies are WebAssembly instructions.
func module(version byte, exports ...string) []byte {
	section := func(id byte, body ...byte) []byte { return append([]byte{id, byte(len(body))}, body...) }
	b := []byte("\x00asm\x01\x00\x00\x00")
	b = append(b, section(1, 3, 0x60, 0, 1, 0x7f, 0x60, 1, 0x7f, 1, 0x7f, 0x60, 2, 0x7f, 0x7f, 1, 0x7e)...)
	b = append(b, section(3, 3, 0, 1, 2)...)
	b = append(b, section(5, 1, 0, 1)...)
	list := []byte{byte(len(exports))}
	for _, name := range exports {
		index, kind := map[string]byte{"kafko_alloc": 1, "kafko_transform": 2}[name], byte(0)
		if name == "memory" {
			kind = 2
		}
		list = append(append(append(list, byte(len(name))), name...), kind, index)
	}
	b = append(b, section(7, list...)...)
	return append(b, section(10, 3, 4, 0, 0x41, version, 0x0b, 4, 0, 0x41, 0, 0x0b, 4, 0, 0x42, 0, 0x0b)...)
}

func TestLoadRejects(t *testing.T) {
	all := []string{"kafko_abi_version", "kafko_alloc", "kafko_transform", "memory"}
	for _, tc := range []struct {
		name string
		code []byte
		want string
	}{
		{"not wasm", []byte("hello"), "invalid magic number"},
		{"version", module(2, all...), "interface version 2"},
		{"function", module(1, all[0], all[1], all[3]), "does not export kafko_transform"},
		{"memory", module(1, all[:3]...), "does not export its memory"},
	} {
		path := filepath.Join(t.TempDir(), "m.wasm")
		if err := os.WriteFile(path, tc.code, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(t.Context(), path, os.Stderr, DefaultTimeLimit); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v", tc.name, err)
		}
	}
	// Address zero is not a buffer.
	path := filepath.Join(t.TempDir(), "m.wasm")
	if err := os.WriteFile(path, module(1, all...), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(t.Context(), path, os.Stderr, DefaultTimeLimit)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := m.Apply(&kgo.Record{}); err == nil || !strings.Contains(err.Error(), "no room") {
		t.Fatal(err)
	}
}
