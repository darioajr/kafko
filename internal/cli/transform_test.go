package cli

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/darioajr/kafko/internal/transform"
	"github.com/twmb/franz-go/pkg/kgo"
)

func wasmModule(t *testing.T, dir string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "m.wasm")
	cmd := exec.Command("go", "build", "-buildmode=c-shared", "-o", out, dir)
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0", "GOFLAGS=")
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, msg)
	}
	return out
}

func TestConsumeTransform(t *testing.T) {
	addrs := newKfakeCluster(t, "orders").ListenAddrs()
	in := `{"email":"a@b.c"}` + "\n" + `{"id":2}` + "\n" + `{"test":true}` + "\n"
	if _, _, err := runCLI(t, addrs, in, "produce", "-t", "orders", "-p", "0"); err != nil {
		t.Fatal(err)
	}
	module := wasmModule(t, "../../examples/transform")
	out, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "-G", "g", "--from-beginning", "--auto-commit", "-n", "2", "-H", "--transform", module)
	if err != nil || out != "{\"email\":\"***\"}\t[masked=email]\n{\"id\":2}\n" {
		t.Fatalf("%q %v", out, err)
	}
	if got := committed(t, addrs, "g"); got != 2 {
		t.Fatalf("committed %d", got)
	}
	// The limit counts printed records, and dropped ones are committed.
	if _, _, err := runCLI(t, addrs, `{"id":4}`+"\n", "produce", "-t", "orders", "-p", "0"); err != nil {
		t.Fatal(err)
	}
	out, _, err = runCLI(t, addrs, "", "consume", "-t", "orders", "-G", "g", "--auto-commit", "-n", "1", "--transform", module)
	if err != nil || out != "{\"id\":4}\n" {
		t.Fatalf("%q %v", out, err)
	}
	if got := committed(t, addrs, "g"); got != 4 {
		t.Fatalf("committed %d", got)
	}
	if _, _, err := runCLI(t, addrs, "", "consume", "-t", "orders", "--transform", "missing.wasm"); err == nil {
		t.Fatal("a missing module was accepted")
	}
	for _, args := range []string{"--transform-timeout 1s", "--transform-timeout=-1s --transform m.wasm"} {
		if _, _, err := runCLI(t, addrs, "", append([]string{"consume", "-t", "orders"}, strings.Fields(args)...)...); err == nil || !strings.Contains(err.Error(), "--transform-timeout") {
			t.Fatalf("%s: %v", args, err)
		}
	}
}

func TestTap_Transform(t *testing.T) {
	e := newTapEnv(t, 2, 2)
	e.produce(e.src,
		&kgo.Record{Value: []byte(`{"email":"a@b.c"}`), Key: []byte("k")},
		&kgo.Record{Value: []byte(`{"test":true}`)},
		&kgo.Record{Partition: 1, Value: []byte(`{"test":true}`)})
	stop, _ := e.start("--transform", wasmModule(t, "../../examples/transform"))
	// Partition 1 is committed although nothing of it was copied.
	e.waitCommitted(map[int32]int64{0: 2, 1: 1})
	if _, err := stop(); err != nil {
		t.Fatal(err)
	}
	got := e.offsets(e.dst, false)
	if got[0] != 1 || got[1] != 0 {
		t.Fatal(got)
	}
	r := e.read(e.dst, 1)[0][0]
	if string(r.Value) != `{"email":"***"}` || string(r.Key) != "k" || len(r.Headers) != 1 {
		t.Fatal(r)
	}
}

func TestTransformStopsOnSignal(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: []kgo.FetchPartition{{Records: []*kgo.Record{{}}}}}}}}
	if err := transformFetches(ctx, &transform.Module{}, fetches); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// A failing module must leave the batch uncopied and uncommitted.
func TestTap_TransformFails(t *testing.T) {
	e := newTapEnv(t, 1, 1)
	e.produce(e.src, &kgo.Record{Value: []byte("fine")}, &kgo.Record{Value: []byte("panic")})
	stop, done := e.start("--transform", wasmModule(t, "../transform/testdata/module"))
	<-done
	if _, err := stop(); err == nil || !strings.Contains(err.Error(), "orders/0@1") {
		t.Fatal(err)
	}
	if got := e.offsets(e.dst, false); got[0] != 0 {
		t.Fatal(got)
	}
	if got := e.offsets(e.src, true); len(got) != 0 {
		t.Fatal(got)
	}
}
