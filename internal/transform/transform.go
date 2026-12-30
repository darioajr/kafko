// Package transform runs a WebAssembly module on Kafka records.
//
// docs/transforms.md describes the interface between kafko and a module.
package transform

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// Version of the interface, which a module returns from kafko_abi_version.
	Version = 1

	// DefaultTimeLimit applies to the start of a module and to each record.
	DefaultTimeLimit = 5 * time.Second

	memoryLimit = 128 << 20

	pageSize = 64 << 10

	// Results of kafko_transform that are not the location of a record.
	resultDrop = 0
	resultKeep = 1
)

// Module is a loaded module. It handles one record at a time.
type Module struct {
	runtime   wazero.Runtime
	memory    api.Memory
	alloc     api.Function
	transform api.Function
	timeLimit time.Duration
	input     []byte
}

// Load compiles and starts the module at path. Everything it prints goes to
// output. It gets no files, network, environment variables or arguments.
//
// Without a limit the module runs several times as fast, because the runtime
// leaves out the checks that can interrupt it. A module that never returns then
// blocks the whole process, including the garbage collector.
func Load(ctx context.Context, path string, output io.Writer, limit time.Duration) (*Module, error) {
	return load(ctx, path, output, memoryLimit, limit, nil)
}

func load(ctx context.Context, path string, output io.Writer, memory uint32, limit time.Duration, cache wazero.CompilationCache) (_ *Module, err error) {
	code, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("transform: %w", err)
	}
	config := wazero.NewRuntimeConfig().WithMemoryLimitPages(memory / pageSize).WithCloseOnContextDone(limit > 0)
	if cache != nil {
		config = config.WithCompilationCache(cache)
	}
	m := &Module{timeLimit: limit, runtime: wazero.NewRuntimeWithConfig(ctx, config)}
	defer func() {
		if err != nil {
			m.Close()
			err = fmt.Errorf("transform %s: %w", path, err)
		}
	}()
	// Compilers for general languages expect WASI even in modules that never
	// use it. Without a file system configuration it cannot open anything.
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, m.runtime); err != nil {
		return nil, err
	}
	compiled, err := m.runtime.CompileModule(ctx, code)
	if err != nil {
		return nil, brief(err)
	}
	if err := check(compiled); err != nil {
		return nil, err
	}
	startCtx, cancel := m.limited(ctx)
	defer cancel()
	instance, err := m.runtime.InstantiateModule(startCtx, compiled, wazero.NewModuleConfig().
		WithStartFunctions("_initialize").
		WithStdout(output).WithStderr(output).
		WithSysWalltime().WithSysNanotime().WithRandSource(rand.Reader))
	if err != nil {
		return nil, m.explain(err)
	}
	m.memory = instance.Memory()
	m.alloc = instance.ExportedFunction("kafko_alloc")
	m.transform = instance.ExportedFunction("kafko_transform")
	version, err := instance.ExportedFunction("kafko_abi_version").Call(startCtx)
	if err != nil {
		return nil, m.explain(err)
	}
	if v := api.DecodeU32(version[0]); v != Version {
		return nil, fmt.Errorf("the module uses interface version %d, this kafko supports version %d", v, Version)
	}
	return m, nil
}

// check finds missing exports before any code of the module runs.
func check(m wazero.CompiledModule) error {
	i32, i64 := api.ValueTypeI32, api.ValueTypeI64
	functions := m.ExportedFunctions()
	for _, want := range []struct {
		name            string
		params, results []api.ValueType
	}{
		{"kafko_abi_version", nil, []api.ValueType{i32}},
		{"kafko_alloc", []api.ValueType{i32}, []api.ValueType{i32}},
		{"kafko_transform", []api.ValueType{i32, i32}, []api.ValueType{i64}},
	} {
		f, ok := functions[want.name]
		if !ok {
			return fmt.Errorf("the module does not export %s", want.name)
		}
		if !bytes.Equal(f.ParamTypes(), want.params) || !bytes.Equal(f.ResultTypes(), want.results) {
			return fmt.Errorf("the module exports %s with the wrong parameters or result", want.name)
		}
	}
	if len(m.ExportedMemories()) == 0 {
		return errors.New("the module does not export its memory")
	}
	return nil
}

// Close releases the module. It accepts a nil module.
func (m *Module) Close() {
	if m != nil {
		_ = m.runtime.Close(context.Background())
	}
}

// Apply runs the module on r and replaces its key, value and headers. It
// returns false if the module drops the record. After an error the module
// cannot be used again.
func (m *Module) Apply(r *kgo.Record) (bool, error) {
	keep, err := m.apply(r)
	if err != nil {
		return false, fmt.Errorf("transform %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	return keep, nil
}

func (m *Module) apply(r *kgo.Record) (bool, error) {
	// A signal does not interrupt a record. The time limit bounds the wait.
	ctx, cancel := m.limited(context.Background())
	defer cancel()
	m.input = appendRecord(m.input[:0], r)
	size := uint64(len(m.input))
	if size > memoryLimit {
		return false, fmt.Errorf("the record needs %d bytes, more than the memory limit", size)
	}
	res, err := m.alloc.Call(ctx, size)
	if err != nil {
		return false, m.explain(err)
	}
	ptr := api.DecodeU32(res[0])
	if ptr == 0 || !m.memory.Write(ptr, m.input) {
		return false, fmt.Errorf("kafko_alloc returned no room for %d bytes", size)
	}
	res, err = m.transform.Call(ctx, uint64(ptr), size)
	if err != nil {
		return false, m.explain(err)
	}
	switch res[0] {
	case resultDrop:
		return false, nil
	case resultKeep:
		return true, nil
	}
	view, ok := m.memory.Read(uint32(res[0]>>32), uint32(res[0]))
	if !ok || res[0]>>32 == 0 {
		return false, errors.New("kafko_transform returned a location outside the module's memory")
	}
	// The module reuses its memory for the next record.
	if err := readRecord(bytes.Clone(view), r); err != nil {
		return false, fmt.Errorf("kafko_transform returned an invalid record: %w", err)
	}
	return true, nil
}

func (m *Module) limited(ctx context.Context) (context.Context, context.CancelFunc) {
	if m.timeLimit == 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, m.timeLimit)
}

func (m *Module) explain(err error) error {
	var exit *sys.ExitError
	if errors.As(err, &exit) {
		if exit.ExitCode() == sys.ExitCodeDeadlineExceeded {
			return fmt.Errorf("the module ran longer than %v", m.timeLimit)
		}
		return fmt.Errorf("the module exited with status %d", exit.ExitCode())
	}
	return brief(err)
}

// brief removes the WebAssembly stack trace.
func brief(err error) error {
	line, _, more := strings.Cut(err.Error(), "\n")
	if !more {
		return err
	}
	return errors.New(line)
}

func appendRecord(b []byte, r *kgo.Record) []byte {
	b = appendBytes(b, []byte(r.Topic), false)
	b = binary.LittleEndian.AppendUint32(b, uint32(r.Partition))
	b = binary.LittleEndian.AppendUint64(b, uint64(r.Offset))
	b = binary.LittleEndian.AppendUint64(b, uint64(r.Timestamp.UnixMilli()))
	b = appendBytes(b, r.Key, r.Key == nil)
	b = appendBytes(b, r.Value, r.Value == nil)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(r.Headers)))
	for _, h := range r.Headers {
		b = appendBytes(b, []byte(h.Key), false)
		b = appendBytes(b, h.Value, h.Value == nil)
	}
	return b
}

func appendBytes(b, v []byte, null bool) []byte {
	if null {
		return binary.LittleEndian.AppendUint32(b, ^uint32(0))
	}
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(v))), v...)
}

// readRecord sets the key, value and headers of r, which keep pointing into b.
func readRecord(b []byte, r *kgo.Record) error {
	d := decoder{rest: b}
	key, value := d.bytes(), d.bytes()
	count := d.uint32()
	// Every header takes at least eight bytes, so a wrong count cannot
	// reserve much memory.
	if uint64(count)*8 > uint64(len(d.rest)) {
		return fmt.Errorf("%d headers do not fit", count)
	}
	var headers []kgo.RecordHeader
	if count > 0 {
		headers = make([]kgo.RecordHeader, count)
	}
	for i := range headers {
		headers[i] = kgo.RecordHeader{Key: string(d.bytes()), Value: d.bytes()}
	}
	if d.short {
		return errors.New("it ends too early")
	}
	if len(d.rest) > 0 {
		return fmt.Errorf("%d bytes follow it", len(d.rest))
	}
	r.Key, r.Value, r.Headers = key, value, headers
	return nil
}

type decoder struct {
	rest  []byte
	short bool
}

func (d *decoder) take(n uint32) []byte {
	if uint64(n) > uint64(len(d.rest)) {
		d.short, d.rest = true, nil
		return nil
	}
	b := d.rest[:n:n]
	d.rest = d.rest[n:]
	return b
}

func (d *decoder) uint32() uint32 {
	if b := d.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

// bytes returns nil for null and an empty slice for an empty field.
func (d *decoder) bytes() []byte {
	n := d.uint32()
	if n == ^uint32(0) {
		return nil
	}
	return d.take(n)
}
