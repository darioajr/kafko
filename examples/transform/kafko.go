//go:build wasip1

package main

// This file implements the kafko side of a module, interface version 1. Copy it
// unchanged into your own module and write a transform function next to it.
// docs/transforms.md describes the interface.

import (
	"encoding/binary"
	"unsafe"
)

// Record is one Kafka record. A nil Key or Value is null in Kafka. Changes to
// Topic, Partition, Offset and Timestamp have no effect.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64 // Unix milliseconds
	Key       []byte
	Value     []byte
	Headers   []Header
}

type Header struct {
	Key   string
	Value []byte
}

type Action int

const (
	Drop    Action = iota // do not pass the record on
	Keep                  // pass it on as it was, ignoring any changes
	Replace               // pass on the changed key, value and headers
)

// kafko reads and writes these buffers. Keeping them here stops the garbage
// collector from reusing them between calls.
var input, output []byte

//go:wasmexport kafko_abi_version
func abiVersion() uint32 { return 1 }

//go:wasmexport kafko_alloc
func alloc(size uint32) uint32 {
	if uint32(cap(input)) < size {
		input = make([]byte, size)
	}
	input = input[:size]
	return address(input)
}

//go:wasmexport kafko_transform
func run(_, _ uint32) uint64 {
	r := decode(input)
	switch transform(&r) {
	case Drop:
		return 0
	case Keep:
		return 1
	}
	output = encode(output[:0], &r)
	return uint64(address(output))<<32 | uint64(len(output))
}

func main() {}

func address(b []byte) uint32 { return uint32(uintptr(unsafe.Pointer(unsafe.SliceData(b)))) }

func decode(b []byte) Record {
	number := func() uint32 {
		n := binary.LittleEndian.Uint32(b)
		b = b[4:]
		return n
	}
	long := func() int64 {
		n := binary.LittleEndian.Uint64(b)
		b = b[8:]
		return int64(n)
	}
	field := func() []byte {
		n := number()
		if n == ^uint32(0) {
			return nil
		}
		f := b[:n:n]
		b = b[n:]
		return f
	}
	r := Record{Topic: string(field()), Partition: int32(number()), Offset: long(), Timestamp: long(), Key: field(), Value: field()}
	r.Headers = make([]Header, number())
	for i := range r.Headers {
		r.Headers[i] = Header{Key: string(field()), Value: field()}
	}
	return r
}

func encode(b []byte, r *Record) []byte {
	field := func(f []byte, null bool) {
		if null {
			b = binary.LittleEndian.AppendUint32(b, ^uint32(0))
			return
		}
		b = append(binary.LittleEndian.AppendUint32(b, uint32(len(f))), f...)
	}
	field(r.Key, r.Key == nil)
	field(r.Value, r.Value == nil)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(r.Headers)))
	for _, h := range r.Headers {
		field([]byte(h.Key), false)
		field(h.Value, h.Value == nil)
	}
	return b
}
