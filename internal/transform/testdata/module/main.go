//go:build wasip1

// Module for the tests. The record key selects what it does.
package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"unsafe"
)

var input, output []byte
var hoard [][]byte

//go:wasmexport kafko_abi_version
func version() uint32 { return 1 }

//go:wasmexport kafko_alloc
func alloc(size uint32) uint32 {
	input = make([]byte, size)
	return uint32(uintptr(unsafe.Pointer(unsafe.SliceData(input))))
}

//go:wasmexport kafko_transform
func transform(_, _ uint32) uint64 {
	has := func(s string) bool { return strings.Contains(string(input), s) }
	reply := func(b string) uint64 {
		output = []byte(b)
		return uint64(uintptr(unsafe.Pointer(unsafe.SliceData(output))))<<32 | uint64(len(output))
	}
	switch {
	case has("loop"):
		for {
		}
	case has("panic"):
		panic("deliberate")
	case has("hoard"):
		for {
			hoard = append(hoard, make([]byte, 1<<20))
		}
	case has("outside"):
		return 0xffff0000_00100000
	case has("short"):
		return reply("\x05\x00\x00\x00ab")
	case has("trailing"):
		return reply(strings.Repeat("\x00", 13))
	case has("headers"):
		return reply(strings.Repeat("\x00", 8) + "\xff\xff\xff\x7f")
	case has("nulls"):
		return reply(strings.Repeat("\xff", 8) + "\x00\x00\x00\x00")
	case has("access"):
		_, readErr := os.ReadFile("/etc/hosts")
		writeErr := os.WriteFile("x", nil, 0o600)
		_, dialErr := net.Dial("tcp", "127.0.0.1:80")
		fmt.Printf("read=%t write=%t dial=%t env=%d args=%d\n", readErr == nil, writeErr == nil, dialErr == nil, len(os.Environ()), len(os.Args))
	}
	return 1
}

func main() {}
