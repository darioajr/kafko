# Writing transform modules

`kafko consume` and `kafko tap` run a WebAssembly module on each record with `--transform module.wasm`. This page describes how to write one.

## In Go

Copy [kafko.go](../examples/transform/kafko.go) from the example unchanged. It implements the interface below. Then write one function next to it:

```go
//go:build wasip1

package main

func transform(r *Record) Action {
	if len(r.Value) == 0 {
		return Drop
	}
	r.Headers = append(r.Headers, Header{Key: "source", Value: []byte(r.Topic)})
	return Replace
}
```

Build it with Go 1.24 or later:

```sh
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o module.wasm .
```

`Drop` removes the record, `Keep` passes it on as it was and `Replace` passes on the changed key, value and headers. Topic, partition, offset and timestamp are for reading only. A nil key or value is null in Kafka, which is different from an empty one.

## Behaviour

- **One instance.** kafko loads the module once and calls it for one record at a time, in order within each partition. Global variables keep their values between records but not between runs. A record can come again after a restart or rebalance.
- **Content.** The module sees the bytes as stored in Kafka, before `--format` decodes them. A value in Avro or Protobuf with a registry header still has that header.
- **`consume`.** `-n` counts printed records. With `--commit` or `--auto-commit`, dropped records count as done.
- **`tap`.** The partition stays the same by default even if the key changes. With `--partitioning key`, the new key decides. The destination timestamp is always the original one.
- **Failure.** A crash, an invalid result or an exceeded limit stops kafko. Records before the failed one can already be printed by `consume`. `tap` transforms a whole batch (up to 5000 records) before it sends any of it.
- **Output.** Standard output and standard error of the module both go to kafko's stderr. Use them for debugging. Be careful with record contents in logs.

## Limits

| | Limit |
|---|---|
| Memory | 128 MiB |
| Time for the start and for each record | 5 seconds, `--transform-timeout` changes it |
| Files, network, environment, arguments | none |
| Clock and random numbers | available |

With `--transform-timeout 0` the module cannot be interrupted. If it never returns, kafko does not react to Ctrl+C and has to be killed with `kill -9`. Use this only for modules you trust.

## Interface version 1

The interface needs no imports from kafko, so any language that compiles to WebAssembly can implement it. A module may import WASI preview 1 (`wasi_snapshot_preview1`), as many compilers require. No other imports are available. If the module exports `_initialize`, kafko calls it once at the start. Programs that only have a `_start` function do not work.

The module exports its memory and three functions:

| Export | Type | Purpose |
|---|---|---|
| `memory` | memory | |
| `kafko_abi_version` | `() -> i32` | Returns 1 |
| `kafko_alloc` | `(size: i32) -> i32` | Returns the address of a buffer with `size` bytes, never 0 |
| `kafko_transform` | `(address: i32, size: i32) -> i64` | Handles the record in that buffer |

For each record kafko calls `kafko_alloc`, writes the record to the buffer and calls `kafko_transform`. The module can use the same buffer every time. The result of `kafko_transform` is one of:

| Result | Meaning |
|---|---|
| 0 | Drop the record |
| 1 | Pass it on unchanged |
| `address << 32 \| size` | Replace key, value and headers with the output record at that address |

The output record must stay valid until the next call of `kafko_alloc`.

All numbers are little-endian. A `bytes` field is a 32-bit length followed by that many bytes. The length `0xFFFFFFFF` means null and has no bytes after it.

| Field | Type | Input | Output |
|---|---|:-:|:-:|
| topic | bytes | yes | |
| partition | i32 | yes | |
| offset | i64 | yes | |
| timestamp, Unix milliseconds | i64 | yes | |
| key | bytes or null | yes | yes |
| value | bytes or null | yes | yes |
| number of headers | u32 | yes | yes |
| for each header: name | bytes | yes | yes |
| for each header: value | bytes or null | yes | yes |

kafko refuses a module that reports another version. A future version of the interface will get a new number.

## Speed

Measured on 2026-12-30 on an Apple M2 with the example module, one local Kafka 4.3.1 broker in a Podman VM and JSON values of about 60 bytes. `consume` read 100,000 records with standard output discarded:

| | Time |
|---|--:|
| No module | 0.04 s |
| Example module, `--transform-timeout 0` | 3.4 s |
| Example module, default limit | 12.4 s |

Loading the module takes about 0.7 seconds of that. Most of the rest is JSON decoding and encoding inside the module, so other modules can differ a lot.

Without `--transform` the feature costs nothing measurable. Reading a million records took 154 to 163 ms before it was added and 156 to 159 ms after. The kafko binary grew by about 2.6 MB.
