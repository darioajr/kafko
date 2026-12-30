# Kafka CLI benchmarks

[bench.sh](bench.sh) compares the local Go build with [kcat](https://github.com/edenhill/kcat), [kafko-rs](https://github.com/darioajr/kafko-rs) and optionally the Kafka Java console tools. It follows the [kafko-rs benchmark](https://github.com/darioajr/kafko-rs/tree/v0.3.0/bench) with the Go binary managing topics and preloading data.

## Run locally

Use Bash on macOS or Linux with Go, Make, [hyperfine](https://github.com/sharkdp/hyperfine), awk and `/usr/bin/time`. Install Docker or Podman for the local broker. On macOS, start the Podman machine or Docker Desktop first.

```sh
brew install hyperfine kcat             # macOS
# sudo apt install hyperfine kcat time  # Debian/Ubuntu

make kafka-up
make bench
make kafka-down
```

`make kafka-up` starts one disposable Kafka 4.3.1 KRaft broker bound to `127.0.0.1:19092`. Set `CONTAINER_ENGINE`, `KAFKA_IMAGE` or `KAFKA_PORT` to override the defaults. Use the same port for `make bench`. To use an existing plaintext test cluster, skip the container targets and run `BROKERS=host:9092 make bench`. Use an account allowed to create, write, read and delete topics.

The script creates two uniquely named topics (three with `EXTENDED=1`) with replication factor one and deletes them on exit. Allow room for the input files and all produce runs. Kafka may retain deleted logs briefly. Results go to `bench/results/summary.md` with separate Markdown and JSON exports per timed scenario. The results directory is ignored by Git.

## Options

| Variable | Default | Purpose |
|---|---|---|
| `BROKERS` | `127.0.0.1:19092` | Bootstrap address |
| `CONSUME_N` | `1000000` | Records read per run |
| `PRODUCE_N` | `200000` | Records written per run |
| `VALUE_SIZE` | `100` | Value bytes, excluding newline |
| `PARTITIONS` | `3` | Partitions on each topic |
| `RUNS` | `5` | Timed runs after one warm-up per tool and scenario |
| `EXTENDED` | `0` | Set to `1` for startup, headers, JSON and group commits |
| `TOOLS` | `./bin/kafko kcat kafko-rs` | Space-separated executables. Missing tools are skipped. |
| `JVM_CONTAINER` | unset | Add Kafka console clients inside this container |
| `ENGINE` | Docker, otherwise Podman | Engine for the Java clients |
| `JVM_BROKERS` | `$BROKERS` | Bootstrap address inside the container |
| `OUT` | `bench/results` | Report directory |

`make bench` always rebuilds `./bin/kafko`. To compare against an installed release or a local Rust build, pass explicit paths. Use a smaller produce count for releases that wait for each record individually.

```sh
TOOLS="./bin/kafko kafko" PRODUCE_N=20000 RUNS=3 OUT=bench/results/baseline make bench
TOOLS="./bin/kafko kcat ../kafko-rs/target/release/kafko-rs" JVM_CONTAINER=kafko-go-dev-kafka make bench
CONSUME_N=2000000 TOOLS="./bin/kafko kcat" OUT=bench/results/large make bench
```

## What the numbers measure

- **Metadata** includes process startup, connection and cluster discovery. `kcat -L` also lists topics and partitions, so the work differs on clusters with many topics.
- **Consume** reads from the start of one preloaded topic and exits after exactly `CONSUME_N` records. All tools write values to `/dev/null`. This includes decoding and output costs. Interactive rendering and pretty JSON are separate workloads.
- **Produce** reads the same file from stdin for every tool. Each line contains a zero-padded counter and repeated `x` bytes. All tools use `acks=all`, no keys and either no compression or LZ4. Clients choose their own batching and partition distribution. Go keeps idempotence enabled. The LZ4 input compresses unusually well. See [payload sizes and compression](#payload-sizes-and-compression) for more realistic data.
- **Resources** reports peak resident memory from one additional consume run and executable size plus discoverable non-system libraries, in MiB. The script uses `otool -L` on macOS and `ldd` on Linux. The latter excludes the C runtime. Only benchmark trusted local binaries.
- **Java** includes container exec and JVM startup. The console clients connect from inside the broker container, avoiding host port forwarding. The host cannot measure the JVM's peak RSS this way.

The timer includes startup and shutdown. A single broker with replication factor one does not measure multi-replica acknowledgement latency. On macOS the VM network path can dominate uncompressed throughput. Check the spread across runs before interpreting small differences.

## Payload sizes and compression

`make bench-matrix` times production for every combination of value size, codec and kind of data. It is separate from `make bench` because the full set takes several minutes: about seven on the machine below, with three tools. It needs Python 3.9 or later and Go, but not hyperfine.

```sh
make kafka-up
make bench-matrix  # writes bench/results/matrix/matrix.md and matrix.csv
SIZES="1024" CODECS="none zstd" DATA=json make bench-matrix  # a subset
make kafka-down
```

| Variable | Default | Purpose |
|---|---|---|
| `SIZES` | `100 1024 10240 102400` | Value bytes, each at least 100 and a divisor of `INPUT_BYTES` |
| `CODECS` | `none gzip snappy lz4 zstd` | Compression codecs |
| `DATA` | `repeated json random` | Kinds of data |
| `INPUT_BYTES` | `65536000` | Value bytes per run, the same for every size |
| `RUNS` | `3` | Timed runs after one warm-up |
| `TOOLS`, `BROKERS`, `PARTITIONS`, `OUT` | as for `make bench` | `OUT` defaults to `bench/results/matrix` |

- **Data.** `repeated` is the input of `make bench`, a counter followed by `x` bytes. `json` holds compact order events with varied IDs, prices, stores and text. `random` cannot be compressed. A fixed seed makes every input identical between runs, and the report lists the SHA-256 of each.
- **Timing.** Wall time includes process startup. Tools take turns within each round. MB/s is `INPUT_BYTES` in units of 10^6 bytes divided by the mean time.
- **Size** is the space the topic uses on the broker, as a percentage of the value bytes. It includes record and batch overhead, so uncompressed small values exceed 100%. The broker keeps the producer's compression.
- **Checks.** After the warm-up run the script reads the records back and compares every value with the input. At the end it checks the record count.

Each client uses its own default compression level and batching, so the same codec does not mean the same work.

### Results

Measured on 2026-12-30 with an Apple M2 (8 cores, 24 GiB), macOS arm64 and one Kafka 4.3.1 broker in a Podman VM with 6 CPUs and 15 GiB. Go is commit `89f19fc` built with Go 1.26.12, Rust is kafko-rs v0.3.0 and kcat 1.7.0 uses librdkafka 2.16.0. Three timed runs after a warm-up, three partitions, replication factor one and `acks=all`.

JSON values, 65.5 MB per run, mean ± standard deviation:

| Value | Codec | Go ms | kcat ms | Rust ms | Go MB/s | kcat MB/s | Rust MB/s | Go size | kcat size | Rust size |
|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 100 B | none | 543 ± 22 | 526 ± 25 | 596 ± 16 | 121 | 125 | 110 | 110.0% | 110.1% | 110.0% |
| 100 B | gzip | 377 ± 13 | 1550 ± 7 | 1846 ± 85 | 174 | 42 | 36 | 23.1% | 20.9% | 20.8% |
| 100 B | snappy | 302 ± 16 | 314 ± 21 | 240 ± 6 | 217 | 208 | 273 | 36.5% | 35.8% | 36.5% |
| 100 B | lz4 | 270 ± 16 | 287 ± 30 | 645 ± 18 | 242 | 228 | 102 | 34.2% | 39.5% | 30.1% |
| 100 B | zstd | 316 ± 11 | 340 ± 10 | 320 ± 11 | 207 | 193 | 204 | 24.8% | 24.8% | 24.8% |
| 1 KiB | none | 474 ± 7 | 532 ± 55 | 605 ± 115 | 138 | 123 | 108 | 101.0% | 101.0% | 101.0% |
| 1 KiB | gzip | 353 ± 19 | 1138 ± 113 | 1220 ± 128 | 186 | 58 | 54 | 20.5% | 19.0% | 18.9% |
| 1 KiB | snappy | 244 ± 44 | 271 ± 51 | 195 ± 11 | 269 | 242 | 336 | 33.3% | 32.7% | 33.7% |
| 1 KiB | lz4 | 193 ± 6 | 210 ± 10 | 433 ± 7 | 339 | 311 | 151 | 31.2% | 33.0% | 27.0% |
| 1 KiB | zstd | 233 ± 6 | 261 ± 9 | 205 ± 36 | 281 | 251 | 319 | 20.4% | 20.2% | 20.2% |
| 10 KiB | none | 476 ± 18 | 497 ± 33 | 508 ± 32 | 138 | 132 | 129 | 100.1% | 100.1% | 100.1% |
| 10 KiB | gzip | 313 ± 10 | 879 ± 40 | 1365 ± 275 | 209 | 75 | 48 | 19.1% | 17.6% | 17.6% |
| 10 KiB | snappy | 224 ± 5 | 228 ± 34 | 234 ± 45 | 292 | 288 | 280 | 31.7% | 31.2% | 32.1% |
| 10 KiB | lz4 | 195 ± 20 | 186 ± 18 | 408 ± 6 | 336 | 352 | 160 | 29.9% | 31.4% | 25.9% |
| 10 KiB | zstd | 229 ± 8 | 202 ± 28 | 184 ± 16 | 286 | 324 | 356 | 18.9% | 18.7% | 18.7% |
| 100 KiB | none | 462 ± 8 | 455 ± 14 | 529 ± 32 | 142 | 144 | 124 | 100.0% | 100.0% | 100.0% |
| 100 KiB | gzip | 330 ± 7 | 901 ± 29 | 1017 ± 8 | 198 | 73 | 64 | 18.8% | 17.3% | 17.3% |
| 100 KiB | snappy | 227 ± 23 | 196 ± 16 | 200 ± 12 | 289 | 334 | 327 | 31.5% | 30.8% | 31.6% |
| 100 KiB | lz4 | 178 ± 11 | 196 ± 33 | 426 ± 18 | 367 | 335 | 154 | 29.7% | 31.1% | 25.6% |
| 100 KiB | zstd | 235 ± 3 | 186 ± 12 | 179 ± 7 | 279 | 352 | 366 | 18.6% | 18.5% | 18.5% |

Other data with 1 KiB values:

| Data | Codec | Go | kcat | Rust |
|---|---|--:|--:|--:|
| repeated | none | 116 MB/s, 101.0% | 120 MB/s, 101.0% | 123 MB/s, 101.0% |
| repeated | gzip | 677 MB/s, 1.2% | 202 MB/s, 0.9% | 504 MB/s, 0.9% |
| repeated | snappy | 1040 MB/s, 6.3% | 670 MB/s, 5.3% | 1104 MB/s, 5.5% |
| repeated | lz4 | 1461 MB/s, 1.1% | 702 MB/s, 1.3% | 683 MB/s, 1.2% |
| repeated | zstd | 1321 MB/s, 0.5% | 687 MB/s, 0.4% | 1292 MB/s, 0.4% |
| random | none | 125 MB/s, 101.0% | 100 MB/s, 101.0% | 113 MB/s, 101.0% |
| random | gzip | 132 MB/s, 101.0% | 38 MB/s, 100.7% | 46 MB/s, 100.6% |
| random | snappy | 129 MB/s, 101.0% | 120 MB/s, 101.0% | 132 MB/s, 101.0% |
| random | lz4 | 130 MB/s, 101.0% | 119 MB/s, 101.0% | 77 MB/s, 101.0% |
| random | zstd | 120 MB/s, 101.0% | 94 MB/s, 101.0% | 118 MB/s, 101.0% |

[All 180 measurements](matrix-89f19fc.csv) include the individual timings.

- Without compression every result is between 82 and 144 MB/s. The spread between runs is often as large as the difference between clients, and the network path into the VM probably sets the limit.
- For JSON, every codec used by Go beats sending uncompressed data. From 1 KiB up, zstd takes less time than gzip in every client and its output is at most 1.3 percentage points larger.
- Go's gzip is 2.7 to 4.9 times as fast as the other two on JSON but its output is about 8 to 11% larger.
- Go's zstd is slower than both others for 100 KiB JSON values. At 10 KiB the difference is close to the spread. Rust's LZ4 is slower than the others on JSON but its output is smaller.
- Random data gains nothing from compression. With 100-byte random values, gzip and zstd make Go slower.
- The standard deviation is about 5% of the mean for half of the measurements and reaches 50% in one kcat cell. Do not read much into small differences.

## Extended comparison with kafko-rs v0.3.0

Measured on 2026-12-27 using Apple Silicon, macOS arm64, hyperfine 2.0.0 and one Kafka 4.3.1 KRaft broker in Podman. Both Go binaries used Go 1.26.12, `CGO_ENABLED=0` and the standard release flags. The baseline is v0.5.0 (`adc51a7`) and the new build is `87ff7cc`. Rust is v0.3.0 (`0d009ca`, `cargo build --locked --release`). kcat 1.7.0 used librdkafka 2.16.0. One warm-up preceded three timed runs per cell on the same broker. Each topic had three partitions and replication factor one. Values were 100 bytes.

| Wall time in ms, mean ± standard deviation | Go v0.5.0 | Go `87ff7cc` | Rust v0.3.0 | kcat | Java 4.3.1 |
|---|---:|---:|---:|---:|---:|
| Startup | 9.6 ± 1.9 | 7.0 ± 0.8 | 6.2 ± 1.7 | 10.0 ± 0.2 | 963.1 ± 6.7 |
| Metadata | 15.9 ± 0.8 | 12.4 ± 1.1 | 9.0 ± 0.1 | 101.3 ± 5.2 | — |
| Consume 1M | 981.5 ± 180.8 | 1128.1 ± 80.0 | 1134.3 ± 120.1 | 1220.8 ± 181.9 | 5300.0 ± 54.3 |
| Produce 200k | 294.3 ± 11.5 | 367.3 ± 62.0 | 391.0 ± 46.0 | 495.6 ± 3.6 | 2438.2 ± 185.0 |
| Produce 200k with LZ4 | 58.8 ± 1.9 | 57.4 ± 0.9 | 129.5 ± 78.2 | 106.4 ± 18.3 | 1505.3 ± 16.6 |
| Produce 200k with headers | 193.8 ± 4.2 | 199.0 ± 1.8 | 217.5 ± 14.2 | 211.9 ± 7.0 | 1763.2 ± 118.6 |
| Consume 1M as JSON with headers | 1516.1 ± 50.8 | 1471.1 ± 48.0 | 2111.8 ± 84.5 | 5013.2 ± 128.2 | — |
| Consume 1M with group commits | — | 430.5 ± 39.5 | 844.6 ± 115.4 | 671.2 ± 11.3 | 3395.0 ± 75.8 |

| Footprint in MiB | Go v0.5.0 | Go `87ff7cc` | Rust v0.3.0 | kcat | Java |
|---|---:|---:|---:|---:|---:|
| Peak RSS, one extra plain consume run | 30.1 | 30.3 | 14.9 | 25.5 | — |
| Binary plus non-system libraries | 12.2 | 12.4 | 3.3 | 9.7 | — |

See the [three individual timings for each cell](timings-87ff7cc.csv). The Podman VM clock lagged behind the host after suspension. The disposable broker used a 24-hour future timestamp allowance for all clients in this run. The earlier run below used the default tolerance. Compare clients within a run because host conditions changed between runs.

To repeat the comparison, save the standard v0.5.0 build as `/tmp/kafko-before` and put the release build of kafko-rs v0.3.0 on PATH. From the current checkout run the following commands.

```sh
make kafka-up
EXTENDED=1 RUNS=3 TOOLS="/tmp/kafko-before ./bin/kafko kafko-rs kcat" \
  ENGINE=podman JVM_CONTAINER=kafko-go-dev-kafka OUT=bench/results/v03 make bench
make kafka-down
```

- Startup times the version command with no broker request. Java uses `kafka-topics.sh --version`. Dashes mark scenarios without a comparable command or measurement.
- Each header workload uses `a=1`, `b=x`, `a=2` in that order. The Java producer parses a per-line header prefix. Other producers accept command-line headers. Header production uses no compression.
- JSON reads a separate preloaded topic. v0.5.0 loses duplicate values in JSON, the new Go build emits ordered entries and kcat uses its own `-J` schema. Output sizes and work differ.
- Each commit run starts a fresh consumer group. Go and Rust request `--commit` on exit. kcat and Java use their native auto-commit behavior. These timings include joining and leaving the group. They do not establish equivalent delivery guarantees or measure Go's per-fetch `--auto-commit`. Kafka expires unused group metadata according to broker policy.
- kcat's 9.7 MiB includes its 0.1 MiB executable and twelve libraries. RSS is a single observation. Java runs inside the container, so the host-side resource measurements omit it.

### Earlier run before the Go patch and producer shutdown change

Measured on 2026-12-26 using Apple Silicon, macOS arm64, hyperfine 2.0.0 and one Kafka 4.3.1 KRaft broker in Podman. Both Go binaries used Go 1.26.11, `CGO_ENABLED=0` and the standard release flags. The baseline is v0.5.0 (`adc51a7`) and the new build is `39d49d2`. Rust is v0.3.0 (`0d009ca`, `cargo build --locked --release`). kcat 1.7.0 used librdkafka 2.16.0. One warm-up preceded three timed runs per cell on the same broker. Each topic had three partitions and replication factor one. Values were 100 bytes.

| Wall time in ms, mean ± standard deviation | Go v0.5.0 | Go `39d49d2` | Rust v0.3.0 | kcat | Java 4.3.1 |
|---|---:|---:|---:|---:|---:|
| Startup | 7.1 ± 1.7 | 6.6 ± 0.1 | 4.5 ± 0.2 | 8.3 ± 0.4 | 1001.7 ± 21.0 |
| Metadata | 10.4 ± 0.4 | 10.0 ± 0.5 | 7.3 ± 0.7 | 88.4 ± 2.4 | — |
| Consume 1M | 467.2 ± 14.3 | 439.9 ± 4.6 | 445.9 ± 5.1 | 587.3 ± 17.2 | 3810.0 ± 112.4 |
| Produce 200k | 258.5 ± 86.3 | 208.5 ± 4.8 | 192.0 ± 7.8 | 186.9 ± 6.0 | 1829.1 ± 173.7 |
| Produce 200k with LZ4 | 62.5 ± 2.2 | 68.6 ± 4.1 | 83.4 ± 2.3 | 90.8 ± 2.2 | 1525.2 ± 80.7 |
| Produce 200k with headers | 224.6 ± 12.2 | 258.8 ± 32.6 | 243.7 ± 11.1 | 213.7 ± 2.7 | 1880.2 ± 202.0 |
| Consume 1M as JSON with headers | 1537 ± 19 | 1516 ± 31 | 2180 ± 97 | 5516 ± 544 | — |
| Consume 1M with group commits | — | 461.9 ± 8.6 | 842.0 ± 41.3 | 676.9 ± 10.4 | 3380.1 ± 96.1 |

| Footprint in MiB | Go v0.5.0 | Go `39d49d2` | Rust v0.3.0 | kcat | Java |
|---|---:|---:|---:|---:|---:|
| Peak RSS, one extra plain consume run | 32.2 | 31.7 | 16.1 | 25.5 | — |
| Binary plus non-system libraries | 12.2 | 12.4 | 3.3 | 9.7 | — |

Go completed the plain consume and LZ4 workloads in about 25% and 24% less time than kcat. kcat was faster for plain and header-bearing production and used less memory. Compared with v0.5.0, Go's LZ4 and header production means increased. Both Go revisions already batch asynchronously. The baseline's plain production varied widely. Three runs in fixed tool order cannot establish the cause of these differences.

## Historical run with kafko-rs v0.2.0

Apple Silicon, macOS arm64, Go 1.26.11, Kafka 4.3.1 in Podman, hyperfine 2.0.0. One warm-up and five measured runs per tool, 100-byte values, three partitions. The Go column uses a local build of the code in v0.5.0. The Rust column uses the optimized 0.2.0 build. kcat 1.7.0 uses librdkafka 2.16.0.

| Mean wall time ± standard deviation | kafko (Go) | kcat | kafko-rs | Java console |
|---|---:|---:|---:|---:|
| Metadata | 7.4 ± 0.2 ms | 85.9 ± 1.3 ms | 6.0 ± 0.4 ms | — |
| Consume 1,000,000 | 421.3 ± 7.7 ms | 534.8 ± 11.9 ms | 425.0 ± 9.4 ms | 3350.7 ± 251.6 ms |
| Produce 200,000 | 172.6 ± 8.7 ms | 172.4 ± 3.3 ms | 175.5 ± 4.1 ms | 1423.6 ± 41.5 ms |
| Produce 200,000 with LZ4 | 56.0 ± 1.5 ms | 86.3 ± 1.2 ms | 72.8 ± 1.6 ms | 1433.4 ± 35.6 ms |

The Go build consumed about 2.37 million records/s and produced 3.57 million records/s with LZ4. It took 21% less time to consume and 35% less time to produce with LZ4 than kcat. Uncompressed produce times were within 0.2 ms of each other, well inside run-to-run variation.

| Footprint | kafko (Go) | kcat | kafko-rs |
|---|---:|---:|---:|
| Peak RSS consuming 1,000,000 | 30.7 MiB | 24.6 MiB | 15.7 MiB |
| Binary plus non-system libraries | 12.2 MiB | 9.7 MiB | 3.3 MiB |

With 2,000,000 records the Go consumer reached 32.0 MiB peak RSS. It requests up to 1 MiB per fetch and reuses up to four decoded batches. Kafka can return an oversized first batch, and compressed batches can expand substantially. These measurements describe this workload only.

## Historical comparison of v0.4.1 and v0.5.0

A separate run compared the local v0.5.0 build with v0.4.1 (`a8be2ed`), both compiled with `make build` and Go 1.26.11. This run used 20,000 records per produce command, 1,000,000 per consume command, three timed runs and one warm-up. The smaller write workload keeps the synchronous baseline practical.

| Scenario | v0.4.1 | v0.5.0 |
|---|---:|---:|
| Metadata | 14.3 ± 0.3 ms | 6.9 ± 0.4 ms |
| Consume 1M | 2130.0 ± 67.9 ms | 421.9 ± 8.1 ms |
| Produce 20k | 3698.0 ± 29.0 ms | 33.7 ± 2.7 ms |
| Produce 20k with LZ4 | 3686.1 ± 50.1 ms | 20.4 ± 0.5 ms |
| Peak RSS consuming 1M | 53.0 MiB | 33.8 MiB |
| Executable | 16.5 MiB | 12.2 MiB |

The previous producer waited for a broker response per line. Batching lets input, encoding and requests overlap. The consumer now formats records directly from each fetch and flushes buffered output before polling again. A JSON-specific highlighter removes the cost of loading unrelated lexers and styles at startup.
