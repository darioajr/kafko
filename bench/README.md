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
- **Produce** reads the same file from stdin for every tool. Each line contains a zero-padded counter and repeated `x` bytes. All tools use `acks=all`, no keys and either no compression or LZ4. Clients choose their own batching and partition distribution. Go keeps idempotence enabled. The LZ4 input compresses well, so repeat with representative data before sizing a deployment.
- **Resources** reports peak resident memory from one additional consume run and executable size plus discoverable non-system libraries, in MiB. The script uses `otool -L` on macOS and `ldd` on Linux. The latter excludes the C runtime. Only benchmark trusted local binaries.
- **Java** includes container exec and JVM startup. The console clients connect from inside the broker container, avoiding host port forwarding. The host cannot measure the JVM's peak RSS this way.

The timer includes startup and shutdown. A single broker with replication factor one does not measure multi-replica acknowledgement latency. On macOS the VM network path can dominate uncompressed throughput. Check the spread across runs before interpreting small differences.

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
