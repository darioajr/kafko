# Kafka CLI benchmarks

[bench.sh](bench.sh) compares the local Go build with [kcat](https://github.com/edenhill/kcat), [kafko-rs](https://github.com/darioajr/kafko-rs) and optionally the Kafka Java console tools. It follows the [kafko-rs benchmark](https://github.com/darioajr/kafko-rs/tree/v0.2.0/bench) with the Go binary managing topics and preloading data.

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

The script creates two uniquely named topics with replication factor one and deletes them on exit. Allow room for the input files and all produce runs. Kafka may retain deleted logs briefly. Results go to `bench/results/summary.md` with separate Markdown and JSON exports per timed scenario. The results directory is ignored by Git.

## Options

| Variable | Default | Purpose |
|---|---|---|
| `BROKERS` | `127.0.0.1:19092` | Bootstrap address |
| `CONSUME_N` | `1000000` | Records read per run |
| `PRODUCE_N` | `200000` | Records written per run |
| `VALUE_SIZE` | `100` | Value bytes, excluding newline |
| `PARTITIONS` | `3` | Partitions on each topic |
| `RUNS` | `5` | Timed runs after one warm-up per tool and scenario |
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

## Reference run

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

## Before and after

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
