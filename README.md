<p align="center">
  <img src="docs/kafko-logo.png" alt="kafko" width="320">
</p>

<h1 align="center">kafko</h1>

<p align="center"><em>speak Kafka from your terminal</em></p>

A modern, container-friendly Kafka CLI written in Go. Produce, consume, and inspect Kafka topics with a Unix pipe philosophy. **No JVM. No librdkafka.** A single static binary runs in a `FROM scratch` image.

**Build**
[![CI](https://github.com/darioajr/kafko/actions/workflows/ci.yaml/badge.svg)](https://github.com/darioajr/kafko/actions/workflows/ci.yaml)
[![Release](https://github.com/darioajr/kafko/actions/workflows/release.yaml/badge.svg)](https://github.com/darioajr/kafko/actions/workflows/release.yaml)

**Release & Containers**
[![GitHub Release](https://img.shields.io/github/v/release/darioajr/kafko?style=flat&logo=github)](https://github.com/darioajr/kafko/releases/latest)
[![Docker Hub](https://img.shields.io/docker/v/darioajr/kafko?sort=semver&logo=docker&label=Docker%20Hub)](https://hub.docker.com/r/darioajr/kafko)
[![Docker Pulls](https://img.shields.io/docker/pulls/darioajr/kafko?logo=docker)](https://hub.docker.com/r/darioajr/kafko)
[![Docker Image Size](https://img.shields.io/docker/image-size/darioajr/kafko?sort=semver&logo=docker)](https://hub.docker.com/r/darioajr/kafko)
[![GHCR](https://img.shields.io/github/v/release/darioajr/kafko?sort=semver&logo=github&label=ghcr.io)](https://github.com/darioajr/kafko/pkgs/container/kafko)
[![Quay.io](https://img.shields.io/github/v/release/darioajr/kafko?sort=semver&logo=redhat&label=quay.io)](https://quay.io/repository/darioajr/kafko)

**Code**
[![Go Version](https://img.shields.io/github/go-mod/go-version/darioajr/kafko?logo=go)](go.mod)
[![Go Report](https://goreportcard.com/badge/github.com/darioajr/kafko)](https://goreportcard.com/report/github.com/darioajr/kafko)
[![Codecov](https://img.shields.io/codecov/c/github/darioajr/kafko?logo=codecov)](https://codecov.io/gh/darioajr/kafko)

**License**
[![License](https://img.shields.io/github/license/darioajr/kafko)](LICENSE)
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko.svg?type=shield)](https://app.fossa.com/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko?ref=badge_shield)
---

## Why kafko?

`kcat` (formerly `kafkacat`) is the de-facto Kafka swiss army knife — but it's written in C and depends on `librdkafka`. That makes static builds painful and Docker images bloated. **kafko** is a clean-slate rewrite around [`franz-go`](https://github.com/twmb/franz-go), a pure Go Kafka client.

| | kcat | kafko |
|---|---|---|
| Language | C | Go |
| Kafka client | librdkafka (C) | franz-go (pure Go) |
| Static binary | hard | trivial (`CGO_ENABLED=0`) |
| Docker image | ~80 MB | `FROM scratch` |
| Cross-compile | painful | `GOOS=linux GOARCH=arm64 go build` |
| Config profiles | `-F` file | TOML profiles (`~/.config/kafko/config.toml`) |
| Output formats | raw, JSON | raw, JSON (pretty + colored), hex, base64, **MessagePack**, **Protobuf** |
| Interactive mode | — | **TUI** (bubbletea) |
| Auth | SASL, TLS | SASL (PLAIN / SCRAM 256/512), TLS, mTLS |

---

## Install

### Homebrew (macOS / Linux)

```sh
brew install darioajr/tap/kafko
```

### Linux packages (.deb / .rpm / .apk)

Native packages for `linux/amd64` and `linux/arm64` are attached to every [release](https://github.com/darioajr/kafko/releases). Replace `<ver>` with the release version (e.g. `0.5.0`) and `<arch>` with `amd64` or `arm64`.

```sh
# Debian / Ubuntu
curl -LO https://github.com/darioajr/kafko/releases/latest/download/kafko_<ver>_linux_<arch>.deb
sudo dpkg -i kafko_*.deb

# RHEL / Fedora / Rocky / Alma
sudo rpm -i https://github.com/darioajr/kafko/releases/latest/download/kafko_<ver>_linux_<arch>.rpm

# Alpine
curl -LO https://github.com/darioajr/kafko/releases/latest/download/kafko_<ver>_linux_<arch>.apk
sudo apk add --allow-untrusted kafko_*.apk

# Arch / Manjaro
curl -LO https://github.com/darioajr/kafko/releases/latest/download/kafko_<ver>_linux_<arch>.pkg.tar.zst
sudo pacman -U kafko_*.pkg.tar.zst
```

The binary lands at `/usr/bin/kafko`; docs at `/usr/share/doc/kafko/`.

### Go

```sh
go install github.com/darioajr/kafko/cmd/kafko@latest
```

### Docker

Multi-arch images (`linux/amd64`, `linux/arm64`) are published on every release to **three registries** — pick whichever your environment trusts:

```sh
docker run --rm -it ghcr.io/darioajr/kafko:latest    --help   # GitHub Container Registry
docker run --rm -it docker.io/darioajr/kafko:latest  --help   # Docker Hub
docker run --rm -it quay.io/darioajr/kafko:latest    --help   # Quay.io
```

### Pre-built binaries

Grab the archive for your OS/arch from the [releases page](https://github.com/darioajr/kafko/releases). Each release ships:

| OS      | amd64 | arm64 |
|---------|:-----:|:-----:|
| Linux   |   ✓   |   ✓   |
| macOS   |   ✓   |   ✓   |
| Windows |   ✓   |   ✓   |

---

## Quick start

```sh
# tail a topic from the latest offset
kafko consume -b localhost:9092 -t orders

# from the beginning, JSON pretty-printed and colorized
kafko consume -b localhost:9092 -t orders --from-beginning -f json --pretty

# pipe-friendly: 100 messages then quit, key + value separated by tab
kafko consume -b localhost:9092 -t orders -K -n 100 | head

# produce from stdin (one record per line)
echo '{"id":1,"total":42.0}' | kafko produce -b localhost:9092 -t orders

# produce with key extracted by separator and a header
echo "user-1:hello" | kafko produce -b localhost:9092 -t greetings -K --key-separator=":" -H source=cli
```

---

## Streaming and batching

`produce` reads complete lines from stdin while [franz-go](https://github.com/twmb/franz-go) batches records per partition. Full batches go out immediately. EOF flushes the last partial batch. The command waits for delivery callbacks before printing its count on stderr.

```sh
# Bulk load, using the default batching settings
kafko produce -b localhost:9092 -t events --compression lz4 < events.jsonl

# Send sparse input without waiting to fill a batch
kafko produce -b localhost:9092 -t events --linger-ms 0

# Set the per-partition batch limit and force partition 2
kafko produce -b localhost:9092 -t events -p 2 --batch-size 262144 < events.jsonl
```

| Option | Default | Effect |
|---|---|---|
| `--linger-ms` | `5` | Wait up to this many milliseconds for more records. Valid range is 0 to 60000. |
| `--batch-size` | `1000000` | Maximum encoded bytes per partition batch before compression, including overhead. Minimum 512. A single oversized record fails. |
| `--acks` | `all` | Wait for all in-sync replicas and use idempotent writes. `leader` and `none` disable idempotence. With `none` the broker sends no acknowledgement. |
| `--compression` | `none` | Also accepts `lz4`, `snappy`, `gzip` and `zstd`. |

With `--acks all` on modern Kafka, the producer can keep up to five requests in flight per broker while preserving order within each partition. Keys select partitions by hash. Unkeyed records use sticky partitioning. The producer applies backpressure at 50,000 queued records or 64 MiB of record data. A failed read still flushes previously submitted records. Delivery failures return a nonzero exit status and a partial count. Check that count before replaying an input file.

`consume` reuses decoded batches, buffers redirected output and flushes after each fetch so a live pipe receives sparse events promptly. `-n N` stops at exactly N messages, even partway through a batch. Pretty output honors `NO_COLOR`.

---

## Profiles

Drop a TOML file at `$XDG_CONFIG_HOME/kafko/config.toml` (default `~/.config/kafko/config.toml`):

```toml
default_profile = "local"

[profiles.local]
brokers = ["localhost:9092"]

[profiles.staging]
brokers = ["kafka.staging.internal:9093"]
tls = true
sasl_mechanism = "SCRAM-SHA-512"
sasl_username  = "kafko"
# password via env: KAFKO_SASL_PASSWORD

[profiles.msk]
brokers = ["b-1.msk.amazonaws.com:9094"]
tls = true
sasl_mechanism = "SCRAM-SHA-512"
sasl_username = "app"
```

Then:

```sh
kafko -c staging consume -t orders
KAFKO_SASL_PASSWORD=… kafko -c msk topics list
```

CLI flags always win over profile values.

---

## Commands

```text
kafko consume    # tail topics
kafko produce    # publish from stdin
kafko topics     # list / describe / create / delete
kafko groups     # list / describe consumer groups
kafko metadata   # cluster + broker info
kafko tui        # interactive browser
kafko version
```

Run `kafko <cmd> --help` for the full flag set.

---

## Output formats

| Format | Description |
|---|---|
| `raw` (default) | Value bytes, optional key + tab + value, headers in `[k=v,…]` |
| `json` | Newline-delimited JSON. Add `--pretty` for indent + ANSI colors on terminals |
| `hex` | Hex-encoded value (and key with `-K`) |
| `base64` | Base64-encoded value (and key with `-K`) |
| `msgpack` | Decode MessagePack and render as JSON |
| `proto` | Decode Protobuf via descriptor file (`--proto-file`, `--proto-message`) |

### Protobuf example

Generate a descriptor set:

```sh
protoc --include_imports --descriptor_set_out=order.desc order.proto
```

Then:

```sh
kafko consume -t orders -f proto \
  --proto-file=order.desc --proto-message=com.example.Order --pretty
```

---

## TUI mode

```sh
kafko tui
```

* Lists topics with partition counts.
* `enter` to tail a topic.
* `/` to filter messages by substring (key or value).
* `c` clears the buffer, `esc` returns to topic list.
* `q` / `ctrl+c` quits.

---

## Authentication

```sh
# TLS (CA only)
kafko consume --tls --tls-ca=ca.pem -t orders

# mTLS
kafko consume --tls --tls-ca=ca.pem --tls-cert=client.pem --tls-key=client.key -t orders

# SASL/PLAIN
KAFKO_SASL_PASSWORD=secret kafko consume \
  --tls --sasl-mechanism=PLAIN --sasl-username=app -t orders

# SASL/SCRAM-SHA-512
KAFKO_SASL_PASSWORD=secret kafko consume \
  --tls --sasl-mechanism=SCRAM-SHA-512 --sasl-username=app -t orders
```

---

## Docker

The image is built `FROM scratch` with CA roots and a non-root user — nothing else.

```sh
docker run --rm -it --network=host ghcr.io/darioajr/kafko:latest \
  consume -b localhost:9092 -t orders --from-beginning -n 10
```

To bake a profile in:

```sh
docker run --rm -it \
  -v $HOME/.config/kafko:/home/nonroot/.config/kafko:ro \
  -e XDG_CONFIG_HOME=/home/nonroot/.config \
  ghcr.io/darioajr/kafko:latest -c staging topics list
```

---

## Benchmarks

On a single Kafka 4.3.1 broker in Podman on macOS arm64, kafko took **21% less time to consume** and **35% less time to produce with LZ4** than kcat. Uncompressed produce times were effectively tied. The Go consumer used more memory.

| Scenario | kafko 0.5.0 (Go) | kcat 1.7.0 | kafko-rs 0.2.0 |
|---|---:|---:|---:|
| Metadata | 7.4 ms | 85.9 ms | 6.0 ms |
| Consume 1M | 421.3 ms | 534.8 ms | 425.0 ms |
| Produce 200k | 172.6 ms | 172.4 ms | 175.5 ms |
| Produce 200k with LZ4 | 56.0 ms | 86.3 ms | 72.8 ms |
| Peak RSS during consume | 30.7 MiB | 24.6 MiB | 15.7 MiB |

Mean of five timed runs after a warm-up, with three partitions, 100-byte values and `acks=all`. RSS comes from a separate run. See the [benchmark guide](bench/README.md) for prerequisites, variance, Java results and the comparison with the previous Go version.

```sh
make kafka-up
make bench       # writes bench/results/summary.md and per-scenario JSON
make kafka-down
```

---

## Building from source

```sh
git clone https://github.com/darioajr/kafko.git
cd kafko
make build      # ./bin/kafko
make test       # unit tests with race detector
make snapshot   # goreleaser local cross-build (linux/darwin/windows × amd64/arm64)
```

Requires Go 1.26.11+.

---

## Roadmap

- [ ] Avro decoder via Confluent Schema Registry
- [ ] Avro decoder via Apicurio Schema Registry
- [ ] OAUTHBEARER (incl. AWS MSK IAM)
- [ ] Plugin pipeline (WASM transforms on records)
- [x] `kafko tap` — durable replicator between clusters
- [ ] Web UI (`kafko serve`) sharing the same engine

---

## Contributing

PRs welcome — see [CONTRIBUTING.md](CONTRIBUTING.md). By participating in this project you agree to abide by the [Code of Conduct](CODE_OF_CONDUCT.md).

Release history is tracked in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE) © Dario Alves Junior

[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko.svg?type=large)](https://app.fossa.com/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko?ref=badge_large)

---

*Inspired by [`kcat`](https://github.com/edenhill/kcat). Powered by [`franz-go`](https://github.com/twmb/franz-go), [`cobra`](https://github.com/spf13/cobra), and [`bubbletea`](https://github.com/charmbracelet/bubbletea).*
