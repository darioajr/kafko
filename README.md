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
| Output formats | raw, JSON | raw, JSON (pretty + colored), hex, base64, **MessagePack**, **Protobuf**, **Avro** |
| Interactive mode | — | **TUI** (bubbletea) |
| Auth | SASL, TLS | TLS, mTLS, PLAIN, SCRAM, OAUTHBEARER, AWS MSK IAM, enterprise OIDC and GSSAPI |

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

See the [step-by-step tutorial](docs/tutorial.md) for a disposable local broker, offset checks, authentication and interoperability tests. Build from the checkout for features added after v0.5.0.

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
| `--timestamp-ms`, `--timestamp` | current time | Apply a nonnegative Unix timestamp in milliseconds to every line. Zero is the Unix epoch. Check [broker timestamp and retention policies](docs/tutorial.md#replay-with-an-explicit-creation-time). |
| `--linger-ms` | `5` | Wait up to this many milliseconds for more records. Valid range is 0 to 60000. |
| `--batch-size` | `1000000` | Maximum encoded bytes per partition batch before compression, including overhead. Minimum 512. A single oversized record fails. |
| `--delivery-timeout` | `0` | Give up on records not delivered within this time, such as `30s`. Zero [retries without limit](#connection-failures). Minimum 1s. |
| `--acks` | `all` | Wait for all in-sync replicas and use idempotent writes. `leader` and `none` disable idempotence. With `none` the broker sends no acknowledgement. |
| `--compression` | `none` | Also accepts `lz4`, `snappy`, `gzip` and `zstd`. |

With `--acks all` on modern Kafka, the producer can keep up to five requests in flight per broker while preserving order within each partition. Keys select partitions by hash. Unkeyed records use sticky partitioning. The producer applies backpressure at 50,000 queued records or 64 MiB of record data. A failed read still flushes previously submitted records. On Ctrl+C or SIGTERM the producer stops taking input and allows up to ten seconds for outstanding deliveries. An interrupted command reports a failure even when all submitted records were delivered, as stdin may still contain unread lines. Delivery failures return a nonzero exit status and a partial count. Check that count before replaying an input file.

`consume` reuses decoded batches, buffers redirected output and flushes after each fetch so a live pipe receives sparse events promptly. `-n N` stops at exactly N messages, even partway through a batch. Pretty output honors `NO_COLOR`.

---

## Diagnostics

Add `-v` to any command to log client activity to stderr, including connections, authentication, retries, rebalances and registry requests. Record contents, passwords and tokens are not logged. Topic names, group names and broker addresses are.

```sh
kafko -v topics list
kafko consume -t orders -G reader -v 2> kafko.log
kafko tui -v 2> kafko.log                              # the TUI needs stderr redirected
```

### Connection failures

`consume` and `produce` print a message to stderr when they cannot connect to a broker, then keep retrying. They print it again only after a connection has succeeded in between.

If the broker rejects the credentials before the first successful connection, the command stops with an error. Later rejections are retried, so a long-running command can pick up a rotated token.

To stop waiting for a broker, set a limit when producing. The command then fails and prints how many records were delivered.

```sh
kafko produce -t events --delivery-timeout 30s < events.jsonl
```

A record that timed out may still have reached the broker if the connection was lost before the reply. Producing it again can create a duplicate.

### Run summary

`consume` and `produce` accept `--stats text` or `--stats json` to print a summary to stderr at exit, including after an error or Ctrl+C.

```sh
kafko produce -t events --stats json < events.jsonl
```

| Field | Meaning |
|---|---|
| `records`, `bytes` | Records printed or delivered, and the size of their keys and values |
| `elapsed_ms`, `records_per_second`, `bytes_per_second` | Time since the command started, including connecting and waiting for records |
| `errors` | Failed fetches, records that could not be printed or records that were not delivered |
| `failed_requests`, `failed_connections` | Network and authentication failures, including ones that a retry recovered from |

---

## Consumer groups and lag

```sh
# On a fresh group, print one record and commit its next offset
kafko consume -t orders -G reader --from-beginning -n 1 --commit
kafko groups describe reader

# Resume and checkpoint after each flushed fetch
kafko consume -t orders -G reader --auto-commit
```

By default, even `-G` alone leaves offsets unchanged. Choose either `--commit` on controlled exit (including Ctrl+C and SIGTERM) or `--auto-commit` during consumption. Both require `-G` and reject a pinned partition. Only records written and flushed successfully are eligible. Output failures and partition loss can lead to replay. [See the restart example and failure semantics](docs/tutorial.md#stop-midway-through-a-batch-and-resume).

`groups describe` reads members and shows `TOPIC`, `PARTITION`, `CURRENT-OFFSET`, `LOG-END-OFFSET` and `LAG` for assigned or committed partitions. A dash means unavailable, for example before a group's first commit.

### Reset or delete a group

Stop the group's consumers first. `reset-offsets` refuses to change an active group. It shows the planned change and applies it only with `--execute`.

```sh
kafko groups reset-offsets reader -t orders --to-earliest
kafko groups reset-offsets reader -t orders --to-time 2026-12-01T00:00:00Z --execute
kafko groups reset-offsets reader -t orders -p 0 --to-offset 1234 --execute
kafko groups reset-offsets reader --all-topics --to-latest --execute   # skip the backlog
kafko groups delete old-reader
```

`--to-time` selects the first record at or after that time, or the end of a partition that has none. `--to-offset` must be within the available range of every selected partition. `groups delete` takes effect immediately.

---

## Copy topics between clusters

`kafko tap` copies topics continuously from one [profile](#profiles) to another. The destination topics must exist.

```sh
kafko -c local topics create orders -p 12
kafko tap --from staging --to local -t orders -G orders-to-local
```

Keys, values, headers, timestamps and the order within each partition are preserved. Progress is stored in the source group given by `-G`. Stop with Ctrl+C and run the same command to continue.

**Delivery.** Offsets are committed on the source only after the destination acknowledges every record of a batch. Records are never skipped by a failure, but a crash, a rebalance or a failed batch can copy some of them again. When the destination is unreachable, tap waits and retries. When it rejects a record, tap stops with an error and leaves the offsets of that batch unchanged. If tap is killed instead of stopped with Ctrl+C, Kafka keeps its partitions assigned for up to 45 seconds, so a new run may wait that long before it continues.

**Groups.** Use a different group for each copy. Two taps in one group share the partitions, which is useful for the same destination but leaves each copy incomplete for different ones. A new group starts at the oldest available record. To copy only new records, set the starting point first:

```sh
kafko -c staging groups reset-offsets orders-to-local -t orders --to-latest --execute
```

**Partitions.** Partition numbers stay the same by default, so the destination needs at least as many partitions as the source. If it has more, the extra ones stay empty. With `--partitioning key`, tap chooses the partition by key hash instead and accepts any count. Records with the same key stay in order if they share a source partition. Records without a key can change order.

**Credentials.** Connection flags such as `-b` are not accepted, because they would apply to both clusters. If a profile has no password, tap reads `KAFKO_FROM_SASL_PASSWORD` or `KAFKO_TO_SASL_PASSWORD`, then `KAFKO_SASL_PASSWORD`.

**Limits**

- Offsets on the destination differ from the source, and consumer groups and topic settings are not copied.
- Aborted transactions are skipped. Transaction boundaries are not kept.
- If the destination topic uses `message.timestamp.type=LogAppendTime`, the broker replaces the timestamps.
- Records deleted by retention before tap reads them are not copied.
- Do not run taps in both directions on the same topic. Each would copy the other's records forever.

---

## Transform records with WebAssembly

`consume` and `tap` can run a WebAssembly module on every record. The module changes the key, value and headers, drops the record or passes it on. Unlike a text pipe, it sees headers, null values and binary data.

The [example module](examples/transform/main.go) drops test orders and hides email addresses. It builds with the standard Go toolchain:

```sh
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o mask.wasm ./examples/transform

kafko consume -t orders --from-beginning --transform mask.wasm
kafko tap --from prod --to staging -t orders -G masked-orders --transform mask.wasm
```

- **Isolation.** A module has no access to files, the network, environment variables or arguments. What it prints goes to stderr.
- **Limits.** A module can use 128 MiB of memory and five seconds per record.
- **Failures.** If the module crashes or exceeds a limit, kafko stops with an error that names the record. The offset of that record is not committed, and `tap` copies nothing of the current batch. A restart meets the same record again, so a module should drop or pass on records it cannot handle.
- **Speed.** The checks behind the time limit make a module several times slower. For a module you trust, `--transform-timeout 0` removes them.

See [writing modules](docs/transforms.md) for the interface, other languages and measurements.

---

## Topic settings and partitions

```sh
kafko topics config orders                                  # settings changed on this topic, --all for the rest
kafko topics config orders --set retention.ms=86400000 --set cleanup.policy=compact,delete
kafko topics config orders --unset retention.ms             # return to the default

kafko topics set-partitions orders 12                       # check only
kafko topics set-partitions orders 12 --execute
```

Setting changes take effect immediately. Kafka cannot remove partitions, and adding them can send new records to a different partition than earlier records with the same key.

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
kafko -c msk topics list
```

See [examples/config.toml](examples/config.toml) for mTLS, OAuth, OIDC, Kerberos and FIPS profiles. The CLI and TUI share connection settings. Nonempty CLI strings override profile strings. TLS switches can also enable options set to false in a profile.

---

## Commands

```text
kafko consume    # tail topics
kafko produce    # publish from stdin
kafko tap        # copy topics between clusters
kafko topics     # list / describe / create / delete / config / set-partitions
kafko groups     # list / describe / reset-offsets / delete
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
| `proto` | Decode Protobuf with a Schema Registry (`--schema-registry`) or a descriptor file (`--proto-file`, `--proto-message`) |
| `avro` | Decode Avro with schemas from a Confluent-compatible Schema Registry or Apicurio Registry (`--schema-registry`) |

### Repeated headers

```sh
echo hello | kafko produce -t orders -H a=1 -H b=x -H a=2
kafko consume -t orders --from-beginning -H -f json
```

Raw output preserves wire order. JSON, MessagePack, Protobuf and Avro render `"headers":{"a":["1","2"],"b":"x"}`. Repetition or invalid UTF-8 also adds ordered `header_entries` with base64 bytes. [See null, empty and binary examples](docs/tutorial.md#follow-a-record-through-a-local-broker).

### Protobuf with a Schema Registry

```sh
kafko consume -t orders -f proto --schema-registry http://localhost:8081
```

Each record names its schema and message, including nested messages. Imports come from the schema references. The standard `google/protobuf` files and the `confluent` ones are built in. A `google/type` import must be registered as a reference, which Confluent serializers skip by default. Connection settings are the same as for [Avro](#avro-with-a-schema-registry). Keys are printed as text.

### Protobuf with a descriptor file

`--proto-file` takes precedence over a registry and expects values without a registry header.


Generate a descriptor set:

```sh
protoc --include_imports --descriptor_set_out=order.desc order.proto
```

Then:

```sh
kafko consume -t orders -f proto \
  --proto-file=order.desc --proto-message=com.example.Order --pretty
```

### Avro with Apicurio Registry

The registry URL selects the API:

| URL ends in | Reads |
|---|---|
| `/apis/ccompat/v7` | Content IDs. Also used by `produce -f avro` |
| `/apis/registry/v3` or `/apis/registry/v2` | Content IDs and global IDs |

```sh
kafko consume -t orders -f avro --schema-registry http://localhost:8080/apis/registry/v3
```

A content ID and a global ID with the same number can be different schemas. When the ID is in a record header, the header says which one it is. When it is in front of the payload, the record does not say, so match `apicurio.registry.use-id` of the serializer with `--schema-id-type content` or `global`, or with `schema_registry_id_type` in the profile:

- 4-byte IDs are read as content IDs unless you set the type. This is the Apicurio 3 default.
- 8-byte IDs require the type. Apicurio 2 serializers write 8-byte global IDs by default.

Tested with these Java serializers:

| Serializer | Registry | Settings |
|---|---|---|
| 3.4.0 | 3.4.1 | defaults, `use-id=globalId`, `headers.enabled=true` with both ID types, `avro.encoding=JSON` with headers, `Legacy8ByteIdHandler`, schema references |
| 2.6.13.Final | 2.6.13.Final | defaults, `use-id=contentId`, `headers.enabled=true` |

Only Avro works with Apicurio's own framing and API. For Protobuf, use a Confluent serializer with the `ccompat` URL.

### JSON Schema records

`-f json` removes the registry header from keys and values and prints the JSON. It needs no registry and does not validate against the schema. A bare number with a header is still printed as a string, because an Avro or Protobuf payload can look the same.

### Avro with a Schema Registry

```sh
# Read records in the Confluent wire format
kafko consume -t orders -f avro --schema-registry http://localhost:8081

# Write one JSON value per line using the latest version of orders-value
echo '{"id":1}' | kafko produce -t orders -f avro --schema-registry http://localhost:8081
```

`consume` fetches each schema once per run, including its references. Add `--avro-key` when keys are Avro too. A record that cannot be decoded stops the command.

For Avro and Protobuf, the schema ID or GUID can also come from the `__value_schema_id` and `__key_schema_id` record headers that newer serializers write.

Values follow the Avro JSON encoding with unions written without a type wrapper. Bytes and decimals appear as escaped strings, and timestamps as numbers. `produce` accepts the same form, and also plain numbers for decimals.

`produce` never registers schemas. Choose another subject with `--schema-subject` or an exact schema with `--schema-id`. Keys are sent as plain bytes and empty values as tombstones. An invalid line stops the command after earlier lines are delivered.

Set `schema_registry_url`, `schema_registry_username` and `schema_registry_ca_file` in a profile to avoid repeating the flags. Provide the secret in `KAFKO_SCHEMA_REGISTRY_PASSWORD`, or use `KAFKO_SCHEMA_REGISTRY_TOKEN` for bearer authentication. Credentials require HTTPS unless the registry runs on the local machine. Broker certificates are never sent to the registry.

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

# Inject KAFKO_SASL_PASSWORD before either SASL command
# SASL/PLAIN
kafko consume \
  --tls --sasl-mechanism=PLAIN --sasl-username=app -t orders

# SASL/SCRAM-SHA-512
kafko consume \
  --tls --sasl-mechanism=SCRAM-SHA-512 --sasl-username=app -t orders
```

### Amazon MSK with IAM

```sh
kafko --tls --sasl-mechanism AWS_MSK_IAM \
  -b b-1.example.abc123.c2.kafka.us-east-1.amazonaws.com:9098 topics list
```

Credentials come from the default AWS chain: environment variables, shared profiles including SSO and assumed roles, web identity (EKS), and container or instance roles. Choose a shared profile with `--aws-profile` or `aws_profile` in the kafko profile. Temporary credentials are renewed during long sessions. If no credentials are found, the command stops at once.

> **Not yet tested against a real MSK cluster.** Automated tests cover credential loading, renewal and sign-in to a simulated broker, which does not validate the signature. SSO and EC2 instance roles have not been tested either. If you use this with MSK, please [report how it went](https://github.com/darioajr/kafko/issues/9).

- Use the IAM bootstrap brokers, on port 9098 inside the VPC or 9198 for public access.
- The region is read from the broker host name. For a custom DNS name, set `AWS_REGION`.
- The IAM identity needs `kafka-cluster:Connect` plus permissions for the topics and groups it uses. See the [MSK policy actions](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html).

---

## Build options

| Target | Binary | Local image | Authentication |
|---|---|---|---|
| `make build` | `bin/kafko` | `make docker`, scratch | TLS, mTLS, PLAIN, SCRAM, bearer tokens and AWS MSK IAM |
| `make enterprise` | `bin/kafko-enterprise` | `make docker-ubi`, UBI 9 Minimal | Standard plus OIDC client credentials and Kerberos V5 |

Both builds use `CGO_ENABLED=0`. Both require verified TLS for OAUTHBEARER. Use `KAFKO_OAUTH_TOKEN` or a mounted token file. For OIDC inject `KAFKO_OAUTH_CLIENT_SECRET` and configure the client ID with `--sasl-username`.

```sh
kafko --tls --sasl-mechanism OAUTHBEARER --oauth-token-file /run/secrets/token topics list
bin/kafko-enterprise -c oidc topics list
bin/kafko-enterprise -c kerberos tui
```

`--tls-fips` requires verified TLS and an active frozen Go cryptographic module. The enterprise target builds with `GOFIPS140=certified` by default. Neither image uses the distribution's OpenSSL backend. Validate the deployment against its security policy. See [authentication examples and FIPS limits](docs/tutorial.md#choose-a-build).

---

## Docker

The standard image is built `FROM scratch` with CA roots and a non-root user — nothing else.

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

The table compares three clients on one Kafka 4.3.1 broker in Podman on macOS arm64. Timings varied across runs, especially for uncompressed data.

| Scenario | Go `87ff7cc` | kcat 1.7.0 | kafko-rs 0.3.0 |
|---|---:|---:|---:|
| Metadata | 12.4 ms | 101.3 ms | 9.0 ms |
| Consume 1M | 1128.1 ms | 1220.8 ms | 1134.3 ms |
| Produce 200k | 367.3 ms | 495.6 ms | 391.0 ms |
| Produce 200k with LZ4 | 57.4 ms | 106.4 ms | 129.5 ms |
| Produce 200k with headers | 199.0 ms | 211.9 ms | 217.5 ms |
| Peak RSS during consume | 30.3 MiB | 25.5 MiB | 14.9 MiB |

Mean of three timed runs after a warm-up with three partitions, 100-byte values and `acks=all`. RSS comes from a separate run. See the [benchmark guide](bench/README.md#extended-comparison-with-kafko-rs-v030) for variability, v0.5.0 and Java comparisons, startup, JSON and commits. It also covers [payload sizes and compression](bench/README.md#payload-sizes-and-compression) and [three brokers](bench/README.md#three-brokers), including sustained load while one broker restarts.

```sh
make kafka-up
EXTENDED=1 make bench  # writes bench/results/summary.md and per-scenario JSON
make bench-matrix      # value sizes from 100 B to 100 KiB, five codecs, three kinds of data
make kafka-down

make cluster-up
make bench-cluster     # the same suite with three brokers and replication factor three
make bench-load        # sustained load while one broker restarts
make cluster-down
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

Requires Go 1.26.12+.

---

## Roadmap

- [x] Avro via Confluent Schema Registry
- [x] Avro via Apicurio Registry
- [x] OAUTHBEARER with token rotation and enterprise OIDC
- [x] AWS MSK IAM
- [x] WebAssembly transforms on records
- [x] `kafko tap` — durable replicator between clusters
- [ ] Web UI (`kafko serve`) sharing the same engine

---

## Contributing

PRs welcome — see [CONTRIBUTING.md](CONTRIBUTING.md). By participating in this project you agree to abide by the [Code of Conduct](CODE_OF_CONDUCT.md).

Release history is tracked in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE) © Dario Alves Junior

Licenses of bundled dependencies are in [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).

[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko.svg?type=large)](https://app.fossa.com/projects/git%2Bgithub.com%2Fdarioajr%2Fkafko?ref=badge_large)

---

*Inspired by [`kcat`](https://github.com/edenhill/kcat). Powered by [`franz-go`](https://github.com/twmb/franz-go), [`cobra`](https://github.com/spf13/cobra), and [`bubbletea`](https://github.com/charmbracelet/bubbletea).*
