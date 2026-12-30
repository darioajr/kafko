# Working with Kafka records and consumer groups

## Follow a record through a local broker

Run these commands from the checkout with Docker or Podman. Use a fresh broker for the offset examples. The commands share a single partition so each value has a predictable offset.

```sh
make kafka-up
export PATH="$PWD/bin:$PATH"
export BROKERS=127.0.0.1:19092
kafko -b "$BROKERS" topics create orders -p 1
seq 1 100 | kafko -b "$BROKERS" produce -t orders --compression lz4 \
  -H a=1 -H b=x -H a=2
kafko -b "$BROKERS" consume -t orders --from-beginning -n 1 -H -f json
```

The first record has value `1` and offset `0`. Its header fields look like this.

```json
{
  "headers": {"a": ["1", "2"], "b": "x"},
  "header_entries": [
    {"key": "a", "value_base64": "MQ=="},
    {"key": "b", "value_base64": "eA=="},
    {"key": "a", "value_base64": "Mg=="}
  ]
}
```

Repeat `-H key=value` on the producer in wire order. `-H key=` sends an empty value. On the consumer, `-H` enables headers. The default raw format appends a tab and `[a=1,b=x,a=2]`. It writes the original bytes directly, so delimiters can be ambiguous and null looks empty.

JSON, MessagePack and Protobuf output share the same JSON envelope. A unique UTF-8 value is a string. Repeated values form an array in arrival order. A null header is JSON `null` and an empty one is `""`. A value with invalid UTF-8 appears as `null` in the text view. Any repeated key or non-UTF-8 value adds `header_entries` for **all** headers in wire order. Decode `value_base64` to recover the bytes. Here `null` means a null Kafka header, `""` means zero bytes. The ordinary JSON object alone carries no cross-key ordering guarantee.

## Stop midway through a batch and resume

```sh
kafko -b "$BROKERS" consume -t orders -G reader --from-beginning -n 1 --commit
kafko -b "$BROKERS" groups describe reader
kafko -b "$BROKERS" consume -t orders -G reader -n 1
kafko -b "$BROKERS" consume -t orders -G reader -n 99 --auto-commit >/dev/null
kafko -b "$BROKERS" groups describe reader
```

The first command prints `1`. Kafka stores the next offset to read. The first inspection shows the following row even after the consumer leaves.

```text
TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
orders  0          1               100             99
```

The third command prints `2` and leaves the offset unchanged. The fourth reads values 2 through 100 and finishes with offset 100 and lag 0. `--from-beginning` selects the reset position when there is no usable commit.

| Consumer flags | When offsets advance |
|---|---|
| Default, including `-G reader` alone | Never |
| `-G reader --commit` | After successful output on controlled exit, including `-n`, Ctrl+C or SIGTERM |
| `-G reader --auto-commit` | After each successfully flushed fetch, including a final partial fetch |

Choose one commit mode. Both require a group and reject `-p`. The TUI never opts in. A successful flush means the OS accepted the output. It cannot confirm a downstream process persisted it. A broken pipe, formatting error or failed flush prevents the pending commit. Earlier successful commits remain. A commit error returns failure and a timeout may leave its outcome unknown. Inspect the group before retrying. Expect possible replay after crashes or rebalances.

The consumer disables franz-go's periodic commits and records the last emitted position per partition before recycling records. It uses [BlockRebalanceOnPoll](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#BlockRebalanceOnPoll) through output and any synchronous [CommitRecords](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#Client.CommitRecords) call. This commits offset + 1 with the leader epoch and checks partition errors. Committing an entire poll could skip unread records. Each commit attempt gets ten seconds. Temporary failures, such as the loss of the group's coordinator, are retried for about a minute with a warning on stderr. After Ctrl+C or SIGTERM there is no further retry, so the command exits within about ten seconds. If the failover also ends the group session, the consumer reports it, joins again and may repeat records it had not committed. Pending positions for revoked or lost partitions are discarded for replay. Avoid blocking stdout long enough to lose group membership.

`groups describe` uses [kadm](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kadm) to read members, assignments, committed offsets and log ends without joining or modifying the group. Rows cover assigned or committed partitions, sorted by topic and partition. A dash means unavailable, including a missing first commit or a deleted partition. Lag is the nonnegative difference between the log end and committed offset. Separate reads can observe different instants. Authorization and coordinator errors surface as failures.

## Replay with an explicit creation time

```sh
printf 'first\nsecond\n' | kafko -b "$BROKERS" produce -t orders \
  --timestamp-ms 1700000000000 --linger-ms 5 --batch-size 1000000 --compression zstd
make kafka-down
```

`--timestamp` is an alias. Both accept nonnegative Unix milliseconds and apply to every line, including compressed batches. Zero sets the Unix epoch with `time.UnixMilli(0)`. Omitting the flag leaves Go's zero time for franz-go to fill with the current time.

Check the broker's [topic settings](https://kafka.apache.org/43/configuration/topic-configs/) before replay. `message.timestamp.type=CreateTime` uses the producer timestamp subject to `message.timestamp.before.max.ms` and `message.timestamp.after.max.ms`. `LogAppendTime` replaces it. Very old timestamps can make entire log segments eligible for deletion under time-based retention. The interoperability test disables time retention only on its disposable epoch test topic.

The Go CLI already used asynchronous franz-go production in v0.5.0. It feeds per-partition batches while reading stdin, limits outstanding records and bytes, flushes at EOF and waits for delivery callbacks. Keys use Java-compatible Murmur2 hashing. With no key the producer uses sticky partitioning, so clients may distribute the same input differently. Use `-p` for a fixed partition. Keep `--acks all` for idempotence. See the [batch and memory limits](../README.md#streaming-and-batching).

## Choose a build

| | Standard | Enterprise |
|---|---|---|
| Build with Go 1.26.12 | `make build` | `make enterprise` |
| Executable | `bin/kafko` | `bin/kafko-enterprise` |
| Image | `make docker` → `kafko:latest`, scratch with CA bundle | `make docker-ubi` → `kafko:ubi-local`, UBI 9 Minimal |
| Authentication | TLS, mTLS, PLAIN, SCRAM, bearer token, AWS MSK IAM | Standard plus OIDC client credentials and GSSAPI |
| Cryptography | Toolchain default | `GOFIPS140=certified` by default |

Both targets set `CGO_ENABLED=0`. Both images run as `65532:65532`. Mount secrets read-only with permissions for that UID. The `enterprise` build tag adds the OAuth HTTP client and pure Go Kerberos dependencies. The tag alone does not select a cryptographic module.

Select a [TOML profile](../examples/config.toml) with `-c`. Set `KAFKO_CONFIG_DIR` or `--config-dir` to the directory containing `config.toml`. The CLI and TUI share connection settings. Nonempty command-line strings override profile strings. TLS switches enable features in addition to those already enabled in the profile. Each client gets a separate TLS configuration with minimum TLS 1.2. `--tls-ca` replaces the system root pool for that client. Provide `--tls-cert` and `--tls-key` together for mTLS. Certificates must cover the names Kafka advertises.

```sh
bin/kafko --config-dir examples -c mtls topics list
bin/kafko-enterprise --config-dir examples -c oidc tui
```

### OAUTHBEARER

Inject credentials through a secret manager or a protected file. Avoid putting secrets in shell history, process arguments, URLs or profiles. Both builds require verified TLS to Kafka. `--tls-insecure` is rejected.

```sh
# With KAFKO_OAUTH_TOKEN injected
bin/kafko -b broker.example.org:9093 --tls --sasl-mechanism OAUTHBEARER metadata

# A mounted access token takes precedence over the environment
bin/kafko -b broker.example.org:9093 --tls --sasl-mechanism OAUTHBEARER \
  --oauth-token-file /run/secrets/kafka-token topics list

# With KAFKO_OAUTH_CLIENT_SECRET injected
bin/kafko-enterprise -b broker.example.org:9093 --tls --tls-ca broker-ca.pem \
  --sasl-mechanism OAUTHBEARER --sasl-username orders-reader \
  --oauth-token-url https://id.example.org/realms/apps/protocol/openid-connect/token \
  --oauth-scope 'orders.read orders.list' --oauth-ca-file id-ca.pem topics list
```

The [franz-go OAuth mechanism](https://pkg.go.dev/github.com/twmb/franz-go/pkg/sasl/oauth) reads the token on each authentication. Rotate file tokens externally before expiry. Restart the process to replace an injected environment variable. A token file and a token URL are mutually exclusive.

The enterprise [client credentials flow](https://pkg.go.dev/golang.org/x/oauth2/clientcredentials) uses the HTTPS token endpoint directly, HTTP Basic client authentication and space-separated scopes. The client uses a separate trust pool and never forwards the broker's client certificate. It refuses redirects and limits each exchange to ten seconds. Supply a Bearer access token with positive `expires_in`. The client caches it and requests a replacement on the next authentication within ten seconds of expiry or later. Endpoint failures omit response bodies and credentials. For a Strimzi OAuth listener, check issuer, audience, scope, broker CA and the advertised addresses against the cluster configuration.

### Kerberos V5 over SASL_SSL

```sh
export KRB5_CONFIG=/etc/krb5.conf
export KRB5CCNAME=FILE:/run/secrets/krb5cc
bin/kafko-enterprise -b broker.example.org:9093 --tls \
  --sasl-mechanism GSSAPI --kerberos-service kafka topics list

bin/kafko-enterprise -b broker.example.org:9093 --tls \
  --sasl-mechanism GSSAPI --kerberos-principal reader@EXAMPLE.ORG \
  --kerberos-keytab /run/secrets/reader.keytab topics list
```

The [franz-go Kerberos mechanism](https://pkg.go.dev/github.com/twmb/franz-go/pkg/sasl/kerberos) uses gokrb5. Configure a single krb5.conf path and a reachable KDC. Provision a service principal such as `kafka/broker.example.org@EXAMPLE.ORG` for each advertised broker hostname. The default service is `kafka`. Check DNS, clock skew and service keytabs on the cluster. An Apache Kafka or Strimzi deployment must expose a listener configured for this mechanism.

Each new SASL session reads fresh credentials. With a keytab, provide `name@REALM` via `--kerberos-principal` or `--sasl-username`. With a cache, the optional principal must match the cache identity. Use an external renewer for the TGT. The default cache is `/tmp/krb5cc_<uid>`. This pure Go implementation supports a FILE cache or path. Native GSSAPI plugins, KCM, KEYRING and automatic renewal by a system login service are outside its scope.

### Enforce a Go FIPS module

```sh
make enterprise
go version -m bin/kafko-enterprise
bin/kafko-enterprise --tls-fips --tls-ca broker-ca.pem -b broker.example.org:9093 metadata
make docker-ubi
podman run --rm kafko:ubi-local version
```

`--tls-fips` implies TLS and requires verification. The client checks `crypto/fips140.Enabled()` and rejects the moving `latest` version. A missing or disabled frozen module, insecure TLS or GSSAPI causes an error. The flag never changes process-wide cryptography. The Go runtime selects its mode at process startup. `GODEBUG=fips140=off` disables the mode. `on` alone cannot supply a frozen module to a default build. Reserve `only` for testing because unsupported operations can fail or panic.

The Makefile defaults to the toolchain's `certified` selection. Pin `GOFIPS140_MODULE` to a reviewed version for reproducibility. Record the toolchain, module, platform, operational environment and applicable security policy. Review TLS versions, cipher suites, certificate chains, SCRAM hash and iteration settings, and OAuth HTTPS separately. A TLS check cannot attest to an identity provider, a broker or third-party Kerberos primitives. This project makes no certification claim. See [Go FIPS 140 guidance](https://go.dev/doc/security/fips140).

A requirement to use **the distribution's OpenSSL 3** needs a different build and deployment. UBI alone does not switch a static Go binary to OpenSSL. Neither target supplies that backend. A shared Rust profile requesting `tls_openssl = true` is rejected. Evaluate the [Red Hat Go Toolset](https://developers.redhat.com/articles/2025/01/23/fips-mode-red-hat-go-toolset) with its supported system crypto integration, cgo, compatible runtime libraries, FIPS-enabled host and distribution policy before using it for such a requirement.

## Run the checks

```sh
make test test-enterprise
make test-kerberos
make kafka-up
make interop RUST_BIN=../kafko-rs/target/release/kafko-rs
make kafka-down
```

The KDC test needs MIT Kerberos tools on PATH, including `kdb5_util`, `kadmin.local`, `krb5kdc`, `kinit` and `klist`, plus Python 3 and OpenSSL. It issues service tickets from an isolated local realm using both credentials. HTTPS token exchange and concurrent mTLS clients use local test servers. The Python interoperability suite runs against a disposable plaintext Kafka broker, its Java tools and [kafko-rs v0.3.0](https://github.com/darioajr/kafko-rs/tree/v0.3.0). It checks records in both directions, keyed partition selection against Java, group offsets, signals and reassignment between two clients. Test production authentication separately against the target listener and identity infrastructure. See the [benchmark guide](../bench/README.md) for performance tests.

## Compatibility with kafko-rs v0.3.0

| Area | Go v0.5.0 | Current Go implementation |
|---|---|---|
| Producer | Asynchronous per-partition batches | Same defaults and backpressure, bounded drain on signals, explicit timestamps |
| Headers | Ordered on the wire and in raw output, duplicate keys overwritten in structured output | Repeated values, ordered entries and binary preservation in structured output |
| Consumer groups | Membership, no commit mode | Read-only lag view, opt-in exit or per-fetch commits |
| TLS | Per-client roots and mTLS | Concurrent isolation tests, verified TLS required for OAuth and FIPS |
| OAuth | Unavailable | Environment and file tokens in both builds, client credentials in enterprise |
| Kerberos | Unavailable | Enterprise uses pure Go with FILE caches and keytabs |
| FIPS | No enforcement switch | Active frozen Go module required when requested. System OpenSSL unavailable |
| Images | Static scratch | Static scratch and optional non-root UBI 9 Minimal |

The Go client moved from franz-go v1.22.3 to v1.22.4 for its Kerberos integration. The administrative client remains kadm v1.20.0. Shared profile fields follow the [Rust v0.3.0 schema](https://github.com/darioajr/kafko-rs/blob/v0.3.0/src/config.rs). Keep the Go-specific keytab and principal settings in a dedicated profile when using a native GSSAPI client elsewhere.
