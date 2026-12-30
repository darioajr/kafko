# Changelog

All notable changes to kafko will be documented in this file.

## [0.6.1] - 2026-12-30

### 🐛 Bug Fixes

- **consume:** Reject a partition that does not exist
Check the topic metadata before reading with --partition. The client would
    otherwise wait for a missing partition or topic without a message.
([7570f74](https://github.com/darioajr/kafko/commit/7570f7461fa3796ec421dcda3688fe0c618f27f3))

### 📚 Documentation

- Update CHANGELOG.md for v0.6.0
([bfc703c](https://github.com/darioajr/kafko/commit/bfc703c58663baa1a8cdfb4c100137e145c6b235))

### 📝 Other

- Merge pull request #31 from darioajr/test/slow-wasm-compile

test: allow more time to compile WebAssembly modules
([b66d927](https://github.com/darioajr/kafko/commit/b66d927ec49997a50620226c7459c1085bbb6e4b))
- Merge pull request #33 from darioajr/fix/missing-partition

fix(consume): reject a partition that does not exist
([2905825](https://github.com/darioajr/kafko/commit/290582569b9b677f54367e64c8b1b3dbc85f3c02))

### 🧪 Tests

- Allow more time to compile WebAssembly modules
Compiling a module under the race detector took longer than the 20 seconds
    that TestTap_Transform waited on a slow macOS runner. Also give the module
    failure tests more time to start.
([16b5bf0](https://github.com/darioajr/kafko/commit/16b5bf0e57af4c914b14ebd8647637af9bf27a4c))

## [0.6.0] - 2026-12-30

### 🏗️ Build

- Require Go 1.26.12 for standard library security fixes
([067a2f4](https://github.com/darioajr/kafko/commit/067a2f42daec678da6737b8a7ca1666bc67c832a))
- Ship third-party license notices with every release
Generate THIRD_PARTY_NOTICES from the packages linked into the standard
    and enterprise builds, and include it in archives, Linux packages, the
    Homebrew formula and both container images. CI fails when the file does
    not match the current dependencies.
([aa10bae](https://github.com/darioajr/kafko/commit/aa10bae824574859c9e01f5b428d4d68dd43b5d1))
- Upgrade golang.org/x/net to v0.65.0
This clears CVE-2026-97044 and CVE-2026-97047 from dependency scanners.
    kafko does not link the affected packages. The other golang.org/x modules
    move with it.
([8ebcf78](https://github.com/darioajr/kafko/commit/8ebcf787e90e9366c1c956525a26cb4856b7ecfc))

### 🐛 Bug Fixes

- **consume:** Read only the partition given with -p
Without --offset the partition was ignored and every partition was read. Apply
    it to all topics, and reject --offset without --partition as well as
    --partition with --group instead of ignoring one of them.
([cd43dc8](https://github.com/darioajr/kafko/commit/cd43dc86b28403325b19a43a0ea9c50944762715))
- **produce:** Drain submitted records on interrupt and check Java partition routing
([87ff7cc](https://github.com/darioajr/kafko/commit/87ff7cca84b2057b9eddfef0334c967f4a8b5dc7))
- Stop on rejected credentials and report connection failures
produce and consume retried forever without a message when they could not
    connect or authenticate. They now stop when the broker rejects the
    credentials before any connection has succeeded, and print a message to
    stderr for other connection failures.

    Add --delivery-timeout to limit how long produce retries a record. The
    default still retries without limit.
([78d2d9c](https://github.com/darioajr/kafko/commit/78d2d9c0c3480418e81336942374e06b779362ad))
- Stop connection reports after a command ends
Closing a client does not wait for its connection attempts, so a late
    failure could still be written to stderr after the command returned. The
    race detector caught this in TestCLI_AvroFlagValidation.
([15f5ff9](https://github.com/darioajr/kafko/commit/15f5ff994c43d3545c58e0f5a30216cd45b59be2))
- Ignore the SASL password with AWS MSK IAM
KAFKO_SASL_PASSWORD applies to both clusters of a tap, so copying between
    a SCRAM cluster and an IAM cluster failed.
([bac4101](https://github.com/darioajr/kafko/commit/bac4101c6abb0121040a01142800df4c798c5b79))
- Keep consuming when the group coordinator is lost
Retry temporary commit failures for about a minute instead of giving up after
    one ten-second attempt, and continue after a group session that ended because
    of a coordinator failover. Permanent errors still fail at once and a signal
    still stops the command promptly.
([9023e6b](https://github.com/darioajr/kafko/commit/9023e6b26e1aa8b9636ef966222162da15cf3784))

### 📚 Documentation

- Update CHANGELOG.md for v0.5.0
([a2f2901](https://github.com/darioajr/kafko/commit/a2f2901087d5290183315bfc276972213920bbe1))
- Update docs
([34ee3f9](https://github.com/darioajr/kafko/commit/34ee3f9105d1f00de1db93d801fb50b53661af20))
- State that MSK IAM is untested on a real cluster
([e6d0e0e](https://github.com/darioajr/kafko/commit/e6d0e0e0b43c3ec452d04eb1bd4e112507395f1b))

### 📝 Other

- Merge pull request #14 from darioajr/docs/third-party-notices

build: ship third-party license notices with every release
([f59fdd4](https://github.com/darioajr/kafko/commit/f59fdd46614f69ec6b03b00d1a0d611c194e5e5b))
- Merge pull request #13 from darioajr/feat/avro-schema-registry

feat: consume and produce Avro through a Schema Registry
([082794a](https://github.com/darioajr/kafko/commit/082794afffb6da538d5638695227fd6d31690c06))
- Merge remote-tracking branch 'origin/main' into build/upgrade-x-net
([21b62f3](https://github.com/darioajr/kafko/commit/21b62f377b14985f6ba16d1bfc024abea22c2017))
- Merge pull request #15 from darioajr/build/upgrade-x-net

build: upgrade golang.org/x/net to v0.65.0
([4eb0eb4](https://github.com/darioajr/kafko/commit/4eb0eb40cf3c947f61b7b5bb4036454952ea825a))
- Merge pull request #16 from darioajr/feat/verbose-diagnostics

feat: make --verbose log client activity and add --stats
([9fcfdad](https://github.com/darioajr/kafko/commit/9fcfdad65c0ad585052be43278a9636311126903))
- Merge pull request #18 from darioajr/fix/connection-failures

fix: stop on rejected credentials and report connection failures
([250fd3f](https://github.com/darioajr/kafko/commit/250fd3f83c4f56b018e456c92b31aff30ad9b9e0))
- Merge pull request #19 from darioajr/feat/admin-offsets-config

feat: reset group offsets and manage topic settings
([409012f](https://github.com/darioajr/kafko/commit/409012f37433faccf47d267cf06fd011b94534c1))
- Merge pull request #20 from darioajr/feat/tap

feat: add kafko tap to copy topics between clusters
([eff5e1c](https://github.com/darioajr/kafko/commit/eff5e1ce8685c8d6b7a12e4d6a305e074c4b11a0))
- Merge branch 'main' into feat/msk-iam
([0ba22ad](https://github.com/darioajr/kafko/commit/0ba22addc760d8cfdf0ce138da90bd2839b9fd15))
- Merge pull request #21 from darioajr/feat/msk-iam

feat: support AWS MSK IAM authentication
([94563bc](https://github.com/darioajr/kafko/commit/94563bce72dd7c287e72284118a45786f419c5a4))
- Merge branch 'main' into feat/registry-formats
([cd8a457](https://github.com/darioajr/kafko/commit/cd8a457b9e2261b9dbd23dd22ec7c4fb5dbbed10))
- Merge pull request #22 from darioajr/feat/registry-formats

feat: decode registry-framed Protobuf and JSON Schema records
([9d8f2fa](https://github.com/darioajr/kafko/commit/9d8f2fa870f75dedc8ae930d61db4cd836720782))
- Merge pull request #23 from darioajr/feat/apicurio

feat: decode Avro records from Apicurio Registry
([89f19fc](https://github.com/darioajr/kafko/commit/89f19fc7993f540ced434721b3d856c5a031eb80))
- Cover payload sizes, codecs and kinds of data
Add an optional make bench-matrix with values from 100 B to 100 KiB, five
    codecs, and repeated, JSON and incompressible data. The input volume is
    constant and identical between runs. Report MB/s and the size on the
    broker as well as elapsed time.
([2ab8599](https://github.com/darioajr/kafko/commit/2ab8599d75e4fa2e4448752c83f9c88fc8f0de37))
- Merge pull request #24 from darioajr/bench/payload-compression

bench: cover payload sizes, codecs and kinds of data
([5c0091b](https://github.com/darioajr/kafko/commit/5c0091bfe67506532635c4348cd069c734fc94fb))
- Add three brokers and sustained load during a restart
Start three local KRaft brokers with min.insync.replicas=2, run the client
    comparison with replication factor three, and measure latency and delivery
    while the broker that coordinates the consumer group stops or is killed.
    Document the results and the limits of running every broker on one machine.
([e614810](https://github.com/darioajr/kafko/commit/e61481017acecc84059707e05816d95540f297d4))
- Merge pull request #26 from darioajr/bench/cluster

bench: add three brokers and sustained load during a restart
([ae8115c](https://github.com/darioajr/kafko/commit/ae8115c99de1c1673ff05582f9846bf557b0e07b))
- Merge pull request #27 from darioajr/fix/commit-retry

fix: keep consuming when the group coordinator is lost
([d90771c](https://github.com/darioajr/kafko/commit/d90771c8b1661286b50843aa3ff773aae07729d5))
- Merge pull request #28 from darioajr/feat/wasm

feat: transform records with WebAssembly modules
([87368ab](https://github.com/darioajr/kafko/commit/87368ab5150462b3ded83da4c8003d54fedf348e))
- Merge pull request #29 from darioajr/docs/msk-iam-untested

docs: state that MSK IAM is untested on a real cluster
([60344f3](https://github.com/darioajr/kafko/commit/60344f36a0afbd2dad9d9bf772a138a999616289))
- Merge pull request #30 from darioajr/fix/consume-partition

fix(consume): read only the partition given with -p
([6b34689](https://github.com/darioajr/kafko/commit/6b34689b99fed829f4079d40c2d02a86ed67313e))

### 🚀 Features

- **auth:** Add OAuth bearer tokens, OIDC, Kerberos and verified Go FIPS mode
([766c8c6](https://github.com/darioajr/kafko/commit/766c8c650122cf83beaba1f6b97fb79e50ca8cd5))
- Preserve headers and timestamps and checkpoint flushed Kafka records
Show group offsets and lag, protect partial batches across rebalances and keep commits opt-in.
([b193166](https://github.com/darioajr/kafko/commit/b1931665a8febd4bc03b2b4964676d6ffcb2ffd7))
- Consume and produce Avro through a Schema Registry
Add -f avro to consume and produce, using the Confluent wire format and
    any Confluent-compatible registry. Schemas are cached by ID and may use
    references. Producing uses a registered schema and never registers one.

    Registry credentials come from the environment and require HTTPS outside
    the local machine. Broker certificates are never sent to the registry.

    Also correct the README roadmap, which listed kafko tap as done.
([b30f914](https://github.com/darioajr/kafko/commit/b30f914ff2c884e4dda9f9beaa614474713e2c4e))
- Make --verbose log client activity and add --stats
--verbose was accepted by every command but never read. It now logs
    connections, authentication, retries, rebalances and registry requests to
    stderr. The TUI requires stderr to be redirected.

    consume and produce accept --stats text|json to print a summary to stderr
    at exit, including after an error or a signal.
([a3cea1c](https://github.com/darioajr/kafko/commit/a3cea1c63a7d730757ef2fea135076ebce083278))
- Reset group offsets and manage topic settings
Add groups reset-offsets and groups delete, topics config to show and
    change settings, and topics set-partitions to add partitions.

    reset-offsets refuses active groups. It and set-partitions only show the
    planned change unless --execute is given.
([fb33e7a](https://github.com/darioajr/kafko/commit/fb33e7adbb4bc663af3e3ce0f653c4be8362d72f))
- Add kafko tap to copy topics between clusters
Copy topics continuously from one profile to another. Keys, values,
    headers, timestamps and partition order are preserved. Source offsets are
    committed only after the destination acknowledges every record of a batch,
    so a restart repeats records at most and never skips them.
([6092546](https://github.com/darioajr/kafko/commit/60925467dad0c5e9fd4e950b8a486f95f39c0d26))
- Decode registry-framed Protobuf and JSON Schema records
Resolve Protobuf schemas, message indexes and imports from the registry
    when --proto-file is not set. Remove the registry header from JSON
    Schema keys and values. Accept schema IDs and GUIDs in record headers
    for Avro and Protobuf.
([635ebed](https://github.com/darioajr/kafko/commit/635ebed14989b2cc81837fe3feb27a0d651bb271))
- Support AWS MSK IAM authentication
Add --sasl-mechanism AWS_MSK_IAM with credentials from the default AWS
    chain, and --aws-profile to choose a shared profile. Verified TLS is
    required. Temporary credentials are renewed for new SASL sessions.
([33cb93e](https://github.com/darioajr/kafko/commit/33cb93eb890dfb505f8208f865a8ab09928445f3))
- Decode Avro records from Apicurio Registry
Support Apicurio's own API, 8-byte schema IDs and IDs in record headers.
    Content and global IDs are different numbers, so --schema-id-type says
    which one a record carries when the record itself does not.

    Add an integration test with the Apicurio 2 and 3 Java serializers.
([63c9f33](https://github.com/darioajr/kafko/commit/63c9f3388e0e2bc336ac087dc68ec309bc5ccb70))
- Transform records with WebAssembly modules
Add --transform to consume and tap. A module can change the key, value and
    headers of each record or drop it, through a small versioned interface. It
    runs in wazero without file, network or environment access and with memory
    and time limits. A failing module stops the command before the offset of the
    record is committed. Include an example module in Go.
([8c4a233](https://github.com/darioajr/kafko/commit/8c4a2333b5326e842b533791be76b24c794021fa))

### 🧪 Tests

- Build UBI and validate Kafka interoperability, Kerberos and extended benchmarks
([39d49d2](https://github.com/darioajr/kafko/commit/39d49d2c8e48cfd19fc51cba9d4fd527a50a0564))
- Verify binary headers and broker rejection of consumer checkpoints
([74b4786](https://github.com/darioajr/kafko/commit/74b47864504752e41ec73a68c11bef8851170c25))

## [0.5.0] - 2026-12-26

### 📚 Documentation

- Update CHANGELOG.md for v0.4.1
([fdf8dbb](https://github.com/darioajr/kafko/commit/fdf8dbbaa4c9cfbfaa8cd97debd9eba370b1e66f))

### 🚀 Features

- Batch Kafka writes and reuse consumer buffers
Add --linger-ms and --batch-size, honor explicit partitions, and stop consumption exactly at the requested limit. Reduce startup overhead and document reproducible benchmarks against kcat, kafko-rs and the Java clients.
([adc51a7](https://github.com/darioajr/kafko/commit/adc51a700e5f83ac482517652544d1472bb5f80c))

## [0.4.1] - 2026-11-20

### 🐛 Bug Fixes

- **deps:** Atualiza dependências e corrige vulnerabilidades conhecidas
- atualiza bibliotecas diretas e transitivas
    - exige Go 1.26.11 e alinha CI e releases à série 1.26
    - adiciona auditoria com govulncheck ao CI
    - atualiza requisitos na documentação
([a8be2ed](https://github.com/darioajr/kafko/commit/a8be2edbec3cba815b52de75f18161c0b21ddc79))
- Unit test
([8723209](https://github.com/darioajr/kafko/commit/8723209a9d6fdc05c8675d1e2918a987a52d2b66))
- Add kfake direct dependency
([5369bff](https://github.com/darioajr/kafko/commit/5369bff7a6f6910e299ae8e9ebb6ef3dcee3e630))

### 📚 Documentation

- Kafko tap flag [skip ci]
([8d68f41](https://github.com/darioajr/kafko/commit/8d68f41e9a200f6b95a0c661d845851d3a6072c0))
- Add project info
([b0e4a93](https://github.com/darioajr/kafko/commit/b0e4a9383c54178916c35257b78fc67b9349d171))
- Fix licence banner [skip ci]
([676f927](https://github.com/darioajr/kafko/commit/676f927b6806a941ba947ecdb21510805cf030a0))
- Add new unit tests and docstrings
([3a65da7](https://github.com/darioajr/kafko/commit/3a65da7647cc91d77e3f103e43975f5762eb79cc))
- Add codecov badge [skip ci]
([51d5617](https://github.com/darioajr/kafko/commit/51d561709cf1b2e0264b9ab0df3ac71aa51c2002))

### 📝 Other

- Add license scan report and status

Signed off by: fossabot <badges@fossa.com>
([570d183](https://github.com/darioajr/kafko/commit/570d183f35e4107cc0a9c5947ce4dd418cf9b130))
- Merge branch 'main' into add-license-scan-badge
([cef8436](https://github.com/darioajr/kafko/commit/cef8436d7749a9b85db6d2b4faff578e0aa084e2))
- Merge pull request #1 from fossabot/add-license-scan-badge

Add license scan report and status
([e380eb9](https://github.com/darioajr/kafko/commit/e380eb921815860fa86eb547b59ac7d18d27bc23))

### 🔧 CI/CD

- Updated lint version
([e40274b](https://github.com/darioajr/kafko/commit/e40274bc985216c115b771297c230b496d697754))

### 🚀 Features

- New upx release
([d384e2e](https://github.com/darioajr/kafko/commit/d384e2e0e18ff72a7b6e5fec8de4e5ac7d9196be))

### 🧪 Tests

- Add new unit test
([264c993](https://github.com/darioajr/kafko/commit/264c99336f3b321ea0d73ef75ff6f4738c5ca26c))

## [0.4.0] - 2026-05-09

### 📚 Documentation

- Add kafko logo banner to README [skip ci]
([e1bd6fd](https://github.com/darioajr/kafko/commit/e1bd6fd7f9a1890f74b2f4c4a1a3edb08a4de91f))

### 🚀 Features

- Add linux packges and brew tap
([de52a18](https://github.com/darioajr/kafko/commit/de52a18c5d16abe079be789e9312c78d2b941af7))

## [0.3.0] - 2026-05-09

### 🏗️ Build

- Migrate docker config to dockers_v2
Replace the deprecated dockers + docker_manifests pair with a single
    dockers_v2 entry. The new schema:

    - one entry handles all platforms (linux/amd64 + linux/arm64) via buildx
    - pushes to ghcr.io, docker.io and quay.io with both :Version and
      :latest tags
    - generates an SBOM per image by default

    Dockerfile now uses ARG TARGETPLATFORM + COPY ${TARGETPLATFORM}/kafko
    to match the layout goreleaser stages. The Makefile docker target
    mirrors that layout into .docker-context/linux/$arch/kafko so the same
    Dockerfile works for local builds (with podman or docker).

    Net config size went from ~85 lines to ~25.
([bf76706](https://github.com/darioajr/kafko/commit/bf7670642dbb91fb3c531eb0b3dd224af4662f57))

### 🔧 CI/CD

- Bump actions to Node.js 24-compatible majors
GitHub deprecated Node.js 20 actions in Sep 2025; they'll be forced
    to Node 24 from Jun 2026 and removed Sep 2026. Bumping every action
    in the lint, test, build and release workflows to the major that
    ships on Node.js 24:

    - actions/checkout@v6
    - actions/setup-go@v6
    - docker/login-action@v4
    - docker/setup-buildx-action@v4
    - docker/setup-qemu-action@v4
    - goreleaser/goreleaser-action@v7
    - codecov/codecov-action@v6
([2ffe45d](https://github.com/darioajr/kafko/commit/2ffe45d47538196ada27a68911c611e875c97557))

## [0.2.0] - 2026-05-09

### 🐛 Bug Fixes

- File size
([895ca94](https://github.com/darioajr/kafko/commit/895ca94c58ecd7b5815d3d387a89c9ccbed0ee47))

### 🔧 CI/CD

- Bump golangci-lint to v2.12.2 and unpin Go to stable
golangci-lint v2.12.2 ships compiled with Go 1.26.2 and accepts the
    1.26 stdlib without panicking. Drop the Go 1.25.x pin and revert the
    x/crypto v0.43.0 / x/text v0.30.0 downgrades (and the franz-go
    cascade) to latest.

    Net effect on container CVE scans:
    - x/crypto v0.51.0 closes GO-2025-4134 (ssh server unbounded mem)
      and GO-2025-4135 (ssh agent constraint DoS), unreachable in kafko
      but flagged by binary scanners.
    - Go 1.26.3+ (via "stable") closes the 8 stdlib CVEs flagged on
      the kafko:latest image. govulncheck source mode confirms none are
      reachable by kafko code on Linux.
([39ee253](https://github.com/darioajr/kafko/commit/39ee253900611e3fd65cce81bcf6763c1d49362d))

## [0.1.0] - 2026-05-09

### 🐛 Bug Fixes

- **deps:** Pin golang.org/x/crypto to v0.45.0 to satisfy golangci-lint
x/crypto v0.49+ adds chacha20poly1305/fips140only_go1.26.go, gated by
    //go:build go1.26. golangci-lint v2.5.0 ships a go/types built with
    Go 1.25 and panics while parsing the file even though the build tag
    should exclude it.

    Pin keeps franz-go on v1.20.6 / kadm v1.17.2 (transitive cascade).
    Revert when a golangci-lint release built with Go 1.26 lands.
([01aab0a](https://github.com/darioajr/kafko/commit/01aab0a5dc4e6215c8d331bafbd61a8f31483263))
- **docker:** Switch to goreleaser-style binary-copy Dockerfile
Goreleaser builds the binary externally and stages only the executable
    + Dockerfile in the build context. The previous multi-stage Dockerfile
    expected go.mod/go.sum/source in context, which fails with:

      failed to compute cache key: "/go.sum": not found

    Replace with FROM scratch + COPY kafko, sourcing CA certs from a tiny
    alpine builder stage. For `make docker`, add a docker-bin target that
    cross-compiles a linux/$(go env GOARCH) binary into ./bin first.

    Image is now ~5 MB (was ~15 MB) since alpine layer is discarded.
([f4bb75c](https://github.com/darioajr/kafko/commit/f4bb75c948822fec91ab17343cd0ab151190ab00))
- CI
([78dd8b0](https://github.com/darioajr/kafko/commit/78dd8b03e7b2abfcddf1dff7987b3310d85a5b78))
- Go version
([4f7413d](https://github.com/darioajr/kafko/commit/4f7413dbedfb2f1751151afbafacd00acef70ffb))

### 📝 Other

- Initial commit
([488f524](https://github.com/darioajr/kafko/commit/488f5245df17ce0f981371d4e54c92af298488e5))
- Running [/home/runner/golangci-lint-2.5.0-linux-amd64/golangci-lint config path] in [/home/runner/work/kafko/kafko] ...
  Running [/home/runner/golangci-lint-2.5.0-linux-amd64/golangci-lint config verify] in [/home/runner/work/kafko/kafko] ...
  Running [/home/runner/golangci-lint-2.5.0-linux-amd64/golangci-lint run  --timeout=5m] in [/home/runner/work/kafko/kafko] ...
  panic: file requires newer Go version go1.26 (application built with go1.25) [recovered, repanicked]

  goroutine 1914 [running]:
  go/types.(*Checker).handleBailout(0xc00a81e3c0, 0xc002ca7a18)
  	go/types/check.go:467 +0x97
  panic({0x1415540?, 0xc015a89780?})
  	runtime/panic.go:783 +0x132
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).convertError(0xc00198efc0, {0x1bb76c0?, 0xc009217ec0})
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:484 +0x714
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).loadFromSource.func2({0x1bb76c0?, 0xc009217ec0?})
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:208 +0x37
  go/types.(*Checker).handleError(0xc00a81e3c0, 0x0, {0x1bb85c0, 0xc003cec360}, 0x97, {0xc0147a47d0, 0x45}, 0x0)
  	go/types/errors.go:221 +0x44a
  go/types.(*error_).report(0xc002ca77b8)
  	go/types/errors.go:148 +0x2cc
  go/types.(*Checker).errorf(0xc0003daa10?, {0x1bb85c0, 0xc003cec360}, 0x6?, {0x1786dc0?, 0xc002ca7850?}, {0xc002ca78c0?, 0x36?, 0x37?})
  	go/types/errors.go:243 +0x150
  go/types.(*Checker).initFiles(0xc00a81e3c0, {0xc002eec3f0, 0x5, 0xc002ca7978?})
  	go/types/check.go:415 +0x771
  go/types.(*Checker).checkFiles(0xc00a81e3c0, {0xc002eec3f0?, 0x6f7145?, 0x1572b20?})
  	go/types/check.go:516 +0x18d
  go/types.(*Checker).Files(0x14c6f20?, {0xc002eec3f0?, 0xc00c66d800?, 0x5?})
  	go/types/check.go:485 +0x75
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).loadFromSource(0xc00198efc0, 0x2)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:214 +0x73a
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).loadImportedPackageWithFacts(0xc00198efc0, 0x2)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:378 +0x396
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).loadWithFacts(0xc002c9b510?, 0x45dcc9?)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:321 +0x128
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).analyze(0xc00198efc0, {0x1bc7208, 0xc002651680}, 0xc0026e50c0, 0x2, 0xc0026b4770)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:80 +0x115
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).analyzeRecursive.func1()
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:61 +0x20e
  sync.(*Once).doSlow(0x0?, 0x0?)
  	sync/once.go:78 +0xac
  sync.(*Once).Do(...)
  	sync/once.go:69
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).analyzeRecursive(0x0?, {0x1bc7208?, 0xc002651680?}, 0x0?, 0x0?, 0x0?)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:45 +0x59
  github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).analyzeRecursive.func1.1(0x0?)
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:53 +0x30
  created by github.com/golangci/golangci-lint/v2/pkg/goanalysis.(*loadingPackage).analyzeRecursive.func1 in goroutine 566
  	github.com/golangci/golangci-lint/v2/pkg/goanalysis/runner_loadingpackage.go:52 +0xd4

  Error: golangci-lint exit with code 2
([85be057](https://github.com/darioajr/kafko/commit/85be057d7b399bb5eb8812871bb35e77b3d35230))

### 🔧 CI/CD

- Bump golangci-lint to v2.5.0 and migrate config
The previous v1.64.8 was built with Go 1.24 and refused to lint
    against the project's Go target. v2.5.0 ships with Go 1.26, supports
    the v2 config schema, and lets us silence fmt.Fprint* writes via
    errcheck.exclude-functions instead of littering the source with _ = .
([60951af](https://github.com/darioajr/kafko/commit/60951afbae3ae7ebc5a505415645594a19f4e48a))

### 🚀 Features

- Bootstrap kafko CLI with consume/produce/admin and TUI
Native Kafka CLI built around franz-go — no JVM, no librdkafka,
    single static binary.

    CLI commands
    - consume/produce with raw, json (pretty+chroma), hex, base64,
      msgpack and proto (descriptor file) output formats
    - topics list/describe/create/delete and groups list/describe via kadm
    - metadata for cluster + broker overview
    - tui (bubbletea): topic browser with live tail and substring filter

    Config & auth
    - TOML profiles at $XDG_CONFIG_HOME/kafko/config.toml; flags win
    - SASL PLAIN/SCRAM-256/SCRAM-512, TLS and mTLS

    Distribution
    - Multi-stage Dockerfile (FROM scratch, non-root, ~15 MB)
    - goreleaser publishing multi-arch images to ghcr.io, docker.io
      and quay.io plus archives for linux/darwin/windows × amd64/arm64
    - GitHub Actions: ci (lint/vet/test) and tag-driven release
    - Makefile auto-detects docker/podman, snapshot-full uses a podman
      shim so goreleaser runs unchanged
([f3c8105](https://github.com/darioajr/kafko/commit/f3c8105f801c894f12f6e2566d552153264cb74a))

---
*Generated by [git-cliff](https://git-cliff.org)*
