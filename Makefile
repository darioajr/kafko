SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c

BIN          := kafko
PKG          := github.com/darioajr/kafko
LDFLAGS_PKG  := $(PKG)/internal/cli

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

HOST_ARCH := $(shell go env GOARCH)
LINUX_BIN := $(BIN)_linux_$(HOST_ARCH)

LDFLAGS := -s -w \
  -X $(LDFLAGS_PKG).Version=$(VERSION) \
  -X $(LDFLAGS_PKG).Commit=$(COMMIT) \
  -X $(LDFLAGS_PKG).Date=$(DATE)

# Container engine: docker if available, otherwise podman. Override with
# `make docker CONTAINER_ENGINE=podman`.
CONTAINER_ENGINE ?= $(shell command -v docker >/dev/null 2>&1 && echo docker || (command -v podman >/dev/null 2>&1 && echo podman))

# When goreleaser runs the docker build step, it shells out to a binary named
# `docker`. SNAPSHOT_BIN_DIR is a temp PATH entry where we drop a `docker`
# symlink pointing at podman, so goreleaser can run unchanged.
SNAPSHOT_BIN_DIR := $(CURDIR)/.tmp/bin

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "}; /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: tidy
tidy: ## go mod tidy
	go mod tidy

.PHONY: build
build: ## Build the binary into ./bin
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o bin/$(BIN) ./cmd/kafko

.PHONY: install
install: ## Install kafko to $GOBIN
	CGO_ENABLED=0 go install -trimpath -ldflags="$(LDFLAGS)" ./cmd/kafko

.PHONY: test
test: ## Run unit tests with race detector
	go test -race -count=1 ./...

.PHONY: cover
cover: ## Run tests with coverage report
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

.PHONY: vet
vet: ## go vet
	go vet ./...

.PHONY: lint
lint: ## golangci-lint
	golangci-lint run

.PHONY: notices
notices: ## Regenerate THIRD_PARTY_NOTICES after a dependency change
	python3 scripts/notices.py

.PHONY: notices-check
notices-check: ## Fail if THIRD_PARTY_NOTICES is out of date
	python3 scripts/notices.py --check

.PHONY: fmt
fmt: ## gofmt + goimports
	gofmt -w .

.PHONY: engine
engine: ## Show which container engine will be used
	@echo "CONTAINER_ENGINE=$(CONTAINER_ENGINE)"
	@if [ -z "$(CONTAINER_ENGINE)" ]; then \
	  echo "no container engine found (install docker or podman)"; exit 1; \
	fi

.PHONY: docker-bin
docker-bin: ## Cross-compile a linux binary for container packaging
	@mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=$(HOST_ARCH) \
	  go build -trimpath -ldflags="$(LDFLAGS)" -o bin/$(LINUX_BIN) ./cmd/kafko

# The Dockerfile expects $TARGETPLATFORM/kafko to match what goreleaser
# stages, so we mirror that layout in a temp context dir.
DOCKER_CTX := .docker-context
DOCKER_PLATFORM := linux/$(HOST_ARCH)

.PHONY: docker
docker: docker-bin engine ## Build local container image (auto-detects docker or podman)
	@rm -rf $(DOCKER_CTX)
	@mkdir -p $(DOCKER_CTX)/$(DOCKER_PLATFORM)
	@cp bin/$(LINUX_BIN) $(DOCKER_CTX)/$(DOCKER_PLATFORM)/$(BIN)
	@cp Dockerfile LICENSE THIRD_PARTY_NOTICES $(DOCKER_CTX)/
	@trap 'rm -rf $(DOCKER_CTX)' EXIT INT TERM; \
	  $(CONTAINER_ENGINE) build \
	    --build-arg TARGETPLATFORM=$(DOCKER_PLATFORM) \
	    -t $(BIN):$(VERSION) -t $(BIN):latest $(DOCKER_CTX)

.PHONY: snapshot
snapshot: ## goreleaser local snapshot (binaries only, skips container build)
	goreleaser release --snapshot --clean --skip=docker

.PHONY: snapshot-full
snapshot-full: engine ## goreleaser local snapshot including container images
ifeq ($(CONTAINER_ENGINE),podman)
	@mkdir -p $(SNAPSHOT_BIN_DIR)
	@ln -sf "$$(command -v podman)" $(SNAPSHOT_BIN_DIR)/docker
	@echo "using podman via shim at $(SNAPSHOT_BIN_DIR)/docker"
	PATH="$(SNAPSHOT_BIN_DIR):$$PATH" goreleaser release --snapshot --clean
else
	goreleaser release --snapshot --clean
endif

KAFKA_IMAGE ?= docker.io/apache/kafka:4.3.1
KAFKA_PORT  ?= 19092
BROKERS     ?= 127.0.0.1:$(KAFKA_PORT)

.PHONY: bench
bench: build ## Compare the local build with kcat and kafko-rs (see bench/README.md)
	BROKERS="$(BROKERS)" bench/bench.sh

.PHONY: bench-matrix
bench-matrix: build ## Benchmark value sizes, codecs and kinds of data (takes several minutes)
	BROKERS="$(BROKERS)" bench/matrix.py

CLUSTER_PORT    ?= 19092
CLUSTER_BROKERS := 127.0.0.1:$(CLUSTER_PORT),127.0.0.1:$(shell expr $(CLUSTER_PORT) + 1),127.0.0.1:$(shell expr $(CLUSTER_PORT) + 2)

.PHONY: cluster-up
cluster-up: build engine ## Start three local brokers with min.insync.replicas=2
	ENGINE="$(CONTAINER_ENGINE)" KAFKA_IMAGE="$(KAFKA_IMAGE)" CLUSTER_PORT="$(CLUSTER_PORT)" bench/cluster.sh up

.PHONY: cluster-down
cluster-down: engine ## Remove the three local brokers and their data
	ENGINE="$(CONTAINER_ENGINE)" bench/cluster.sh down

.PHONY: bench-cluster
bench-cluster: build ## Run the client comparison on the three brokers with replication 3
	BROKERS="$(CLUSTER_BROKERS)" REPLICATION=3 OUT="$${OUT:-bench/results/cluster}" bench/bench.sh

.PHONY: bench-load
bench-load: build engine ## Sustained load on the three brokers while one restarts (takes about 15 minutes)
	ENGINE="$(CONTAINER_ENGINE)" BROKERS="$(CLUSTER_BROKERS)" bench/load.py

.PHONY: kafka-up
kafka-up: build engine ## Start a single-node KRaft broker on 127.0.0.1:$(KAFKA_PORT)
	$(CONTAINER_ENGINE) run -d --rm --name kafko-go-dev-kafka -p 127.0.0.1:$(KAFKA_PORT):$(KAFKA_PORT) \
	  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
	  -e KAFKA_LISTENERS=PLAINTEXT://:$(KAFKA_PORT),CONTROLLER://:9093 \
	  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$(KAFKA_PORT) \
	  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
	  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
	  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
	  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
	  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
	  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
	  $(KAFKA_IMAGE)
	@for i in $$(seq 1 30); do ./bin/$(BIN) --timeout 1 -b 127.0.0.1:$(KAFKA_PORT) metadata >/dev/null 2>&1 && exit 0; sleep 1; done; \
	  echo "broker did not come up"; exit 1

.PHONY: kafka-down
kafka-down: ## Stop the dev broker
	$(CONTAINER_ENGINE) stop kafko-go-dev-kafka

.PHONY: clean
clean: ## Remove build artifacts
	rm -rf bin dist coverage.out .tmp $(DOCKER_CTX)

GOFIPS140_MODULE ?= certified
RUST_BIN ?= kafko-rs

.PHONY: enterprise
enterprise: ## Build OIDC, Kerberos and a frozen Go cryptographic module
	@mkdir -p bin
	CGO_ENABLED=0 GOFIPS140=$(GOFIPS140_MODULE) go build -tags enterprise -trimpath \
	  -ldflags="$(LDFLAGS)" -o bin/kafko-enterprise ./cmd/kafko

.PHONY: docker-ubi
docker-ubi: engine ## Build the non-root enterprise UBI 9 image
	@mkdir -p .tmp/ubi/$(DOCKER_PLATFORM)
	CGO_ENABLED=0 GOOS=linux GOARCH=$(HOST_ARCH) GOFIPS140=$(GOFIPS140_MODULE) \
	  go build -tags enterprise -trimpath -ldflags="$(LDFLAGS)" \
	  -o .tmp/ubi/$(DOCKER_PLATFORM)/kafko-enterprise ./cmd/kafko
	@cp Dockerfile.ubi .tmp/ubi/Dockerfile
	@cp LICENSE THIRD_PARTY_NOTICES .tmp/ubi/
	$(CONTAINER_ENGINE) build --build-arg TARGETPLATFORM=$(DOCKER_PLATFORM) \
	  -t kafko:ubi-local .tmp/ubi

.PHONY: interop
interop: build engine ## Test Java and Rust interoperability with the local broker
	ENGINE="$(CONTAINER_ENGINE)" BROKERS="$(BROKERS)" RUST_BIN="$(RUST_BIN)" python3 tests/interop.py

.PHONY: test-enterprise
test-enterprise: ## Exercise enterprise authentication and fail-closed FIPS policy
	go test -race -tags enterprise ./...
	GODEBUG=fips140=off go test -count=1 ./internal/kafka -run TestFIPSPolicy
	KAFKO_TEST_REQUIRE_FIPS=1 GOFIPS140=$(GOFIPS140_MODULE) go test -count=1 -tags enterprise ./internal/kafka -run 'TestFIPSPolicy|TestIsolatedMTLS|TestOIDC'

.PHONY: test-apicurio
test-apicurio: build engine ## Read records written by the Apicurio Java serializers
	ENGINE="$(CONTAINER_ENGINE)" KAFKO="$(CURDIR)/bin/$(BIN)" tests/apicurio/run.sh

.PHONY: test-kerberos
test-kerberos: ## Test cache and keytab against an isolated local MIT KDC
	tests/kerberos.sh
