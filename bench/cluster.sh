#!/usr/bin/env bash
# Start or remove three local Kafka brokers for benchmarks. Every node is also a
# KRaft controller, so the cluster keeps working while one of them is down.
#
# Usage: bench/cluster.sh up|down
set -euo pipefail

engine=${ENGINE:-$(command -v docker >/dev/null && echo docker || echo podman)}
image=${KAFKA_IMAGE:-docker.io/apache/kafka:4.3.1}
port=${CLUSTER_PORT:-19092} # the brokers use this port and the next two
name=kafko-go-dev-cluster
nodes="1 2 3"

down() {
  for i in $nodes; do "$engine" rm -f -v "$name-$i" >/dev/null 2>&1 || true; done
  "$engine" network rm "$name" >/dev/null 2>&1 || true
}

up() {
  if "$engine" ps -a --format '{{.Names}}' | grep -q "^$name-"; then
    echo "cluster: containers already exist, run make cluster-down first" >&2
    exit 1
  fi
  trap down ERR
  "$engine" network create "$name" >/dev/null
  for i in $nodes; do
    p=$((port + i - 1))
    # No --rm: a stopped broker must keep its data for the restart.
    "$engine" run -d --name "$name-$i" --network "$name" -p "127.0.0.1:$p:$p" \
      -e KAFKA_NODE_ID="$i" -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS="IN://:9092,OUT://:$p,CONTROLLER://:9093" \
      -e KAFKA_ADVERTISED_LISTENERS="IN://$name-$i:9092,OUT://127.0.0.1:$p" \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=IN:PLAINTEXT,OUT:PLAINTEXT,CONTROLLER:PLAINTEXT \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=IN -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@$name-1:9093,2@$name-2:9093,3@$name-3:9093" \
      -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 -e KAFKA_MIN_INSYNC_REPLICAS=2 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      "$image" >/dev/null
  done
  for _ in {1..60}; do
    # All three brokers must have joined, not only the first one.
    if [ "$(./bin/kafko --timeout 2 -b "127.0.0.1:$port" metadata 2>/dev/null | grep -c "127.0.0.1")" -ge 3 ]; then
      echo "cluster: 127.0.0.1:$port,127.0.0.1:$((port + 1)),127.0.0.1:$((port + 2))"
      return
    fi
    sleep 1
  done
  echo "cluster: the brokers did not come up" >&2
  down
  exit 1
}

case ${1:-} in
  up) up ;;
  down) down ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
