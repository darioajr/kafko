#!/usr/bin/env bash
# Reads records written by the Apicurio 2 and 3 Java serializers. Everything
# runs in containers that are removed at the end.
set -euo pipefail
cd "$(dirname "$0")"
engine=${ENGINE:-docker}
kafko=${KAFKO:-../../bin/kafko}
name=kafko-apicurio-$$
tmp=$(mktemp -d)
cleanup() {
  "$engine" rm -f "$name-kafka" "$name-3" "$name-2" >/dev/null 2>&1 || true
  "$engine" network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
export KAFKO_CONFIG_DIR="$tmp"

read -r port port3 port2 < <(python3 -c '
import socket
s = [socket.socket() for _ in range(3)]
for x in s: x.bind(("127.0.0.1", 0))
print(*(x.getsockname()[1] for x in s))')
"$engine" network create "$name" >/dev/null
"$engine" run -d --name "$name-kafka" --network "$name" -p "127.0.0.1:$port:$port" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS="IN://:9092,OUT://:$port,CONTROLLER://:9093" \
  -e KAFKA_ADVERTISED_LISTENERS="IN://$name-kafka:9092,OUT://127.0.0.1:$port" \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=IN:PLAINTEXT,OUT:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=IN -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  docker.io/apache/kafka:4.3.1 >/dev/null
"$engine" run -d --name "$name-3" --network "$name" -p "127.0.0.1:$port3:8080" \
  docker.io/apicurio/apicurio-registry:3.4.1 >/dev/null
"$engine" run -d --name "$name-2" --network "$name" -p "127.0.0.1:$port2:8080" \
  docker.io/apicurio/apicurio-registry-mem:2.6.13.Final >/dev/null

wait_for() {
  for _ in {1..60}; do "$@" >/dev/null 2>&1 && return; sleep 1; done
  echo "timed out: $*" >&2
  return 1
}
wait_for "$kafko" --timeout 1 -b "127.0.0.1:$port" metadata
wait_for curl -sf "http://127.0.0.1:$port3/apis/registry/v3/system/info"
wait_for curl -sf "http://127.0.0.1:$port2/apis/registry/v2/system/info"

# write <serde artifact> <serde version> <registry URL> <topic[,setting=value]>...
write() {
  local artifact=$1 version=$2 url=$3
  shift 3
  "$engine" run --rm --network "$name" -v "$PWD:/src:ro" docker.io/library/maven:3-eclipse-temurin-21 \
    sh -c 'cp -r /src /work && cd /work && mvn -q -B -Dserde.artifact="$1" -Dserde.version="$2" \
      package dependency:copy-dependencies -DoutputDirectory=lib && shift 2 && \
      exec java -cp "target/classes:lib/*" Writer "$@"' \
    sh "$artifact" "$version" "$name-kafka:9092" "$url" "$@" >"$tmp/$version.log" 2>&1 ||
    { cat "$tmp/$version.log"; return 1; }
}
write apicurio-registry-avro-serde-kafka 3.4.0 "http://$name-3:8080/apis/registry/v3" \
  v3-default v3-global,use-id=globalId \
  v3-headers,headers.enabled=true v3-headers-global,headers.enabled=true,use-id=globalId \
  v3-json,headers.enabled=true,avro.encoding=JSON v3-references,dereference-schema=false \
  v3-8byte,id-handler=io.apicurio.registry.serde.Legacy8ByteIdHandler &
writer=$!
write apicurio-registry-serdes-avro-serde 2.6.13.Final "http://$name-2:8080/apis/registry/v2" \
  v2-default v2-content,use-id=contentId v2-headers,headers.enabled=true
wait "$writer"

# read_order <registry URL> <topic> [flag]...
read_order() {
  local url=$1 topic=$2 out
  shift 2
  echo "$topic $* (${url#*/apis/})"
  out=$("$kafko" -b "127.0.0.1:$port" consume -t "$topic" --from-beginning -n 1 \
    -f avro --avro-key --schema-registry "$url" "$@")
  [[ $out == *'"key":{"cents":99},"value":{"id":7,"note":"hi","total":{"cents":99}}'* ]] ||
    { echo "unexpected output: $out" >&2; return 1; }
}
v3=http://127.0.0.1:$port3/apis/registry/v3
v2=http://127.0.0.1:$port2/apis/registry/v2
ccompat3=http://127.0.0.1:$port3/apis/ccompat/v7
ccompat2=http://127.0.0.1:$port2/apis/ccompat/v7
for topic in v3-default v3-headers v3-json v3-references; do
  read_order "$v3" "$topic"
  read_order "$ccompat3" "$topic"
done
read_order "$v3" v3-headers-global
read_order "$v3" v3-global --schema-id-type global
read_order "$v3" v3-8byte --schema-id-type content
read_order "$v2" v2-headers
read_order "$v2" v2-default --schema-id-type global
read_order "$v2" v2-content --schema-id-type content
read_order "$ccompat2" v2-content --schema-id-type content

echo 'produce through ccompat'
echo '{"id":7,"note":"hi","total":{"cents":99}}' |
  "$kafko" -b "127.0.0.1:$port" produce -t v3-default -f avro --schema-registry "$ccompat3"
"$kafko" -b "127.0.0.1:$port" consume -t v3-default -p 0 -o 1 -n 1 -f avro --schema-registry "$ccompat3" |
  grep -q '"value":{"id":7,"note":"hi","total":{"cents":99}}'
echo 'all Apicurio records match'
