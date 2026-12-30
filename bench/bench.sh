#!/usr/bin/env bash
# Benchmark kafko against other Kafka CLIs on the same broker.
#
# Scenarios: startup (metadata), consume N records, produce N records,
# peak memory and binary size. Every tool found on PATH is measured; missing
# ones are skipped. See bench/README.md for methodology and caveats.
#
# Usage: bench/bench.sh            (broker on 127.0.0.1:19092, e.g. `make kafka-up`)
#        BROKERS=host:9092 CONSUME_N=1000000 bench/bench.sh
set -euo pipefail
set -f  # TOOLS is a space-separated list of executable names, never globs.
export LC_ALL=C   # decimal point in awk/printf regardless of the user's locale

BROKERS=${BROKERS:-127.0.0.1:19092}
CONSUME_N=${CONSUME_N:-1000000}   # records read per consume run
PRODUCE_N=${PRODUCE_N:-200000}    # records written per produce run
VALUE_SIZE=${VALUE_SIZE:-100}    # bytes per record value
PARTITIONS=${PARTITIONS:-3}
REPLICATION=${REPLICATION:-1}
RUNS=${RUNS:-5}
EXTENDED=${EXTENDED:-0}
OUT=${OUT:-bench/results}
TOOLS=${TOOLS:-"./bin/kafko kcat kafko-rs"}
# Set to the broker's container name (e.g. kafko-go-dev-kafka) to also measure the
# official Java console clients, run inside that container with `exec`.
JVM_CONTAINER=${JVM_CONTAINER:-}
ENGINE=${ENGINE:-$(command -v docker >/dev/null && echo docker || echo podman)}
JVM_BROKERS=${JVM_BROKERS:-$BROKERS}   # broker address as seen from inside the container

die() { echo "bench: $*" >&2; exit 1; }
[ -x /usr/bin/time ] || die "/usr/bin/time is required for RSS measurements"
command -v hyperfine >/dev/null || die "hyperfine not found (brew install hyperfine / apt install hyperfine)"

for n in "$CONSUME_N" "$PRODUCE_N" "$VALUE_SIZE" "$PARTITIONS" "$REPLICATION" "$RUNS"; do
  [[ $n =~ ^[1-9][0-9]*$ ]] || die "counts, sizes and runs must be positive integers"
done

available=()
for t in $TOOLS; do
  if command -v "$t" >/dev/null; then available+=("$t"); else echo "bench: skipping $t (not on PATH)"; fi
done
if [ -n "$JVM_CONTAINER" ]; then
  "$ENGINE" exec "$JVM_CONTAINER" test -x /opt/kafka/bin/kafka-console-consumer.sh \
    || die "no /opt/kafka/bin in container $JVM_CONTAINER"
  available+=(jvm-console)
fi
[ ${#available[@]} -gt 0 ] || die "none of: $TOOLS"

[ -x ./bin/kafko ] || die "run make build first"
./bin/kafko -b "$BROKERS" metadata >/dev/null 2>&1 || die "broker $BROKERS not reachable"

mkdir -p "$OUT"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# One record per line: a zero-padded counter followed by filler up to VALUE_SIZE.
gen() {
  awk -v n="$1" -v size="$VALUE_SIZE" 'BEGIN {
    pad = ""; for (i = 0; i < size; i++) pad = pad "x"
    for (i = 1; i <= n; i++) { s = sprintf("%010d", i) pad; print substr(s, 1, size) }
  }'
}
gen "$CONSUME_N" > "$work/consume.txt"
gen "$PRODUCE_N" > "$work/produce.txt"

run_id="$(date +%s)-$$-$RANDOM"
consume_topic="bench-consume-$run_id"
produce_topic="bench-produce-$run_id"

./bin/kafko -b "$BROKERS" topics create "$consume_topic" -p "$PARTITIONS" -r "$REPLICATION" >/dev/null
topics=("$consume_topic")
cleanup_topics() {
  ./bin/kafko -b "$BROKERS" topics delete "${topics[@]}" >/dev/null || echo "bench: cleanup failed for ${topics[*]}" >&2
}
trap 'cleanup_topics; rm -rf "$work"' EXIT
./bin/kafko -b "$BROKERS" topics create "$produce_topic" -p "$PARTITIONS" -r "$REPLICATION" >/dev/null
topics+=("$produce_topic")

echo "bench: preloading $CONSUME_N records into $consume_topic"
./bin/kafko -b "$BROKERS" produce -t "$consume_topic" --acks all --compression none < "$work/consume.txt"

# Build shell-escaped commands for hyperfine and the RSS measurement.
command_line() { printf '%q ' "$@"; }
jvm() {
  command_line "$ENGINE" exec ${1:+"$1"} "$JVM_CONTAINER" "/opt/kafka/bin/$2" --bootstrap-server "$JVM_BROKERS"
}
cmd_startup() {
  case ${1##*/} in
    jvm-console) command_line "$ENGINE" exec "$JVM_CONTAINER" /opt/kafka/bin/kafka-topics.sh --version ;;
    kcat) command_line "$1" -V ;;
    *) command_line "$1" version ;;
  esac
}
cmd_json() {
  case ${1##*/} in
    jvm-console) return 0 ;;
    kcat) command_line "$1" -b "$BROKERS" -t "$header_topic" -C -o beginning -c "$CONSUME_N" -q -J ;;
    *) command_line "$1" -b "$BROKERS" consume -t "$header_topic" --from-beginning -n "$CONSUME_N" -f json -H ;;
  esac
}
cmd_commit() {
  # A unique group per invocation ensures the warm-up cannot advance a timed run.
  case ${1##*/} in
    jvm-console) cmd_consume "$1"; printf '%s' '--consumer-property enable.auto.commit=true --group ' ;;
    kcat) command_line "$1" -b "$BROKERS" -q -c "$CONSUME_N" -X auto.offset.reset=earliest -G ;;
    *)
      if ! "$1" consume --help | grep -E -- '--commit(\[| |$)' >/dev/null; then return 0; fi
      cmd_consume "$1"; printf '%s' '--commit -G ' ;;
  esac
  # shellcheck disable=SC2016 # Expand in the timed shell.
  printf 'bench-%s-$$-$RANDOM ' "$run_id"
  if [ "${1##*/}" = kcat ]; then command_line "$consume_topic"; fi
}
cmd_metadata() {
  case ${1##*/} in
    jvm-console) return 0 ;;
    kcat) command_line "$1" -b "$BROKERS" -L ;;
    *) command_line "$1" -b "$BROKERS" metadata ;;
  esac
}
cmd_consume() {
  case ${1##*/} in
    jvm-console) jvm "" kafka-console-consumer.sh; command_line --topic "$consume_topic" --from-beginning --max-messages "$CONSUME_N" ;;
    kcat) command_line "$1" -b "$BROKERS" -t "$consume_topic" -C -o beginning -c "$CONSUME_N" -q ;;
    *) command_line "$1" -b "$BROKERS" consume -t "$consume_topic" --from-beginning -n "$CONSUME_N" ;;
  esac
}
cmd_produce() {
  local codec=${2:-none}
  case ${1##*/} in
    jvm-console) jvm -i kafka-console-producer.sh; command_line --topic "$produce_topic" --producer-property acks=all --compression-codec "$codec" ;;
    kcat) command_line "$1" -b "$BROKERS" -t "$produce_topic" -P -X acks=all -z "$codec" ;;
    *) command_line "$1" -b "$BROKERS" produce -t "$produce_topic" --acks all --compression "$codec" ;;
  esac
  if [ "${3:-}" = headers ]; then
    if [ "$1" = jvm-console ]; then
      command_line --property parse.headers=true
      printf '< %q' "$work/headers.txt"
      return
    fi
    command_line -H a=1 -H b=x -H a=2
  fi
  printf '< %q' "$work/produce.txt"
}

tool_version() {
  case ${1##*/} in
    jvm-console) "$ENGINE" exec "$JVM_CONTAINER" /opt/kafka/bin/kafka-topics.sh --version 2>/dev/null | awk '{print $1}' ;;
    kcat) "$1" -V 2>&1 | grep -ioE 'version [^ ]+' | head -1 | cut -d' ' -f2 ;;
    *)    "$1" version 2>&1 | head -1 | awk '{print $NF}' ;;
  esac
}

# "name version" labels, parallel to $available (bash 3.2 has no maps).
labels=()
for t in "${available[@]}"; do
  v=$(tool_version "$t")
  labels+=("$t ${v:-?}")
done

# bench <scenario> [label] [extra args for its cmd_ function]
scenarios=()
bench() {
  local name=$1 out=${2:-$1}
  shift; [ $# -gt 0 ] && shift
  local args=()
  local i c
  for i in "${!available[@]}"; do
    c=$("cmd_$name" "${available[$i]}" "$@")
    [ -n "$c" ] && args+=(-n "${labels[$i]}" "$c > /dev/null 2>&1")
  done
  [ ${#args[@]} -gt 0 ] || return 0
  echo
  scenarios+=("$out")
  echo "== $out"
  hyperfine --shell=bash --warmup 1 --runs "$RUNS" --style basic \
    --export-markdown "$OUT/$out.md" --export-json "$OUT/$out.json" "${args[@]}"
}

bench metadata
bench consume
bench produce
bench produce produce-lz4 lz4
if [ "$EXTENDED" = 1 ]; then
  header_topic="bench-headers-$run_id"
  ./bin/kafko -b "$BROKERS" topics create "$header_topic" -p "$PARTITIONS" -r "$REPLICATION" >/dev/null
  topics+=("$header_topic")
  ./bin/kafko -b "$BROKERS" produce -t "$header_topic" -H a=1 -H b=x -H a=2 < "$work/consume.txt"
  awk '{print "a:1,b:x,a:2\t" $0}' "$work/produce.txt" > "$work/headers.txt"
  bench startup
  bench produce produce-headers none headers
  bench json consume-json-headers
  bench commit consume-commit
fi

# Peak resident memory of one consume run per tool.
peak_rss_mb() {
  local f=$work/time.txt
  if /usr/bin/time -l true >/dev/null 2>&1; then          # macOS/BSD: bytes
    /usr/bin/time -l bash -c "exec $1 > /dev/null 2>&1" 2>"$f"
    awk '/maximum resident set size/ {printf "%.1f", $1 / 1048576}' "$f"
  else                                                     # GNU time: KiB
    /usr/bin/time -v bash -c "exec $1 > /dev/null 2>&1" 2>"$f"
    awk -F: '/Maximum resident set size/ {printf "%.1f", $2 / 1024}' "$f"
  fi
}

# Resolves symlinks (Homebrew installs links into bin/).
real_path() {
  local p=$1 l
  p=$(cd "$(dirname "$p")" && pwd -P)/$(basename "$p")
  while [ -L "$p" ]; do
    l=$(readlink "$p")
    case $l in /*) p=$l ;; *) p=$(dirname "$p")/$l ;; esac
    p=$(cd "$(dirname "$p")" && pwd -P)/$(basename "$p")
  done
  echo "$p"
}

# Shared libraries a binary loads that do not ship with the OS, recursively:
# on macOS everything outside /usr/lib and /System, on Linux everything except
# the C runtime (libc, libm, libpthread, libdl, librt, the dynamic loader).
shared_libs() {
  if [ "$(uname)" = Darwin ]; then
    local queue=("$1") seen=$'\n'"$1"$'\n' i=0 f d r
    while [ $i -lt ${#queue[@]} ]; do
      f=${queue[$i]}; i=$((i + 1))
      while read -r d; do
        case $d in /usr/lib/* | /System/* | @*) continue ;; esac
        [ -e "$d" ] || continue
        r=$(real_path "$d")
        case $seen in *$'\n'"$r"$'\n'*) continue ;; esac
        seen+="$r"$'\n'; queue+=("$r"); echo "$r"
      done < <(otool -L "$f" | tail -n +2 | awk '{print $1}')
    done
  else
    ldd "$1" 2>/dev/null | awk '/=> \// {print $3}' \
      | grep -vE '/(libc|libm|libpthread|libdl|librt|ld-linux[^/]*)\.so' \
      | while read -r d; do real_path "$d"; done | sort -u
  fi
}

# "total (binary + N libs)" in MiB, or just the size for a self-contained binary.
binary_size_mb() {
  local p bin libs=0 n=0 l
  p=$(real_path "$(command -v "$1")")
  bin=$(wc -c < "$p")
  while read -r l; do
    [ -n "$l" ] || continue
    libs=$((libs + $(wc -c < "$l"))); n=$((n + 1))
  done < <(shared_libs "$p")
  awk -v b="$bin" -v l="$libs" -v n="$n" 'BEGIN {
    if (n == 0) printf "%.1f", b / 1048576
    else printf "%.1f (%.1f + %d libs)", (b + l) / 1048576, b / 1048576, n
  }'
}

{
  echo "| Tool | Version | Binary + non-system libs (MiB) | Peak RSS consume $CONSUME_N (MiB) |"
  echo "|---|---|--:|--:|"
  for t in "${available[@]}"; do
    v=$(tool_version "$t")
    if [ "$t" = jvm-console ]; then
      echo "| $t | ${v:-?} | n/a (JVM + Kafka libs) | n/a (runs in the container) |"
      continue
    fi
    rss=$(peak_rss_mb "$(cmd_consume "$t")")
    echo "| $t | ${v:-?} | $(binary_size_mb "$t") | ${rss:-n/a} |"
  done
} > "$OUT/resources.md"

echo
echo "== resources"
cat "$OUT/resources.md"

{
  echo "# Benchmark run $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo
  echo "- Host: $(uname -sm), broker $BROKERS"
  echo "- Records: consume $CONSUME_N, produce $PRODUCE_N, value $VALUE_SIZE B, $PARTITIONS partitions, replication $REPLICATION"
  echo "- Tools: ${labels[*]}"
  echo "- Timer: $(hyperfine --version)"
  echo "- Runs: $RUNS (+1 warm-up)"
  for s in "${scenarios[@]}"; do echo; echo "## $s"; echo; cat "$OUT/$s.md"; done
  echo; echo "## resources"; echo; cat "$OUT/resources.md"
} > "$OUT/summary.md"
echo
echo "bench: results in $OUT/summary.md"
