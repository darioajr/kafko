#!/usr/bin/env python3
"""Produce benchmark over value sizes, codecs and kinds of data.

Every input file holds the same number of value bytes and is identical between
runs. Tools take turns within each round, so a slow spell of the machine does
not hit only one of them. The compressed size is what the topic uses on the
broker. See bench/README.md.
"""
import csv
import hashlib
import itertools
import json
import os
import platform
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

BROKERS = os.getenv("BROKERS", "127.0.0.1:19092")
TOOLS = os.getenv("TOOLS", "./bin/kafko kcat kafko-rs").split()
DATA = os.getenv("DATA", "repeated json random").split()
SIZES = [int(s) for s in os.getenv("SIZES", "100 1024 10240 102400").split()]
CODECS = os.getenv("CODECS", "none gzip snappy lz4 zstd").split()
INPUT_BYTES = int(os.getenv("INPUT_BYTES", "65536000"))
PARTITIONS = os.getenv("PARTITIONS", "3")
REPLICATION = os.getenv("REPLICATION", "1")
RUNS = int(os.getenv("RUNS", "3"))
OUT = os.getenv("OUT", "bench/results/matrix")
KAFKO = "./bin/kafko"
SEED = 12


def die(message):
    sys.exit(f"bench-matrix: {message}")


def run(args, **kwargs):
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, timeout=600, **kwargs).stdout


def repeated(size, count):
    """The values of bench.sh: a counter followed by repeated characters."""
    for i in range(count):
        yield (b"%010d" % (i + 1)).ljust(size, b"x")[:size]


def json_values(size, count):
    """Compact order events. Only random() is used because Python guarantees
    the same sequence for a seed in every version."""
    rng = random.Random(SEED).random
    pick = lambda options: options[int(rng() * len(options))]
    number = lambda limit: int(rng() * limit)
    words = ("customer asked for delivery after work and a call before arrival please leave the "
             "package with the neighbour if nobody answers fragile item gift wrap invoice sent by "
             "email discount applied to next order payment confirmed stock reserved").split()
    at = 1767225600000
    for i in range(count):
        at += number(2000)
        # The first field fits in the smallest value. The others follow as
        # space allows, and a free-text note fills the rest exactly.
        head = f'{{"id":{1000000 + i},"at":{at},"status":"{pick(["paid", "sent", "new", "done"])}"'
        items = []
        room = size - len(head) - len(',"items":[]') - len(',"note":""}')
        while True:
            item = (f'{{"sku":"{pick("ABCDEFGH")}{number(100000):05d}","qty":{1 + number(9)},'
                    f'"price":{number(100000) / 100:.2f},"store":"{pick(["sao-paulo", "recife", "porto-alegre", "manaus"])}"}}')
            if len(item) + 1 > room * 0.8:
                break
            room -= len(item) + 1
            items.append(item)
        if items:
            head += ',"items":[' + ",".join(items) + "]"
        room = size - len(head) - len(',"note":""}')
        note = ""
        while len(note) < room:
            note += pick(words) + " "
        value = f'{head},"note":"{note[:room]}"}}'.encode()
        if len(value) != size:
            die(f"JSON values need at least {len(value)} bytes")
        yield value


def random_values(size, count):
    """Bytes that no codec can shrink, without line breaks and NUL."""
    raw = hashlib.shake_128(b"kafko %d" % SEED).digest(size * count * 103 // 100 + 4096)
    raw = raw.translate(None, b"\n\r\0")
    if len(raw) < size * count:
        die("not enough random bytes")
    for i in range(count):
        yield raw[i * size:(i + 1) * size]


GENERATORS = {"repeated": repeated, "json": json_values, "random": random_values}


def produce_args(tool, topic, codec):
    if os.path.basename(tool) == "kcat":
        return [tool, "-b", BROKERS, "-t", topic, "-P", "-X", "acks=all", "-z", codec]
    return [tool, "-b", BROKERS, "produce", "-t", topic, "--acks", "all", "--compression", codec]


def version(tool):
    kcat = os.path.basename(tool) == "kcat"
    out = run([tool, "-V"] if kcat else [tool, "version"], stderr=subprocess.STDOUT).decode()
    if kcat:
        return next(line for line in out.splitlines() if line.startswith("Version"))[8:].split(" (")[0]
    return out.splitlines()[0].split()[-1]


def digest(lines):
    """Hash records in any order, since partitions interleave."""
    return hashlib.sha256(b"\n".join(sorted(lines))).hexdigest()


def measure(stat, path, want, count, codec, turn):
    """Time every tool on one input and codec."""
    topics = {t: f"bench-matrix-{os.getpid()}-{time.time_ns()}-{i}" for i, t in enumerate(TOOLS)}
    times = {t: [] for t in TOOLS}
    created = []
    try:
        for topic in topics.values():
            run([KAFKO, "-b", BROKERS, "topics", "create", topic, "-p", PARTITIONS, "-r", REPLICATION])
            created.append(topic)
        for r in range(RUNS + 1):
            shift = (turn + r) % len(TOOLS)
            for tool in TOOLS[shift:] + TOOLS[:shift]:
                with open(path, "rb") as f:
                    start = time.perf_counter()
                    run(produce_args(tool, topics[tool], codec), stdin=f, stderr=subprocess.DEVNULL)
                    elapsed = time.perf_counter() - start
                if r > 0:
                    times[tool].append(elapsed)
                    continue
                # The warm-up run also proves that the values arrive unchanged.
                got = run([KAFKO, "-b", BROKERS, "consume", "-t", topics[tool], "--from-beginning", "-n", str(count)],
                          stderr=subprocess.DEVNULL)
                if digest(got[:-1].split(b"\n")) != want:
                    die(f"{tool} changed the values with {codec}")
        stats = {}
        for tool, topic in topics.items():
            stats[tool] = json.loads(run([stat, BROKERS, topic]))
            if stats[tool]["records"] != count * (RUNS + 1):
                die(f"{tool} wrote {stats[tool]['records']} records, expected {count * (RUNS + 1)}")
        return times, {t: s["bytes"] / (RUNS + 1) for t, s in stats.items()}
    finally:
        if created:
            run([KAFKO, "-b", BROKERS, "topics", "delete", *created])


def table(rows, form):
    tools = list(dict.fromkeys(r["tool"] for r in rows))
    lines = ["| Data | Value | Codec | " + " | ".join(tools) + " |", "|---|--:|---|" + "--:|" * len(tools)]
    for key, group in itertools.groupby(rows, key=lambda r: (r["data"], r["value_bytes"], r["codec"])):
        cells = {r["tool"]: form(r) for r in group}
        lines.append(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells[t] for t in tools) + " |")
    return "\n".join(lines)


def main():
    global TOOLS
    if RUNS < 1:
        die("RUNS must be positive")
    if len(set(TOOLS)) != len(TOOLS):
        die("TOOLS contains duplicates")
    for name in DATA:
        if name not in GENERATORS:
            die(f"unknown data {name!r} (use {' '.join(GENERATORS)})")
    for size in SIZES:
        if size < 100 or INPUT_BYTES < size or INPUT_BYTES % size:
            die(f"each size must be at least 100 and divide INPUT_BYTES={INPUT_BYTES}, got {size}")
    for tool in TOOLS:
        if not shutil.which(tool):
            print(f"bench-matrix: skipping {tool} (not found)")
    TOOLS = [t for t in TOOLS if shutil.which(t)] or die("no tools found")
    if not os.access(KAFKO, os.X_OK):
        die("run make build first")
    if subprocess.run([KAFKO, "-b", BROKERS, "metadata"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode:
        die(f"broker {BROKERS} not reachable")
    labels = {t: f"{os.path.basename(t)} {version(t)}" for t in TOOLS}
    if len(set(labels.values())) != len(TOOLS):
        labels = {t: f"{t} {version(t)}" for t in TOOLS}
    os.makedirs(OUT, exist_ok=True)
    rows, inputs = [], []
    started = time.time()
    with tempfile.TemporaryDirectory() as work:
        stat = os.path.join(work, "topicstat")
        run(["go", "build", "-o", stat, "./bench/topicstat"])
        path = os.path.join(work, "input")
        for data, size in itertools.product(DATA, SIZES):
            count = INPUT_BYTES // size
            values = list(GENERATORS[data](size, count))
            with open(path, "wb") as f:
                f.write(b"\n".join(values) + b"\n")
            with open(path, "rb") as f:
                inputs.append((data, size, count, hashlib.sha256(f.read()).hexdigest()))
            want = digest(values)
            del values
            for turn, codec in enumerate(CODECS):
                times, stored = measure(stat, path, want, count, codec, turn)
                for tool in TOOLS:
                    mean = statistics.mean(times[tool])
                    rows.append({
                        "data": data, "value_bytes": size, "codec": codec, "tool": labels[tool], "records": count,
                        "mean_s": round(mean, 4),
                        "stddev_s": round(statistics.stdev(times[tool]), 4) if RUNS > 1 else "",
                        "mb_per_s": round(INPUT_BYTES / 1e6 / mean, 1),
                        "stored_bytes": round(stored[tool]),
                        "stored_percent": round(100 * stored[tool] / INPUT_BYTES, 1),
                        "runs_s": " ".join(f"{t:.4f}" for t in times[tool]),
                    })
                print(f"{data:9}{size:>7} {codec:7}" + "  ".join(
                    f"{r['tool'].split()[0]} {r['mb_per_s']} MB/s {r['stored_percent']}%" for r in rows[-len(TOOLS):]), flush=True)

    with open(os.path.join(OUT, "matrix.csv"), "w", newline="") as f:
        writer = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    spread = lambda r: f" ± {r['stddev_s'] * 1000:.0f}" if r["stddev_s"] != "" else ""
    with open(os.path.join(OUT, "matrix.md"), "w") as f:
        f.write("\n".join([
            f"# Payload and compression run {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(started))}", "",
            f"- Host: {platform.system()} {platform.machine()}, broker {BROKERS}, {PARTITIONS} partitions, replication {REPLICATION}, acks=all",
            f"- Input: {INPUT_BYTES} value bytes per run", f"- Runs: {RUNS} (+1 warm-up), {time.time() - started:.0f} s in total", "",
            "## MB/s", "", table(rows, lambda r: str(r["mb_per_s"])), "",
            "## Wall time in ms", "", table(rows, lambda r: f"{r['mean_s'] * 1000:.0f}" + spread(r)), "",
            "## Size on the broker, percent of the value bytes", "", table(rows, lambda r: str(r["stored_percent"])), "",
            "## Inputs", "", "| Data | Value | Records | SHA-256 |", "|---|--:|--:|---|",
            *(f"| {d} | {s} | {n} | `{h}` |" for d, s, n, h in inputs), ""]))
    print(f"bench-matrix: results in {OUT}/matrix.md")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as e:
        die(f"failed with status {e.returncode}: {' '.join(e.cmd)}")
