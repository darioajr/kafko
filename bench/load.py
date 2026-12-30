#!/usr/bin/env python3
"""Sustained load on a three-broker cluster while one broker restarts.

Several kafko producers send records at a fixed rate, and a consumer group of
several kafko consumers reads them. Each record carries its producer, sequence
number and scheduled time. Latency counts from the scheduled time, so records
that wait behind a stalled producer show the whole delay. Afterwards every
record is accounted for. See bench/README.md.
"""
import csv
import json
import os
import platform
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time

BROKERS = os.getenv("BROKERS", "127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094")
ENGINE = os.getenv("ENGINE", "docker")
CONTAINER = os.getenv("CONTAINER", "kafko-go-dev-cluster-")  # followed by the broker ID
SCENARIOS = os.getenv("SCENARIOS", "steady stop kill").split()
PRODUCERS = int(os.getenv("PRODUCERS", "4"))
CONSUMERS = int(os.getenv("CONSUMERS", "3"))
PARTITIONS = int(os.getenv("PARTITIONS", "48"))
RATE = int(os.getenv("RATE", "20000"))  # records per second, all producers together
VALUE_SIZE = int(os.getenv("VALUE_SIZE", "1024"))
DURATION = int(os.getenv("DURATION", "60"))  # measured seconds per run
DOWNTIME = int(os.getenv("DOWNTIME", "10"))  # seconds until the broker starts again
RUNS = int(os.getenv("RUNS", "3"))
OUT = os.getenv("OUT", "bench/results/load")
KAFKO = "./bin/kafko"
WARMUP = 5  # seconds that are sent but not measured
TICK = 0.01


def die(message):
    sys.exit(f"bench-load: {message}")


def run(args, **kwargs):
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, timeout=120, **kwargs).stdout


class Producer(threading.Thread):
    """Feeds one kafko process with records at their scheduled times."""

    def __init__(self, index, topic, begin, log):
        super().__init__(daemon=True)
        self.index, self.begin, self.sent = index, begin, 0
        self.process = subprocess.Popen([KAFKO, "-b", BROKERS, "produce", "-t", topic, "--acks", "all"],
                                        stdin=subprocess.PIPE, stderr=log)

    def run(self):
        rate = RATE / PRODUCERS
        total = int(rate * (WARMUP + DURATION))
        filler = b"x" * (VALUE_SIZE - 32)
        pipe = self.process.stdin
        try:
            while self.sent < total:
                due = min(total, int((time.time() - self.begin) * rate))
                if due <= self.sent:
                    time.sleep(TICK)
                    continue
                # Bounded batches keep a producer that has fallen behind responsive.
                due = min(due, self.sent + 1000)
                pipe.write(b"".join(b"%03d %010d %016d %s\n" % (self.index, i, (self.begin + i / rate) * 1e6, filler)
                                    for i in range(self.sent, due)))
                pipe.flush()
                self.sent = due
            pipe.close()
        except BrokenPipeError:
            pass  # the exit status tells why


class Consumer(threading.Thread):
    """Runs one member of the consumer group and notes when records arrive. A
    member that exits is started again, as a service manager would do."""

    def __init__(self, topic, group, log):
        super().__init__(daemon=True)
        self.args = [KAFKO, "-b", BROKERS, "consume", "-t", topic, "-G", group, "--from-beginning", "--auto-commit"]
        self.log, self.stopping, self.exits = log, False, 0
        self.arrivals = []  # (arrival, scheduled, producer, sequence)
        self.start_process()

    def start_process(self):
        self.process = subprocess.Popen(self.args, stdout=subprocess.PIPE, stderr=self.log)

    def run(self):
        while True:
            self.read()
            self.process.wait()
            if self.stopping:
                return
            self.exits += 1
            time.sleep(1)
            self.start_process()

    def read(self):
        rest = b""
        fd = self.process.stdout.fileno()
        while chunk := os.read(fd, 1 << 20):
            now = time.time()
            lines = (rest + chunk).split(b"\n")
            rest = lines.pop()
            self.arrivals.extend((now, int(line[15:31]) / 1e6, int(line[:3]), int(line[4:14])) for line in lines)

    def stop(self):
        self.stopping = True
        self.process.send_signal(signal.SIGINT)


def account(topic, records, sent):
    """Reads the whole topic without the group and counts lost and repeated records."""
    seen = [bytearray(n) for n in sent]
    repeated = 0
    if records:
        reader = subprocess.Popen([KAFKO, "-b", BROKERS, "consume", "-t", topic, "--from-beginning", "-n", str(records)], stdout=subprocess.PIPE)
        for line in reader.stdout:
            producer, sequence = int(line[:3]), int(line[4:14])
            repeated += seen[producer][sequence]
            seen[producer][sequence] = 1
        if reader.wait():
            die("could not read the topic back")
    return sum(s.count(0) for s in seen), repeated


def percentile(values, q):
    """Expects sorted values."""
    return values[min(len(values) - 1, int(len(values) * q))]


def kafka_tool(name, *args):
    return run([ENGINE, "exec", CONTAINER + "1", f"/opt/kafka/bin/{name}.sh", "--bootstrap-server", "localhost:9092", *args]).decode()


def controller():
    out = kafka_tool("kafka-metadata-quorum", "describe", "--status")
    return int(next(line.split()[1] for line in out.splitlines() if line.startswith("LeaderId")))


def topic_state(stat, *args):
    """Retries, since a new topic or a leader election takes a moment to reach every broker."""
    for _ in range(20):
        try:
            return json.loads(run([stat, BROKERS, *args], stderr=subprocess.DEVNULL))
        except subprocess.CalledProcessError:
            time.sleep(0.5)
    return json.loads(run([stat, BROKERS, *args]))  # shows the error


def one_run(scenario, broker, stat, work):
    # A restarted broker leads nothing until Kafka rebalances, minutes later.
    kafka_tool("kafka-leader-election", "--election-type", "preferred", "--all-topic-partitions")
    name = f"bench-load-{os.getpid()}-{time.time_ns()}"
    run([KAFKO, "-b", BROKERS, "topics", "create", name, "-p", str(PARTITIONS), "-r", "3"])
    # Hit the broker that coordinates the group, which is the harder case.
    group = name
    while scenario != "steady" and topic_state(stat, name, group)["coordinator"] != broker:
        group += "x"
        if len(group) > 200:
            die(f"broker {broker} coordinates no group")
    log_path = os.path.join(work, "stderr")
    producers, consumers = [], []
    events = {}
    result = {"scenario": scenario, "broker": broker if scenario != "steady" else "",
              "active_controller": controller() == broker if scenario != "steady" else ""}
    try:
        with open(log_path, "wb") as log:
            consumers = [Consumer(name, group, log) for _ in range(CONSUMERS)]
            for c in consumers:
                c.start()
            time.sleep(4)  # let the group settle
            begin = time.time()
            producers = [Producer(i, name, begin, log) for i in range(PRODUCERS)]
            for p in producers:
                p.start()
            measured = begin + WARMUP
            if scenario != "steady":
                time.sleep(max(0, measured + DURATION / 4 - time.time()))
                events["down"] = time.time()
                run([ENGINE, "stop", "-t", "30", CONTAINER + str(broker)] if scenario == "stop" else [ENGINE, "kill", CONTAINER + str(broker)])
                time.sleep(max(0, events["down"] + DOWNTIME - time.time()))
                run([ENGINE, "start", CONTAINER + str(broker)])
                events["up"] = time.time()
                while True:
                    try:
                        if json.loads(run([stat, BROKERS, name], stderr=subprocess.DEVNULL))["under_replicated"] == 0:
                            break
                    except subprocess.CalledProcessError:
                        pass  # the broker is not ready yet
                    if time.time() > events["up"] + 120:
                        die("the replicas did not recover")
                    time.sleep(0.5)
                events["in_sync"] = time.time()
            for p in producers:
                p.join(timeout=WARMUP + DURATION + 120)
                if p.is_alive() or p.process.wait(timeout=120):
                    die(f"a producer failed, exit status {p.process.poll()}")
            sent = [p.sent for p in producers]
            deadline = time.time() + 60
            while sum(len(c.arrivals) for c in consumers) < sum(sent) and time.time() < deadline:
                time.sleep(0.1)
            time.sleep(1)  # leave time for repeated records
            for c in consumers:
                c.stop()
            for c in consumers:
                c.join(timeout=60)
                if c.is_alive():
                    die("a consumer did not stop")
        records = topic_state(stat, name)["records"]
        lost, repeated = account(name, records, sent)
        if any(c.exits for c in consumers):
            with open(log_path, errors="replace") as f:
                print("a consumer exited: " + "; ".join(sorted({x.strip() for x in f if x.strip() and "retrying" not in x and ": produced " not in x}))[:500], flush=True)
    finally:
        for c in consumers:
            c.stopping = True
        for x in producers + consumers:
            if x.process.poll() is None:
                x.process.kill()
        if "down" in events and "up" not in events:
            run([ENGINE, "start", CONTAINER + str(broker)])
        if sys.exc_info()[0]:
            with open(log_path, errors="replace") as f:
                print(f.read()[-4000:], file=sys.stderr)
        run([KAFKO, "-b", BROKERS, "topics", "delete", name])

    # The first copy of each record defines its latency.
    first = {}
    arrivals = sorted(a for c in consumers for a in c.arrivals)
    for now, due, producer, sequence in arrivals:
        first.setdefault((producer, sequence), (now, due))
    end = measured + DURATION
    window = [(now, due) for now, due in first.values() if measured <= due < end]
    latency = sorted(now - due for now, due in window)
    moments = sorted(now for now, _ in window)
    slow = [due for now, due in window if now - due > 1]
    result.update({
        "sent": sum(sent), "lost": lost, "repeated_in_topic": repeated,
        "consumer_exits": sum(c.exits for c in consumers),
        "group_missed": sum(sent) - len(first), "group_repeated": len(arrivals) - len(first),
        "mb_per_s": round(len(window) * VALUE_SIZE / 1e6 / (max(moments[-1], end) - measured), 1),
        "p50_ms": round(percentile(latency, .5) * 1000, 1), "p99_ms": round(percentile(latency, .99) * 1000, 1),
        "p999_ms": round(percentile(latency, .999) * 1000, 1), "max_ms": round(latency[-1] * 1000, 1),
        "records_over_1s": len(slow),
        "longest_silence_ms": round(max(b - a for a, b in zip(moments, moments[1:])) * 1000, 1),
        "in_sync_after_start_s": round(events["in_sync"] - events["up"], 1) if events else "",
    })
    delays, received = [[] for _ in range(DURATION)], [0] * DURATION
    for now, due in window:
        delays[int(due - measured)].append(now - due)
        if now < end:
            received[int(now - measured)] += 1
    timeline = []
    for second, bucket in enumerate(delays):
        bucket.sort()
        timeline.append((second, received[second], round(percentile(bucket, .5) * 1000, 1), round(bucket[-1] * 1000, 1)))
    marks = {k: round(v - measured, 1) for k, v in events.items()}
    return result, timeline, marks


def main():
    for scenario in SCENARIOS:
        if scenario not in ("steady", "stop", "kill"):
            die(f"unknown scenario {scenario!r} (use steady stop kill)")
    if min(PRODUCERS, CONSUMERS, PARTITIONS, RATE, RUNS, DOWNTIME) < 1 or PRODUCERS > 999 or VALUE_SIZE < 64 or DURATION < 20:
        die("counts must be positive, VALUE_SIZE at least 64 and DURATION at least 20")
    if not os.access(KAFKO, os.X_OK):
        die("run make build first")
    if subprocess.run([KAFKO, "-b", BROKERS, "metadata"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode:
        die(f"cluster {BROKERS} not reachable, run make cluster-up first")
    os.makedirs(OUT, exist_ok=True)
    results, timelines = [], []
    started = time.time()
    version = run([KAFKO, "version"]).decode().splitlines()[0].split()[-1]
    with tempfile.TemporaryDirectory() as work:
        stat = os.path.join(work, "topicstat")
        run(["go", "build", "-o", stat, "./bench/topicstat"])
        for r in range(RUNS):
            for scenario in SCENARIOS:
                result, timeline, marks = one_run(scenario, r % 3 + 1, stat, work)
                results.append({"run": r + 1, **result})
                timelines.extend({"run": r + 1, "scenario": scenario, "second": s, "received": n, "p50_ms": p50, "max_ms": top}
                                 for s, n, p50, top in timeline)
                print(f"run {r + 1} {scenario:7}" + " ".join(f"{k}={v}" for k, v in result.items() if k != "scenario" and v != ""), marks or "", flush=True)

    for name, rows in (("load.csv", results), ("timeline.csv", timelines)):
        with open(os.path.join(OUT, name), "w", newline="") as f:
            writer = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)

    def span(scenario, field):
        values = [r[field] for r in results if r["scenario"] == scenario and r[field] != ""]
        if not values:
            return "—"
        low, mid, high = min(values), statistics.median(values), max(values)
        return f"{mid:g}" if low == high else f"{mid:g} ({low:g}–{high:g})"
    fields = {"MB/s received": "mb_per_s", "Latency p50, ms": "p50_ms", "Latency p99, ms": "p99_ms", "Latency p99.9, ms": "p999_ms",
              "Latency max, ms": "max_ms", "Records slower than 1 s": "records_over_1s", "Longest silence of the group, ms": "longest_silence_ms",
              "Replicas in sync after the start, s": "in_sync_after_start_s", "Lost records": "lost", "Repeated in the topic": "repeated_in_topic",
              "Consumer processes that exited": "consumer_exits", "Missed by the group": "group_missed", "Repeated to the group": "group_repeated"}
    with open(os.path.join(OUT, "load.md"), "w") as f:
        f.write("\n".join([
            f"# Sustained load run {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(started))}", "",
            f"- Host: {platform.system()} {platform.machine()}, kafko {version}, brokers {BROKERS}",
            f"- Topic: {PARTITIONS} partitions, replication 3, acks=all",
            f"- Load: {RATE} records/s of {VALUE_SIZE} B from {PRODUCERS} producers to a group of {CONSUMERS} consumers, {DURATION} s measured after {WARMUP} s",
            f"- Runs: {RUNS} per scenario, restarting broker 1, 2 and 3 in turn after {DURATION // 4} s for {DOWNTIME} s", "",
            "Median of the runs, with the lowest and highest in parentheses.", "",
            "| | " + " | ".join(SCENARIOS) + " |", "|---|" + "--:|" * len(SCENARIOS),
            *(f"| {label} | " + " | ".join(span(s, field) for s in SCENARIOS) + " |" for label, field in fields.items()), ""]))
    print(f"bench-load: results in {OUT}/load.md")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as e:
        die(f"failed with status {e.returncode}: {' '.join(e.cmd)}")
