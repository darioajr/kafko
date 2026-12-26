"""Cross-check the local build against Apache Kafka and kafko-rs 0.3.0."""
import json
import os
import select
import signal
import subprocess
import time
import uuid

engine = os.getenv("ENGINE", "docker")
broker = os.getenv("BROKERS", "127.0.0.1:19092")
container = os.getenv("JVM_CONTAINER", "kafko-go-dev-kafka")
go = ["./bin/kafko", "-b", broker]
rust = [os.getenv("RUST_BIN", "kafko-rs"), "-b", broker]
topic = "interop-" + uuid.uuid4().hex


def run(args, data=None):
    return subprocess.run(args, input=data, text=True, stdout=subprocess.PIPE,
                          timeout=45, check=True).stdout


def java(tool, *args, data=None):
    return run([engine, "exec", "-i", container, "/opt/kafka/bin/kafka-" + tool + ".sh",
                "--bootstrap-server", broker, *args], data)


def consume(client, *args):
    return run(client + ["consume", "-t", topic, *args])


def describe(group, expected):
    for _ in range(30):
        result = run(go + ["groups", "describe", group])
        if any(line.split() == [topic, "0", *expected.split()] for line in result.splitlines()):
            return result
        time.sleep(.2)
    raise AssertionError(result)


def signal_test(sig, mode):
    group = topic + mode + str(sig)
    with subprocess.Popen(go + ["consume", "-t", topic, "-G", group, "--from-beginning", mode],
                          stdout=subprocess.PIPE, text=True) as proc:
        try:
            assert select.select([proc.stdout], [], [], 20)[0], "no records on live pipe"
            assert proc.stdout.readline() == "one\n"
            if mode == "--auto-commit":
                describe(group, "4 4 0")
            else:
                assert "Stable" in describe(group, "- 4 -")
            proc.send_signal(sig)
            assert proc.wait(timeout=15) == 0
        finally:
            if proc.poll() is None:
                proc.kill()
    describe(group, "4 4 0")


assert "0.3.0" in run(rust + ["version"])
# Epoch-zero segments can be removed immediately by Kafka's retention task.
java("topics", "--create", "--topic", topic, "--partitions", "1",
     "--replication-factor", "1", "--config", "retention.ms=-1")
try:
    run(go + ["produce", "-t", topic, "--timestamp-ms", "0", "--compression", "zstd",
              "-H", "a=1", "-H", "b=x", "-H", "a=2"], "one\ntwo\n")
    out = java("console-consumer", "--topic", topic, "--from-beginning", "--max-messages", "2",
               "--timeout-ms", "15000", "--formatter-property", "print.headers=true",
               "--formatter-property", "print.timestamp=true")
    assert "CreateTime:0\ta:1,b:x,a:2\tone" in out, out
    print("Go -> Java OK", flush=True)
    record = json.loads(consume(rust, "--from-beginning", "-n", "1", "-f", "json", "-H"))
    assert record["timestamp_ms"] == 0 and record["headers"] == {"a": ["1", "2"], "b": "x"}, record
    print("Go -> Rust OK", flush=True)
    java("console-producer", "--topic", topic, "--property", "parse.headers=true",
         data="a:3,b:y,a:4\tthree\n")
    run(rust + ["produce", "-t", topic, "--timestamp", "0", "--compression", "lz4",
                "-H", "a=3", "-H", "b=y", "-H", "a=4"], "four\n")
    records = [json.loads(line) for line in consume(go, "-p", "0", "-o", "2", "-n", "2",
                                                     "-H", "-f", "json").splitlines()]
    assert [r["value"] for r in records] == ["three", "four"], records
    for r in records:
        assert r["headers"] == {"a": ["3", "4"], "b": "y"}, r
        assert [h["key"] for h in r["header_entries"]] == ["a", "b", "a"]
    assert records[1]["timestamp_ms"] == 0
    print("Java/Rust -> Go OK", flush=True)
    group = topic + "-go"
    assert consume(go, "-G", group, "--from-beginning", "--commit", "-n", "1") == "one\n"
    out = java("consumer-groups", "--describe", "--group", group)
    assert any(line.split()[:6] == [group, topic, "0", "1", "4", "3"] for line in out.splitlines()), out
    assert consume(go, "-G", group, "-n", "1") == "two\n"
    describe(group, "1 4 3")
    group = topic + "-java"
    java("console-consumer", "--group", group, "--topic", topic, "--from-beginning",
         "--consumer-property", "enable.auto.commit=true", "--max-messages", "4", "--timeout-ms", "15000")
    describe(group, "4 4 0")
    group = topic + "-rust"
    assert consume(rust, "-G", group, "--from-beginning", "--commit", "-n", "1") == "one\n"
    describe(group, "1 4 3")
    print("Go -> Java, Java/Rust -> Go commits OK", flush=True)
    signal_test(signal.SIGINT, "--commit")
    signal_test(signal.SIGTERM, "--auto-commit")
    print("Active and inactive groups, SIGINT/SIGTERM OK")
finally:
    run(go + ["topics", "delete", topic])


def rebalance_test():
    name = topic + "-rebalance"
    group = name + "-g"
    children = []
    run(go + ["topics", "create", name, "-p", "2"])
    try:
        for p in ("0", "1"):
            run(go + ["produce", "-t", name, "-p", p], p + "\n")

        def member(*flags):
            proc = subprocess.Popen(go + ["consume", "-t", name, "-G", group,
                                          "--from-beginning", *flags],
                                    stdout=subprocess.PIPE, bufsize=0)
            children.append(proc)
            return proc

        def read(proc):
            assert select.select([proc.stdout], [], [], 30)[0], "member stalled"
            return proc.stdout.readline().decode().strip()

        first = member("--commit")
        assert {read(first), read(first)} == {"0", "1"}
        second = member()
        transferred = read(second)
        assert transferred in ("0", "1")
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=20) == 0
        second.send_signal(signal.SIGTERM)
        assert second.wait(timeout=20) == 0
        result = run(go + ["groups", "describe", group])
        rows = [line.split() for line in result.splitlines() if line.startswith(name + " ")]
        assert rows == [[name, str(1 - int(transferred)), "1", "1", "0"]], result
        print("Rebalance preserved the new owner's uncommitted position")
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            proc.stdout.close()
        run(go + ["topics", "delete", name])


rebalance_test()


def keyed_partition_test():
    name = topic + "-keys"
    run(go + ["topics", "create", name, "-p", "5"])
    try:
        keys = [f"order-{i}" for i in range(100)]
        java("console-producer", "--topic", name, "--property", "parse.key=true",
             data="".join(f"{key}\tjava\n" for key in keys))
        run(go + ["produce", "-t", name, "-K"], "".join(f"{key}\tgo\n" for key in keys))
        out = run(go + ["consume", "-t", name, "--from-beginning", "-n", "200", "-K", "-f", "json"])
        partitions = {"java": {}, "go": {}}
        for record in map(json.loads, out.splitlines()):
            partitions[record["value"]][record["key"]] = record["partition"]
        assert len(partitions["java"]) == len(keys)
        assert len(set(partitions["java"].values())) == 5
        assert partitions["go"] == partitions["java"], partitions
        print("Java and Go placed 100 keys on the same partitions")
    finally:
        run(go + ["topics", "delete", name])


keyed_partition_test()
