"""Java producer and Python build the same event ids and envelope bytes (ingested_at_ms aside).

Runs the producer in --dry-run against PySpark's bundled Parquet/Hadoop jars. With the real build
(streaming/producer/target/olx-replay-producer.jar) set PRODUCER_JAR; otherwise the test compiles the
producer against signature stubs for kafka-clients (dry-run never touches Kafka)."""
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "streaming/producer/src/main/java/com/pathrank/stream/OlxReplayProducer.java"


def _classpath(tmp):
    jar = os.environ.get("PRODUCER_JAR")
    if jar:
        return jar
    if not shutil.which("javac"):
        pytest.skip("no javac")
    try:
        import pyspark
    except ImportError:
        pytest.skip("needs pyspark jars")
    jars = Path(pyspark.__file__).parent / "jars"
    deps = [str(p) for p in jars.glob("*.jar")]
    stubs = ROOT / "tests" / "java_stubs"
    out = tmp / "classes"
    r = subprocess.run(["javac", "-d", str(out), "-cp", os.pathsep.join(deps),
                        *map(str, stubs.rglob("*.java")), str(SRC)], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-2000:]
    return os.pathsep.join([str(out), *deps])


def test_java_and_python_envelopes_match(tmp_path):
    from pathrank.streaming.events import synth_events
    from pathrank.streaming.identity import dataset_version, envelope
    ev = synth_events(str(tmp_path / "events.parquet"), n_events=500, n_users=50, n_items=20)
    cp = _classpath(tmp_path)
    dump = tmp_path / "dump.txt"
    r = subprocess.run(["java", "-cp", cp, "com.pathrank.stream.OlxReplayProducer", "--parquet", str(ev),
                        "--dry-run", "--replay-run-id", "parity", "--start-row", "100",
                        "--dump-file", str(dump), "--dump-n", "50", "--out", str(tmp_path / "p.json")],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-3000:]
    import pyarrow.parquet as pq
    t = pq.read_table(ev).to_pylist()
    ver = dataset_version(ev)
    summ = json.loads((tmp_path / "p.json").read_text())
    assert summ["dataset_version"] == ver and summ["sent"] == 400
    java = dump.read_text().splitlines()
    assert len(java) == 50
    for k, line in enumerate(java):
        row = t[100 + k]
        py = envelope(f"{ver}:{100 + k}", row["user"], row["item"], row["event"], row["timestamp"], 0, "parity")
        mask = re.compile(r'"ingested_at_ms":\d+')
        assert mask.sub('"ingested_at_ms":0', line) == py, (line, py)
    _ = sys
