"""Failure injection against the real streaming job (Spark local mode, Kafka-shaped file source).

Each test runs scripts/streaming.py in a subprocess, injects a failure with PATHRANK_FAULT, restarts,
and then requires the RECOVERED output to reconcile exactly (event ids, payloads, offsets, windows).
A restart alone never makes a test pass.

Not covered here (needs real Kafka/MinIO containers, tests/chaos/compose/): broker crash, leader
change, network partition, retention deleting offsets, MinIO outage. See docs/failure_modes.md.
"""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[2]
BASE = "configs/streaming_smoke.yaml"

try:
    import pyspark  # noqa: F401
    SPARK = shutil.which("java") is not None
except ImportError:
    SPARK = False
pytestmark = pytest.mark.skipif(not SPARK, reason="needs pyspark + java 17+")

N_EVENTS = 6000
CHUNK = 2000            # -> 3 source files -> batches 0, 1, 2


def sets(d: Path, run="r1", **extra):
    s = {"streaming.events_parquet": str(d / "events.parquet"), "streaming.local_lake": str(d / "lake"),
         "streaming.results_dir": str(d / "results"), "streaming.checkpoint_dir": str(d / "ck"),
         "streaming.trigger": "1 second", "streaming.run_id": run, "streaming.shuffle_partitions": 2,
         "streaming.batch_shuffle_partitions": 2, "streaming.driver_memory": "1g",
         "streaming.allow_reset": "true", "streaming.partitions": 3}
    s.update(extra)
    out = []
    for k, v in s.items():
        out += [f"{k}={v}"]
    return ["--set", *out]


def cli(d: Path, *args, run="r1", env=None, check=True, timeout=600, **extra):
    e = {**os.environ, "PYTHONUNBUFFERED": "1"}
    e.pop("PATHRANK_FAULT", None)
    e.update(env or {})
    r = subprocess.run([sys.executable, "scripts/streaming.py", *args, "--config", BASE, *sets(d, run, **extra)],
                       cwd=ROOT, capture_output=True, text=True, env=e, timeout=timeout)
    if check:
        assert r.returncode == 0, (r.returncode, r.stderr[-4000:])
    return r


def stream(d: Path, files="kafka", run="r1", env=None, check=True, max_wait=240, exp=None, **extra):
    exp = exp or str(d / f"{files}_expected_offsets.json")
    return cli(d, "stream", "--source", "files", "--files-dir", str(d / files), "--mode", "benchmark",
               "--expect-offsets", exp, "--settle", "4", "--max-wait", str(max_wait), run=run, env=env, check=check,
               **extra)


def reconcile(d: Path, run="r1", files="kafka", check=True, **extra):
    r = cli(d, "reconcile", "--expect-offsets", str(d / f"{files}_expected_offsets.json"), run=run, check=check, **extra)
    return json.loads((d / "results" / f"reconciliation.{run}.json").read_text()), r


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    d = tmp_path_factory.mktemp("src")
    cli(d, "synth", "--n", str(N_EVENTS), "--out", str(d / "events.parquet"))
    # 6000 events over 14 days is too sparse for 1 h windows; compress into ~12 hours
    t = pq.read_table(d / "events.parquet")
    ts = t["timestamp"].to_numpy()
    ts = ts.min() + (ts - ts.min()) // 28
    t = t.set_column(t.schema.get_field_index("timestamp"), "timestamp", pa.array(ts))
    pq.write_table(t, d / "events.parquet")
    cli(d, "kafka-files", "--out", str(d / "kafka"), "--chunk", str(CHUNK))
    return d


@pytest.fixture
def work(source, tmp_path):
    d = tmp_path / "w"
    d.mkdir()
    for name in ("events.parquet", "kafka", "kafka_expected_offsets.json"):
        src = source / name
        (shutil.copytree if src.is_dir() else shutil.copy)(src, d / name)
    return d


def test_clean_run_reconciles(work):
    stream(work)
    rec, _ = reconcile(work)
    assert rec["pass"], rec
    assert rec["canonical_events"] == N_EVENTS and rec["batches"] == 3
    assert rec["windows"]["job_popularity"]["matched"] > 0
    s = json.loads((work / "results" / "stream.r1.json").read_text())
    assert s["status"] == "complete" and s["counts"]["input"] == N_EVENTS


@pytest.mark.parametrize("point", ["before_write", "during_write", "before_commit", "after_commit"])
def test_crash_then_restart_is_exactly_once(work, point):
    r = stream(work, env={"PATHRANK_FAULT": f"{point}@1"}, check=False)
    assert r.returncode != 0, "fault did not fire"
    stream(work)                                             # restart from checkpoint, no fault
    rec, _ = reconcile(work)
    assert rec["pass"], (point, rec)
    assert rec["duplicate_event_ids"] == 0 and rec["missing_event_ids"] == 0


def test_storage_error_fails_visibly_then_recovers(work):
    r = stream(work, env={"PATHRANK_FAULT": "write_error@2"}, check=False)
    assert r.returncode != 0 and "injected storage failure" in (r.stderr + r.stdout)
    stream(work)
    rec, _ = reconcile(work)
    assert rec["pass"], rec


def test_lost_checkpoint_is_refused_then_new_run_dedups(work):
    stream(work)
    shutil.rmtree(work / "ck" / "r1")
    r = stream(work, check=False)
    assert r.returncode != 0 and "checkpoint" in r.stderr and "missing" in r.stderr
    stream(work, run="r2")                                   # documented recovery: new run id
    s2 = json.loads((work / "results" / "stream.r2.json").read_text())
    assert s2["counts"]["accepted"] == 0 and s2["counts"]["deduplicated"] == N_EVENTS
    rec, _ = reconcile(work, run="r1")
    assert rec["pass"]


def test_conflicting_writer_is_detected(work):
    """Batch 0 committed by us, then a second writer commits batch 1 with other offsets: we must refuse."""
    from pathrank.streaming.sink import CommitStore
    r = stream(work, env={"PATHRANK_FAULT": "before_write@1"}, check=False)
    assert r.returncode != 0
    store = CommitStore((work / "lake").resolve().as_uri())
    assert store.get("r1", 0) is not None and store.get("r1", 1) is None
    store.put_exclusive("r1", 1, {"run_id": "r1", "batch_id": 1, "offsets": {"0": [9999, 9999, 1]},
                                  "counts": {}, "tables": {}})
    r = stream(work, check=False)
    assert r.returncode != 0 and "different Kafka offsets" in (r.stderr + r.stdout)


def _extra_file(d: Path, name: str, rows: list[tuple[bytes, int, int]], ts_ms: int):
    """rows: (value, partition, offset)."""
    import numpy as np
    pq.write_table(pa.table({"key": pa.array([b"k"] * len(rows), pa.binary()),
                             "value": pa.array([r[0] for r in rows], pa.binary()),
                             "timestamp": pa.array(np.full(len(rows), ts_ms, "datetime64[ms]"), pa.timestamp("ms")),
                             "partition": pa.array([r[1] for r in rows], pa.int32()),
                             "offset": pa.array([r[2] for r in rows], pa.int64())}),
                   d / "kafka" / f"part-zz-{name}.parquet")


def test_malformed_duplicate_late_and_future_events(work):
    """One extra micro-batch with every kind of bad input, at contiguous new offsets on partition 0."""
    import time

    from pathrank.streaming.identity import envelope
    exp = json.loads((work / "kafka_expected_offsets.json").read_text())
    ver, nxt = exp["dataset_version"], exp["last_offsets"]["0"] + 1
    t = pq.read_table(work / "events.parquet")
    now = int(time.time() * 1000)
    u, i, e, ts = (t[c][5].as_py() for c in ("user", "item", "event", "timestamp"))
    def env(eid, uu=u, ii=i, ee=e, tt=ts):
        return envelope(f"{ver}:{eid}", uu, ii, ee, tt, now, "x").encode()
    bad = [b"{oops", b"",
           env(5).replace(b'"schema_version":1', b'"schema_version":9'),
           env("x-future", tt=now // 1000 + 86400),
           env("x-neguser", uu=-1),
           env("x-event", ee="purchase")]
    dups = [envelope(f"{ver}:{k}", *(t[c][k].as_py() for c in ("user", "item", "event", "timestamp")), now,
                     "replay").encode() for k in (5, 6, 7)]
    rows = [(v, 0, nxt + j) for j, v in enumerate(bad + dups)]
    _extra_file(work, "bad", rows, now)
    exp["last_offsets"]["0"] = nxt + len(rows) - 1
    (work / "kafka_expected_offsets.json").write_text(json.dumps(exp))

    stream(work)
    rec, _ = reconcile(work)
    assert rec["pass"], rec                                  # canonical = exactly the source events
    assert rec["quarantined"] == len(bad) and rec["deduplicated"] == len(dups)
    s = json.loads((work / "results" / "stream.r1.json").read_text())
    assert s["counts"]["input"] == N_EVENTS + len(rows)
    assert set(s["reject_reasons"]) == {"malformed_json", "empty_payload", "unsupported_schema_version",
                                        "future_ts", "invalid_id", "unsupported_event_type"}


def test_replayed_producer_run_is_deduplicated(work):
    """Same source rows published again at NEW offsets (producer restart): offset-level dedup would miss it."""
    exp = json.loads((work / "kafka_expected_offsets.json").read_text())
    base = {p: o + 1 for p, o in exp["last_offsets"].items()}
    (work / "base.json").write_text(json.dumps(base))
    cli(work, "kafka-files", "--out", str(work / "kafka2"), "--chunk", str(CHUNK), "--run", "replay",
        "--start-row", "0", "--rows", "2500", "--offset-base", str(work / "base.json"))
    for f in (work / "kafka2").iterdir():
        shutil.move(str(f), work / "kafka" / f.name)
    exp2 = json.loads((work / "kafka2_expected_offsets.json").read_text())
    exp["last_offsets"].update(exp2["last_offsets"])
    (work / "kafka_expected_offsets.json").write_text(json.dumps(exp))
    stream(work)
    rec, _ = reconcile(work)
    assert rec["pass"], rec
    assert rec["deduplicated"] == 2500 and rec["canonical_events"] == N_EVENTS


def test_very_late_event_kept_in_bronze_and_fixed_by_recompute(work):
    t = pq.read_table(work / "events.parquet")
    # append a real source row (the earliest) at the end of the stream: far behind the watermark
    late_src = t.slice(0, 1)
    rest = t.slice(1)
    pq.write_table(pa.concat_tables([rest, late_src]), work / "events.parquet")   # source = same rows
    shutil.rmtree(work / "kafka")
    cli(work, "kafka-files", "--out", str(work / "kafka"), "--chunk", str(CHUNK))
    # three_queries drops very late events from the windows (watermark) and recompute fixes them;
    # single_read (the default since v2.1) counts them exactly (tests/chaos/test_single_read.py)
    tq = {"streaming.topology": "three_queries"}
    stream(work, **tq)
    rec, _ = reconcile(work, check=False, **tq)
    assert rec["pass_events"], rec                         # bronze has it exactly once
    jp = rec["windows"]["job_popularity"]
    assert not jp["pass"] and jp["events_deficit_in_mismatches"] == 1   # stream window dropped it (late)
    cli(work, "recompute", **tq)
    from pathrank.streaming.reconciliation import reference_windows, reconcile_windows
    import pandas as pd
    got = pd.read_parquet(work / "lake" / "features" / "job_popularity_1h_reconciled")
    got = pd.DataFrame({"ws": got.window_start.astype("int64") // 10**9 if got.window_start.dtype.kind == "M"
                        else got.window_start, "item": got.item, "events": got.events, "contacts": got.contacts})
    src = pq.read_table(work / "events.parquet").to_pandas().rename(columns={"timestamp": "ts"})
    ref, _ = reference_windows(src)
    r = reconcile_windows(ref, got, "item", ["events", "contacts"], closed_by=10**12)
    assert r["pass"], r                                    # correction job is exact


def test_benchmark_timeout_is_a_failure(work):
    exp = json.loads((work / "kafka_expected_offsets.json").read_text())
    exp["last_offsets"]["0"] += 1000                       # offsets that will never arrive
    (work / "never.json").write_text(json.dumps(exp))
    r = stream(work, check=False, max_wait=25, exp=str(work / "never.json"))
    assert r.returncode == 2 and "INCOMPLETE" in r.stderr
    s = json.loads((work / "results" / "stream.r1.json").read_text())
    assert s["status"] == "incomplete"


def test_reset_requires_explicit_permission(work):
    r = cli(work, "stream", "--source", "files", "--files-dir", str(work / "kafka"), "--reset", "--mode",
            "continuous", check=False, **{"streaming.allow_reset": "false"})
    assert r.returncode != 0 and "Refusing" in r.stderr


def test_corrupted_bronze_fails_reconciliation(work, tmp_path):
    """Delete / duplicate / modify / replace one committed row: each must fail event reconciliation."""
    stream(work)
    rec, _ = reconcile(work)
    assert rec["pass"]
    lake = work / "lake"
    for kind in ("delete", "duplicate", "modify", "replace"):
        bad = tmp_path / f"bad_{kind}"
        shutil.copytree(work, bad)
        files = sorted((bad / "lake" / "bronze" / "data").rglob("*.parquet"))
        f = files[0]
        t = pq.read_table(f)
        if kind == "delete":
            t = t.slice(1)
        elif kind == "duplicate":
            t = pa.concat_tables([t, t.slice(0, 1)])
        elif kind == "modify":
            items = t["item"].to_pylist()
            items[0] += 1
            t = t.set_column(t.schema.get_field_index("item"), "item", pa.array(items, pa.int64()))
        else:
            ids = t["event_id"].to_pylist()
            ids[0] = "not-a-source-id"
            t = t.set_column(t.schema.get_field_index("event_id"), "event_id", pa.array(ids))
        pq.write_table(t, f)
        for crc in f.parent.glob(".*.crc"):                # Hadoop would reject the edited file outright
            crc.unlink()
        for old in (bad / "results").glob("reconciliation.*"):
            old.unlink()
        # manifests still point at the right dirs (paths are absolute into the copied tree? rewrite them)
        for m in (bad / "lake" / "_commits").rglob("*.json"):
            m.write_text(m.read_text().replace(str(lake.resolve()), str((bad / "lake").resolve())))
        r, proc = reconcile(bad, check=False)
        assert not r["pass"] and proc.returncode == 1, kind
        key = {"delete": "missing_event_ids", "duplicate": "duplicate_event_ids",
               "modify": "payload_mismatches", "replace": "unexpected_event_ids"}[kind]
        assert r[key] >= 1, (kind, r)


def test_retention_gap_is_data_loss(work):
    """The producer acked offsets below what the stream can read (retention deleted the head of the
    log). failOnDataLoss cannot see this on a fresh checkpoint; the offset check must, with exit 3."""
    exp = json.loads((work / "kafka_expected_offsets.json").read_text())
    exp["first_offsets"] = {p: -10 for p in exp["last_offsets"]}      # 10 acked records per partition are gone
    (work / "gap.json").write_text(json.dumps(exp))
    r = stream(work, run="r_gap", check=False, max_wait=120, exp=str(work / "gap.json"))
    assert r.returncode == 3 and "DATA LOSS" in r.stderr, (r.returncode, r.stderr[-2000:])
    s = json.loads((work / "results" / "stream.r_gap.json").read_text())
    assert s["status"] == "data_loss" and s["data_loss"]["0"]["kind"] == "start_gap"
