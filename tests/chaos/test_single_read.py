"""single_read topology (ADR-004): one Kafka read, window partials committed with each batch.
Must be exactly as correct as the three-query topology, and exact for late events too."""
import json
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.chaos.test_stream_recovery import SPARK, cli, reconcile, source, work  # noqa: F401  (fixtures)

pytestmark = pytest.mark.skipif(not SPARK, reason="needs pyspark + java 17+")
TOPO = {"streaming.topology": "single_read"}


def stream1(d, env=None, check=True):
    return cli(d, "stream", "--source", "files", "--files-dir", str(d / "kafka"), "--mode", "benchmark",
               "--expect-offsets", str(d / "kafka_expected_offsets.json"), "--settle", "3", "--max-wait", "240",
               env=env, check=check, **TOPO)


def rec1(d, check=True):
    cli(d, "reconcile", "--expect-offsets", str(d / "kafka_expected_offsets.json"), check=check, **TOPO)
    return json.loads((d / "results" / "reconciliation.r1.json").read_text())


def test_single_read_reconciles_and_records_stage_profile(work):
    stream1(work)
    r = rec1(work)
    assert r["pass"], r
    assert r["windows"]["job_popularity"]["matched"] > 0
    s = json.loads((work / "results" / "stream.r1.json").read_text())
    assert s["topology"] == "single_read"
    assert {"validate_stats", "dedup", "write_bronze", "partials", "lag_hist"} <= set(s["stage_ms_total"])


def test_single_read_counts_late_events_exactly(work):
    """The three-query topology drops a very late event from its window (fixed later by recompute);
    partials include it, so the windows are exact without a correction job."""
    t = pq.read_table(work / "events.parquet")
    pq.write_table(pa.concat_tables([t.slice(1), t.slice(0, 1)]), work / "events.parquet")
    shutil.rmtree(work / "kafka")
    cli(work, "kafka-files", "--out", str(work / "kafka"), "--chunk", "2000")
    stream1(work)
    r = rec1(work)
    assert r["pass"], r["windows"]
    assert r["windows"]["job_popularity"]["events_deficit_in_mismatches"] == 0


def test_single_read_crash_after_commit_is_exactly_once(work):
    assert stream1(work, env={"PATHRANK_FAULT": "after_commit@1"}, check=False).returncode != 0
    stream1(work)
    r = rec1(work)
    assert r["pass"], r
