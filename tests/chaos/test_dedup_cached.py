"""dedup_state=cached must be exactly as correct as the default re-read: replay, crash after commit,
and a restart (state rebuilt from committed bronze)."""
import json
import shutil

import pytest

from tests.chaos.test_stream_recovery import CHUNK, SPARK, cli, source, work  # noqa: F401  (fixtures)

pytestmark = pytest.mark.skipif(not SPARK, reason="needs pyspark + java 17+")
C = {"streaming.dedup_state": "cached"}


def stream_c(d, env=None, check=True, run="r1"):
    return cli(d, "stream", "--source", "files", "--files-dir", str(d / "kafka"), "--mode", "benchmark",
               "--expect-offsets", str(d / "kafka_expected_offsets.json"), "--settle", "3", "--max-wait", "240",
               env=env, check=check, run=run, **C)


def rec_c(d, run="r1"):
    cli(d, "reconcile", "--expect-offsets", str(d / "kafka_expected_offsets.json"), run=run, check=False, **C)
    return json.loads((d / "results" / f"reconciliation.{run}.json").read_text())


def test_cached_dedup_catches_replay_within_and_across_restart(work):
    exp = json.loads((work / "kafka_expected_offsets.json").read_text())
    (work / "base.json").write_text(json.dumps({p: o + 1 for p, o in exp["last_offsets"].items()}))
    cli(work, "kafka-files", "--out", str(work / "kafka2"), "--chunk", str(CHUNK), "--run", "replay",
        "--start-row", "0", "--rows", "2500", "--offset-base", str(work / "base.json"))
    for f in (work / "kafka2").iterdir():
        shutil.move(str(f), work / "kafka" / f.name)
    exp["last_offsets"].update(json.loads((work / "kafka2_expected_offsets.json").read_text())["last_offsets"])
    (work / "kafka_expected_offsets.json").write_text(json.dumps(exp))
    # crash right after the 2nd commit -> restart rebuilds the cached state from committed bronze
    assert stream_c(work, env={"PATHRANK_FAULT": "after_commit@1"}, check=False).returncode != 0
    stream_c(work)
    r = rec_c(work)
    assert r["pass_events"], r
    assert r["deduplicated"] == 2500 and r["canonical_events"] == 6000 and r["duplicate_event_ids"] == 0


def test_cached_dedup_new_run_after_lost_checkpoint(work):
    stream_c(work)
    shutil.rmtree(work / "ck" / "r1")
    stream_c(work, run="r2")
    s = json.loads((work / "results" / "stream.r2.json").read_text())
    assert s["counts"]["accepted"] == 0 and s["counts"]["deduplicated"] == 6000
