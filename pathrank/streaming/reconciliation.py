"""Source-to-sink reconciliation (docs/guarantees.md, "how do I know the output is correct").

reconcile_events()      every source event_id vs canonical bronze, by distributed joins:
                          missing_event_ids, unexpected_event_ids, duplicate_event_ids (sink),
                          duplicate_source_ids, payload_mismatches (null-safe on user/item/event/ts),
                          per-batch accounting (input = accepted + quarantined + deduplicated),
                          Kafka offset continuity (within and across batches) and coverage of the
                          offsets the producer acked.
reference_windows()     hourly windows computed independently: pandas integer arithmetic on the
                          raw source (floor(ts / size) * size), NOT Spark's window() that the stream
                          and batch jobs share, so a bug in that shared code still fails.
reconcile_windows()     stream (or reconciled) window output vs the reference: duplicate keys,
                          missing/unexpected closed windows, value and null mismatches, and the
                          windows still open when the stream stopped (provisional, not failures).
recompute_windows()     the correction job: windows recomputed from canonical bronze in batch.
                          This is the authoritative aggregate after late events / long-horizon replays.

Every check here is exercised against deliberately corrupted output in tests/test_reconciliation.py.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from ..utils import log
from . import CONTACT_EVENTS
from .identity import source_ids
from .sink import CommitStore, read_committed

PAYLOAD_COLS = ("user", "item", "event", "ts")


def reconcile_events(spark, root_uri: str, events_path: str, run_id: str | None = None,
                     expected_offsets: dict | None = None, source_df=None) -> dict:
    from pyspark.sql import functions as F

    src = source_df if source_df is not None else source_ids(spark, events_path)
    can = read_committed(spark, root_uri, "bronze", run_id)
    src_n = src.count()
    can_n = can.count()

    dup_src = src.groupBy("event_id").count().where("count > 1").count()
    dup_can = can.groupBy("event_id").count().where("count > 1")
    dup_ids = dup_can.count()
    dup_rows = int(dup_can.agg(F.sum(F.col("count") - 1)).first()[0] or 0)
    s_ids = src.select("event_id").distinct()
    c_ids = can.select("event_id").distinct()
    missing = s_ids.join(c_ids, "event_id", "left_anti")
    unexpected = c_ids.join(s_ids, "event_id", "left_anti")
    n_missing, n_unexpected = missing.count(), unexpected.count()

    j = src.alias("s").join(can.dropDuplicates(["event_id"]).alias("c"), "event_id")
    mism = None
    for col in PAYLOAD_COLS:
        cond = ~F.col(f"s.{col}").eqNullSafe(F.col(f"c.{col}"))
        mism = cond if mism is None else (mism | cond)
    n_payload = j.where(mism).count()

    all_m = CommitStore(root_uri, spark).list(run_id)
    foreign = [m.get("batch_id") for m in all_m if m.get("format") != "pathrank-commit/1"]
    manifests = [m for m in all_m if m.get("format") == "pathrank-commit/1"]
    acct_bad = [m["batch_id"] for m in manifests
                if m["counts"]["input"] != m["counts"]["accepted"] + m["counts"]["quarantined"]
                + m["counts"]["deduplicated"]]
    offs = offset_report(manifests, expected_offsets)

    res = {"source_events": int(src_n), "canonical_events": int(can_n),
           "missing_event_ids": int(n_missing), "unexpected_event_ids": int(n_unexpected),
           "duplicate_event_ids": int(dup_ids), "duplicate_rows": dup_rows,
           "duplicate_source_ids": int(dup_src), "payload_mismatches": int(n_payload),
           "batches": len(manifests), "accounting_errors": acct_bad, "foreign_manifests": foreign,
           "quarantined": sum(m["counts"]["quarantined"] for m in manifests),
           "deduplicated": sum(m["counts"]["deduplicated"] for m in manifests),
           "offsets": offs,
           "examples": {"missing": [r[0] for r in missing.limit(5).collect()],
                        "unexpected": [r[0] for r in unexpected.limit(5).collect()]}}
    res["pass"] = (n_missing == 0 and n_unexpected == 0 and dup_ids == 0 and dup_src == 0
                   and n_payload == 0 and not acct_bad and not foreign and offs["ok"])
    return res


def offset_report(manifests: list[dict], expected: dict | None = None) -> dict:
    """Per partition: each batch's range must be contiguous (hi - lo + 1 == n) and batch b+1 must start
    at batch b's hi + 1 (within a run). Expected offsets (inclusive last offset per partition, from
    producer acks) must be covered."""
    by_run: dict[str, list] = {}
    for m in manifests:
        by_run.setdefault(m["run_id"], []).append(m)
    gaps, overlaps, holes = [], [], []
    cover: dict[str, int] = {}
    for run, ms in by_run.items():
        last: dict[str, int] = {}
        for m in sorted(ms, key=lambda x: x["batch_id"]):
            for p, (lo, hi, n) in m["offsets"].items():
                if hi - lo + 1 != n:
                    holes.append({"run": run, "batch": m["batch_id"], "partition": p, "lo": lo, "hi": hi, "n": n})
                if p in last:
                    if lo > last[p] + 1:
                        gaps.append({"run": run, "batch": m["batch_id"], "partition": p, "from": last[p] + 1, "to": lo - 1})
                    elif lo <= last[p]:
                        overlaps.append({"run": run, "batch": m["batch_id"], "partition": p})
                last[p] = max(hi, last.get(p, -1))
                cover[p] = max(cover.get(p, -1), hi)
    uncovered = {}
    if expected:
        for p, e in expected.items():
            if cover.get(str(p), -1) < int(e):
                uncovered[str(p)] = {"expected_last": int(e), "committed_last": cover.get(str(p))}
    return {"in_batch_holes": holes, "gaps_between_batches": gaps, "overlaps": overlaps,
            "uncovered_expected": uncovered, "ok": not (holes or gaps or overlaps or uncovered)}


# ------------------------------------------------------------------------------------------ windows

def reference_windows(events: pd.DataFrame, size_s: int = 3600) -> tuple[pd.DataFrame, pd.DataFrame]:
    """events: columns user, item, event, ts (unix s), one row per canonical event."""
    d = events.assign(ws=(events.ts.to_numpy(np.int64) // size_s) * size_s,
                      c=events.event.isin(CONTACT_EVENTS).astype(np.int64))
    jp = d.groupby(["ws", "item"]).agg(events=("c", "size"), contacts=("c", "sum")).reset_index()
    ua = d.groupby(["ws", "user"]).agg(events=("c", "size"), contacts=("c", "sum"),
                                       last_ts=("ts", "max")).reset_index()
    return jp, ua


def _stream_windows(spark, path: str, key: str, cols: list[str]) -> pd.DataFrame:
    from pyspark.sql import functions as F
    try:
        df = spark.read.parquet(path)
    except Exception:  # noqa: BLE001  (nothing written yet)
        return pd.DataFrame(columns=["ws", key, "we", *cols])
    return (df.select(F.unix_timestamp("window_start").alias("ws"), F.unix_timestamp("window_end").alias("we"),
                      key, *cols).toPandas())


def reconcile_windows(ref: pd.DataFrame, got: pd.DataFrame, key: str, cols: list[str],
                      closed_by: int, size_s: int = 3600) -> dict:
    """closed_by: windows with end <= closed_by must be final (watermark passed them)."""
    got = got.copy()
    dup_keys = int(got.duplicated(["ws", key]).sum())
    g1 = got.drop_duplicates(["ws", key])
    m = ref.merge(g1, on=["ws", key], how="outer", suffixes=("_ref", "_got"), indicator=True)
    end = m.ws + size_s
    closed = end <= closed_by
    res = {"reference_windows": int(len(ref)), "output_windows": int(len(got)), "duplicate_window_keys": dup_keys,
           "missing_closed": int(((m._merge == "left_only") & closed).sum()),
           "open_at_end": int(((m._merge == "left_only") & ~closed).sum()),
           "events_in_open_windows": int(m.loc[(m._merge == "left_only") & ~closed, "events_ref"].sum()),
           "unexpected": int((m._merge == "right_only").sum()),
           "matched": int((m._merge == "both").sum())}
    both = m[m._merge == "both"]
    mism = np.zeros(len(both), bool)
    for c in cols:
        a, b = both[f"{c}_ref"], both[f"{c}_got"]
        nulls = a.isna() != b.isna()
        res[f"{c}_null_mismatches"] = int(nulls.sum())
        ok = a.notna() & b.notna()
        diff = (a[ok].astype(np.float64) - b[ok].astype(np.float64)).abs()
        res[f"{c}_max_abs_diff"] = float(diff.max()) if len(diff) else 0.0
        mism |= (nulls | (ok & ((a.astype("float64") - b.astype("float64")).abs() > 0))).to_numpy()
    res["value_mismatches"] = int(mism.sum())
    deficit = (both.events_ref.astype("float64") - both.events_got.astype("float64")).to_numpy()
    res["events_deficit_in_mismatches"] = int(np.nan_to_num(deficit[mism]).clip(min=0).sum())
    res["pass"] = (dup_keys == 0 and res["missing_closed"] == 0 and res["unexpected"] == 0
                   and res["value_mismatches"] == 0)
    return res


def reconcile_all_windows(spark, events: pd.DataFrame, paths: dict[str, str], watermark_s: int,
                          size_s: int = 3600) -> dict:
    ref_jp, ref_ua = reference_windows(events, size_s)
    closed_by = int(events.ts.max()) - watermark_s
    out = {"closed_by": closed_by}
    for name, ref, key, cols in (("job_popularity", ref_jp, "item", ["events", "contacts"]),
                                 ("user_activity", ref_ua, "user", ["events", "contacts", "last_ts"])):
        got = _stream_windows(spark, paths[name], key, cols)
        out[name] = reconcile_windows(ref, got, key, cols, closed_by, size_s)
    out["pass"] = out["job_popularity"]["pass"] and out["user_activity"]["pass"]
    return out


def recompute_windows(spark, root_uri: str, out_root: str, window: str, run_id: str | None = None) -> dict:
    """Correction job: windows from canonical bronze (batch, no watermark). Writes Parquet, returns paths."""
    from pyspark.sql import functions as F
    from .stream import job_popularity, user_activity
    ev = (read_committed(spark, root_uri, "bronze", run_id).dropDuplicates(["event_id"])
          .withColumn("event_time", F.timestamp_seconds("ts")))
    paths = {"job_popularity": f"{out_root}/job_popularity_1h_reconciled",
             "user_activity": f"{out_root}/user_activity_1h_reconciled"}
    job_popularity(ev, window).write.mode("overwrite").parquet(paths["job_popularity"])
    user_activity(ev, window).write.mode("overwrite").parquet(paths["user_activity"])
    log.info("recomputed windows from canonical bronze -> %s", out_root)
    return paths


def save(path: str | Path, obj: dict) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=1, default=str))
