"""PathRank streaming path CLI. See streaming/README.md for the full walkthrough.

  to-parquet     OLX interactions.csv -> events.parquet (sorted by time; what the producer replays)
  synth          OLX-shaped synthetic events.parquet (smoke test without Kaggle)
  head           first N events of a Parquet file -> new file (shorter lag runs)
  kafka-files    events.parquet -> Kafka-shaped Parquet chunks in the v1 envelope (stream job without Kafka)
  stream         Spark Structured Streaming job: Kafka -> S3 (MinIO); --mode benchmark|continuous
  reconcile      source event_ids vs committed bronze + windows vs an independent pandas reference
  recompute      correction job: windows recomputed in batch from canonical bronze
  quarantine-replay  re-publish corrected quarantined rows as Kafka-shaped files (after a fix)
  batch-parity   Spark batch as-of features vs pandas AsOf, with timings
  stream-parity  streaming windows vs Spark batch windows, Kafka -> S3 completeness
  report         results/streaming/*.json -> results/RESULTS_streaming.md + README table
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pathrank.config import load_config  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["to-parquet", "synth", "head", "kafka-files", "stream", "batch-parity",
                                    "stream-parity", "report", "reconcile", "recompute", "quarantine-replay"])
    ap.add_argument("--config", default="configs/olx_streaming.yaml")
    ap.add_argument("--set", nargs="*", default=[], help="config overrides, e.g. streaming.sink=local")
    ap.add_argument("--events", help="events Parquet (default: streaming.events_parquet)")
    ap.add_argument("--out", help="output path (to-parquet / synth / head / kafka-files)")
    ap.add_argument("--n", type=int, default=2_000_000, help="rows for synth / head")
    ap.add_argument("--chunk", type=int, default=200_000, help="rows per file for kafka-files")
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--files-dir", help="Kafka-shaped Parquet dir for --source files")
    ap.add_argument("--mode", choices=["continuous", "benchmark"], help="stream: overrides streaming.mode")
    ap.add_argument("--run-id", help="stream/reconcile: overrides streaming.run_id")
    ap.add_argument("--expect", type=int, help="stream benchmark: input rows that must be committed")
    ap.add_argument("--expect-offsets", help="stream benchmark / reconcile: JSON {partition: last_offset} "
                    "(producer acks, or _expected_offsets.json from kafka-files)")
    ap.add_argument("--max-wait", type=float, default=4 * 3600, help="stream benchmark: fail after N s")
    ap.add_argument("--settle", type=float, default=10, help="stream benchmark: idle seconds before stopping")
    ap.add_argument("--reset", action="store_true",
                    help="stream: drop this run's checkpoints and outputs (needs streaming.allow_reset or "
                         "PATHRANK_ALLOW_RESET=1)")
    ap.add_argument("--run", help="kafka-files: replay_run_id written into each envelope")
    ap.add_argument("--start-row", type=int, default=0, help="kafka-files: first source row (replay tests)")
    ap.add_argument("--rows", type=int, help="kafka-files: rows to emit from --start-row")
    ap.add_argument("--offset-base", help="kafka-files: JSON {partition: first offset} (simulates a second "
                    "producer run appending to the same topic)")
    ap.add_argument("--producer-rate", type=int, help="stream: replay rate, recorded with the lag numbers")
    ap.add_argument("--reference", choices=["rebuild", "store"], default="rebuild",
                    help="batch-parity: pandas side from events (rebuild) or the built feature store")
    a = ap.parse_args()
    cfg = load_config(a.config, a.set)
    if a.mode:
        cfg.streaming.mode = a.mode
    if a.run_id:
        cfg.streaming.run_id = a.run_id
    events = a.events or cfg.streaming.events_parquet

    if a.cmd == "to-parquet":
        from pathrank.streaming.events import to_parquet
        to_parquet(str(Path(cfg.data.raw_dir) / "olx"), a.out or events)
    elif a.cmd == "synth":
        from pathrank.streaming.events import synth_events
        synth_events(a.out or events, n_events=a.n, seed=cfg.seed)
    elif a.cmd == "head":
        import pyarrow.parquet as pq
        t = pq.read_table(events).slice(0, a.n)
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(t, a.out, row_group_size=500_000, compression="zstd")
        print(f"wrote {t.num_rows:,} rows -> {a.out}")
    elif a.cmd == "kafka-files":
        base = json.loads(Path(a.offset_base).read_text()) if a.offset_base else None
        _kafka_files(events, a.out, a.chunk, cfg.streaming.partitions, a.run or cfg.streaming.run_id,
                     a.start_row, a.rows, base)
    elif a.cmd == "stream":
        from pathrank.streaming.stream import DataLoss, IncompleteRun, run
        rate = a.producer_rate
        lag_json = Path(cfg.streaming.results_dir) / "producer_lag.json"
        if rate is None and lag_json.exists():
            rate = json.loads(lag_json.read_text()).get("rate_limit") or None
        exp = a.expect_offsets                     # path: polled until the producer writes it
        try:
            r = run(cfg, a.source, a.files_dir, a.reset, exp, a.expect, a.max_wait, a.settle, producer_rate=rate)
        except DataLoss as e:
            print(f"INCOMPLETE: {e}", file=sys.stderr)
            sys.exit(3)
        except IncompleteRun as e:
            print(f"INCOMPLETE: {e}", file=sys.stderr)
            sys.exit(2)
        sys.exit(0 if r.get("status") in ("complete", "stopped") else 1)
    elif a.cmd == "reconcile":
        from pathrank.streaming.parity import reconcile_run
        r = reconcile_run(cfg, events, _expected(a.expect_offsets))
        print(json.dumps({k: v for k, v in r.items() if k != "examples"}, indent=1, default=str))
        sys.exit(0 if r["pass"] else 1)
    elif a.cmd == "recompute":
        from pathrank.streaming.parity import recompute_run
        print(recompute_run(cfg))
    elif a.cmd == "quarantine-replay":
        _quarantine_replay(cfg, a.out)
    elif a.cmd == "batch-parity":
        from pathrank.streaming.parity import batch_parity
        r = batch_parity(cfg, events, a.reference)
        sys.exit(0 if r["pass"] else 1)
    elif a.cmd == "stream-parity":
        from pathrank.streaming.parity import stream_parity
        r = stream_parity(cfg, events, _expected(a.expect_offsets))
        sys.exit(0 if r["pass"] else 1)
    elif a.cmd == "report":
        from pathrank.streaming.report import write
        print(write(cfg.streaming.results_dir))


def _expected(path: str | None) -> dict | None:
    if not path:
        return None
    d = json.loads(Path(path).read_text())
    return d.get("last_offsets", d)          # producer summary JSON or a bare {partition: offset}


def _kafka_files(events: str, out: str, chunk: int, partitions: int, run: str = "default",
                 start_row: int = 0, rows: int | None = None, offset_base: dict | None = None) -> None:
    """Rows shaped like the Kafka source (key, value = v1 envelope, timestamp, partition, offset), in
    replay order. Partitioning matches the producer only in spirit (user % partitions; Kafka uses
    murmur2 of the key): what matters is per-partition contiguous offsets, which this reproduces."""
    import time

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    from pathrank.streaming.identity import dataset_version, envelope

    ver = dataset_version(events)
    t = pq.read_table(events)
    end = len(t) if rows is None else min(len(t), start_row + rows)
    t = t.slice(start_row, end - start_row)
    o = Path(out)
    o.mkdir(parents=True, exist_ok=True)
    user, item = t["user"].to_numpy(), t["item"].to_numpy()
    ev, ts = t["event"].to_pylist(), t["timestamp"].to_numpy()
    part = (user % partitions).astype(np.int32)
    offsets = np.zeros(len(user), np.int64)
    last = {}
    for p in range(partitions):                       # per-partition contiguous offsets, like Kafka
        m = part == p
        b = int((offset_base or {}).get(str(p), 0))
        offsets[m] = b + np.arange(m.sum())
        if m.any():
            last[str(p)] = int(offsets[m].max())
    now_ms = int(time.time() * 1000)
    i = -1
    for i, s in enumerate(range(0, len(user), chunk)):
        e = min(s + chunk, len(user))
        val = [envelope(f"{ver}:{start_row + k}", user[k], item[k], ev[k], ts[k], now_ms, run).encode()
               for k in range(s, e)]
        key = [str(int(u)).encode() for u in user[s:e]]
        tbl = pa.table({"key": pa.array(key, pa.binary()), "value": pa.array(val, pa.binary()),
                        "timestamp": pa.array(np.full(e - s, now_ms, "datetime64[ms]"), pa.timestamp("ms")),
                        "partition": pa.array(part[s:e]), "offset": pa.array(offsets[s:e])})
        pq.write_table(tbl, o / f"part-{run}-{start_row:012d}-{i:05d}.parquet")
    (o.parent / f"{o.name}_expected_offsets.json").write_text(json.dumps(
        {"dataset_version": ver, "rows": len(user), "last_offsets": last}, indent=1))
    print(f"wrote {len(user):,} Kafka-shaped rows in {i + 1} files -> {o} (dataset_version {ver})")


def _quarantine_replay(cfg, out: str) -> None:
    """Quarantined rows -> Kafka-shaped files for re-ingestion once the producer/schema bug is fixed.
    Only rows whose payload now validates are emitted; the rest are listed and left in quarantine."""
    import time

    from pathrank.streaming.sink import read_committed
    from pathrank.streaming.spark import lake, session
    from pathrank.streaming.validation import Rules, validate_record

    spark = session(cfg, "pathrank-quarantine-replay")
    q = read_committed(spark, lake(cfg), "quarantine").toPandas()
    spark.stop()
    now = int(time.time() * 1000)
    rules = Rules.from_cfg(cfg.streaming)
    ok = q[[validate_record(p.encode() if p else None, now, rules) is None and not t
            for p, t in zip(q.payload, q.payload_truncated)]]
    print(f"{len(q):,} quarantined, {len(ok):,} now valid -> {out}; fix the rest at the source")
    if len(ok):
        import pyarrow as pa
        import pyarrow.parquet as pq
        Path(out).mkdir(parents=True, exist_ok=True)
        # re-publish these values to Kafka (new offsets are assigned there); orig_* keep the lineage
        pq.write_table(pa.table({"value": pa.array([p.encode() for p in ok.payload], pa.binary()),
                                 "orig_partition": pa.array(ok.partition.to_numpy(), pa.int32()),
                                 "orig_offset": pa.array(ok.offset.to_numpy(), pa.int64()),
                                 "orig_reason": pa.array(ok.reject_reason.tolist(), pa.string())}),
                       Path(out) / "replay.parquet")


if __name__ == "__main__":
    main()
