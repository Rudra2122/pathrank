"""Spark Structured Streaming job: Kafka `job-events` -> lake (MinIO/S3 or local).

Three queries on the same topic, each with its own checkpoint under <checkpoint_dir>/<run_id>/:
  bronze          envelope -> validate -> dedup by event_id -> committed bronze + quarantine (sink.py)
  job_popularity  per job and 1 h event-time window: events, contact events   (append + watermark)
  user_activity   per user and 1 h window: events, contact events, last event ts

The windowed queries see only valid events, deduplicated by event_id within the watermark
(dropDuplicatesWithinWatermark). Duplicates older than the watermark and events later than the
watermark are handled by the batch reconciliation job (reconciliation.py), which recomputes windows
from canonical bronze. Late-event policy: docs/guarantees.md.

Modes (ADR-007):
  continuous  runs until SIGTERM/SIGINT or a query fails. A quiet producer never stops it.
  benchmark   stops only when the committed Kafka offsets cover the expected offsets (from the
              producer's acks) AND the windowed queries are idle; a timeout is a FAILED run (exit 2).

job_popularity() / user_activity() are plain DataFrame functions, so batch.py runs the exact same
code over the full Parquet. reconciliation.py also checks them against an independent pandas
implementation, so a bug shared by stream and batch still fails a test.
"""
from __future__ import annotations

import json
import os

import signal
import time
from pathlib import Path

from ..utils import log
from . import CONTACT_EVENTS
from .sink import LakeSink, offset_loss, offsets_complete, percentiles, summarize  # noqa: F401  (percentiles re-exported)
from .spark import lake, session
from .validation import Rules, parse_envelope

# what the Kafka source returns (minus topic/timestampType/headers); the file source in tests uses it too
KAFKA_LIKE_DDL = "key BINARY, value BINARY, timestamp TIMESTAMP, partition INT, offset LONG"


class IncompleteRun(RuntimeError):
    """Benchmark mode ended (timeout) before the expected offsets were committed."""


class DataLoss(IncompleteRun):
    """Offsets the producer acked were deleted (e.g. by retention) before the stream read them."""


IDLE_LOSS_GRACE_S = 60    # idle with acked offsets still missing for this long -> data loss


def parse(raw):
    """Kafka rows -> envelope columns (+ payload, kafka_ts, partition, offset, event_time)."""
    from pyspark.sql import functions as F
    return parse_envelope(raw).withColumn("event_time", F.timestamp_seconds("ts"))


def canonical(ev, rules: Rules, watermark: str):
    """Valid events, deduplicated by event_id within the watermark: input to the windowed queries."""
    from .validation import validate
    from pyspark.sql import functions as F
    return (validate(ev, rules).where(F.col("reject_reason").isNull())
            .withWatermark("event_time", watermark)
            .dropDuplicatesWithinWatermark(["event_id"]))


def _contact():
    from pyspark.sql import functions as F
    return F.col("event").isin(list(CONTACT_EVENTS)).cast("long")


def job_popularity(ev, window: str, watermark: str | None = None):
    from pyspark.sql import functions as F
    if watermark:
        ev = ev.withWatermark("event_time", watermark)
    return (ev.groupBy(F.window("event_time", window).alias("w"), "item")
            .agg(F.count(F.lit(1)).alias("events"), F.sum(_contact()).alias("contacts"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "item", "events", "contacts"))


def user_activity(ev, window: str, watermark: str | None = None):
    from pyspark.sql import functions as F
    if watermark:
        ev = ev.withWatermark("event_time", watermark)
    return (ev.groupBy(F.window("event_time", window).alias("w"), "user")
            .agg(F.count(F.lit(1)).alias("events"), F.sum(_contact()).alias("contacts"),
                 F.max("ts").alias("last_ts"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "user", "events", "contacts", "last_ts"))


def rm(spark, uri: str) -> None:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(uri)
    p.getFileSystem(spark._jsc.hadoopConfiguration()).delete(p, True)


def interval_seconds(text: str) -> int:
    n, unit = text.split()
    mult = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
    return int(float(n) * mult[unit.rstrip("s")])


def reset_allowed(s) -> bool:
    return bool(s.allow_reset or os.environ.get("PATHRANK_ALLOW_RESET") == "1")


def _exists(spark, uri: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(uri)
    return bool(p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p))


def _load_expected(path: str | None) -> dict | None:
    """The producer writes its summary (with last_offsets per partition) only after its final ack, so
    benchmark mode polls for the file instead of reading it once at startup."""
    if not path or not Path(path).exists():
        return None
    try:
        d = json.loads(Path(path).read_text())
    except ValueError:                      # partially written
        return None
    return d.get("last_offsets", d) if isinstance(d, dict) else None


def _load_first(path: str | None) -> dict | None:
    """first_offsets from the producer summary (newer producers only; None otherwise)."""
    if not path or not Path(path).exists():
        return None
    try:
        d = json.loads(Path(path).read_text())
    except ValueError:
        return None
    return d.get("first_offsets") if isinstance(d, dict) else None


def run(cfg, source: str = "kafka", files_dir: str | None = None, reset: bool = False,
        expect_offsets: dict | str | None = None, expect_rows: int | None = None,
        max_wait_s: float = 4 * 3600, settle_s: float = 10, producer_rate: int | None = None) -> dict:
    s = cfg.streaming
    run_id = s.run_id
    results = Path(s.results_dir)
    ready = results / f"stream.{run_id}.ready"
    ready.unlink(missing_ok=True)
    if s.mode == "benchmark" and not (expect_offsets or expect_rows):
        raise SystemExit("benchmark mode needs --expect-offsets (producer acks) or --expect")

    spark = session(cfg, "pathrank-stream", kafka=source == "kafka")
    queries = []
    status = "failed"
    metrics = None
    try:
        root = lake(cfg)
        ck = f"{s.checkpoint_dir.rstrip('/')}/{run_id}"
        feat = {"job_popularity": lake(cfg, "features", "job_popularity_1h", f"run_id={run_id}"),
                "user_activity": lake(cfg, "features", "user_activity_1h", f"run_id={run_id}")}
        ck_uri = ck if "://" in ck else Path(ck).resolve().as_uri()

        if reset:
            if not reset_allowed(s):
                raise SystemExit("--reset deletes checkpoints and lake outputs for this run. Refusing: set "
                                 "streaming.allow_reset=true or PATHRANK_ALLOW_RESET=1 (never on shared storage).")
            if s.sink == "s3" and os.environ.get("PATHRANK_ALLOW_RESET") != "1":
                raise SystemExit("--reset on an s3 sink needs PATHRANK_ALLOW_RESET=1 in the environment.")
            rm(spark, ck_uri)
            for sub in ("bronze/data", "quarantine/data", "jp_partial/data", "up_partial/data", "_commits"):
                rm(spark, f"{root}/{sub}/run_id={run_id}")
            for p in feat.values():
                rm(spark, p)
            log.warning("reset: removed checkpoints, commits and outputs of run %s", run_id)

        from .sink import CommitStore
        if CommitStore(root, spark).list(run_id) and not _exists(spark, f"{ck_uri}/bronze"):
            raise SystemExit(
                f"run {run_id!r} has committed batches but its checkpoint ({ck}) is missing. Not restarting "
                "from offset 0 into the same run (that would re-number batches). Restore the checkpoint or "
                "use a new streaming.run_id; event_id dedup keeps a new run from duplicating events. "
                "See docs/runbook.md#checkpoint-lost.")

        if source == "kafka":
            raw = (spark.readStream.format("kafka")
                   .option("kafka.bootstrap.servers", s.bootstrap)
                   .option("subscribe", s.topic)
                   .option("startingOffsets", "earliest")
                   .option("failOnDataLoss", "true")          # retention removed offsets -> fail loudly
                   .option("maxOffsetsPerTrigger", s.max_offsets_per_trigger)
                   .load())
        else:   # tests / no-Kafka smoke: Parquet files shaped like Kafka rows
            raw = spark.readStream.schema(KAFKA_LIKE_DDL).option("maxFilesPerTrigger", 1).parquet(files_dir)
        ev = parse(raw)
        rules = Rules.from_cfg(s)

        # the listener always writes the progress log (rows read per query, phases, lag); the
        # Prometheus endpoint is only served when metrics_port is set
        from ..telemetry.registry import StreamingMetrics
        from ..telemetry.spark_listener import attach
        metrics = StreamingMetrics.serve(s.metrics_port) if s.metrics_port else StreamingMetrics()
        (results / f"progress.{run_id}.jsonl").unlink(missing_ok=True) if reset else None
        attach(spark, metrics, results / f"progress.{run_id}.jsonl",
               kafka=(s.bootstrap, s.topic) if source == "kafka" else None)

        meta = {"source": source, "topic": s.topic, "trigger": s.trigger, "window": s.window,
                "watermark": s.watermark, "max_offsets_per_trigger": s.max_offsets_per_trigger,
                "sink": s.sink, "mode": s.mode, "instrument": s.instrument, "producer_rate": producer_rate,
                "spark": spark.version, "master": spark.sparkContext.master,
                "cores": spark.sparkContext.defaultParallelism,
                "clock": "lag = driver wall clock when data files are durable - Kafka record timestamp "
                         "(CreateTime, producer clock). Same host in the laptop runs; negative values counted."}
        single = s.topology == "single_read"
        meta["topology"] = s.topology
        sink = LakeSink(root, run_id, rules, s.dedup_horizon_s, s.instrument, metrics,
                        partials_window_s=interval_seconds(s.window) if single else None,
                        dedup_state=s.dedup_state)
        meta["dedup_state"] = s.dedup_state
        trig = {"processingTime": s.trigger}
        queries = [ev.writeStream.queryName("bronze").foreachBatch(sink)
                   .option("checkpointLocation", f"{ck}/bronze").trigger(**trig).start()]
        if not single:
            canon = canonical(ev, rules, s.watermark)
            queries += [
                job_popularity(canon, s.window).writeStream.queryName("job_popularity")
                  .format("parquet").outputMode("append").option("path", feat["job_popularity"])
                  .option("checkpointLocation", f"{ck}/job_popularity").trigger(**trig).start(),
                user_activity(canon, s.window).writeStream.queryName("user_activity")
                  .format("parquet").outputMode("append").option("path", feat["user_activity"])
                  .option("checkpointLocation", f"{ck}/user_activity").trigger(**trig).start(),
            ]
        ready.parent.mkdir(parents=True, exist_ok=True)
        ready.write_text("ok")                       # scripts/stream_bench.sh waits for this
        log.info("streaming run %s started (%s, mode=%s)", run_id, source, s.mode)

        stop = {"flag": False}

        def _sig(*_):
            stop["flag"] = True
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, _sig)

        t_start = time.time()
        idle_since = None
        stalled_since = None
        loss = {}
        while True:
            time.sleep(1)
            for q in queries:
                if q.exception() is not None:
                    raise RuntimeError(f"query {q.name} failed: {q.exception()}")
            if stop["flag"]:
                status = "stopped"
                break
            if s.mode != "benchmark":
                continue
            summ = summarize(spark, root, run_id)
            exp = _load_expected(expect_offsets) if isinstance(expect_offsets, str) else expect_offsets
            if exp is not None:
                complete = offsets_complete(summ["committed_offsets"], exp)
            elif expect_rows:
                complete = summ["counts"].get("input", 0) >= expect_rows
            else:
                complete = False                         # expected-offsets file not written yet
            busy = any(q.status["isDataAvailable"] or q.status["isTriggerActive"] for q in queries)
            if exp is not None and isinstance(expect_offsets, str):
                first = _load_first(expect_offsets)
                stalled_since = (stalled_since or time.time()) if (not complete and not busy) else None
                idle = stalled_since is not None and time.time() - stalled_since >= IDLE_LOSS_GRACE_S
                loss = offset_loss(summ["committed_offsets"], exp, first, idle=idle)
                if loss:
                    status = "data_loss"
                    break
            if complete and not busy:
                idle_since = idle_since or time.time()
                if time.time() - idle_since >= settle_s:      # let no-data batches flush closed windows
                    status = "complete"
                    break
            else:
                idle_since = None
            if time.time() - t_start > max_wait_s:
                status = "incomplete"
                break
    finally:
        for q in queries:
            try:
                q.stop()
            except Exception as e:  # noqa: BLE001
                log.error("stopping %s: %s", q.name, e)
        ready.unlink(missing_ok=True)
        try:
            if status in ("complete", "stopped") and s.topology == "single_read":
                from .sink import materialize_windows
                materialize_windows(spark, lake(cfg), interval_seconds(s.window), feat, run_id)
            if status in ("complete", "incomplete", "stopped", "data_loss"):
                summary = summarize(spark, lake(cfg), run_id, meta)
                summary.update(status=status, wall_since_job_start_s=round(time.time() - t_start, 2))
                if status == "data_loss":
                    summary["data_loss"] = loss
                _write(results / "stream.json", summary)
                _write(results / f"stream.{run_id}.json", summary)
        finally:
            spark.stop()
    log.info("stream %s: %s, %s accepted, lag %s", run_id, status, f"{summary['events']:,}", summary["lag_ms"])
    if status == "data_loss":
        raise DataLoss(f"DATA LOSS in run {run_id}: producer-acked offsets cannot be read "
                       f"(deleted by retention?): {json.dumps(loss)}")
    if status == "incomplete":
        raise IncompleteRun(f"run {run_id} timed out after {max_wait_s}s before expected offsets were committed")
    return summary


def _write(p: Path, obj: dict) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=1))
    tmp.replace(p)



