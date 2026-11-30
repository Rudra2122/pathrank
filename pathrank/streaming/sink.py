"""Bronze + quarantine sink with an explicit commit protocol (ADR-003, docs/guarantees.md).

Layout under the lake root:
  bronze/data/run_id=R/batch_id=B/attempt=A/*.parquet        accepted, deduplicated canonical events
  quarantine/data/run_id=R/batch_id=B/attempt=A/*.parquet    rejected rows + reason + original payload
  _commits/run_id=R/B.json                                    one manifest per micro-batch

Write lifecycle for micro-batch B of run R:
  1. if _commits/R/B.json exists: the batch was committed before a crash, before Spark wrote its own
     checkpoint commit. Verify its Kafka offset ranges equal this batch's, then return (no rewrite,
     no duplicate). Different offsets = the checkpoint was deleted or another writer owns this run:
     raise CommitConflict instead of silently overwriting.
  2. validate -> accepted / quarantined; drop duplicate event_ids within the batch and against
     already-committed bronze rows with the SAME event times as this batch's rows. A duplicate carries
     its original event time (event_id is derived from the source row), so this is exact for
     duplicates of any age, and the work per batch depends on the batch, not on how long the run
     has been going: only manifests whose [ts_min, ts_max] contains one of the batch's event
     seconds are read. (v2.0 read everything in [batch_min_ts - 2 days, batch_max_ts], which on a
     time-ordered replay is the whole run so far: dedup went from 1-5 s to 37 s per batch over a
     sustained run on the M3.) dedup_horizon_s > 0 widens each second by that much, for producers
     that re-stamp event time.
  3. write bronze + quarantine into a fresh attempt=<uuid> directory (never overwritten)
  4. write the manifest with an exclusive create (os.link locally; Hadoop create(overwrite=false) on
     S3A, see the caveat in ADR-003). Readers only read attempt directories a manifest names, so a
     crash in 3 leaves invisible garbage, never a partially visible batch.
  5. Spark completes the micro-batch and writes its checkpoint commit.

Per batch the manifest records input = accepted + quarantined + deduplicated, so every input row is
accounted for. Benchmark summaries are rebuilt from manifests, so they survive a process restart.

Fault injection (tests/chaos): PATHRANK_FAULT=<point>[@<batch_id>] with point in
  before_write | during_write | before_commit | after_commit   -> process exits (simulated crash)
  write_error                                                  -> OSError (storage unavailable/disk full)
PATHRANK_SLOW_WRITE_MS=<n>: sleep n ms inside the write stage of every batch (storage slowdown, used to
prove the telemetry + investigator can localize it; benchmarks/run_observability_proof.py).

Topology single_read (streaming.topology, ADR-004): the same manifest also commits per-batch window
PARTIALS (count, contact count, max ts per hourly window and key) computed from the accepted,
deduplicated rows. Counts and max are additive/associative, so final windows = merge of all partials
(read_windows), exact across batches, restarts and runs, and late events are included instead of
dropped by a watermark. Windows whose end is past (max committed ts - watermark) are marked provisional.

Every manifest records stage_ms (validate+stats, dedup, write_bronze, write_quarantine, partials,
lag_hist; the manifest write itself is the remainder of write_s) so a micro-batch can be profiled stage by stage.
"""
from __future__ import annotations

import bisect
import json
import os
import time
import uuid
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse

from ..utils import log
from .validation import Rules, validate

BRONZE_COLS = ["event_id", "schema_version", "source", "user", "item", "event", "ts",
               "ingested_at_ms", "replay_run_id", "kafka_ts", "partition", "offset"]
BRONZE_DDL = ("event_id STRING, schema_version INT, source STRING, user LONG, item LONG, event STRING, "
              "ts LONG, ingested_at_ms LONG, replay_run_id STRING, kafka_ts TIMESTAMP, partition INT, "
              "offset LONG")
QUAR_DDL = ("partition INT, offset LONG, kafka_ts TIMESTAMP, schema_version INT, reject_reason STRING, "
            "payload STRING, payload_bytes INT, payload_truncated BOOLEAN, quarantined_at_ms LONG")


class CommitConflict(RuntimeError):
    pass


def _fault(point: str, batch_id: int) -> None:
    f = os.environ.get("PATHRANK_FAULT", "")
    if not f:
        return
    name, _, at = f.partition("@")
    if name != point or (at and int(at) != batch_id):
        return
    log.error("FAULT INJECTION: %s at batch %d", point, batch_id)
    if point == "write_error":
        raise OSError(f"injected storage failure at batch {batch_id}")
    os._exit(77)


# ---------------------------------------------------------------------------------------------- store

class CpuSampler:
    """Per-batch CPU attribution: host busy %, this pipeline's process tree % (python driver + Spark
    JVM), and external % = host - pipeline (other processes competing for the CPU). A storage stall
    shows as wall time with an idle CPU; CPU contention shows as high external %. Needs psutil;
    without it the fields are absent (and the investigator reports them as not checked)."""

    def __init__(self):
        try:
            import psutil
            self.ps, self.me, self.n = psutil, psutil.Process(), psutil.cpu_count() or 1
        except ImportError:
            self.ps = None

    def _tree_cpu(self) -> float:
        tot = 0.0
        for q in [self.me, *self.me.children(recursive=True)]:
            try:
                c = q.cpu_times()
                tot += c.user + c.system
            except (self.ps.NoSuchProcess, self.ps.AccessDenied):
                pass
        return tot

    def start(self):
        if not self.ps:
            return None
        h = self.ps.cpu_times()
        return time.time(), h.user + h.system + getattr(h, "nice", 0) + getattr(h, "irq", 0) + getattr(h, "softirq", 0), self._tree_cpu()

    def stop(self, s0) -> dict:
        if not s0:
            return {}
        t1, h1, p1 = self.start()
        wall = max(t1 - s0[0], 1e-6) * self.n
        host = 100 * (h1 - s0[1]) / wall
        pipe = 100 * (p1 - s0[2]) / wall
        return {"host_busy_pct": round(host, 1), "pipeline_cpu_pct": round(pipe, 1),
                "external_cpu_pct": round(max(host - pipe, 0.0), 1), "cpus": self.n}


_MANIFESTS: dict[tuple, dict] = {}
MAX_TS_POINTS = 20_000          # distinct event seconds in one batch beyond which dedup prunes by range only
CACHED_HORIZON_S = 2 * 86400    # dedup_state=cached keeps this much event time when dedup_horizon_s is 0


def _cached_manifest(key: tuple, read) -> dict:
    m = _MANIFESTS.get(key)
    if m is None:
        m = _MANIFESTS[key] = json.loads(read())
    return m


class CommitStore:
    """Manifest files with exclusive-create semantics. file:// or plain paths: os.link (atomic, fails
    if the target exists). Anything else (s3a://): Hadoop FileSystem.create(overwrite=false)."""

    def __init__(self, root_uri: str, spark=None):
        self.root = root_uri.rstrip("/") + "/_commits"
        u = urlparse(self.root)
        self.local = u.scheme in ("", "file")
        self.local_root = Path(u.path if u.scheme == "file" else self.root)
        self.spark = spark

    def _hfs(self):
        jvm = self.spark._jvm
        p = jvm.org.apache.hadoop.fs.Path(self.root)
        return jvm, p.getFileSystem(self.spark._jsc.hadoopConfiguration())

    def _name(self, run_id: str, batch_id: int) -> str:
        return f"run_id={run_id}/{batch_id:020d}.json"

    def get(self, run_id: str, batch_id: int) -> dict | None:
        if self.local:
            p = self.local_root / self._name(run_id, batch_id)
            return json.loads(p.read_text()) if p.exists() else None
        jvm, fs = self._hfs()
        p = jvm.org.apache.hadoop.fs.Path(f"{self.root}/{self._name(run_id, batch_id)}")
        if not fs.exists(p):
            return None
        s = fs.open(p)
        try:
            return json.loads(jvm.org.apache.commons.io.IOUtils.toString(s, "UTF-8"))
        finally:
            s.close()

    def put_exclusive(self, run_id: str, batch_id: int, obj: dict) -> bool:
        """True if this call created the manifest, False if one already existed."""
        data = json.dumps(obj, separators=(",", ":"), sort_keys=True)
        if self.local:
            final = self.local_root / self._name(run_id, batch_id)
            final.parent.mkdir(parents=True, exist_ok=True)
            tmp = final.parent / f".{final.name}.{uuid.uuid4().hex}.tmp"
            with open(tmp, "w") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(tmp, final)
                return True
            except FileExistsError:
                return False
            finally:
                tmp.unlink(missing_ok=True)
        jvm, fs = self._hfs()
        p = jvm.org.apache.hadoop.fs.Path(f"{self.root}/{self._name(run_id, batch_id)}")
        try:
            out = fs.create(p, False)
        except Exception as e:  # noqa: BLE001  (py4j wraps FileAlreadyExistsException)
            if "FileAlreadyExists" in str(e) or fs.exists(p):
                return False
            raise
        try:
            out.write(bytearray(data.encode()))
        finally:
            out.close()
        return True

    def list(self, run_id: str | None = None) -> list[dict]:
        """All manifests (of one run). Manifests are write-once, so each file is parsed once per process
        and cached by (path, size, mtime): listing stays one directory/LIST call, but the per-batch cost
        no longer includes re-opening every earlier manifest (on S3A that was one GET per manifest per
        call, and the stream's benchmark loop calls this every second)."""
        out = []
        if self.local:
            if not self.local_root.exists():
                return []
            dirs = [self.local_root / f"run_id={run_id}"] if run_id else sorted(self.local_root.glob("run_id=*"))
            for d in dirs:
                for f in sorted(d.glob("*.json")) if d.exists() else []:
                    st = f.stat()
                    out.append(_cached_manifest((str(f), st.st_size, st.st_mtime_ns), f.read_text))
            return out
        jvm, fs = self._hfs()
        root = jvm.org.apache.hadoop.fs.Path(self.root)
        if not fs.exists(root):
            return []
        for st in fs.globStatus(jvm.org.apache.hadoop.fs.Path(
                f"{self.root}/run_id={run_id or '*'}/*.json")) or []:
            path = st.getPath()

            def _read(path=path):
                s = fs.open(path)
                try:
                    return jvm.org.apache.commons.io.IOUtils.toString(s, "UTF-8")
                finally:
                    s.close()
            out.append(_cached_manifest((path.toString(), st.getLen(), st.getModificationTime()), _read))
        return sorted(out, key=lambda m: (m["run_id"], m["batch_id"]))


def _overlaps(points: list[int], lo: int, hi: int, slack: int) -> bool:
    """True if some point p (sorted) has [p - slack, p + slack] overlapping [lo, hi]."""
    i = bisect.bisect_left(points, lo - slack)
    return i < len(points) and points[i] <= hi + slack


def committed_dirs(spark, root_uri: str, table: str = "bronze", run_id: str | None = None,
                   ts_range: tuple[int, int] | None = None, ts_points: list[int] | None = None,
                   slack_s: int = 0) -> list[str]:
    """Data directories named by manifests. ts_range prunes manifests by their recorded event-time
    range; ts_points (sorted distinct event seconds) keeps only manifests containing one of them
    (+/- slack_s)."""
    dirs = []
    for m in CommitStore(root_uri, spark).list(run_id):
        if m.get("format") != "pathrank-commit/1":
            continue
        t = m["tables"].get(table)
        if not t or not t["rows"]:
            continue
        if m.get("ts_min") is not None:
            if ts_range and (m["ts_max"] < ts_range[0] or m["ts_min"] > ts_range[1]):
                continue
            if ts_points is not None and not _overlaps(ts_points, m["ts_min"], m["ts_max"], slack_s):
                continue
        dirs.append(t["path"])
    return dirs


def read_dirs(spark, dirs: list[str], table: str = "bronze"):
    ddl = BRONZE_DDL if table == "bronze" else PARTIAL_DDL.get(table, QUAR_DDL)
    if not dirs:
        return spark.createDataFrame([], ddl)
    return spark.read.schema(ddl).parquet(*dirs)


def read_committed(spark, root_uri: str, table: str = "bronze", run_id: str | None = None,
                   ts_range: tuple[int, int] | None = None, ts_points: list[int] | None = None,
                   slack_s: int = 0):
    """Only data that a manifest names (see committed_dirs for the pruning)."""
    return read_dirs(spark, committed_dirs(spark, root_uri, table, run_id, ts_range, ts_points, slack_s), table)


def offsets_equal(a: dict, b: dict) -> bool:
    return {str(k): v for k, v in a.items()} == {str(k): v for k, v in b.items()}


# ----------------------------------------------------------------------------------------------- sink

def percentiles(hist: Counter, qs=(0.5, 0.95, 0.99)) -> dict:
    """Nearest-rank percentiles from an exact value -> count histogram."""
    tot = sum(hist.values())
    if not tot:
        return {}
    out, cum, keys = {}, 0, sorted(hist)
    targets = sorted(qs)
    i = 0
    for k in keys:
        cum += hist[k]
        while i < len(targets) and cum >= targets[i] * tot:
            out[f"p{round(targets[i] * 100):d}"] = k
            i += 1
    out["max"] = keys[-1]
    out["min"] = keys[0]
    out["mean"] = round(sum(k * v for k, v in hist.items()) / tot, 1)
    return out


PARTIAL_DDL = {"jp_partial": "ws LONG, item LONG, events LONG, contacts LONG",
               "up_partial": "ws LONG, user LONG, events LONG, contacts LONG, last_ts LONG"}


class LakeSink:
    """foreachBatch target for the bronze query (validated + deduplicated + committed)."""

    def __init__(self, root_uri: str, run_id: str, rules: Rules, dedup_horizon_s: int,
                 instrument: bool = True, metrics=None, partials_window_s: int | None = None,
                 dedup_state: str = "reread"):
        self.root, self.run_id, self.rules = root_uri.rstrip("/"), run_id, rules
        self.horizon, self.instrument, self.metrics = dedup_horizon_s, instrument, metrics
        self.partials_window_s = partials_window_s           # set -> single_read topology
        self.store: CommitStore | None = None
        self.cpu = CpuSampler()
        # dedup_state="cached": recent committed (event_id, ts) kept in executor memory, so cross-batch
        # dedup doesn't re-read committed bronze every micro-batch. Rebuilt from committed bronze on
        # (re)start, extended only after a successful commit, trimmed to the horizon; one writer per lake.
        # Opt-in: in the dev container it was NOT faster than re-reading (local Parquet id column is
        # cheap); whether it helps on MinIO is what benchmarks/configs/dedup_state_kafka.yaml measures.
        self.cached = dedup_state == "cached"
        self.cache_horizon = dedup_horizon_s or CACHED_HORIZON_S
        self._seen = None
        self._seen_max_ts = None

    def _path(self, table: str, batch_id: int, attempt: str) -> str:
        return f"{self.root}/{table}/data/run_id={self.run_id}/batch_id={batch_id}/attempt={attempt}"

    def __call__(self, df, batch_id: int) -> None:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        spark = df.sparkSession
        self.store = self.store or CommitStore(self.root, spark)
        t0 = time.time()
        cpu0 = self.cpu.start()
        stage: dict[str, int] = {}
        mark = [time.time()]

        def lap(name):
            now = time.time()
            stage[name] = int((now - mark[0]) * 1000)
            mark[0] = now
        _fault("before_write", batch_id)
        df = validate(df, self.rules).persist()
        try:
            stats = df.groupBy("partition").agg(F.min("offset").alias("lo"), F.max("offset").alias("hi"),
                                                F.count(F.lit(1)).alias("n")).collect()
            if not stats:
                return
            offsets = {str(r["partition"]): [int(r["lo"]), int(r["hi"]), int(r["n"])] for r in stats}
            n_in = sum(v[2] for v in offsets.values())

            prev = self.store.get(self.run_id, batch_id)
            if prev is not None:                      # replay after crash-after-commit
                if offsets_equal(prev["offsets"], offsets):
                    log.info("batch %d already committed (replay after restart): skipping write", batch_id)
                    if self.metrics:
                        self.metrics.replayed_batches.inc()
                    return
                raise CommitConflict(
                    f"run {self.run_id!r} batch {batch_id} is already committed with different Kafka offsets. "
                    "The checkpoint was deleted/reset or a second writer uses this run_id. Not overwriting. "
                    "Recovery (docs/runbook.md): restore the checkpoint, or start a new run_id; event_id "
                    "dedup against committed bronze keeps the new run from duplicating events.")

            lap("validate_stats")
            reasons = {r["reject_reason"]: int(r["count"]) for r in
                       df.where(F.col("reject_reason").isNotNull()).groupBy("reject_reason").count().collect()}
            valid = df.where(F.col("reject_reason").isNull())
            # within-batch: keep the first (partition, offset) copy of each event_id
            w = Window.partitionBy("event_id").orderBy("partition", "offset")
            ranked = valid.withColumn("_rk", F.row_number().over(w))
            first = ranked.where(F.col("_rk") == 1).drop("_rk")
            rng = first.agg(F.min("ts"), F.max("ts")).first()
            ts_min, ts_max = (int(rng[0]), int(rng[1])) if rng[0] is not None else (None, None)
            # across batches/runs: anti-join recently committed ids (cached state; see __init__)
            dedup_dirs_read = None
            if ts_min is not None and self.cached:
                if self._seen is None:
                    # load EVERYTHING committed from (ts_min - horizon) onward, not just up to this batch's
                    # ts_max: a previous run may have committed events with later timestamps, and later
                    # batches only consult this cache (that bug let 4,000 duplicates through in
                    # test_cached_dedup_new_run_after_lost_checkpoint)
                    self._seen = (read_committed(spark, self.root, "bronze", ts_range=(ts_min - self.cache_horizon, 2**62))
                                  .select("event_id", "ts").localCheckpoint(eager=True))
                accepted = first.join(self._seen.select("event_id"), "event_id", "left_anti")
            elif ts_min is not None:
                secs = [int(r[0]) for r in first.select("ts").distinct().limit(MAX_TS_POINTS + 1).collect()]
                pts = sorted(secs) if len(secs) <= MAX_TS_POINTS else None     # very wide batch: range only
                dirs = committed_dirs(spark, self.root, "bronze", ts_range=(ts_min - self.horizon, ts_max + self.horizon),
                                      ts_points=pts, slack_s=self.horizon)
                dedup_dirs_read = len(dirs)
                seen = read_dirs(spark, dirs).where(F.col("ts").between(ts_min - self.horizon, ts_max + self.horizon))
                accepted = first.join(seen.select("event_id"), "event_id", "left_anti")
            else:
                accepted = first
            accepted = accepted.select(*BRONZE_COLS).persist()
            n_acc = accepted.count()
            n_quar = sum(reasons.values())
            n_dedup = n_in - n_quar - n_acc
            lap("dedup")

            attempt = uuid.uuid4().hex[:12]
            bronze_p, quar_p = self._path("bronze", batch_id, attempt), self._path("quarantine", batch_id, attempt)
            _fault("write_error", batch_id)
            accepted.write.mode("errorifexists").parquet(bronze_p)
            slow = int(os.environ.get("PATHRANK_SLOW_WRITE_MS", "0") or 0)
            if slow:
                time.sleep(slow / 1000)                # injected storage slowdown
            lap("write_bronze")
            _fault("during_write", batch_id)          # bronze files exist, quarantine + manifest don't
            now_ms = int(time.time() * 1000)
            limit = self.rules.max_payload_bytes
            if n_quar:
                (df.where(F.col("reject_reason").isNotNull())
                   .select("partition", "offset", "kafka_ts", "schema_version", "reject_reason",
                           F.substring("payload", 1, limit).alias("payload"),
                           F.length(F.col("payload").cast("binary")).cast("int").alias("payload_bytes"),
                           (F.length(F.col("payload").cast("binary")) > limit).alias("payload_truncated"),
                           F.lit(now_ms).alias("quarantined_at_ms"))
                   .write.mode("errorifexists").parquet(quar_p))
            lap("write_quarantine")
            partial_tables = {}
            if self.partials_window_s and n_acc:
                from . import CONTACT_EVENTS
                size = self.partials_window_s
                ev = accepted.withColumn("ws", (F.col("ts") / size).cast("long") * size) \
                    .withColumn("c", F.col("event").isin(list(CONTACT_EVENTS)).cast("long"))
                for name, key, extra in (("jp_partial", "item", []), ("up_partial", "user", [F.max("ts").alias("last_ts")])):
                    path = self._path(name, batch_id, attempt)
                    n = (ev.groupBy("ws", key).agg(F.count(F.lit(1)).alias("events"), F.sum("c").alias("contacts"), *extra))
                    n.write.mode("errorifexists").parquet(path)
                    partial_tables[name] = {"path": path, "rows": 1}
            lap("partials")
            durable_ms = int(time.time() * 1000)      # data files are in storage now

            hist: dict[str, int] = {}
            neg = 0
            if self.instrument and n_acc:
                for r in (accepted.select((F.lit(durable_ms) - F.unix_millis("kafka_ts")).alias("lag"))
                          .groupBy("lag").count().collect()):
                    lag, c = int(r["lag"]), int(r["count"])
                    if lag < 0:
                        neg += c                       # clock skew producer vs driver: counted, not hidden
                    hist[str(lag)] = c
            lap("lag_hist")
            cpu = self.cpu.stop(cpu0)
            manifest = {
                "run_id": self.run_id, "batch_id": batch_id, "attempt": attempt, "format": "pathrank-commit/1",
                "started_ms": int(t0 * 1000), "durable_ms": durable_ms, "offsets": offsets,
                "ts_min": ts_min, "ts_max": ts_max,
                "counts": {"input": n_in, "accepted": n_acc, "quarantined": n_quar, "deduplicated": n_dedup},
                "reject_reasons": reasons, "lag_hist_ms": hist, "negative_lag_rows": neg,
                "tables": {"bronze": {"path": bronze_p, "rows": n_acc},
                           "quarantine": {"path": quar_p if n_quar else None, "rows": n_quar}, **partial_tables},
                "stage_ms": stage, "cpu": cpu, "injected_slow_write_ms": slow,
                "dedup_manifests_read": dedup_dirs_read,
            }
            _fault("before_commit", batch_id)
            manifest["commit_ms"] = int(time.time() * 1000)
            if not self.store.put_exclusive(self.run_id, batch_id, manifest):
                other = self.store.get(self.run_id, batch_id)
                if not offsets_equal(other["offsets"], offsets):
                    raise CommitConflict(f"concurrent writer committed run {self.run_id!r} batch {batch_id} "
                                         "with different offsets")
                log.warning("batch %d: another writer committed the same offsets first; ours is garbage "
                            "(attempt %s) and will be ignored by readers", batch_id, attempt)
                return
            _fault("after_commit", batch_id)
            if self.cached and ts_max is not None:  # extend + trim the state only after a successful commit
                lo = max(ts_max, self._seen_max_ts or ts_max) - self.cache_horizon
                old = self._seen
                self._seen = (old.unionByName(accepted.select("event_id", "ts")).where(F.col("ts") >= lo)
                              .localCheckpoint(eager=True))           # truncate lineage every batch
                self._seen_max_ts = max(ts_max, self._seen_max_ts or ts_max)
                old.unpersist()
            accepted.unpersist()
            if self.metrics:
                self.metrics.observe_batch(manifest)
            log.info("batch %d committed: in %s, accepted %s, quarantined %s, dedup %s (%.1fs)", batch_id,
                     f"{n_in:,}", f"{n_acc:,}", n_quar, n_dedup, time.time() - t0)
        finally:
            df.unpersist()


def read_windows(spark, root_uri: str, size_s: int, run_id: str | None = None):
    """single_read topology: merge committed partials into final windows (same schema as the stream)."""
    from pyspark.sql import functions as F
    out = {}
    for name, key, extra in (("jp_partial", "item", []), ("up_partial", "user", [F.max("last_ts").alias("last_ts")])):
        p = read_committed(spark, root_uri, name, run_id)
        w = (p.groupBy("ws", key).agg(F.sum("events").alias("events"), F.sum("contacts").alias("contacts"), *extra)
             .withColumn("window_start", F.timestamp_seconds("ws"))
             .withColumn("window_end", F.timestamp_seconds(F.col("ws") + size_s)).drop("ws"))
        out["job_popularity" if key == "item" else "user_activity"] = w
    return out


def materialize_windows(spark, root_uri: str, size_s: int, paths: dict, run_id: str | None = None) -> None:
    for name, df in read_windows(spark, root_uri, size_s, run_id).items():
        cols = ["window_start", "window_end", "item", "events", "contacts"] if name == "job_popularity" else \
            ["window_start", "window_end", "user", "events", "contacts", "last_ts"]
        df.select(*cols).write.mode("overwrite").parquet(paths[name])


def summarize(spark, root_uri: str, run_id: str, meta: dict | None = None) -> dict:
    """Run summary rebuilt from durable manifests (survives restarts)."""
    ms = CommitStore(root_uri, spark).list(run_id)
    hist: Counter = Counter()
    tot = Counter()
    reasons: Counter = Counter()
    offsets: dict[str, list[int]] = {}
    neg = 0
    foreign = [m.get("batch_id") for m in ms if m.get("format") != "pathrank-commit/1"]
    ms = [m for m in ms if m.get("format") == "pathrank-commit/1"]
    for m in ms:
        hist.update({int(k): v for k, v in m.get("lag_hist_ms", {}).items()})
        tot.update(m["counts"])
        reasons.update(m.get("reject_reasons", {}))
        neg += m.get("negative_lag_rows", 0)
        for p, (lo, hi, _n) in m["offsets"].items():
            cur = offsets.get(p)
            offsets[p] = [min(cur[0], lo), max(cur[1], hi)] if cur else [lo, hi]
    sink_window = (ms[-1]["commit_ms"] - ms[0]["started_ms"]) / 1000 if ms else 0.0
    stages: Counter = Counter()
    for m in ms:
        stages.update(m.get("stage_ms", {}))
    return {**(meta or {}), "run_id": run_id, "batches": len(ms), "foreign_manifests": foreign,
            "counts": dict(tot),
            "events": tot.get("accepted", 0), "reject_reasons": dict(reasons),
            "committed_offsets": offsets, "lag_ms": percentiles(hist), "negative_lag_rows": neg,
            # first batch start -> last commit: NOT producer-to-storage wall time (benchmarks/ measures that)
            "sink_window_s": round(sink_window, 2),
            "accepted_per_s_in_sink_window": round(tot.get("accepted", 0) / sink_window) if sink_window > 0 else None,
            "stage_ms_total": dict(stages),
            "stage_share": {k: round(v / max(sum(stages.values()), 1), 3) for k, v in stages.items()},
            "lake_root": root_uri,
            # compact copy of each manifest (percentiles instead of the exact per-ms histogram), so the
            # console can still show a run after its lake is gone (`make stream-down` wipes MinIO)
            "per_batch": [{"batch_id": m["batch_id"], **m["counts"], "stage_ms": m.get("stage_ms", {}), "write_s": round(
                (m["durable_ms"] - m["started_ms"]) / 1000, 3), "commit_ms": m["commit_ms"],
                "started_ms": m["started_ms"], "durable_ms": m["durable_ms"], "cpu": m.get("cpu", {}),
                "reject_reasons": m.get("reject_reasons", {}),
                "lag_pct_ms": percentiles(Counter({int(k): v for k, v in m.get("lag_hist_ms", {}).items()}),
                                          (0.5, 0.9, 0.95, 0.99))} for m in ms]}


def offset_loss(committed: dict, expected_last: dict | None, expected_first: dict | None = None,
                idle: bool = False) -> dict:
    """Offsets the producer had acked that this run can never read.

    - start gap: the first committed offset of a partition is above the producer's first acked offset
      (retention deleted the head of the log before the stream got there). Spark's failOnDataLoss
      does not see this on a fresh checkpoint: startingOffsets=earliest silently starts at whatever
      is still on the broker.
    - idle short: the stream is idle (no data available on the broker) but a partition is still
      below the producer's last acked offset, so those records are gone.
    """
    loss = {}
    for p, first in (expected_first or {}).items():
        c = committed.get(str(p))
        if c is not None and c[0] > int(first):
            loss[str(p)] = {"kind": "start_gap", "missing": [int(first), c[0] - 1]}
    if idle:
        for p, last in (expected_last or {}).items():
            c = committed.get(str(p))
            if str(p) not in loss and (c is None or c[1] < int(last)):
                loss[str(p)] = {"kind": "never_readable", "committed_last": c[1] if c else None,
                                "expected_last": int(last)}
    return loss


def offsets_complete(committed: dict, expected: dict) -> bool:
    """expected: {partition: last_offset} (inclusive), e.g. from the producer's acks."""
    for p, last in expected.items():
        c = committed.get(str(p))
        if c is None or c[1] < int(last):
            return False
    return True
