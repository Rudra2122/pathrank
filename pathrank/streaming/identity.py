"""Stable logical event identity (ADR-005).

An event's id must survive producer restarts and replays, and two legitimate events with the same
payload must keep different ids. So the id is NOT a hash of (user, item, event, ts) — OLX has many
same-second repeated clicks — it is the event's position in an immutable dataset version:

    event_id = "<dataset_version>:<row_index>"

dataset_version  first 16 hex chars of SHA-256 over the events.parquet bytes (the file is
                 immutable once written; a re-export gets a new version)
row_index        0-based row position in the file (the producer reads it sequentially)

The Java producer (OlxReplayProducer) computes exactly the same two values, so Python can rebuild
the full set of expected source ids for source-to-sink reconciliation without Kafka.

Envelope (schema_version 1), one JSON object per Kafka record value:
  {"event_id": str, "schema_version": 1, "source": "olx", "user": long, "item": long,
   "event": str, "ts": long (unix s), "ingested_at_ms": long, "replay_run_id": str}
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

SCHEMA_VERSION = 1
SUPPORTED_SCHEMA_VERSIONS = (1,)
ENVELOPE_DDL = ("event_id STRING, schema_version INT, source STRING, user LONG, item LONG, "
                "event STRING, ts LONG, ingested_at_ms LONG, replay_run_id STRING")


def dataset_version(path: str | Path, chunk: int = 8 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(chunk):
            h.update(b)
    return h.hexdigest()[:16]


def event_id(version: str, row: int) -> str:
    return f"{version}:{row}"


def envelope(eid: str, user: int, item: int, event: str, ts: int, ingested_at_ms: int,
             run_id: str, source: str = "olx") -> str:
    """Same field order and separators as the Java producer, so payload bytes match."""
    return json.dumps({"event_id": eid, "schema_version": SCHEMA_VERSION, "source": source,
                       "user": int(user), "item": int(item), "event": event, "ts": int(ts),
                       "ingested_at_ms": int(ingested_at_ms), "replay_run_id": run_id},
                      separators=(",", ":"))


def source_ids(spark, events_path: str, version: str | None = None):
    """events.parquet -> DataFrame(event_id, user, item, event, ts) with the ids the producer assigns.

    zipWithIndex preserves file order across row groups/partitions, which is what the producer
    reads sequentially.
    """
    from pyspark.sql import Row

    version = version or dataset_version(events_path)
    df = spark.read.parquet(events_path).select("user", "item", "event", "timestamp")
    rdd = df.rdd.zipWithIndex().map(
        lambda r: Row(event_id=f"{version}:{r[1]}", user=r[0][0], item=r[0][1], event=r[0][2], ts=r[0][3]))
    return spark.createDataFrame(rdd, "event_id STRING, user LONG, item LONG, event STRING, ts LONG")
