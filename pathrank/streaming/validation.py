"""Record validation: every input row is accepted, quarantined (with a reason), or deduplicated.

Spark side:  validate(parsed_df, rules) adds `reject_reason` (null = valid).
Python side: validate_record(raw_bytes, ...) implements the same rules independently, so the unit
             tests can check the Spark expression against a second implementation rather than
             against itself.

Reasons, in precedence order (first match wins):
  empty_payload, oversized_payload, malformed_json, unsupported_schema_version, missing_event_id,
  missing_user, missing_item, invalid_id (< 0 or overflowed; 0 is a real OLX item id), unsupported_event_type,
  missing_ts, ts_too_old, future_ts
"""
from __future__ import annotations

import json
from dataclasses import dataclass

from ..data.olx import EVENTS
from .identity import ENVELOPE_DDL, SUPPORTED_SCHEMA_VERSIONS

INT64_MAX = 2**63 - 1
REASONS = ("empty_payload", "oversized_payload", "malformed_json", "unsupported_schema_version",
           "missing_event_id", "missing_user", "missing_item", "invalid_id", "unsupported_event_type",
           "missing_ts", "ts_too_old", "future_ts")


@dataclass(frozen=True)
class Rules:
    max_payload_bytes: int = 4096
    min_valid_ts: int = 946_684_800
    max_future_skew_s: int = 300
    event_types: tuple = tuple(EVENTS)

    @classmethod
    def from_cfg(cls, s) -> "Rules":
        return cls(s.max_payload_bytes, s.min_valid_ts, s.max_future_skew_s)


def parse_envelope(raw):
    """Kafka-shaped rows -> envelope columns + raw payload + Kafka metadata (nothing dropped)."""
    from pyspark.sql import functions as F
    v = F.col("value").cast("string")
    e = F.from_json(v, ENVELOPE_DDL, {"mode": "PERMISSIVE"})
    return (raw.select(e.alias("e"), v.alias("payload"), F.col("timestamp").alias("kafka_ts"), "partition", "offset")
            .select("e.*", "payload", "kafka_ts", "partition", "offset"))


def validate(df, rules: Rules, now_ms_col=None):
    """Adds reject_reason. now_ms_col: column with the ingest wall clock (default: kafka_ts)."""
    from pyspark.sql import functions as F
    now_s = (now_ms_col if now_ms_col is not None else F.unix_millis("kafka_ts")) / 1000
    size = F.length(F.col("payload").cast("binary"))
    c = F.col
    r = (F.when(c("payload").isNull() | (size == 0), "empty_payload")
         .when(size > rules.max_payload_bytes, "oversized_payload")
         # malformed JSON parses to all-null fields; the second (generic) parse only runs for rows whose
         # schema_version is null, so valid rows are parsed once (And short-circuits)
         .when(c("schema_version").isNull() & F.from_json(c("payload"), "MAP<STRING,STRING>").isNull(), "malformed_json")
         .when(c("schema_version").isNull() | ~c("schema_version").isin(list(SUPPORTED_SCHEMA_VERSIONS)),
               "unsupported_schema_version")
         .when(c("event_id").isNull() | (F.length("event_id") == 0), "missing_event_id")
         # absent / JSON null -> missing; present but not a LONG (overflow, float, string) -> invalid
         # (get_json_object only runs when the typed field is null)
         .when(c("user").isNull() & F.get_json_object(c("payload"), "$.user").isNull(), "missing_user")
         .when(c("item").isNull() & F.get_json_object(c("payload"), "$.item").isNull(), "missing_item")
         .when(c("user").isNull() | c("item").isNull() | (c("user") < 0) | (c("item") < 0), "invalid_id")
         .when(c("event").isNull() | ~c("event").isin(list(rules.event_types)), "unsupported_event_type")
         .when(c("ts").isNull(), "missing_ts")
         .when(c("ts") < rules.min_valid_ts, "ts_too_old")
         .when(c("ts") > now_s + rules.max_future_skew_s, "future_ts"))
    return df.withColumn("reject_reason", r)


def validate_record(raw: bytes | None, now_ms: int, rules: Rules = Rules()) -> str | None:
    """Independent pure-Python implementation of the same rules (reference for tests)."""
    if raw is None or len(raw) == 0:
        return "empty_payload"
    if len(raw) > rules.max_payload_bytes:
        return "oversized_payload"
    try:
        d = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return "malformed_json"
    if not isinstance(d, dict):
        return "malformed_json"
    sv = d.get("schema_version")
    if not isinstance(sv, int) or isinstance(sv, bool) or sv not in SUPPORTED_SCHEMA_VERSIONS:
        return "unsupported_schema_version"
    if not isinstance(d.get("event_id"), str) or not d["event_id"]:
        return "missing_event_id"
    for k, reason in (("user", "missing_user"), ("item", "missing_item")):
        if d.get(k) is None:
            return reason
    for k in ("user", "item"):
        v = d[k]
        if not isinstance(v, int) or isinstance(v, bool) or v < 0 or v > INT64_MAX:
            return "invalid_id"
    if d.get("event") not in rules.event_types:
        return "unsupported_event_type"
    ts = d.get("ts")
    if ts is None or not isinstance(ts, int) or isinstance(ts, bool):
        return "missing_ts"
    if ts < rules.min_valid_ts:
        return "ts_too_old"
    if ts > now_ms / 1000 + rules.max_future_skew_s:
        return "future_ts"
    return None
