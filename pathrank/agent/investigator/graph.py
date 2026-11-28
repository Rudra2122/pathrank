"""Pipeline investigator:  question -> validate -> read-only tools -> deterministic regression tests
-> rule-based hypothesis ranking -> (optional LLM wording) -> evidence check -> answer.

The LLM never computes a number or picks the root cause; it may only rephrase the deterministic
answer, and if its text contains any number not in the evidence the deterministic text is used.
With no LLM (or a failing one) the result is the same deterministic answer.
"""
from __future__ import annotations

import re

from . import evidence as ev
from .guardrails import validate_question
from .tools import METRICS, compare_metric, deployment_notes

TARGETS = [(r"\blag\b|backlog|behind", "consumer_lag"), (r"batch (time|duration)|micro-?batch", "batch_write_s"),
           (r"throughput|rate|slow(er)? processing", "processed_rps"),
           (r"latenc|p95|p99|delay|slow", "p95_latency_ms"), (r"quarantin|invalid|reject|schema", "quarantine_rate_pct")]


def _target(q: str) -> str:
    for pat, m in TARGETS:
        if re.search(pat, q, re.I):
            return m
    return "p95_latency_ms"


def _reg(e: dict | None) -> bool:
    return bool(e and e.get("available") and e.get("regression"))


def rank(evid: dict, partitions: dict | None) -> list[tuple[str, float, str]]:
    """-> [(hypothesis, strength, why)] strongest first. Rules are explicit and testable."""
    h = []
    pc = lambda m: abs(evid[m].get("pct_change") or 0)
    ext = evid.get("external_cpu_pct")
    contention = bool(ext and ext.get("available") and ext.get("significant") and
                      (ext.get("after", 0) - ext.get("before", 0)) >= 20)
    if contention:
        # writes are CPU work too (Parquet encoding/compression), so under contention storage AND
        # compute stages both slow down; attribute to contention, not to storage
        h.append(("cpu_contention", 100 + ext["after"] - ext["before"],
                  "other processes took CPU during batches (external CPU up), so every stage slowed"))
    if _reg(evid.get("storage_write_s")) and not contention:
        h.append(("storage_slowdown", pc("storage_write_s"), "storage write time regressed while the CPU was not contended"))
    cpu = evid.get("cpu_util_pct")
    if cpu and cpu.get("available") and cpu.get("after", 0) >= 90 and cpu.get("significant"):
        h.append(("cpu_saturation", pc("cpu_util_pct") + 50, "CPU at or above 90% and up significantly"))
    if _reg(evid.get("compute_s")) and not _reg(evid.get("storage_write_s")) and not contention and not any(x[0] == "cpu_saturation" for x in h):
        h.append(("compute_slowdown", pc("compute_s"),
                  "validation/dedup stages slowed while storage writes did not (CPU contention or more work per row)"))
    if _reg(evid.get("gc_time_s")):
        h.append(("excessive_gc", pc("gc_time_s"), "GC time regressed"))
    if _reg(evid.get("state_memory_mb")):
        h.append(("memory_pressure", pc("state_memory_mb"), "state store memory regressed"))
    if _reg(evid.get("quarantine_rate_pct")):
        h.append(("schema_violations", pc("quarantine_rate_pct"), "quarantine rate regressed"))
    inp, proc = evid.get("input_rps"), evid.get("processed_rps")
    if _reg(inp) and not _reg(proc) and not h:
        h.append(("kafka_backlog", pc("input_rps"), "offered load rose while processing rate did not"))
    if partitions and partitions.get("after"):
        after = list(partitions["after"].values())
        before = list((partitions.get("before") or {}).values()) or [0]
        mean_a = sum(after) / len(after)
        skew_a = max(after) / (mean_a + 1)
        skew_b = max(before) / (sum(before) / len(before) + 1)
        if skew_a > 5 and skew_a > 2 * skew_b:
            h.append(("partition_skew", skew_a * 10, f"max partition lag {max(after):.0f} vs mean {round(mean_a)}"))
    return sorted(h, key=lambda x: -x[1])


def num(x: float) -> str:
    """Human formatting the evidence checker understands: 13,050 / 5.8 / 0.301 (never 1.3e+04)."""
    return f"{x:,.0f}" if abs(x) >= 100 else (f"{x:.2f}" if abs(x) >= 1 else f"{x:.3f}")


def _fmt(e: dict) -> str:
    return (f"{e['metric']} {num(e['before'])} -> {num(e['after'])} {e.get('unit', '')}"
            + (f" ({e['pct_change']:+.1f}%)" if e.get("pct_change") is not None else ""))


def investigate(question: str, telemetry, llm=None) -> dict:
    q = validate_question(question)
    target = _target(q)
    evid, missing, tool_errors = {}, [], []
    for m in METRICS:
        try:
            e = compare_metric(telemetry, m)
        except Exception as err:  # noqa: BLE001  (backend down: report, never guess)
            tool_errors.append(f"{m}: {type(err).__name__}")
            continue
        evid[m] = e
        if not e["available"] or e.get("insufficient_data"):
            missing.append(m)
    notes, injected = deployment_notes(telemetry)
    parts = telemetry.partition_lag()
    t = evid.get(target)
    table = [e for e in evid.values() if e.get("available") and not e.get("insufficient_data")]
    if parts and parts.get("after"):
        after, before = list(parts["after"].values()), list((parts.get("before") or {}).values())
        table.append({"metric": "partition_lag", "unit": "records", "after_max": max(after),
                      "after_mean": round(sum(after) / len(after)), "before_max": max(before) if before else None,
                      "partitions": len(after)})

    if t is None or target in missing:
        hyp, conf, text = "insufficient_evidence", "none", (
            f"I can't answer: {target} has no usable data for both periods"
            + (f" (telemetry errors: {', '.join(tool_errors)})" if tool_errors else "") + ".")
    elif not t.get("regression"):
        hyp, conf = "no_regression", "high" if not t.get("significant") else "medium"
        text = (f"No regression in {target}: {_fmt(t)}; the 95% CI of the change "
                f"{'excludes' if t.get('significant') else 'includes'} zero and the change is below the 10% threshold"
                if t.get("significant") else f"No significant change in {target}: {_fmt(t)}.")
    else:
        ranked = rank(evid, parts)
        if not ranked:
            hyp, conf = "unexplained_regression", "low"
            text = f"{target} regressed ({_fmt(t)}) but none of the checked signals explains it."
        else:
            hyp, _, why = ranked[0]
            conf = "low" if len(ranked) > 1 else "medium"
            lines = [f"{target} regressed: {_fmt(t)}.", f"Most likely contributor: {hyp.replace('_', ' ')} ({why})."]
            if len(ranked) > 1:
                lines.append("Conflicting evidence: " + ", ".join(h for h, _, _ in ranked[1:]) + " also changed; "
                             "the metrics do not separate the causes.")
            lines.append("This is a hypothesis supported by correlated metrics, not a proven root cause.")
            text = " ".join(lines)
    if missing and hyp not in ("insufficient_evidence",):
        text += f" Not checked (no data): {', '.join(missing)}."

    used_llm, fallback, bad = False, False, []
    if llm is not None and hyp != "insufficient_evidence":
        try:
            draft = llm.rephrase(text, table)
            bad = ev.unsupported(draft, table)
            if bad or not draft.strip():
                fallback = True
            else:
                text, used_llm = draft, True
        except Exception:  # noqa: BLE001
            fallback = True
    return {"question": q, "target_metric": target, "hypothesis": hyp, "confidence": conf, "answer": text,
            "evidence": table, "missing_metrics": missing, "tool_errors": tool_errors,
            "deployment_notes": notes, "injection_flagged": injected, "used_llm": used_llm,
            "llm_fallback": fallback, "unsupported_numbers_rejected": bad,
            "unsupported_numbers_in_answer": ev.unsupported(text, table)}
