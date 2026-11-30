"""Independent labels for the investigator (removes the "generator labels its own data" bias).

  python -m pathrank.agent.investigator.labeling export --out labeling/incidents.json
      writes incidents WITHOUT labels or the investigator's answer, shuffled, with opaque ids:
      the 72 synthetic scenarios + every real injected incident from
      benchmarks/results/observability_proof/report.json (evidence tables only)
  (a person fills labeling/labels_<name>.csv: incident_id,label  using labeling/GUIDE.md)
  python -m pathrank.agent.investigator.labeling score --labels labeling/labels_alice.csv [labeling/labels_bob.csv]
  --hard (both commands, with --out labeling/hard_incidents.json): the 24 hard incidents that have no
      generator label at all; this is the set that needs people who did not build the project
      investigator accuracy against each human, false root-cause rate, abstention agreement, and
      Cohen's kappa between labelers when there are two
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from pathlib import Path

from .eval import HARD_KINDS, KINDS, hard_scenario, scenario
from .graph import investigate
from .tools import ScenarioTelemetry

LABELS = sorted({"cpu_saturation", "kafka_backlog", "storage_slowdown", "partition_skew", "memory_pressure",
                 "excessive_gc", "schema_violations", "insufficient_evidence", "no_regression", "compute_slowdown",
                 "unexplained_regression", "conflicting"})
Q = "Why did p95 latency increase after the deployment?"


def _incidents(proof: Path | None, hard: bool = False):
    inc = []
    if hard:            # the hard set: no generator labels, made to need judgment (eval.HARD_KINDS)
        for kind in HARD_KINDS:
            for seed in range(3):
                inc.append(("hard", hard_scenario(kind, seed)))
        return inc
    for kind in KINDS:
        for seed in range(6):
            t, _ = scenario(kind, seed)
            inc.append(("synthetic", t))
    if proof and proof.exists():
        for name, v in json.loads(proof.read_text())["incidents"].items():
            inc.append(("real_run:" + name, {"evidence": v["evidence"], "got": v["got"]}))
    return inc


def export(out: Path, proof: Path | None, seed: int = 7, hard: bool = False) -> int:
    rows = []
    for i, (src, t) in enumerate(_incidents(proof, hard)):
        if isinstance(t, ScenarioTelemetry):
            r = investigate(Q, t)
            ev, notes, parts = r["evidence"], r["deployment_notes"], t.partitions
        else:
            ev, notes, parts = t["evidence"], [], None
        rows.append({"source": src, "evidence": [{k: e.get(k) for k in ("metric", "unit", "before", "after", "pct_change",
                                                                       "significant", "after_max", "after_mean", "before_max")}
                                                for e in ev], "deployment_notes": notes, "partition_lag": parts, "_i": i})
    random.Random(seed).shuffle(rows)
    key = {}
    for n, r in enumerate(rows):
        r["incident_id"] = f"inc-{n:03d}"
        key[r["incident_id"]] = r.pop("_i")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"labels_allowed": LABELS, "question": Q, "hard": hard, "incidents": rows}, indent=1))
    (out.parent / (".answer_key_hard_do_not_open.json" if hard else ".answer_key_do_not_open.json")).write_text(json.dumps(key))
    return len(rows)


def _read(p: Path) -> dict:
    with open(p) as f:
        return {r["incident_id"]: r["label"].strip() for r in csv.DictReader(f) if r.get("label")}


def kappa(a: dict, b: dict) -> float | None:
    ids = sorted(set(a) & set(b))
    if not ids:
        return None
    po = sum(a[i] == b[i] for i in ids) / len(ids)
    labs = set(a[i] for i in ids) | set(b[i] for i in ids)
    pe = sum((sum(a[i] == l for i in ids) / len(ids)) * (sum(b[i] == l for i in ids) / len(ids)) for l in labs)
    return (po - pe) / (1 - pe) if pe < 1 else 1.0


def score(incidents: Path, label_files: list[Path], proof: Path | None) -> dict:
    data = json.loads(incidents.read_text())
    hard = bool(data.get("hard"))
    key = json.loads((incidents.parent / (".answer_key_hard_do_not_open.json" if hard else ".answer_key_do_not_open.json")).read_text())
    inc = _incidents(proof, hard)
    got = {}
    for r in data["incidents"]:
        src, t = inc[key[r["incident_id"]]]
        got[r["incident_id"]] = investigate(Q, t)["hypothesis"] if isinstance(t, ScenarioTelemetry) else t.get("got")
    abstain = {"insufficient_evidence", "no_regression", "unexplained_regression"}
    res = {"labelers": {}}
    humans = {p.stem: _read(p) for p in label_files}
    for name, lab in humans.items():
        ids = [i for i in lab if got.get(i) is not None]
        acc = sum(got[i] == lab[i] or (lab[i] == "conflicting" and got[i] not in abstain) for i in ids) / max(len(ids), 1)
        frc = sum(got[i] not in abstain and got[i] != lab[i] and lab[i] != "conflicting" for i in ids) / max(len(ids), 1)
        res["labelers"][name] = {"labeled": len(lab), "scored": len(ids), "accuracy": acc, "false_root_cause_rate": frc,
                                 "abstention_agreement": sum((got[i] in abstain) == (lab[i] in abstain) for i in ids) / max(len(ids), 1)}
    if len(humans) == 2:
        a, b = humans.values()
        res["cohens_kappa_between_labelers"] = kappa(a, b)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["export", "score"])
    ap.add_argument("--out", default="labeling/incidents.json")
    ap.add_argument("--labels", nargs="*", default=[])
    ap.add_argument("--proof", default="benchmarks/results/observability_proof/report.json")
    ap.add_argument("--hard", action="store_true", help="the hard, unlabeled set (eval.HARD_KINDS), 24 incidents")
    a = ap.parse_args()
    proof = Path(a.proof)
    if a.cmd == "export":
        print(f"exported {export(Path(a.out), proof, hard=a.hard)} incidents -> {a.out}")
    else:
        print(json.dumps(score(Path(a.out), [Path(x) for x in a.labels], proof), indent=1))


if __name__ == "__main__":
    main()
