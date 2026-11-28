"""Performance regression gate.

  python benchmarks/gate.py --baseline benchmarks/baselines/<name>.json --candidate benchmarks/results/<exp>/<point>

Baseline file: {"metrics": {"<metric>": {"values": [...], "higher_is_worse": true, "min_rel": 0.10}}, "hardware": ..}
(create one from a validated run with --write-baseline). A metric fails if its median is
significantly worse (bootstrap CI excludes 0) by at least min_rel. Exit 1 on any failure.
Only meaningful on the same dedicated hardware as the baseline: the gate refuses to compare runs
whose manifest hardware differs unless --allow-hardware-mismatch.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.analyze import load_runs  # noqa: E402
from pathrank.analytics.regressions import detect_regression  # noqa: E402

DEFAULT = {"accepted_per_s": (False, 0.10), "cpu_s": (True, 0.10), "wall_s": (True, 0.10),
           "mean_batch_write_s": (True, 0.10), "p95_ms": (True, 0.10)}


def _hw(d: Path) -> dict | None:
    m = sorted(d.glob("rep_*/manifest.json"))
    if not m:
        return None
    h = json.loads(m[0].read_text())["hardware"]
    return {k: h.get(k) for k in ("machine", "cpus", "machdep.cpu.brand_string", "hw.memsize")}


def gate(baseline: dict, runs: list[dict]) -> dict:
    out = {"checks": {}, "pass": True}
    for metric, spec in baseline["metrics"].items():
        cand = [r[metric] for r in runs if r.get(metric) is not None]
        r = detect_regression(spec["values"], cand, higher_is_worse=spec["higher_is_worse"], min_rel=spec.get("min_rel", 0.10))
        status = "insufficient_data" if r.get("regression") is None else ("regression" if r["regression"] else "ok")
        out["checks"][metric] = {"status": status, "pct_change": r.get("pct_change"), "ci95_abs_change": r.get("ci95_abs_change"),
                                 "n_baseline": len(spec["values"]), "n_candidate": len(cand)}
        if status != "ok":
            out["pass"] = False
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--baseline", required=True)
    ap.add_argument("--candidate", required=True)
    ap.add_argument("--write-baseline", action="store_true", help="store --candidate as the new baseline")
    ap.add_argument("--allow-hardware-mismatch", action="store_true")
    a = ap.parse_args()
    cand_dir = Path(a.candidate)
    runs = load_runs(cand_dir)
    if a.write_baseline:
        b = {"hardware": _hw(cand_dir), "metrics": {m: {"values": [r[m] for r in runs if r.get(m) is not None],
                                                        "higher_is_worse": hw, "min_rel": rel}
                                                    for m, (hw, rel) in DEFAULT.items() if any(r.get(m) is not None for r in runs)}}
        Path(a.baseline).write_text(json.dumps(b, indent=1))
        print(f"baseline written: {a.baseline} ({len(runs)} runs)")
        return
    base = json.loads(Path(a.baseline).read_text())
    if not a.allow_hardware_mismatch and base.get("hardware") and _hw(cand_dir) != base["hardware"]:
        raise SystemExit(f"hardware differs from the baseline ({_hw(cand_dir)} vs {base['hardware']}): not comparable")
    res = gate(base, runs)
    print(json.dumps(res, indent=1))
    sys.exit(0 if res["pass"] else 1)


if __name__ == "__main__":
    main()
