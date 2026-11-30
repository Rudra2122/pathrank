"""Repeated-run statistics. Reports every measurement, not only the best one.

  python benchmarks/analyze.py benchmarks/results/<experiment>            per-config summary table
  python benchmarks/analyze.py A_dir B_dir --metric accepted_per_s         A vs B with a bootstrap CI

Median + IQR + min/max + a bootstrap 95% CI for the median (n >= 5 recommended; with fewer runs the
CI is reported but flagged `low_n`). A difference is called real only if its CI excludes 0.
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import numpy as np


def bootstrap_ci(x, stat=np.median, n=5000, alpha=0.05, seed=0):
    x = np.asarray(x, float)
    if len(x) < 2:
        return (float(x[0]), float(x[0])) if len(x) else (None, None)
    r = np.random.default_rng(seed)
    s = np.array([stat(r.choice(x, len(x))) for _ in range(n)])
    return float(np.quantile(s, alpha / 2)), float(np.quantile(s, 1 - alpha / 2))


def summarize(values) -> dict:
    x = np.asarray([v for v in values if v is not None], float)
    if not len(x):
        return {"n": 0}
    lo, hi = bootstrap_ci(x)
    return {"n": int(len(x)), "values": [round(float(v), 3) for v in x], "median": float(np.median(x)),
            "mean": float(x.mean()), "std": float(x.std(ddof=1)) if len(x) > 1 else 0.0,
            "cv": float(x.std(ddof=1) / x.mean()) if len(x) > 1 and x.mean() else 0.0,
            "iqr": [float(np.quantile(x, .25)), float(np.quantile(x, .75))], "min": float(x.min()),
            "max": float(x.max()), "median_ci95": [lo, hi], "low_n": bool(len(x) < 5)}


def compare(a, b, seed=0, n=5000) -> dict:
    """Relative change of the median b vs a, bootstrap CI over both samples."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    r = np.random.default_rng(seed)
    d = [np.median(r.choice(b, len(b))) / np.median(r.choice(a, len(a))) - 1 for _ in range(n)]
    lo, hi = np.quantile(d, [0.025, 0.975])
    return {"relative_change_median": float(np.median(b) / np.median(a) - 1), "ci95": [float(lo), float(hi)],
            "significant": bool(lo > 0 or hi < 0), "n_a": int(len(a)), "n_b": int(len(b))}


def _flat(d: dict, pre: str = "") -> dict:
    out = {}
    for k, v in d.items():
        if isinstance(v, dict):
            out.update(_flat(v, f"{pre}{k}."))
        else:
            out[pre + k] = v
    return out


def load_runs(d: Path) -> list[dict]:
    """Each rep_* dir holds metrics.json written by the run_* scripts."""
    return [_flat(json.loads(p.read_text())) for p in sorted(d.glob("rep_*/metrics.json"))]


REP = re.compile(r"-r\d+(-\d+)?$")


def load_groups(d: Path) -> dict[str, list[dict]]:
    """Run dirs named <config>-r<rep>[-<time>] (benchmarks/power/run_power.py): group by <config>.
    (The first version only looked for rep_* dirs and reported "0 runs" for the power results.)"""
    groups: dict[str, list[dict]] = {}
    for p in sorted(d.glob("*/metrics.json")):
        groups.setdefault(REP.sub("", p.parent.name), []).append(_flat(json.loads(p.read_text())))
    return groups


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--metric", default=None)
    a = ap.parse_args()
    if len(a.dirs) == 2 and a.metric:
        ra, rb = (load_runs(Path(x)) for x in a.dirs)
        print(json.dumps(compare([r[a.metric] for r in ra], [r[a.metric] for r in rb]), indent=1))
        return
    for d in a.dirs:
        runs = load_runs(Path(d))
        if not runs and (groups := load_groups(Path(d))):
            report_groups(Path(d), groups, a.metric)
            continue
        keys = sorted({k for r in runs for k, v in r.items() if isinstance(v, (int, float))})
        out = {k: summarize([r.get(k) for r in runs]) for k in keys}
        (Path(d) / "summary.json").write_text(json.dumps(out, indent=1))
        print(f"== {d} ({len(runs)} runs)")
        for k, s in out.items():
            if s.get("n"):
                print(f"  {k:40s} median {s['median']:.4g}  CI95 [{s['median_ci95'][0]:.4g}, {s['median_ci95'][1]:.4g}]"
                      f"  cv {s['cv']:.2%}  n={s['n']}{'  (low n)' if s['low_n'] else ''}")


def report_groups(d: Path, groups: dict[str, list[dict]], metric: str | None) -> None:
    out = {}
    for g, runs in groups.items():
        keys = sorted({k for r in runs for k, v in r.items() if isinstance(v, (int, float)) and not isinstance(v, bool)})
        out[g] = {k: summarize([r.get(k) for r in runs]) for k in keys}
    (d / "summary.json").write_text(json.dumps(out, indent=1))
    show = [metric] if metric else ["energy_per_event_uj", "dynamic_energy_per_event_uj", "events_per_s_per_w",
                                    "mean_power_w", "events_per_s", "lag_ms.p95", "thermal.relative_change"]
    print(f"== {d} ({sum(len(r) for r in groups.values())} runs in {len(groups)} groups)")
    for g, summ in out.items():
        print(f" -- {g} (n={len(groups[g])})")
        for k in show:
            s = summ.get(k)
            if s and s.get("n"):
                print(f"  {k:32s} median {s['median']:.4g}  range [{s['min']:.4g}, {s['max']:.4g}]"
                      f"{'  (low n)' if s['low_n'] else ''}")
    if len(groups) == 2:
        (ga, ra), (gb, rb) = groups.items()
        print(f" -- {gb} vs {ga} (bootstrap CI of the median ratio; low n = wide CI)")
        for k in show:
            xa, xb = [r[k] for r in ra if r.get(k) is not None], [r[k] for r in rb if r.get(k) is not None]
            if xa and xb and np.median(xa):
                c = compare(xa, xb)
                print(f"  {k:32s} {c['relative_change_median']:+.1%}  CI95 [{c['ci95'][0]:+.1%}, {c['ci95'][1]:+.1%}]"
                      f"  {'significant' if c['significant'] else 'not significant'}")


if __name__ == "__main__":
    main()
