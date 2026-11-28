"""Rolling-origin evaluation: the same pipeline on several time windows instead of one split.

  python scripts/rolling_eval.py --config configs/olx.yaml --windows 3

Window i shifts every cutoff earlier by i * step (quantiles of the interaction timeline) and ends the
label window at its own `end`, so windows have the same shape and never see later data. Each window
is a full rebuild (own processed_dir + artifacts_dir) through the rank stage. Reports per-window
NDCG@10 (ranker v2, popularity, cold/warm) and mean / std / min / max across windows.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pathrank.config import load_config  # noqa: E402

STAGES = "data,features,retrieval,rank"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--windows", type=int, default=3)
    ap.add_argument("--step", type=float, default=0.05)
    ap.add_argument("--set", nargs="*", default=[])
    a = ap.parse_args()
    base = load_config(a.config, a.set)
    sp = base.split
    rows = []
    for i in range(a.windows):
        d = i * a.step
        q = {"ctx": sp.ctx - d, "val": sp.val - d, "test": sp.test - d, "end": min(1.0, 1.0 - d)}
        tag = f"w{i}"
        sets = [*a.set, *(f"split.{k}={v:.4f}" for k, v in q.items()),
                f"data.processed_dir={base.data.processed_dir}_roll{tag}", f"artifacts_dir={base.artifacts_dir}_roll{tag}"]
        r = subprocess.run([sys.executable, "scripts/run_pipeline.py", "--config", a.config, "--stages", STAGES,
                            "--set", *sets], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stderr[-2000:])
            raise SystemExit(f"window {tag} failed")
        cfg = load_config(a.config, sets)
        res = json.loads((cfg.art_dir / "results.json").read_text())["rank"]
        row = {"window": tag, "quantiles": q, "cutoff_test": json.loads((cfg.store_dir / "manifest.json").read_text())["cutoffs"]["test"],
               "ranker_v2_ndcg10": res["test"]["ranker_v2"]["ndcg@10"], "popularity_ndcg10": res["test"]["popularity"]["ndcg@10"],
               "cold_ndcg10": (res.get("test_cold_users") or {}).get("ndcg@10"),
               "warm_ndcg10": (res.get("test_warm_users") or {}).get("ndcg@10")}
        rows.append(row)
        print(row)
    agg = {}
    for k in ("ranker_v2_ndcg10", "popularity_ndcg10", "cold_ndcg10", "warm_ndcg10"):
        v = np.array([r[k] for r in rows if r[k] is not None], float)
        if len(v):
            agg[k] = {"mean": float(v.mean()), "std": float(v.std(ddof=1)) if len(v) > 1 else 0.0,
                      "min": float(v.min()), "max": float(v.max()), "n_windows": int(len(v))}
    out = {"config": a.config, "windows": rows, "across_windows": agg}
    p = Path(base.art_dir).parent / "rolling_eval.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, indent=1, default=str))
    print(json.dumps(agg, indent=1), "->", p)


if __name__ == "__main__":
    main()
