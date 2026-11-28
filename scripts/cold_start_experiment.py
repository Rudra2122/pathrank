"""Cold-start experiment (improvement 10). Uses an already-built store (run the pipeline first).

  python scripts/cold_start_experiment.py --config configs/olx.yaml [--users 10000]

For cold users (no interactions before the test cutoff) and warm users separately, on the SAME test
cutoff and label window the pipeline uses: candidate recall@K for K in 100/200/500/1000 (the upper
bound any ranker can reach on that candidate set), NDCG@10 when ranking by the retriever score
alone, and retrieval latency. Baseline = the existing popularity retriever.
Writes <artifacts>/cold_start.json and prints a table. Nothing here is tuned on the test window
except the reported grid, which is reported in full (no best-of picking).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pathrank.config import load_config  # noqa: E402
from pathrank.eval.metrics import per_user_metrics  # noqa: E402
from pathrank.features.pipeline import AsOf, load_store  # noqa: E402
from pathrank.retrieval.coldstart import blend, decayed_popularity, top_k, trending  # noqa: E402
from pathrank.retrieval.simple import _recent_score  # noqa: E402

BUDGETS = (100, 200, 500, 1000)


def evaluate(T, users, pos, cand: np.ndarray, scores: np.ndarray | None = None) -> dict:
    k = len(cand)
    sc = scores if scores is not None else -np.arange(k, dtype=np.float32)
    df = pd.DataFrame({"uidx": np.repeat(users, k), "jidx": np.tile(cand, len(users)), "score": np.tile(sc, len(users))})
    m = per_user_metrics(df, pos, users, ks=(10, k))
    return {"ndcg@10": float(m["ndcg@10"].mean()), f"cand_recall@{k}": float(m[f"recall@{k}"].mean()), "users": int(len(m))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/olx.yaml")
    ap.add_argument("--set", nargs="*", default=[])
    ap.add_argument("--users", type=int, default=10_000)
    a = ap.parse_args()
    cfg = load_config(a.config, a.set)
    store = load_store(cfg)
    c = store.cutoffs
    T = AsOf(store, c["test"], c["end"] + pd.Timedelta(seconds=1), cfg.two_tower.hash_buckets)
    users = T.eval_users(a.users, cfg.seed)
    pos = {u: {j for j in s if T.catalog_mask[j]} for u, s in T.label_sets(users).items()}
    cold = users[T.user_n_apps[users] == 0]
    warm = users[T.user_n_apps[users] > 0]
    retrievers = {
        "popularity (baseline)": lambda k: top_k(T, _recent_score(T, T.catalog), k),
        "decayed hl=1d": lambda k: top_k(T, decayed_popularity(T, 1.0), k),
        "decayed hl=3d": lambda k: top_k(T, decayed_popularity(T, 3.0), k),
        "decayed hl=7d": lambda k: top_k(T, decayed_popularity(T, 7.0), k),
        "trending 1d/7d": lambda k: top_k(T, trending(T), k),
        "blend 70% decayed3d + 30% trending": lambda k: blend(T, k, {"decayed": 0.7, "trending": 0.3}),
    }
    res = {"config": a.config, "cutoff": str(T.t), "cold_users": int(len(cold)), "warm_users": int(len(warm)),
           "note": "popularity-style retrievers give every user the same list; the warm segment shows how much "
                   "history-based retrieval (two-tower/LightGCN, in the main results) adds on top", "rows": []}
    for name, fn in retrievers.items():
        for k in BUDGETS:
            t0 = time.perf_counter()
            cand = fn(k)
            lat_ms = (time.perf_counter() - t0) * 1000
            row = {"retriever": name, "k": k, "latency_ms_first_call": round(lat_ms, 2)}
            for seg, us in (("cold", cold), ("warm", warm)):
                if len(us):
                    row[seg] = evaluate(T, us, pos, cand)
            res["rows"].append(row)
            print(name, k, {s: row[s] for s in ("cold", "warm") if s in row}, f"{lat_ms:.1f} ms")
    out = cfg.art_dir / "cold_start.json"
    out.write_text(json.dumps(res, indent=1))
    print("->", out)


if __name__ == "__main__":
    main()
