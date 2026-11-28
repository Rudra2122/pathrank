"""Cold-start retrievers: users with no history before the cutoff get no signal from the two-tower
history tokens or LightGCN, so the ranker only sees whatever popularity puts in front of it.

decayed_popularity  sum over past interactions of exp(-age / half_life) per job (recent activity
                    counts more; nothing after the cutoff is used)
trending            recent-window rate vs a longer baseline rate (jobs gaining attention now)
blend               allocate a candidate budget across sources (dedup by job, first source wins)

All use ctx.hist (interactions strictly before ctx.t) and ctx.catalog (jobs open at ctx.t).
Evaluation: scripts/cold_start_experiment.py (cold vs warm, candidate budget 100..1000).
"""
from __future__ import annotations

import numpy as np


def decayed_popularity(ctx, half_life_days: float = 3.0) -> np.ndarray:
    """Score per catalog job (aligned with ctx.catalog)."""
    key = ("dpop", half_life_days)
    if key not in ctx.cache:
        age_d = (ctx.t - ctx.hist.ts).dt.total_seconds().to_numpy() / 86400
        w = np.exp(-np.log(2) * age_d / half_life_days)
        sc = np.bincount(ctx.hist.jidx.to_numpy(), weights=w, minlength=len(ctx.job_pop_all))
        ctx.cache[key] = sc[ctx.catalog]
    return ctx.cache[key]


def trending(ctx, recent_days: float = 1.0, base_days: float = 7.0) -> np.ndarray:
    key = ("trend", recent_days, base_days)
    if key not in ctx.cache:
        age_d = (ctx.t - ctx.hist.ts).dt.total_seconds().to_numpy() / 86400
        j = ctx.hist.jidx.to_numpy()
        n = len(ctx.job_pop_all)
        rec = np.bincount(j[age_d <= recent_days], minlength=n) / recent_days
        base = np.bincount(j[age_d <= base_days], minlength=n) / base_days
        ctx.cache[key] = ((rec + 1) / (base + 1) * np.log1p(rec))[ctx.catalog]
    return ctx.cache[key]


def top_k(ctx, scores: np.ndarray, k: int) -> np.ndarray:
    o = np.argsort(-scores, kind="stable")[:k]
    return ctx.catalog[o]


def blend(ctx, k: int, alloc: dict[str, float], half_life_days: float = 3.0) -> np.ndarray:
    """alloc: {"decayed": 0.7, "trending": 0.3} -> k unique jobs, interleaved by share."""
    from .simple import _recent_score
    srcs = {"decayed": decayed_popularity(ctx, half_life_days), "trending": trending(ctx),
            "popularity": _recent_score(ctx, ctx.catalog)}
    lists = {s: top_k(ctx, srcs[s], k) for s in alloc}
    out, seen = [], set()
    quota = {s: int(round(k * w)) for s, w in alloc.items()}
    ptr = dict.fromkeys(alloc, 0)
    while len(out) < k and any(ptr[s] < len(lists[s]) for s in alloc):
        for s in alloc:
            taken = 0
            while ptr[s] < len(lists[s]) and taken < max(1, quota[s] // 10):
                j = int(lists[s][ptr[s]])
                ptr[s] += 1
                if j not in seen:
                    seen.add(j)
                    out.append(j)
                    taken += 1
            if len(out) >= k:
                break
    return np.array(out[:k], dtype=np.int64)
