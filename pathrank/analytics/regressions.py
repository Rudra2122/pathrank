"""Deterministic before/after comparison. The LLM never computes these numbers (ADR-010)."""
from __future__ import annotations

import numpy as np


def pct_change(before: float, after: float) -> float | None:
    if before is None or after is None or before == 0:
        return None
    return (after - before) / abs(before) * 100


def compare_windows(before, after, stat: str = "median", n_boot: int = 4000, seed: int = 0) -> dict:
    b, a = np.asarray(before, float), np.asarray(after, float)
    if len(b) < 3 or len(a) < 3:
        return {"insufficient_data": True, "n_before": int(len(b)), "n_after": int(len(a))}
    f = {"median": np.median, "mean": np.mean, "p95": lambda x, axis=None: np.quantile(x, 0.95, axis=axis)}[stat]
    r = np.random.default_rng(seed)
    # vectorized bootstrap: n_boot resamples of each window at once
    d = f(r.choice(a, (n_boot, len(a))), axis=1) - f(r.choice(b, (n_boot, len(b))), axis=1)
    lo, hi = np.quantile(d, [0.025, 0.975])
    vb, va = float(f(b)), float(f(a))
    return {"stat": stat, "before": vb, "after": va, "abs_change": va - vb, "pct_change": pct_change(vb, va),
            "ci95_abs_change": [float(lo), float(hi)], "significant": bool(lo > 0 or hi < 0),
            "n_before": int(len(b)), "n_after": int(len(a)), "insufficient_data": False}


def detect_regression(before, after, higher_is_worse: bool = True, min_rel: float = 0.10, stat: str = "median") -> dict:
    """Regression = significant AND at least min_rel worse (both conditions, so noise or tiny shifts don't page)."""
    c = compare_windows(before, after, stat)
    if c.get("insufficient_data"):
        return {**c, "regression": None}
    pc = c["pct_change"]
    worse = pc is not None and ((pc > min_rel * 100) if higher_is_worse else (pc < -min_rel * 100))
    return {**c, "regression": bool(c["significant"] and worse)}
