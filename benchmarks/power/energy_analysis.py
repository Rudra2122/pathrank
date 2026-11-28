"""Energy per event from a power time series.

  E_event = integral P(t) dt / N        (trapezoid rule over the samples inside the run window)
  baseline-adjusted: integral (P(t) - P_idle) dt / N   (P_idle measured right before the run)
  throughput per watt = (N / T) / mean(P)

Always record WHICH power domain was measured (domain field): on Apple Silicon powermetrics reports
CPU, GPU, ANE and a combined package/SoC figure; it does not measure the whole system (display, SSD,
DRAM is partially included). RAPL on Linux reports package/core/dram. They are not interchangeable,
so results with different domains are never compared directly.
"""
from __future__ import annotations

import numpy as np


def integrate(t_s, p_w, start: float | None = None, end: float | None = None) -> float:
    """Joules between start and end (clipped to the sample range, linear interpolation at the edges)."""
    t, p = np.asarray(t_s, float), np.asarray(p_w, float)
    o = np.argsort(t)
    t, p = t[o], p[o]
    a = t[0] if start is None else max(start, t[0])
    b = t[-1] if end is None else min(end, t[-1])
    if b <= a:
        return 0.0
    inner = (t > a) & (t < b)
    tt = np.concatenate([[a], t[inner], [b]])
    pp = np.concatenate([[np.interp(a, t, p)], p[inner], [np.interp(b, t, p)]])
    return float(np.trapezoid(pp, tt) if hasattr(np, "trapezoid") else np.trapz(pp, tt))


def efficiency(t_s, p_w, n_events: int, start: float, end: float, idle_w: float | None, domain: str) -> dict:
    dur = end - start
    joules = integrate(t_s, p_w, start, end)
    mean_w = joules / dur if dur > 0 else float("nan")
    out = {"domain": domain, "duration_s": dur, "events": n_events, "energy_j": joules, "mean_power_w": mean_w,
           "energy_per_event_uj": joules / n_events * 1e6 if n_events else None,
           "events_per_s": n_events / dur if dur > 0 else None,
           "events_per_s_per_w": (n_events / dur) / mean_w if dur > 0 and mean_w > 0 else None,
           "energy_per_million_events_j": joules / n_events * 1e6 if n_events else None}
    if idle_w is not None:
        dyn = joules - idle_w * dur
        out.update(idle_power_w=idle_w, dynamic_energy_j=dyn,
                   dynamic_energy_per_event_uj=dyn / n_events * 1e6 if n_events else None)
    return out


def thermal_drift(t_s, p_w, window_s: float = 60) -> dict:
    """Mean power in the first vs last window: a falling value at constant load suggests throttling."""
    t, p = np.asarray(t_s, float), np.asarray(p_w, float)
    first = p[t <= t[0] + window_s].mean()
    last = p[t >= t[-1] - window_s].mean()
    return {"first_window_w": float(first), "last_window_w": float(last), "relative_change": float(last / first - 1)}
