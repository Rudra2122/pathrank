"""Analytics API for the console (read-only).  uvicorn pathrank.analytics.api:app --port 8090

GET /runs                                   runs with status + freshness
GET /runs/{run_id}                          summary (+ freshness, stale flag)
GET /runs/{run_id}/batches                  per-batch counts, write time, p95
GET /runs/{run_id}/latency?start_ms&end_ms  exact p50/p90/p95/p99 over merged histograms
GET /runs/{run_id}/quality                  outcomes, reject reasons, reconciliation, late drops
GET /runs/{run_id}/progress?query=bronze    listener progress rows (bounded)
GET /compare?a=&b=&metric=write_s           deterministic before/after with bootstrap CI
GET /runs/{run_id}/export.csv               per-batch CSV
POST /investigate                           evidence-backed investigation (agent/investigator)
GET /cohorts?period=D|W&sample_users=        retention from the events file over its FULL time range
                                            (users hash-sampled; unobserved cells = null)
GET /funnel?gap_s=1800                      click -> bookmark -> contact, ordered + session-aware
"""
from __future__ import annotations

import csv
import io
import os

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from .queries import RunStore
from .regressions import detect_regression

app = FastAPI(title="PathRank analytics", version="0.1.0")
app.add_middleware(CORSMiddleware, allow_origins=os.environ.get("ANALYTICS_CORS", "http://localhost:5173").split(","),
                   allow_methods=["GET", "POST"], allow_headers=["*"])


def store() -> RunStore:
    return RunStore(os.environ.get("PATHRANK_RESULTS", "results/streaming"), os.environ.get("PATHRANK_LAKE"))


def _get(fn, *a):
    try:
        return fn(*a)
    except KeyError:
        raise HTTPException(404, "unknown run")


@app.get("/runs")
def runs():
    return store().runs()


@app.get("/runs/{run_id}")
def run(run_id: str):
    return _get(store().summary, run_id)


@app.get("/runs/{run_id}/batches")
def batches(run_id: str):
    return store().batch_series(run_id)


@app.get("/runs/{run_id}/latency")
def latency(run_id: str, start_ms: int | None = None, end_ms: int | None = None):
    return store().latency(run_id, start_ms, end_ms)


@app.get("/runs/{run_id}/quality")
def quality(run_id: str):
    return store().data_quality(run_id)


@app.get("/runs/{run_id}/progress")
def progress(run_id: str, query: str | None = Query(None, max_length=40)):
    return store().progress(run_id, query)


ALLOWED = {"write_s", "p95_ms", "accepted", "quarantined", "deduplicated", "input"}


@app.get("/compare")
def compare(a: str, b: str, metric: str = "write_s"):
    if metric not in ALLOWED:
        raise HTTPException(400, f"metric must be one of {sorted(ALLOWED)}")
    s = store()
    va = [x[metric] for x in s.batch_series(a) if x.get(metric) is not None]
    vb = [x[metric] for x in s.batch_series(b) if x.get(metric) is not None]
    return {"a": a, "b": b, "metric": metric, **detect_regression(va, vb)}


@app.get("/runs/{run_id}/export.csv", response_class=PlainTextResponse)
def export(run_id: str):
    rows = store().batch_series(run_id)
    buf = io.StringIO()
    if rows:
        w = csv.DictWriter(buf, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    return buf.getvalue()


_EVENTS_CACHE: dict = {}


def _events(max_rows: int | None = None, sample_users: int | None = None):
    """max_rows: the first N rows (the file is time-ordered, so this is a time prefix: fine for a funnel
    smoke view, wrong for cohorts: v2.0's cohort view used the first 2M rows = the first hours of a
    two-week dataset). sample_users: keep all events of ~N users chosen by a hash of the user id,
    across the whole time range."""
    import pyarrow.parquet as pq
    path = os.environ.get("PATHRANK_EVENTS", "data/raw/olx/events.parquet")
    if not os.path.exists(path):
        raise HTTPException(404, f"events file not found ({path}); set PATHRANK_EVENTS")
    key = (path, os.path.getmtime(path), max_rows, sample_users)
    if key not in _EVENTS_CACHE:
        import numpy as np
        import pyarrow as pa
        import pyarrow.compute as pc
        pf = pq.ParquetFile(path)
        t = pf.read_row_groups(list(range(pf.num_row_groups)), columns=["user", "item", "event", "timestamp"])
        if sample_users:
            n_users = len(pc.unique(t["user"]))
            if n_users > sample_users:
                mod = max(1, round(n_users / sample_users))
                u = t["user"].to_numpy().astype(np.uint64)
                # multiplicative hash, so the sample isn't "every mod-th user id"
                t = t.filter(pa.array(((u * np.uint64(2654435761)) & np.uint64(0x7FFFFFFF)) % np.uint64(mod) == 0))
        if max_rows:
            t = t.slice(0, max_rows)
        _EVENTS_CACHE.clear()
        _EVENTS_CACHE[key] = t.to_pandas().rename(columns={"timestamp": "ts"})
    return _EVENTS_CACHE[key]


@app.get("/cohorts")
def cohorts(period: str = Query("D", pattern="^[DW]$"), sample_users: int = Query(100_000, ge=100, le=5_000_000),
            max_rows: int | None = Query(None, ge=1000, le=100_000_000)):
    import pandas as pd

    from .report import cohort_retention
    ev = _events(max_rows, sample_users)
    ret = cohort_retention(pd.DataFrame({"uidx": ev.user, "jidx": ev.item, "ts": pd.to_datetime(ev.ts, unit="s")}), period)
    unit = {"D": "day", "W": "week"}[period]
    return {"rows_used": int(len(ev)), "users_used": int(ev.user.nunique()), "period": unit,
            "time_range": [str(pd.to_datetime(ev.ts.min(), unit="s")), str(pd.to_datetime(ev.ts.max(), unit="s"))],
            "weeks": [int(c) for c in ret.columns],          # kept for older clients: = periods since first activity
            "periods": [int(c) for c in ret.columns],
            "cohorts": [{"cohort": str(i.date()), "retention": [None if v != v else round(float(v), 4) for v in row]}
                        for i, row in zip(ret.index, ret.to_numpy())],
            "note": f"null = {unit} not observed yet for this cohort (not zero)"}


@app.get("/funnel")
def funnel_view(gap_s: int = Query(1800, ge=60, le=86400), max_rows: int = Query(2_000_000, ge=1000, le=20_000_000)):
    from .funnels import funnel
    ev = _events(max_rows)
    return {"rows_used": int(len(ev)), **funnel(ev, gap_s)}


class Question(BaseModel):
    question: str = Field(max_length=500)
    run_id: str | None = Field(None, max_length=120)
    baseline_run_id: str | None = Field(None, max_length=120)


@app.post("/investigate")
def investigate(q: Question):
    from ..agent.investigator.graph import investigate as inv
    from ..agent.investigator.tools import RunTelemetry
    if not q.run_id or not q.baseline_run_id:
        raise HTTPException(400, "run_id and baseline_run_id are required (bounded comparison)")
    return inv(q.question, RunTelemetry(store(), q.baseline_run_id, q.run_id))
