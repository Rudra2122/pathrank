"""FastAPI app.  uvicorn pathrank.serve.app:app --port 8080

GET  /health/live                   process is up (no dependencies checked)
GET  /health/ready                  artifacts loaded + quota store reachable; 503 otherwise
GET  /health                        same body as /health/ready (kept for old scripts)
GET  /recommend/{user_id}?k=10      top-k jobs with a "why this job" reason
GET  /features/{user_id}            online features for the user (Feast online store)
POST /notify/{user_id}              send / don't send, when, and the agent-written message.
                                    Requires an Idempotency-Key header: a retried request returns the
                                    first response and never consumes a second quota slot.
GET  /notify/{user_id}              410 Gone (side effects on GET were removed; see ADR-011)
GET  /metrics                       Prometheus

Startup: the service loads in the lifespan handler (uvicorn); under a bare TestClient it loads on
first use behind a lock, so concurrent first requests can't build two services.
"""
from __future__ import annotations

import asyncio
import contextvars
import os
import threading
import time
from contextlib import asynccontextmanager

import evalwright as ew
import hmac

from fastapi import Depends, FastAPI, Header, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from ..config import load_config
from ..notify.quota import IdempotencyStore, QuotaUnavailable

# labels are route templates and status codes only: never user ids or raw paths (cardinality)
REQS = Counter("pathrank_requests_total", "requests", ["endpoint", "status"])
LAT = Histogram("pathrank_latency_seconds", "latency of every request, any status", ["endpoint"],
                buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
INFLIGHT = Gauge("pathrank_inflight_requests", "requests being handled")
TOP_SCORE = Histogram("pathrank_top1_score", "ranker score of the top recommendation",
                      buckets=(-4, -2, -1, 0, 1, 2, 4))
SENDS = Counter("pathrank_notifications_total", "notification decisions", ["decision"])
QUOTA = Counter("pathrank_quota_ops_total", "quota reservation lifecycle", ["op", "result"])
AGENT = Counter("pathrank_agent_runs_total", "agent outcomes", ["status"])
READY = Gauge("pathrank_ready", "1 when /health/ready would return 200")

_state: dict = {}
CURRENT_OP: contextvars.ContextVar = contextvars.ContextVar("pathrank_notify_op", default=None)
_init_lock = threading.Lock()
MAX_K = 100


def _load():
    from ..agent.graph import build_agent
    from ..agent.llm import get_llm
    from ..agent.resilience import ResilientLLM
    from .service import Service

    cfg = load_config(os.environ.get("PATHRANK_CONFIG", "configs/careerbuilder.yaml"),
                      os.environ.get("PATHRANK_SET", "").split())   # e.g. "featurestore.online=redis"
    s = Service.from_artifacts(cfg)
    llm = ResilientLLM(get_llm(cfg.agent.provider, cfg.agent.model, cfg.agent.openai_model, cfg.agent.nvidia_model),
                       timeout_s=min(10.0, cfg.notify.agent_timeout_s / 2))
    # The reservation is made by Service.notify_decision before the agent runs. The graph's check_cap
    # node verifies that THIS request (CURRENT_OP) still holds a live slot, so an expired/released
    # reservation or a direct agent invocation without one ends the graph as "capped".
    agent = build_agent(s.profile, lambda u: s.recommend(u, 10)["recommendations"],
                        lambda u: s.quota.holds(u, CURRENT_OP.get()), llm, cfg.agent.max_retries)
    idem = IdempotencyStore(getattr(s.quota, "r", None))
    _state.update(svc=s, agent=agent, llm=llm, idem=idem, cfg=cfg)


def svc():
    if "svc" not in _state:
        with _init_lock:
            if "svc" not in _state:
                _load()
    return _state["svc"]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if os.environ.get("PATHRANK_LAZY_LOAD") != "1":
        try:
            await asyncio.to_thread(svc)
        except Exception as e:  # noqa: BLE001  (stay up, report not-ready, let the orchestrator decide)
            _state["load_error"] = repr(e)[:500]
    yield
    _state["draining"] = True          # readiness flips first so the load balancer stops routing


app = FastAPI(title="PathRank", version="0.2.0", lifespan=lifespan)

if os.environ.get("EVALWRIGHT_EXPORT"):
    # e.g. EVALWRIGHT_EXPORT=otlp:http://collector:4318/v1/traces or http:<url> or jsonl:<path>
    ew.init("pathrank-api", sample_rate=float(os.environ.get("EVALWRIGHT_SAMPLE_RATE", "1.0")))


@app.middleware("http")
async def observe(request: Request, call_next):
    """Every request, every status (including unhandled 500s), is counted and timed by route template.
    One `http` span per request; handler spans (recommend, retrieval, ranking) nest under it."""
    t0 = time.perf_counter()
    INFLIGHT.inc()
    status = 500
    endpoint = "unmatched"
    try:
        async with ew.span("http", type="http", metadata={"method": request.method}) as s:
            try:
                response = await call_next(request)
            except Exception:
                s.status = "error"
                raise
            route = request.scope.get("route")
            endpoint = getattr(route, "path", "unmatched")
            s.name = f"{request.method} {endpoint}"              # template, not the raw path (no user ids)
            status = response.status_code
            s.log(metrics={"status_code": status}, tags=[f"status:{status // 100}xx"])
            if status >= 500:
                s.status = "error"
            return response
    finally:
        INFLIGHT.dec()
        REQS.labels(endpoint, str(status)).inc()
        LAT.labels(endpoint).observe(time.perf_counter() - t0)


def _token() -> str | None:
    f = os.environ.get("PATHRANK_API_TOKEN_FILE")
    if f and os.path.exists(f):
        return open(f).read().strip()
    return os.environ.get("PATHRANK_API_TOKEN")


class RateLimiter:
    """Token bucket per client (per process; put a shared limiter in front for multi-worker)."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate, self.burst, self.b, self.lock = rate_per_s, burst, {}, threading.Lock()

    def allow(self, key: str, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        with self.lock:
            tokens, t = self.b.get(key, (self.burst, now))
            tokens = min(self.burst, tokens + (now - t) * self.rate)
            if len(self.b) > 10_000:
                self.b.clear()                              # bounded memory under client-id churn
            if tokens < 1:
                self.b[key] = (tokens, now)
                return False
            self.b[key] = (tokens - 1, now)
            return True


NOTIFY_LIMIT = RateLimiter(float(os.environ.get("PATHRANK_NOTIFY_RPS", "20")), int(os.environ.get("PATHRANK_NOTIFY_BURST", "40")))


def guard_notify(request: Request, authorization: str | None = Header(None)):
    """Bearer auth when a token is configured (always in the prod profile); rate limit always."""
    tok = _token()
    if tok and not (authorization and hmac.compare_digest(authorization, f"Bearer {tok}")):
        raise HTTPException(401, "missing or invalid bearer token")
    if not NOTIFY_LIMIT.allow(request.client.host if request.client else "unknown"):
        raise HTTPException(429, "rate limit exceeded")


def _ready() -> tuple[bool, dict]:
    s = _state.get("svc")
    checks = {"artifacts_loaded": s is not None, "draining": bool(_state.get("draining")),
              "load_error": _state.get("load_error")}
    if s is not None:
        checks["quota_store"] = s.quota.healthy()
    ok = checks["artifacts_loaded"] and not checks["draining"] and checks.get("quota_store", False)
    READY.set(1 if ok else 0)
    return ok, checks


@app.get("/health/live")
def live():
    return {"status": "alive"}


@app.get("/health/ready")
def ready():
    ok, checks = _ready()
    s = _state.get("svc")
    body = {"status": "ok" if ok else "not_ready", "loaded": s is not None, **checks,
            "feature_source": getattr(s, "feature_source", None),
            "towers": getattr(getattr(s, "rec", None), "tower_backend", None)}
    return JSONResponse(body, status_code=200 if ok else 503)


@app.get("/health")
def health():
    if "svc" not in _state and os.environ.get("PATHRANK_LAZY_LOAD") != "1":
        try:
            svc()                       # bare TestClient (no lifespan): load on first health check
        except Exception as e:  # noqa: BLE001
            _state["load_error"] = repr(e)[:500]
    return ready()


@app.get("/recommend/{user_id}")
def recommend(user_id: int = Path(ge=0, le=2**62), k: int = Query(10, ge=1, le=MAX_K)):
    try:
        out = svc().recommend(user_id, k)
    except KeyError:
        raise HTTPException(404, "unknown user")
    if out["recommendations"]:
        TOP_SCORE.observe(out["recommendations"][0]["score"])
    return out


@app.get("/features/{user_id}")
def features(user_id: int = Path(ge=0, le=2**62)):
    """Online feature serving: what the ranker sees for this user right now."""
    try:
        return svc().online_features(user_id)
    except KeyError:
        raise HTTPException(404, "unknown user")


@app.get("/notify/{user_id}")
def notify_get(user_id: int):
    raise HTTPException(410, "notification decisions have side effects: use POST /notify/{user_id} "
                             "with an Idempotency-Key header")


@app.post("/notify/{user_id}", dependencies=[Depends(guard_notify)])
def notify(user_id: int = Path(ge=0, le=2**62), threshold: float = Query(0.3, ge=0.0, le=1.0),
           idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=8, max_length=128)):
    from ..agent.graph import run_agent

    s = svc()
    key = f"{user_id}:{idempotency_key}"
    state, prev = _state["idem"].begin(key)
    if state == "done":
        return {**prev, "idempotent_replay": True}
    if state == "in_progress":
        raise HTTPException(409, "a request with this Idempotency-Key is still in progress")
    try:
        try:
            decision = s.notify_decision(user_id, threshold, op_id=idempotency_key)
        except KeyError:
            _state["idem"].abandon(key)
            raise HTTPException(404, "unknown user")
        except QuotaUnavailable:
            _state["idem"].abandon(key)
            QUOTA.labels("reserve", "unavailable").inc()
            raise HTTPException(503, "quota store unavailable: failing closed, nothing sent")
        out = {"user_id": user_id, "decision": decision}
        if decision.get("quota"):
            QUOTA.labels("reserve", decision["quota"]).inc()
        if decision.get("send"):
            CURRENT_OP.set(idempotency_key)
            r = _run_with_timeout(lambda: run_agent(_state["agent"], user_id), s.cfg.notify.agent_timeout_s)
            status = r.get("status", "error")
            AGENT.labels(status).inc()
            out["agent_status"] = status
            out["message"] = r.get("message") if status == "ready" else None
            out["guardrail_errors"] = r.get("errors")
            out["llm_fallback"] = bool((r.get("message") or {}).get("_fallback"))
            # quota policy: a slot is consumed only when a message was actually produced
            if out["message"]:
                s.quota.commit(user_id, idempotency_key)
                QUOTA.labels("commit", "ok").inc()
            else:
                s.quota.release(user_id, idempotency_key)
                QUOTA.labels("release", status).inc()
        SENDS.labels("send" if decision.get("send") and out.get("message") else "skip").inc()
        _state["idem"].finish(key, out)
        return out
    except HTTPException:
        raise
    except Exception:
        _state["idem"].abandon(key)
        try:
            s.quota.release(user_id, idempotency_key)
        except QuotaUnavailable:
            pass                            # the reservation expires on its own (reservation_ttl_s)
        raise


def _run_with_timeout(fn, timeout_s: float) -> dict:
    import concurrent.futures as cf
    ex = cf.ThreadPoolExecutor(max_workers=1)
    fut = ex.submit(contextvars.copy_context().run, fn)      # carries CURRENT_OP into the worker
    try:
        return fut.result(timeout=timeout_s)
    except cf.TimeoutError:
        return {"status": "timeout", "errors": [f"agent exceeded {timeout_s}s"]}
    except Exception as e:  # noqa: BLE001
        return {"status": "error", "errors": [repr(e)[:200]]}
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
