"""Quota lifecycle, idempotency and LLM resilience. Redis tests use a real redis-server when one is
on PATH (apt install redis-server), else they are skipped; MemoryQuota runs the same contract."""
import shutil
import socket
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from pathrank.agent.resilience import CircuitBreaker, ResilientLLM
from pathrank.notify.quota import WEEK, IdempotencyStore, MemoryQuota, QuotaUnavailable, RedisQuota


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


@pytest.fixture(scope="module")
def redis_url():
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    port = _free_port()
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), 0.1).close()
            break
        except OSError:
            time.sleep(0.1)
    yield f"127.0.0.1:{port}", proc, port
    proc.terminate()
    proc.wait()


@pytest.fixture(params=["memory", "redis"])
def quota(request):
    if request.param == "memory":
        return MemoryQuota(2, reservation_ttl_s=60)
    url, _, _ = request.getfixturevalue("redis_url")
    q = RedisQuota.from_url(url, 2, reservation_ttl_s=60)
    q.r.flushall()
    return q


def test_cap_holds_under_100_concurrent_requests(quota):
    with ThreadPoolExecutor(32) as pool:
        res = list(pool.map(lambda i: quota.reserve(7, f"op{i}", now=1000.0), range(100)))
    assert res.count("reserved") == 2 and res.count("capped") == 98


def test_same_op_is_idempotent(quota):
    assert quota.reserve(1, "a", now=10.0) == "reserved"
    assert quota.reserve(1, "a", now=11.0) == "existing"
    assert quota.reserve(1, "b", now=12.0) == "reserved"
    assert quota.reserve(1, "c", now=13.0) == "capped"


def test_release_returns_slot_commit_keeps_it(quota):
    now = time.time()
    quota.reserve(2, "a", now=now)
    quota.reserve(2, "b", now=now)
    assert quota.reserve(2, "c", now=now) == "capped"
    assert quota.release(2, "a")                     # e.g. LLM timed out: nothing was sent
    assert quota.reserve(2, "c", now=now) == "reserved"
    assert quota.commit(2, "b") and not quota.release(2, "b")   # a committed send can't be released
    assert quota.holds(2, "b") and not quota.holds(2, "a")


def test_window_slides_after_a_week(quota):
    quota.reserve(3, "a", now=0.0)
    quota.commit(3, "a")
    quota.reserve(3, "b", now=1.0)
    quota.commit(3, "b")
    assert quota.reserve(3, "c", now=WEEK - 10) == "capped"
    assert quota.reserve(3, "c", now=WEEK + 5) == "reserved"


def test_two_workers_share_one_quota(redis_url):
    url, _, _ = redis_url
    a, b = RedisQuota.from_url(url, 2), RedisQuota.from_url(url, 2)     # two API processes
    a.r.flushall()
    with ThreadPoolExecutor(16) as pool:
        res = list(pool.map(lambda i: (a if i % 2 else b).reserve(9, f"op{i}"), range(50)))
    assert res.count("reserved") == 2


def test_quota_survives_redis_client_restart(redis_url):
    url, _, _ = redis_url
    q = RedisQuota.from_url(url, 2)
    q.r.flushall()
    q.reserve(11, "a")
    q.commit(11, "a")
    q2 = RedisQuota.from_url(url, 2)                  # API process restarted
    assert q2.remaining(11) == 1


def test_crashed_reservation_expires_and_is_swept(redis_url):
    url, _, _ = redis_url
    q = RedisQuota.from_url(url, 1, reservation_ttl_s=1)
    q.r.flushall()
    assert q.reserve(12, "crashed") == "reserved"     # never committed or released
    assert q.reserve(12, "next") == "capped"
    time.sleep(1.2)
    assert q.reserve(12, "next") == "reserved"


def test_redis_down_raises_quota_unavailable():
    q = RedisQuota.from_url(f"127.0.0.1:{_free_port()}", 2)
    with pytest.raises(QuotaUnavailable):
        q.reserve(1, "x")
    assert not q.healthy()


def test_idempotency_store_blocks_concurrent_duplicates():
    s = IdempotencyStore()
    with ThreadPoolExecutor(16) as pool:
        states = list(pool.map(lambda _: s.begin("k")[0], range(40)))
    assert states.count("new") == 1 and states.count("in_progress") == 39
    s.finish("k", {"ok": 1})
    assert s.begin("k") == ("done", {"ok": 1})


class Flaky:
    name = "flaky"

    def __init__(self, mode):
        self.mode, self.calls = mode, 0

    def draft(self, profile, recs):
        self.calls += 1
        if self.mode == "hang":
            time.sleep(5)
        if self.mode == "raise":
            raise ConnectionError("provider down")
        if self.mode == "badjson":
            return {}
        return {"subject": "s", "body": "b", "job_ids": [1]}

    def judge(self, *a):
        return {"overall": 4}


RECS = [{"job_id": 1, "title": "job 1", "city": "", "state": "", "reason": "x"}]


@pytest.mark.parametrize("mode", ["hang", "raise", "badjson"])
def test_llm_failures_fall_back_deterministically(mode):
    llm = ResilientLLM(Flaky(mode), timeout_s=0.3, retries=1, backoff_s=0.01)
    t0 = time.time()
    out = llm.draft({}, RECS)
    assert out["_fallback"] and out["subject"] and time.time() - t0 < 3
    assert llm.fallbacks == 1


def test_breaker_opens_and_stops_calling_provider():
    f = Flaky("raise")
    llm = ResilientLLM(f, timeout_s=0.3, retries=0, backoff_s=0, breaker=CircuitBreaker(3, cooldown_s=60))
    for _ in range(10):
        llm.draft({}, RECS)
    assert f.calls == 3 and llm.breaker.state == "open"


def test_breaker_half_open_after_cooldown():
    t = [0.0]
    b = CircuitBreaker(1, cooldown_s=5, clock=lambda: t[0])
    b.failure()
    assert b.state == "open"
    t[0] = 6
    assert b.state == "half_open" and b.allow()
    b.success()
    assert b.state == "closed"


def test_memory_quota_threads_no_lost_updates():
    q = MemoryQuota(5)
    barrier = threading.Barrier(20)

    def go(i):
        barrier.wait()
        return q.reserve(1, f"o{i}", now=1.0)
    with ThreadPoolExecutor(20) as pool:
        r = list(pool.map(go, range(20)))
    assert r.count("reserved") == 5


def test_notify_requires_idempotency_key_auth_and_post(monkeypatch):
    """Endpoint contract without artifacts: auth, method, header validation, rate limit."""
    from fastapi.testclient import TestClient

    from pathrank.serve import app as A
    monkeypatch.setenv("PATHRANK_LAZY_LOAD", "1")
    monkeypatch.setenv("PATHRANK_API_TOKEN", "s3cret")
    c = TestClient(A.app)
    assert c.get("/notify/1").status_code == 410                            # no side effects on GET
    assert c.post("/notify/1", headers={"Idempotency-Key": "abcdefgh"}).status_code == 401
    r = c.post("/notify/1", headers={"Authorization": "Bearer s3cret"})
    assert r.status_code == 422                                               # Idempotency-Key required
    r = c.post("/notify/1?threshold=7", headers={"Authorization": "Bearer s3cret", "Idempotency-Key": "abcdefgh"})
    assert r.status_code == 422                                               # threshold bounded to [0, 1]
    assert c.get("/recommend/1?k=100000").status_code == 422                  # k bounded
    assert c.get("/health/live").json() == {"status": "alive"}
    assert c.get("/health/ready").status_code == 503                          # nothing loaded -> not ready
    lim = A.RateLimiter(1, 2)
    assert [lim.allow("x", 0), lim.allow("x", 0), lim.allow("x", 0), lim.allow("x", 1.5)] == [True, True, False, True]
    m = c.get("/metrics").text
    assert 'pathrank_requests_total{endpoint="/notify/{user_id}",status="401"}' in m   # failures are counted
    assert 'endpoint="/notify/1"' not in m                                    # never raw paths


def test_agent_graph_enforces_quota_when_invoked_directly(redis_url):
    """The graph's check_cap node is a real check (it used to be `lambda u: True`): invoking the
    agent without holding a reservation ends as capped and never reaches the LLM."""
    from pathrank.agent.graph import build_agent, run_agent
    from pathrank.serve.app import CURRENT_OP
    url, _, _ = redis_url
    q = RedisQuota.from_url(url, 1)
    q.r.flushall()
    calls = []

    class LLM:
        def draft(self, p, r):
            calls.append(1)
            return {"subject": 'New: "job 1"', "body": 'See "job 1". Apply now.', "job_ids": [1]}

        def judge(self, *a):
            return {"overall": 4}
    agent = build_agent(lambda u: {"user_id": u}, lambda u: RECS, lambda u: q.holds(u, CURRENT_OP.get()), LLM())
    CURRENT_OP.set(None)
    assert run_agent(agent, 5)["status"] == "capped" and not calls          # no reservation
    assert q.reserve(5, "op-1") == "reserved"
    CURRENT_OP.set("op-1")
    assert run_agent(agent, 5)["status"] == "ready" and calls == [1]       # holds a live slot
    q.release(5, "op-1")
    assert run_agent(agent, 5)["status"] == "capped"                       # released -> blocked again
    CURRENT_OP.set(None)


def test_readiness_and_notify_fail_closed_when_redis_is_down(monkeypatch):
    from fastapi.testclient import TestClient

    from pathrank.serve import app as A

    class FakeSvc:
        quota = RedisQuota.from_url(f"127.0.0.1:{_free_port()}", 2)
        feature_source = "test"

        def notify_decision(self, user_id, threshold, op_id=None):
            self.quota.reserve(user_id, op_id)                             # raises QuotaUnavailable
    monkeypatch.setenv("PATHRANK_LAZY_LOAD", "1")
    monkeypatch.delenv("PATHRANK_API_TOKEN", raising=False)
    A._state.clear()
    A._state.update(svc=FakeSvc(), idem=IdempotencyStore())
    try:
        c = TestClient(A.app)
        r = c.get("/health/ready")
        assert r.status_code == 503 and r.json()["quota_store"] is False
        assert c.get("/health/live").status_code == 200                    # process alive, just not ready
        n = c.post("/notify/1", headers={"Idempotency-Key": "abcdefgh1"})
        assert n.status_code == 503 and "failing closed" in n.text
        assert A._state["idem"].begin("1:abcdefgh1")[0] == "new"           # key released, retry allowed
    finally:
        A._state.clear()


def test_nvidia_nim_backend_uses_openai_compatible_client_without_json_mode(monkeypatch):
    """No network: a fake OpenAI-compatible client. NIM models aren't assumed to support JSON mode."""
    from pathrank.agent.llm import NvidiaNIMLLM, get_llm

    class Msg:
        def __init__(self, c): self.message = type("M", (), {"content": c})()

    class Fake:
        def __init__(self): self.calls = []; self.chat = self; self.completions = self
        def create(self, **kw):
            self.calls.append(kw)
            c = '{"subject": "s", "body": "b", "job_ids": [1]}' if "Return JSON" in kw["messages"][0]["content"] \
                else "p95 rose; most likely storage."
            return type("R", (), {"choices": [Msg(c)], "usage": None})()
    f = Fake()
    llm = NvidiaNIMLLM("nvidia/some-model", client=f)
    assert llm.draft({}, [{"job_id": 1}])["job_ids"] == [1]
    assert "response_format" not in f.calls[0]
    assert llm.rephrase("x", []) == "p95 rose; most likely storage."
    monkeypatch.delenv("NVIDIA_MODEL", raising=False)
    monkeypatch.setenv("NVIDIA_API_KEY", "test")
    import pytest
    with pytest.raises((RuntimeError, ImportError)):
        get_llm("nvidia_nim", "m")                         # no model id: refuses instead of guessing one


def test_investigator_eval_reports_real_llm_rejections():
    from pathrank.agent.investigator.eval import run

    class Liar:
        name, model = "fake", "fake"
        def rephrase(self, text, table): return text + " It went up 7777.7%."
    r = run(out=None, real_llm=Liar())
    assert r["real_llm"]["drafts"] > 0 and r["real_llm"]["drafts_used"] == 0
    assert r["real_llm"]["drafts_rejected_by_number_checker"] == r["real_llm"]["drafts"]


def test_hard_investigator_set_exports_without_labels(tmp_path):
    import json
    from pathrank.agent.investigator.labeling import export, score
    n = export(tmp_path / "hard.json", None, hard=True)
    assert n == 24
    d = json.loads((tmp_path / "hard.json").read_text())
    assert d["hard"] and all("label" not in r for r in d["incidents"])
    (tmp_path / "labels_x.csv").write_text("incident_id,label\ninc-000,storage_slowdown\n")
    r = score(tmp_path / "hard.json", [tmp_path / "labels_x.csv"], None)
    assert r["labelers"]["labels_x"]["scored"] == 1
