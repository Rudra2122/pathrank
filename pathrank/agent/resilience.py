"""Timeouts, bounded retries, a circuit breaker and a deterministic fallback around an LLM backend.

ResilientLLM(primary, fallback=TemplateLLM()) exposes the same draft()/judge() interface:
  - each call runs with a hard timeout (a hung provider can't hold an API worker forever)
  - up to `retries` extra attempts with exponential backoff on errors/timeouts/invalid JSON
  - after `failure_threshold` consecutive failures the breaker opens for `cooldown_s`: calls go
    straight to the fallback instead of piling onto a broken provider
  - every fallback use is counted (`fallbacks`) and tagged on the result (`_fallback`)
"""
from __future__ import annotations

import concurrent.futures as cf
import threading
import time

from .llm import TemplateLLM

_POOL = cf.ThreadPoolExecutor(max_workers=8, thread_name_prefix="llm")


class CircuitBreaker:
    def __init__(self, failure_threshold: int = 5, cooldown_s: float = 30, clock=time.monotonic):
        self.th, self.cool, self.clock = failure_threshold, cooldown_s, clock
        self.failures, self.opened_at = 0, None
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        with self._lock:
            if self.opened_at is None:
                return "closed"
            return "half_open" if self.clock() - self.opened_at >= self.cool else "open"

    def allow(self) -> bool:
        return self.state != "open"

    def success(self) -> None:
        with self._lock:
            self.failures, self.opened_at = 0, None

    def failure(self) -> None:
        with self._lock:
            self.failures += 1
            if self.failures >= self.th:
                self.opened_at = self.clock()


class ResilientLLM:
    def __init__(self, primary, fallback=None, timeout_s: float = 10, retries: int = 1,
                 backoff_s: float = 0.2, breaker: CircuitBreaker | None = None):
        self.primary, self.fallback = primary, fallback or TemplateLLM()
        self.timeout, self.retries, self.backoff = timeout_s, retries, backoff_s
        self.breaker = breaker or CircuitBreaker()
        self.name = f"resilient({getattr(primary, 'name', 'llm')})"
        self.fallbacks = 0

    def _call(self, method: str, *args, valid=lambda r: isinstance(r, dict) and bool(r)):
        if self.breaker.allow():
            for attempt in range(self.retries + 1):
                fut = _POOL.submit(getattr(self.primary, method), *args)
                try:
                    out = fut.result(timeout=self.timeout)
                    if valid(out):
                        self.breaker.success()
                        return out
                except cf.TimeoutError:
                    fut.cancel()
                except Exception:  # noqa: BLE001  (provider/network/parse errors)
                    pass
                self.breaker.failure()
                if not self.breaker.allow():
                    break
                time.sleep(self.backoff * (2 ** attempt))
        self.fallbacks += 1
        out = dict(getattr(self.fallback, method)(*args))
        out["_fallback"] = True
        return out

    def draft(self, profile: dict, recs: list[dict]) -> dict:
        return self._call("draft", profile, recs,
                          valid=lambda r: isinstance(r, dict) and bool(r.get("subject")) and bool(r.get("body")))

    def judge(self, profile: dict, recs: list[dict], msg: dict) -> dict:
        return self._call("judge", profile, recs, msg)
