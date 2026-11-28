"""Weekly notification quota with a reservation lifecycle (ADR-011).

  reserve(user, op_id)  atomically: drop sends older than 7 days and stale reservations, refuse if
                        the user is at the cap, else add op_id. Same op_id twice -> the same
                        reservation (idempotent retry, no extra quota).
  commit(user, op_id)   the message was produced/sent: the slot is consumed for 7 days.
  release(user, op_id)  generation failed / timed out / blocked: give the slot back.
  remaining(user)       read-only peek (the agent graph's check_cap node).

A reservation that is neither committed nor released (process crashed mid-request) expires after
reservation_ttl_s and is then swept on the next reserve() for that user.

RedisQuota   shared by every API worker and survives restarts (one Lua script per call = atomic).
MemoryQuota  same semantics in-process (tests, single worker). Not shared across processes.

Failure policy when Redis is unreachable: QuotaUnavailable. The API fails CLOSED for /notify (503,
nothing is sent) and keeps serving /recommend.
"""
from __future__ import annotations

import threading
import time

WEEK = 7 * 86400


class QuotaUnavailable(RuntimeError):
    pass


_RESERVE = """
local zkey, user, op, now, week, cap, ttl = KEYS[1], ARGV[1], ARGV[2], tonumber(ARGV[3]),
  tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
redis.call('ZREMRANGEBYSCORE', zkey, '-inf', now - week)
for _, m in ipairs(redis.call('ZRANGE', zkey, 0, -1)) do
  if redis.call('EXISTS', 'pr:resv:' .. user .. ':' .. m) == 0 then redis.call('ZREM', zkey, m) end
end
if redis.call('ZSCORE', zkey, op) then return 2 end
if redis.call('ZCARD', zkey) >= cap then return 0 end
redis.call('ZADD', zkey, now, op)
redis.call('SET', 'pr:resv:' .. user .. ':' .. op, 'reserved', 'EX', ttl)
redis.call('EXPIRE', zkey, week + 86400)
return 1
"""
_COMMIT = """
local k = 'pr:resv:' .. ARGV[1] .. ':' .. ARGV[2]
if redis.call('ZSCORE', KEYS[1], ARGV[2]) == false then return 0 end
redis.call('SET', k, 'committed', 'EX', tonumber(ARGV[3]))
return 1
"""
_RELEASE = """
local k = 'pr:resv:' .. ARGV[1] .. ':' .. ARGV[2]
if redis.call('GET', k) == 'committed' then return 0 end
redis.call('ZREM', KEYS[1], ARGV[2])
redis.call('DEL', k)
return 1
"""


class RedisQuota:
    def __init__(self, client, per_week: int, reservation_ttl_s: int = 120):
        self.r, self.cap, self.ttl = client, per_week, reservation_ttl_s
        self._reserve = client.register_script(_RESERVE)
        self._commit = client.register_script(_COMMIT)
        self._release = client.register_script(_RELEASE)

    @classmethod
    def from_url(cls, url: str, per_week: int, **kw) -> "RedisQuota":
        import redis
        u = url if "://" in url else f"redis://{url}"
        return cls(redis.Redis.from_url(u, socket_timeout=0.5, socket_connect_timeout=0.5), per_week, **kw)

    def _call(self, fn, *a, **kw):
        import redis
        try:
            return fn(*a, **kw)
        except (redis.ConnectionError, redis.TimeoutError) as e:
            raise QuotaUnavailable(str(e)) from e

    @staticmethod
    def _z(user) -> str:
        return f"pr:quota:{user}"

    def reserve(self, user, op_id: str, now: float | None = None) -> str:
        now = time.time() if now is None else now
        r = self._call(self._reserve, keys=[self._z(user)], args=[user, op_id, now, WEEK, self.cap, self.ttl])
        return {0: "capped", 1: "reserved", 2: "existing"}[int(r)]

    def commit(self, user, op_id: str) -> bool:
        return bool(self._call(self._commit, keys=[self._z(user)], args=[user, op_id, WEEK + 86400]))

    def release(self, user, op_id: str) -> bool:
        return bool(self._call(self._release, keys=[self._z(user)], args=[user, op_id]))

    def holds(self, user, op_id: str | None) -> bool:
        """True if op_id currently holds a live (reserved or committed) slot for user."""
        if not op_id:
            return False
        return (self._call(self.r.zscore, self._z(user), op_id) is not None
                and bool(self._call(self.r.exists, f"pr:resv:{user}:{op_id}")))

    def remaining(self, user, now: float | None = None) -> int:
        now = time.time() if now is None else now
        n = self._call(self.r.zcount, self._z(user), now - WEEK, "+inf")
        return max(self.cap - int(n), 0)

    def healthy(self) -> bool:
        try:
            return bool(self.r.ping())
        except Exception:  # noqa: BLE001
            return False


class MemoryQuota:
    def __init__(self, per_week: int, reservation_ttl_s: int = 120, clock=time.time):
        self.cap, self.ttl, self.clock = per_week, reservation_ttl_s, clock
        self._ops: dict = {}          # user -> {op_id: [ts, state, expires_at]}
        self._lock = threading.Lock()

    def _sweep(self, user, now):
        ops = self._ops.setdefault(user, {})
        for op, (ts, state, exp) in list(ops.items()):
            if now - ts > WEEK or (state == "reserved" and now > exp):
                del ops[op]
        return ops

    def reserve(self, user, op_id: str, now: float | None = None) -> str:
        now = self.clock() if now is None else now
        with self._lock:
            ops = self._sweep(user, now)
            if op_id in ops:
                return "existing"
            if len(ops) >= self.cap:
                return "capped"
            ops[op_id] = [now, "reserved", now + self.ttl]
            return "reserved"

    def commit(self, user, op_id: str) -> bool:
        with self._lock:
            o = self._ops.get(user, {}).get(op_id)
            if not o:
                return False
            o[1] = "committed"
            return True

    def release(self, user, op_id: str) -> bool:
        with self._lock:
            ops = self._ops.get(user, {})
            if op_id in ops and ops[op_id][1] != "committed":
                del ops[op_id]
                return True
            return False

    def holds(self, user, op_id: str | None) -> bool:
        now = self.clock()
        with self._lock:
            o = self._ops.get(user, {}).get(op_id)
            return bool(o) and (o[1] == "committed" or now <= o[2])

    def remaining(self, user, now: float | None = None) -> int:
        now = self.clock() if now is None else now
        with self._lock:
            return max(self.cap - len(self._sweep(user, now)), 0)

    def healthy(self) -> bool:
        return True


class IdempotencyStore:
    """Idempotency-Key -> stored response. begin() is SET NX so two concurrent duplicates can't both run."""

    def __init__(self, client=None, ttl_s: int = 86400):
        self.r, self.ttl = client, ttl_s
        self._mem: dict = {}
        self._lock = threading.Lock()

    def begin(self, key: str) -> tuple[str, dict | None]:
        """-> ('new', None) | ('done', response) | ('in_progress', None)"""
        import json
        if self.r is not None:
            if self.r.set(f"pr:idem:{key}", "__in_progress__", nx=True, ex=300):
                return "new", None
            v = self.r.get(f"pr:idem:{key}")
            v = v.decode() if isinstance(v, bytes) else v
            return ("in_progress", None) if v in (None, "__in_progress__") else ("done", json.loads(v))
        with self._lock:
            if key not in self._mem:
                self._mem[key] = None
                return "new", None
            v = self._mem[key]
            return ("in_progress", None) if v is None else ("done", v)

    def finish(self, key: str, response: dict) -> None:
        import json
        if self.r is not None:
            self.r.set(f"pr:idem:{key}", json.dumps(response), ex=self.ttl)
        else:
            with self._lock:
                self._mem[key] = response

    def abandon(self, key: str) -> None:
        if self.r is not None:
            self.r.delete(f"pr:idem:{key}")
        else:
            with self._lock:
                self._mem.pop(key, None)
