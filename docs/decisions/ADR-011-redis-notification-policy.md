# ADR-011: Redis quota with reserve/commit/release, and POST with idempotency

**Problem.** The old quota was in memory (lost on restart, per process), a graph-level check was `lambda u: True`, a failed generation consumed quota, and a GET had side effects.

**Alternatives.** An in-memory lock (single process); a database row lock (heavier); fire-and-forget counters (race-prone).

**Decision.** Lua-atomic reserve (sweeps expired reservations, idempotent per op id), commit on a produced message, release on failure or timeout. The graph node checks that this request holds a live slot. POST with a required Idempotency-Key, plus a SET-NX idempotency store. The service fails closed (503) when Redis is down.

**Evidence.** Real redis-server tests: 100 concurrent → 2 granted; two clients share the cap; state survives a client restart; a crashed reservation expires.

**Disadvantages.** Redis becomes a hard dependency of /notify.

**When I'd change it.** —
