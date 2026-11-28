# ADR-009: Streaming windows plus batch recompute

**Problem.** Fresh features vs exact features.

**Alternatives.** Streaming only (late data lost); batch only (stale).

**Decision.** Streaming for freshness, batch recompute from bronze as the authoritative correction, and both checked against an independent reference.

**Evidence.** Reconciliation tests.

**Disadvantages.** Double compute for corrected windows.

**When I'd change it.** —
