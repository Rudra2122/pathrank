# ADR-006: Watermark and late-event policy

**Problem.** Hourly windows must eventually close, but late events must not vanish.

**Alternatives.** A large watermark (more state, later output); no watermark (unbounded state); dropping late data silently (the original behavior, invisible).

**Decision.** A 1 h watermark. Late rows still land in bronze, they're counted (`rows_dropped_by_watermark`), and the `recompute` correction job rebuilds windows from bronze. Future timestamps are quarantined. Windows still open at stop are provisional.

**Evidence.** The late-event test: the stream window is short by exactly 1, and the recomputed window matches the independent reference.

**Disadvantages.** Two versions of the aggregates (streaming and recomputed); consumers must know which one they read.

**When I'd change it.** If the late-arrival distribution (measurable from bronze: ingested_at vs ts) shows more than a small share beyond 1 h.
