# ADR-012: Measure energy per committed event, not just throughput

**Problem.** On Apple Silicon the fastest configuration is not necessarily the most efficient one.

**Alternatives.** Report only events/s; estimate power from CPU%.

**Decision.** powermetrics/RAPL samplers; µJ per committed event, gross and idle-adjusted; events/s/W; thermal drift; power domain always recorded.

**Evidence.** Analysis code unit-tested. **No measurements yet.**

**Disadvantages.** SoC power is not wall power; Docker VM work is folded into SoC power.

**When I'd change it.** —
