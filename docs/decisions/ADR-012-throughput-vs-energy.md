# ADR-012: Measure energy per committed event, not just throughput

**Problem.** On Apple Silicon the fastest configuration is not necessarily the most efficient one.

**Alternatives.** Report only events/s; estimate power from CPU%.

**Decision.** powermetrics/RAPL samplers; µJ per committed event, gross and idle-adjusted; events/s/W; thermal drift; power domain always recorded.

**Evidence.** [measured, M3, n=3 per topology, 10K/s offered, 1M events] single_read 777 µJ per
committed event (median; 658–789), three_queries 932 µJ (919–1203), idle 0.9–1.6 W. single_read
kept up with the input; three_queries fell behind (6.9–8.9K/s). Details: engineering_evolution.md §9.

**Disadvantages.** SoC power is not wall power; Docker VM work is folded into SoC power.

**When I'd change it.** If a wall-power meter is available (SoC power excludes display, SSD and
power-supply loss), or to sweep rate and trigger: one operating point is not an efficiency curve.
