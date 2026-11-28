# Engineering evolution

Every improvement below follows the same 13-part record. Each claim says where it came from:

- **[measured]** with an artifact path
- **[found by review]** code inspection during the design review, no experiment
- **[not measured yet]** the experiment is written and runs with `scripts/mac_validation.sh`, but it
  hasn't been executed on the target machine

Where the evidence comes from:

| Label | Environment |
|---|---|
| container | 2-core Linux dev container, Spark local, synthetic data, Kafka-shaped files (no broker) |
| laptop | MacBook Air M3, Docker Desktop. None of the v2 runs have happened there yet |
| v1 reported | the original README numbers (one run each, v1 methodology) |

Numbers here are copied from `docs/before_after_benchmarks.md`, which `scripts/build_evolution_docs.py`
regenerates from result files. If the two ever disagree, the generated file is right.

## Versioning

The original code is preserved as git tag `v1.0-baseline` (run `scripts/tag_versions.sh baseline` on
your real repo **before** applying the v2 patch). v2 was written as one change, so its tags are
`v2.0-candidate` (code complete) and `v2.0-validated` (after `mac_validation.sh` passes). I didn't
create intermediate v1.1–v1.3 tags, because that history never happened.

## Status

| # | Improvement | Code | Correctness / failure tests | Before/after measured on laptop |
|---|---|---|---|---|
| 1 | Producer vs pipeline throughput | profiling + topology option | — | **no** (container only) |
| 2 | Logical event identity | done | yes (container) | not applicable (correctness) |
| 3 | Storage consistency | done | yes (container) | recovery time: no |
| 4 | Correctness verification | done | yes (container) | not applicable |
| 5 | Redundant computation | single_read topology | yes (container) | **no** (container only) |
| 6 | Observability | done | proof run (container) | Grafana/Kafka scenarios: no |
| 7 | Interactive analytics | done | UI + API tests | demo on laptop runs: no |
| 8 | AI analytics investigator | done | synthetic + 2 real injected incidents | independent human labels: no |
| 9 | Energy efficiency | tooling | unit-tested analysis | **no measurements** |
| 10 | Cold start | retrievers + experiment | leakage test | OLX: no (CI data only) |

By the definition of done in section "Definition of done", **none of the 10 is complete** until the
laptop column is filled in.

---

## 1. Producer throughput vs actual pipeline throughput

1. **Initial implementation.** A Java producer replaying 65.5M events, and Spark Structured
   Streaming with three queries on the same topic. I reported producer throughput and pipeline
   numbers side by side.
2. **Initial limitation.** [measured, v1 reported] The producer acked 1,486,816 events/s, while
   Spark processed 127.9K/s at 150K/s offered with a 1 s trigger, and the backlog grew by about
   22.1K events/s. The 1.49M/s figure said nothing about end-to-end capacity.
3. **Root cause investigation.**
   - [found by review] Hypotheses: three queries each read and parse Kafka; the lag histogram adds
     Spark actions; storage writes; producer and consumer capacity aren't balanced.
   - [measured, container] Per-stage sink profile (new `stage_ms` in every manifest), three-query
     topology: dedup 51%, validation + stats 42%, bronze write 6%, lag histogram 1.5% of sink time.
     **On this machine the sink is compute-bound, not I/O-bound.** The storage-write hypothesis was
     not the main cost here. The redundant-read hypothesis was confirmed: the three-query topology
     read 900,000 source rows for a 300,000-row input.
   - [not measured yet] The same profile on the laptop with Kafka (`topology_kafka.yaml`, `trigger_sweep.yaml`).
4. **Baseline measurements.** [v1 reported] See the table in `before_after_benchmarks.md` §1.
   [not measured yet] v1 re-run on the same laptop (`benchmarks/run_v1_rerun.py` checks out the
   `v1.0-baseline` tag).
5. **Alternatives considered.** See #5. Also: raise `maxOffsetsPerTrigger` (it changes batch size,
   not capacity); producer admission control (already exists as `--rate`); more partitions and
   Spark parallelism (`scaling.yaml`).
6. **Selected solution.** First measure each stage instead of guessing (stage timings, CPU of the
   whole process tree, rows read per query). Then remove the redundant reads (#5). Then tune
   partitions and triggers from the sweep, not from intuition.
7. **Implementation.** `pathrank/streaming/sink.py` (`stage_ms`, `CpuSampler`),
   `benchmarks/common.py` (`run_measured`: psutil process-tree CPU), `pathrank/telemetry/*`,
   `benchmarks/run_topology.py`, `benchmarks/run_end_to_end.py`, `benchmarks/backpressure.py`.
8. **Experimental methodology.** `docs/benchmark_methodology.md`: manifest per run, ≥5 interleaved
   repetitions, bootstrap CI of the median, and a run counts only if reconciliation passes.
9. **Before-and-after results.** [measured, container, n=3] single_read vs three_queries: CPU −42%
   (CI −48% to −34%), wall −35%, accepted/s +89%. [not measured yet] Every laptop row.
10. **Failure validation.** Not applicable (performance), but benchmark runs must reconcile.
11. **Remaining limitations.** The container has 2 cores, so the laptop (8 cores) may shift the
    bottleneck. I haven't measured Kafka-side bytes. Dedup cost grows with `dedup_horizon_s`.
12. **Engineering lessons.** The first profile contradicted my strongest hypothesis (storage I/O).
    I also found my first CPU measurement was wrong (`getrusage` missed the Spark JVM because it's a
    grandchild process that's never reaped) only because 1.3 CPU-seconds for a 76 s Spark job was
    implausible. I fixed it with process-tree sampling and threw away that run.
13. **Reproduction.** `python benchmarks/run_topology.py --events <file> --reps 5`;
    `bash scripts/mac_validation.sh v1 v2`.

## 2. Logical event duplication

1. **Initial implementation.** Idempotent producer (acks=all). The parity check counted duplicates as
   repeated `(partition, offset)` pairs.
2. **Initial limitation.** [found by review] A producer restart or replay re-sends the same events
   at new offsets, and the check reports 0 duplicates.
3. **Root cause.** Transport-level idempotence (within one producer session) is not
   application-level identity. Offsets identify broker records, not source events.
4. **Baseline.** [measured, container] Before the fix the offset check reported 0 duplicates for a
   2,500-event replay, by construction. With event ids, 2,500 are detected.
5. **Alternatives.** A payload hash (it merges legitimate identical clicks); a UUID per send (a new
   id on every replay); Kafka transactions (they don't cover re-reading the source file).
6. **Selected.** `event_id = sha256(file)[:16]:row`, identical in Java and Python. Dedup within the
   batch and against committed bronze in an event-time horizon (ADR-005).
7. **Implementation.** `identity.py`, `OlxReplayProducer.java`, `sink.py`.
8. **Methodology.** File-source replays at new contiguous offsets; byte parity Java vs Python.
9. **Results.** [measured, container] 2,500/2,500 replayed events deduplicated, 0 duplicates in
   canonical storage; identical payloads keep distinct ids.
10. **Failure validation.** `test_replayed_producer_run_is_deduplicated`,
    `test_lost_checkpoint_is_refused_then_new_run_dedups` (the new run deduplicated 6,000/6,000).
11. **Remaining.** Duplicates older than the horizon are caught by reconciliation, not at ingest. The
    id is tied to the replay file. [not measured yet] A replay through real Kafka.
12. **Lessons.** "No duplicate offsets" and "no duplicate events" are different claims.
13. **Reproduction.** `pytest tests/chaos -k replay`; `pytest tests/test_producer_parity.py`.

## 3. Storage consistency during failures

1. **Initial.** `foreachBatch` overwrote `bronze/job_events/batch_id=N/`.
2. **Limitation.** [found by review] An object-store overwrite can expose a partial batch. A reset
   checkpoint renumbers batches and silently overwrites an older run.
3. **Root cause.** The sink write and Spark's checkpoint commit are separate operations, and there
   was no commit record tying data to offsets.
4. **Baseline.** [not measured] I didn't run crash tests against v1. The failure is a design property.
5. **Alternatives.** Delta Lake or Iceberg (preferred for multiple writers), a database sink, the
   manifest protocol (ADR-003).
6. **Selected.** Write-once attempt directories plus an exclusive manifest per (run, batch);
   offset-checked replay; `CommitConflict`.
7. **Implementation.** `sink.py`, `stream.py` (run isolation, guarded reset, lost-checkpoint refusal).
8. **Methodology.** `PATHRANK_FAULT` crash points, restart, full reconciliation.
9. **Results.** [measured, container] All 4 crash points + storage error: 0 missing, 0 duplicate,
   offsets contiguous. Lost checkpoint and a second writer are refused.
10. **Failure validation.** 14 + 3 chaos tests (`docs/failure_modes.md`).
11. **Remaining.** On S3A the exclusive create is check-then-write. Recovery time isn't recorded
    yet. [not measured yet] MinIO outage and the cluster profile.
12. **Lessons.** Design for the crash *between* two operations that each succeed.
13. **Reproduction.** `make chaos`; `bash tests/chaos/compose/run_all.sh`.

## 4. Incomplete correctness verification

1. **Initial.** rows landed == rows acked, plus 0 duplicate offsets.
2. **Limitation.** [found by review] One missing event plus one unexpected event passes a count check.
3. **Root cause.** Counts are quantity checks, not identity or content checks.
4. **Baseline.** [measured, container] Count equality holds on the corrupted fixtures, so the old
   check passes them.
5. **Alternatives.** Sampling (misses rare errors); checksums per batch (no localization); full joins.
6. **Selected.** Joins by event id, null-safe payload comparison, offset continuity, per-batch
   accounting, and windows against an independent pandas reference.
7. **Implementation.** `reconciliation.py`, `parity.py`.
8. **Methodology.** Deliberately corrupted output: delete, duplicate, modify, replace, null.
9. **Results.** [measured, container] Every corruption is detected; the clean output passes.
10. **Failure validation.** `test_corrupted_bronze_fails_reconciliation`, `test_window_reference_*`.
11. **Remaining.** The pandas reference needs the source in RAM (20M-row limit, Spark path above that).
12. **Lessons.** A validator never run on bad data is itself unverified.
13. **Reproduction.** `python scripts/streaming.py reconcile ...`.

## 5. Redundant distributed computation

1. **Initial.** Three independent queries on one topic (failure isolation, separate checkpoints).
2. **Limitation.** [measured, container] 3× source rows read and parsed.
3. **Root cause.** Each query plans its own source scan and JSON parse.
4. **Baseline.** [measured, container] three_queries: 900,000 rows read for 300,000 input,
   124.7 CPU-s, 69.4 s wall (medians, n=3).
5. **Alternatives.**

   | Architecture | For | Against |
   |---|---|---|
   | Three independent queries | failure isolation | 3× reads and parses |
   | Naive single foreachBatch | one read | breaks windows across batches |
   | single_read: additive window partials committed with bronze | one read; windows exact across batches/runs, including late events | partial files to merge; windows are materialized at read |
   | Downstream stream from canonical bronze | decoupling, replay | extra latency; must not read uncommitted attempts |

6. **Selected.** `single_read` as an option (`streaming.topology`), with the default still
   three_queries until the laptop runs decide.
7. **Implementation.** `sink.py` (partials, `read_windows`, `materialize_windows`), `stream.py`.
8. **Methodology.** `run_topology.py` (file source, interleaved, reconciliation required);
   `topology_kafka.yaml` (Kafka).
9. **Results.** [measured, container, n=3, all runs reconciled] single_read vs three_queries:
   source rows −67%, CPU −42% (CI −48% to −34%), wall −35% (CI −44% to −31%), accepted/s +89%,
   sink batch time −45%. Late events: three_queries drops them from windows (needs `recompute`),
   while single_read counts them exactly. [not measured yet] Kafka bytes, laptop, lag.
10. **Failure validation.** `tests/chaos/test_single_read.py` (clean, late event, crash after commit).
11. **Remaining.** Windows must be materialized or merged at read; partial files grow with batches
    (needs compaction); no failure isolation between bronze and windows.
12. **Lessons.** "Fewer queries" was only safe because counts and max are additive; the naive merge
    would have been wrong.
13. **Reproduction.** `python benchmarks/run_topology.py --events <file> --reps 5`.

## 6. Insufficient operational observability

1. **Initial.** Benchmark JSON plus API Prometheus metrics.
2. **Limitation.** [found by review] No live view of streaming lag, phases, state or data quality.
3. **Root cause.** Instrumentation was built to report results, not to investigate behavior.
4. **Baseline.** v1 had no streaming metrics.
5. **Alternatives.** Spark UI only (not alertable); Prometheus + raw files (ADR-008).
6. **Selected.** Listener → Prometheus (bounded labels, histograms), progress JSONL, per-batch CPU
   attribution, 15 alert rules, a provisioned Grafana dashboard.
7. **Implementation.** `pathrank/telemetry/*`, `deploy/observability/*`, `sink.py` (`CpuSampler`).
8. **Methodology.** Inject a known cause into a real run, then require the investigator to name it
   from that run's files alone.
9. **Results.** [measured, container] Storage slowdown (+2 s sleep per write) and CPU contention
   (busy-loop processes) gave **the same** +81% batch time, and both were attributed correctly.
   - Storage: external CPU stayed flat (1.9% → 1.1%) while storage stage time tripled.
   - Contention: external CPU went from 1.9% to 50.7%.
   - The first attempt **failed** for both. A warm-up batch 2–3× slower than steady state hid
     significance at n=6. Under contention the storage stage slowed too (Parquet encoding is CPU
     work), so a stage-time rule would have blamed storage. The fixes were warm-up exclusion and
     per-batch CPU attribution.
   - [not measured yet] Partition skew and Kafka backlog (they need a broker), and the Grafana
     dashboard on live data.
10. **Failure validation.** `benchmarks/run_observability_proof.py` exits non-zero on a wrong attribution.
11. **Remaining.** CPU attribution is host-level (psutil); on a shared host it can't tell *which*
    other process. GC and state-memory metrics come from Prometheus only, so they're not in the
    run files.
12. **Lessons.** The proof failing first was the most useful result: it exposed two real analysis bugs.
13. **Reproduction.** `python benchmarks/run_observability_proof.py --events <file>`.

## 7. Static analytics → interactive investigation

1. **Initial.** A static HTML report (it claimed an apply funnel that didn't exist).
2. **Limitation.** [found by review] No filtering, comparison, drill-down or export; one incorrect claim.
3. **Root cause.** Built to present results, not to support an investigation.
4. **Baseline.** n/a.
5. **Alternatives.** Grafana only (operational, not exploratory); notebooks; a custom console.
6. **Selected.** Grafana for operations; React console + read-only API for exploration.
7. **Implementation.** `pathrank/analytics/{api,queries,regressions,funnels}.py`, `dashboard/`.
8. **Methodology.** API tests over fixture runs; UI tests (Vitest).
9. **Results.** Exact merged percentiles over a time range, run comparison with CI, per-batch
   drill-down, data quality + reconciliation, cohorts (unobserved = n/a, not 0), ordered funnel,
   CSV export, investigator, freshness/stale flag. [not measured yet] A recorded end-to-end
   investigation on laptop runs.
10. **Failure validation.** Unreconciled runs are shown as not reconciled; stale data is flagged.
11. **Remaining.** No auth on the analytics API; cohorts read the events file directly (bounded rows).
12. **Lessons.** The UI's job is to keep "unknown" distinguishable from "zero" and "passing".
13. **Reproduction.** `uvicorn pathrank.analytics.api:app --port 8090` + `cd dashboard && npm run dev`.

## 8. AI notifications → AI analytics

1. **Initial.** A LangGraph agent that writes notifications.
2. **Limitation.** No help investigating telemetry.
3. **Root cause.** The AI work targeted delivery, not insight.
4. **Baseline.** n/a.
5. **Alternatives.** An LLM with tools that computes (it can be confidently wrong); a template only.
6. **Selected.** Deterministic statistics and rules; the LLM only rephrases; numbers are checked
   against evidence (ADR-010).
7. **Implementation.** `pathrank/agent/investigator/*`.
8. **Methodology.** 72 synthetic scenarios; 2 real injected incidents (#6); a human-labeling
   workflow (`labeling/`).
9. **Results.** [measured] Synthetic: 0 false root causes, 0 unsupported numbers, 36/36
   hallucinated drafts rejected, 6/6 injections flagged. Real runs: 2/2 correct (after the fixes in
   #6). The synthetic labels come from my own generator, which biases the eval. [not measured yet]
   Agreement with independent human labels (`python -m pathrank.agent.investigator.labeling export`).
10. **Failure validation.** Provider timeout, invalid output, injection, backend down → abstain.
11. **Remaining.** The rules only know the failure modes I wrote down. Two real incident types so far.
12. **Lessons.** Separate deterministic correctness from probabilistic wording.
13. **Reproduction.** `python -m pathrank.agent.investigator.eval`; the labeling guide.

## 9. Energy efficiency

1. **Initial.** Throughput and latency only.
2. **Limitation.** The energy cost of an operating point is unknown.
3. **Root cause.** It wasn't in the objective.
4. **Baseline.** [not measured yet].
5. **Alternatives.** CPU% as a proxy (not energy); powermetrics or RAPL.
6. **Selected.** powermetrics (SoC domains) and RAPL; µJ per committed event, gross and
   idle-adjusted; thermal drift.
7. **Implementation.** `benchmarks/power/*`.
8. **Methodology.** `benchmarks/power/README.md`.
9. **Results.** [not measured yet]. The analysis code is unit-tested against hand calculations.
10. **Failure validation.** n/a.
11. **Remaining.** SoC power is not wall power; the Docker VM is folded into the SoC figure.
12. **Lessons.** —
13. **Reproduction.** `bash scripts/mac_validation.sh power`.

## 10. Cold-start recommendation quality

1. **Initial.** Cold users got whatever popularity put into the candidate set.
2. **Limitation.** [measured, v1 reported] NDCG@10 was 0.0242 warm vs 0.0009 cold.
3. **Root cause.** Two-tower history tokens and LightGCN have no signal for a user with no
   history, and 16.8% retrieval coverage caps what the ranker can do.
4. **Baseline.** The popularity retriever, measured in the same experiment.
5. **Alternatives.** Time-decayed popularity (half-life 1/3/7 days), trending, blends; budgets
   100–1000.
6. **Selected.** None yet: the experiment decides, and it has only run on synthetic CI data.
7. **Implementation.** `pathrank/retrieval/coldstart.py`, `scripts/cold_start_experiment.py`.
8. **Methodology.** Same test cutoff and label window as the pipeline; cold and warm evaluated
   separately; the full grid reported.
9. **Results.** [measured, CI synthetic data] No retriever clearly beats popularity. That's
   expected, since the synthetic data has no real popularity dynamics, so it shows the experiment
   runs, not that anything improves. [not measured yet] OLX.
10. **Failure validation.** `tests/test_coldstart.py` (no post-cutoff data, catalog-only, unique).
11. **Remaining.** Not wired into the ranker's candidate sources (that changes ranker features and
    needs a retrain). No contextual features exist in OLX.
12. **Lessons.** —
13. **Reproduction.** `python scripts/cold_start_experiment.py --config configs/olx.yaml`.

## Findings from the first laptop runs (M3, 2026-11-27/28)

| What happened | Root cause | Fix | Evidence |
|---|---|---|---|
| The observability proof printed my container's numbers on the Mac | the zip shipped the container's commit manifests; the Mac stream runs were refused by the lost-checkpoint guard; the proof script ignored the failed exit code | the proof starts from an empty dir and exits on any failed run; the container evidence was moved to `*_container_smoke` | identical digits on different hardware; rerun gave 3.65→6.02 s / 3.65→8.09 s, both causes correct |
| v2 end-to-end reps 1–4 accepted 0 events | every rep replayed the same file into one shared lake, so cross-run dedup removed everything (correct dedup, wrong benchmark design) | per-run `streaming.lake_prefix` for benchmarks; stale v2 results deleted before a rerun | `accepted: 0`, `deduplicated: 5,000,000` in reps 1–4 |
| 21 of 5M events "missing" in reconciliation | the validator rejected id 0; OLX really has `item == 0` (21 events in the first 5M) | ids must be ≥ 0 (negative invalid); a test case for item 0 | `reject_reasons: {invalid_id: 21}`; parquet scan `item min 0, ==0: 21` |
| v2 at 50K/s: p95 417 s vs v1 6.6 s | **open.** Stage shares: dedup 42%, validation 44%. My hypothesis (re-reading committed ids from MinIO grows each batch) was **not supported** in the container: re-read cost stayed ~1 s/batch even with OLX-like density | the cached-id dedup is opt-in until `dedup_state_kafka.yaml` measures it on MinIO; JSON is now parsed once for valid rows | `benchmarks/results/end_to_end_50k` (after the rerun) |
| The opt-in cached dedup accepted 4,000 duplicates after a lost checkpoint (caught by a new chaos test before any benchmark used it) | the cache was loaded only up to the first batch's max timestamp; events a previous run committed with later timestamps were never in it | load everything committed from (ts_min − horizon) onward | `tests/chaos/test_dedup_cached.py` fails before, passes after |
| `end_to_end_eps` read 6.4K/s | it divided by the whole script's wall time (producer, parity, reconcile) | split into `sink_eps` (pipeline) and `events_per_bench_wall_s` (labeled) | — |
| Baseline external CPU was 26% on the "idle" laptop | other processes (Docker Desktop, browser, indexing) | close apps before benchmark phases | `external_cpu_pct` before = 26.0 |
| The pipeline used ~26% of the M3 (≈2 of 8 cores) while compute is 85% of batch time | **open**: likely too few partitions per micro-batch | to investigate with the partition/trigger sweep | `pipeline_cpu_pct` before = 26.5 |

## Section 11 items

| Initial limitation | Done | Validation | Status |
|---|---|---|---|
| Malformed events | validation + quarantine | 24-case Spark/Python parity, chaos test; the laptop run found a wrong rule (item 0) | verified (container + laptop tests); rule fixed |
| Late events | bronze + recompute; single_read exact | event-time boundary + very-late tests | verified (container) |
| Local checkpoints | refusal on loss; s3a checkpoints in the cluster profile | lost-checkpoint test | partial: host loss not tested |
| Single Kafka broker | 3-broker RF3 profile | `run_all.sh` broker crash | not run |
| Local Spark | standalone master + workers profile | `scaling.yaml` | not run |
| Unequal Spark/pandas timing | same boundary, cold + warm | — | code fixed, not re-run |
| Instrumentation overhead | `instrument` flag + harness | on/off runs | container inconclusive (n=3) |
| In-memory quotas | Redis Lua reservations | real redis-server, 2 clients, 100 concurrent | verified |
| Ineffective agent cap callback | `holds(op)` check | direct graph invocation test | verified |
| Incomplete health checks | live / ready | Redis-down readiness + fail-closed test | verified |
| LLM evaluation bias | human labeling workflow + kappa | — | workflow ready, no labels yet |
| Short evaluation period | `rolling_eval.py` | multiple windows | CI data only |
| Unverified GPU integrations | `check_gpu_parity.py` | Colab A100 | not run |
| Development-only security | prod-like profile, bearer auth, rate limit | auth/limit tests; compose config | partial |
| Manual performance validation | `gate.py` + self-hosted workflow | deliberate-regression test | gate tested; no baseline yet |

## Definition of done (per improvement)

- original preserved in git
- limitation documented
- root cause investigated experimentally
- baseline measured
- alternatives evaluated
- implementation complete
- before/after executed
- correctness independently verified
- failure scenarios tested
- performance regressions evaluated
- trade-offs documented
- reproducible from exact commands
- README claims backed by evidence
- I can explain it without help

Items 2, 3 and 4 meet everything except measurements on the laptop and the last item, which is on
me.
