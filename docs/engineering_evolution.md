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

## Status (after the M3 + Colab T4 runs, 2026-11-27 to 11-29)

| # | Improvement | Code | Correctness / failure tests | Measured on real hardware |
|---|---|---|---|---|
| 1 | Producer vs pipeline throughput | profiling + topology | — | **yes, M3**: v1 rerun, v2 regression found, cause found and fixed in v2.1 (re-measurement pending) |
| 2 | Logical event identity | done | container + M3 test suite | not applicable (correctness) |
| 3 | Storage consistency | done | container + M3; 4 Kafka/MinIO faults on the 3-broker cluster | recovery measured once per fault (n=1) |
| 4 | Correctness verification | done | container + M3; caught a real wrong rule (item 0) | not applicable |
| 5 | Redundant computation | single_read (default in v2.1) | container + M3 | **yes, M3**: overload ~106K/s vs v1 ~128K/s; 17% less energy per event than three_queries |
| 6 | Observability | done | proof on the M3; Grafana during the cluster chaos run | **yes**: both injected causes attributed on the M3; Grafana found 3 dashboard/metric bugs (fixed) |
| 7 | Interactive analytics | done | UI + API tests | walked through on M3 runs; found 4 UI bugs (fixed) |
| 8 | AI analytics investigator | done | synthetic + 2 real incidents; hard set added | human labels: started, stopped (set too easy), hard set ready, **not labeled** |
| 9 | Energy efficiency | done | — | **yes, M3**: 6 runs, µJ per committed event per topology |
| 10 | Cold start | retrievers + experiment | leakage test | **yes, OLX on the M3**: not solved (no content features in OLX) |

v2.1's bounded dedup + single_read default was re-measured on the M3 with a 30-minute sustained run
(3 reps, see Findings). The 50K/s and overload tables are still v2.0 numbers and are labeled as such.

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
4. **Baseline.** [measured, M3] idle SoC power 0.9–1.6 W, measured for 60 s before each run.
5. **Alternatives.** CPU% as a proxy (not energy); powermetrics or RAPL.
6. **Selected.** powermetrics (SoC domains) and RAPL; µJ per committed event, gross and
   idle-adjusted; thermal drift.
7. **Implementation.** `benchmarks/power/*`.
8. **Methodology.** `benchmarks/power/README.md`.
9. **Results.** [measured, M3, 10K events/s offered, 1M events per run, 3 interleaved reps each,
   all v2.0 code]

   | | single_read | three_queries |
   |---|---|---|
   | energy per committed event, median (range) | **777 µJ** (658–789) | 932 µJ (919–1203) |
   | idle-adjusted | 627 µJ | 809 µJ |
   | events/s per W | 1,287 | 1,073 |
   | throughput | 9.4–9.7K/s (kept up) | 6.9–8.9K/s (fell behind) |
   | p95 lag | 6.7–7.2 s | 34–92 s |

   single_read used ~17% less energy per event (median vs median); the ranges don't overlap. With
   n=3 per side that is suggestive, not a strong statistical result. Power fell 17–72% from the
   first to the last window in the three_queries runs but `pmset` recorded no thermal or
   performance warning, so I read it as the workload's shape (heavy early batches, a catching-up
   tail), not throttling.
10. **Failure validation.** n/a.
11. **Remaining.** SoC power is not wall power (no display, SSD, power supply); Docker's VM is folded
    into the SoC figure, so this is "the whole local stack", not Spark alone. One rate, one trigger.
12. **Lessons.** My power sampler had never run against real `powermetrics`; it buffered everything
    and lost it when stopped. The first three M3 runs produced no data before I noticed.
13. **Reproduction.** the loop in `benchmarks/power/README.md`, then
    `python benchmarks/analyze.py benchmarks/results/power`.

## 10. Cold-start recommendation quality

1. **Initial.** Cold users got whatever popularity put into the candidate set.
2. **Limitation.** [measured, v1 reported] NDCG@10 was 0.0242 warm vs 0.0009 cold.
3. **Root cause.** Two-tower history tokens and LightGCN have no signal for a user with no
   history, and 16.8% retrieval coverage caps what the ranker can do.
4. **Baseline.** The popularity retriever, measured in the same experiment.
5. **Alternatives.** Time-decayed popularity (half-life 1/3/7 days), trending, blends; budgets
   100–1000.
6. **Selected.** None: on OLX no option beat popularity (see 9), so the ranker keeps popularity as
   the cold-user candidate source.
7. **Implementation.** `pathrank/retrieval/coldstart.py`, `scripts/cold_start_experiment.py`.
8. **Methodology.** Same test cutoff and label window as the pipeline; cold and warm evaluated
   separately; the full grid reported.
9. **Results.** [measured, OLX 300K-user sample, M3, 10,000 test users: 3,175 cold, 6,825 warm]
   No cold-start retriever beats plain popularity. Cold NDCG@10: popularity 0.00152, decayed
   popularity (3-day half-life) 0.00153, 1-day 0.00148, 7-day 0.00147, trending 0.00043, blend
   0.00119–0.00153. Candidate recall@1000 for cold users: 0.054 (popularity) to 0.057 (decayed 1–3 d).
   The ranker gives cold users 0.0011 vs 0.0256 for warm users (mean of 3 rolling windows; the
   T4 run: 0.0005 vs 0.0300).
   **Why:** OLX has no job text (100% empty descriptions, 100% zero text embeddings in data
   validation) and no user profiles, so there is nothing to match a new user on except popularity.
   Better time-weighting of popularity can't fix that. Cold start stays an open problem on this
   dataset; it needs content features (CareerBuilder has them, but Kaggle no longer allows the
   download for my account).
10. **Failure validation.** `tests/test_coldstart.py` (no post-cutoff data, catalog-only, unique).
11. **Remaining.** Not wired into the ranker's candidate sources (that changes ranker features and
    needs a retrain). No contextual features exist in OLX.
12. **Lessons.** —
13. **Reproduction.** `python scripts/cold_start_experiment.py --config configs/olx.yaml`.

## Findings from the laptop, cluster and GPU runs (M3 + Colab T4, 2026-11-27 to 11-29)

Every row is something a real run showed me that the container tests did not.

| What happened | Root cause | Fix | Evidence |
|---|---|---|---|
| The observability proof printed my container's numbers on the Mac | the zip shipped the container's commit manifests; the Mac runs were refused by the lost-checkpoint guard; the script ignored the failed exit code | the proof starts from an empty dir and exits on any failed run; container evidence moved to `*_container_smoke` | identical digits on different hardware; the rerun gave 3.65→6.02 s / 3.65→8.09 s, both causes correct |
| v2 end-to-end reps 1–4 accepted 0 events | every rep replayed the same file into one shared lake, so cross-run dedup removed everything (correct dedup, wrong benchmark) | per-run `streaming.lake_prefix` for benchmarks | `accepted: 0`, `deduplicated: 5,000,000` |
| 21 of 5M events "missing" | the validator rejected id 0; OLX really has `item == 0` | ids must be ≥ 0; test case for item 0 | `reject_reasons: {invalid_id: 21}` |
| **v2.0 at 50K/s: p95 235–426 s vs v1 6.5–7.8 s** (three_queries); single_read 10.5–13.8 s | two costs. (a) the three-query layout reads Kafka three times; (b) cross-batch dedup re-read every committed batch within 2 days of event time, which on a time-ordered replay is the whole run: in a sustained run dedup went from 1–5 s to 37 s per batch | (a) single_read is the default in v2.1; (b) dedup reads only manifests that contain one of the batch's own event seconds (a duplicate carries its source row's event time), plus a per-process manifest cache. Exact for duplicates of any age, constant work per batch | `test_dedup_reads_a_bounded_number_of_manifests` (500 batches: 1 manifest read instead of 500). **M3, 30-min sustained run at 36K/s, 65.5M events:** v2.0 15.6K/s, p95 50 min, dedup up to 237 s per batch, 29 µs per event (a 2nd rep didn't finish); v2.1 3/3 reps finished at 34.2–36.0K/s, p95 7.5 / 12.5 / 109 s, dedup max 3.1–3.9 s (33.7 s in the contended rep), 4.1–6.2 µs per event. Topology and dedup changed together |
| One v2.1 rep had p95 109 s | per-batch CPU attribution: 73–82% external CPU at the end (21–49% in the other reps), host 95–99% busy; the stream fell behind and batches grew from ~180K to the 2M cap. Dedup per row stayed ~5–6.5 µs | no code change: it's contention, and dedup now scales with batch size, not run length. The `external_cpu_pct` field (built for the observability proof) is what made this diagnosable | `stream.sustained_30min-rate36000-r1-*.json` per-batch `cpu` |
| My first hypothesis for (b) was "re-reading ids from MinIO is slow"; the container said no | the container runs were too short for the growth to show; the sustained M3 run showed it | measure run-length effects with a sustained run, not short reps | sustained run per-batch `stage_ms.dedup` |
| The opt-in cached dedup accepted 4,000 duplicates after a lost checkpoint | cache loaded only up to the first batch's max timestamp | load everything committed from (ts_min − horizon) onward | `tests/chaos/test_dedup_cached.py` |
| Cached dedup was not faster than re-reading on the M3 | the re-read was not the dominant cost at that run length | kept opt-in; v2.1 makes the default path bounded instead | `dedup_state_kafka` runs |
| `end_to_end_eps` read 6.4K/s | divided by the whole script's wall time | split into `sink_eps` and `events_per_bench_wall_s` | — |
| Spark 55.8 s vs pandas 41.4 s | Spark wrote to MinIO, pandas to local disk: not the same work | both write to local disk in v2.1 | **re-run on the M3 (full OLX, 46.4M pairs):** identical output (max diff 0.0, 0 mismatches); pandas 47.8 s, Spark 78.3 s cold / 75.0 s warm, so pandas is ~1.6× faster on one laptop. My guess that MinIO had been slowing Spark down was wrong: Spark is slower with local writes too. On one machine at this size, Spark's overhead isn't paid back; its job here is to be the same code path as the stream |
| Grafana showed p95 = p99 = exactly 5 min in the broker-crash and leader-change runs | the latency histogram's last bucket was 300 s; `histogram_quantile` can't go past it | buckets up to 1 h | the flat line at 5:00 |
| Grafana's Kafka lag panel read 0 for the whole chaos run while the stream was minutes behind | the gauge came from Spark's progress offsets, which weren't a usable broker view | a driver-side Kafka consumer polls the broker's `endOffsets`; alerts use it | panel at 0 during a 5-min stall |
| Watermark panel spiked to 1.5 billion s at every query start; JVM panel had raw byte counts | Spark reports the watermark as 1970 before the first event batch; one unit for bytes and GC | skip epoch-0 watermarks; per-series units | the spikes |
| Chaos `recovery_s` said leader change (207 s) was slower than a broker crash (145 s) | it measured "fault healed → stream finished the whole replay", mostly drain time | now `resume_s` (healed → first commit), `max_commit_gap_s`, and the old number as `finish_after_heal_s` | `run_all.sh` |
| **Retention deleting unread records was not detected** (first run: 300 s timeout; second: clean pass with nothing deleted) | `failOnDataLoss` only fires when offsets vanish under an existing checkpoint; a fresh run silently starts at whatever survived. The test also depended on Kafka's 5-min retention check | the stream compares its committed offsets with the producer's acked first/last offsets and exits 3 with `DATA LOSS`; the test deletes records with `kafka-delete-records.sh` and checks the deletion happened | M3 cluster: `start_gap missing [0, 9999]` on all 3 partitions, exit 3 |
| The power sampler wrote no CSV on the first 3 M3 runs | it buffered `powermetrics` output and wrote at exit; `run_power.py` stops it early | stream every sample to the CSV, exact `elapsed_ns` timestamps | 6/6 runs with power data afterwards |
| `analyze.py` reported "0 runs" for the power results | it only looked for `rep_*` folders | groups `<config>-r<rep>` folders, compares 2 groups | — |
| The console showed nothing for any Kafka run | it only read manifests from a local lake; Kafka runs write to MinIO, and `make stream-down` wipes MinIO anyway | the run summary records its lake and keeps a compact per-batch copy; the console reads a local lake, then MinIO, then the summary (latency then labeled as an upper bound, since the summary has per-batch percentiles, not histograms) | `test_console_shows_a_kafka_run_after_minio_is_gone`; MinIO path checked against an S3-compatible test server |
| The cohort view used the first 2M rows (the first hours of a 2-week dataset); the funnel said "% of previous" for a rate of clicks | time-ordered file + a row prefix; contact doesn't require a bookmark | whole time range with hash-sampled users, daily periods; each rate names its denominator | console tests |
| Rolling evaluation's windows w0 and w1 had the same test day | quantile shifts of 0.05 get floored to whole days on a 2-week dataset | shift every cutoff by whole days; refuse duplicate test days | `test_rolling_windows_get_distinct_test_days` (not re-run on OLX) |
| `job_age_days` drift (PSI 2.29) next to `retrain_required: False` looked like a bug | job age is measured as of each cutoff, so it shifts by construction | reported separately as expected shift, not counted toward retraining | `retrain_flag.json` |
| GPU benchmark: `torch_cpu` crashed on the T4 | building the CUDA backend moved the shared tower to the GPU in place | one copy of the tower per backend | Colab T4 skip message |
| ONNX Runtime's TensorRT provider didn't activate on the T4 (native TensorRT did) | **not confirmed**; most likely the pip TensorRT (11.5) doesn't match what onnxruntime-gpu 1.32 loads | not fixed; native TensorRT numbers are reported, the ORT-TRT row is missing | `skipped` in `gpu_benchmark.json` |
| Hand-labeling the 72 synthetic investigator incidents | every incident was decided by three mechanical rules, so human labels would only confirm that the rules match the generator | stopped after 13 (not reported); added 24 hard incidents with no generator label for people who didn't build the project | `labeling/GUIDE.md` |
| The number checker accepted "999.9%" | it checks that each number exists in the evidence table (1000 was there), not that it's attached to the right metric | documented limitation | `test_investigator_eval_reports_real_llm_rejections` |

## Section 11 items

| Initial limitation | Done | Validation | Status |
|---|---|---|---|
| Malformed events | validation + quarantine | 24-case Spark/Python parity, chaos test; the M3 run found a wrong rule (item 0) | verified; rule fixed |
| Late events | bronze + recompute; single_read exact | event-time boundary + very-late tests | verified (container) |
| Local checkpoints | refusal on loss; s3a checkpoints in the cluster profile | lost-checkpoint test | partial: host loss not tested |
| Single Kafka broker | 3-broker RF3 profile | `run_all.sh`: broker crash, leader change, network partition, MinIO pause | **verified on the M3, 4/4 reconciled, n=1 each** |
| Retention loss | offset check vs producer acks | `retention_loss.sh` | **verified on the M3** (exit 3, exact missing ranges) |
| Local Spark | standalone master + workers profile | `scaling.yaml` | not run (the stream runs Spark local mode; worker-crash scenario disabled) |
| Unequal Spark/pandas timing | same boundary, both local disk | M3, full OLX: identical output; pandas 47.8 s vs Spark 75.0 s warm | verified; pandas faster on one machine |
| Instrumentation overhead | `instrument` flag + harness | on/off runs | M3: difference not measurable at n=3 |
| In-memory quotas | Redis Lua reservations | real redis-server, 2 clients, 100 concurrent | verified |
| Ineffective agent cap callback | `holds(op)` check | direct graph invocation test | verified |
| Incomplete health checks | live / ready | Redis-down readiness + fail-closed test | verified |
| LLM evaluation bias | labeling workflow + kappa; hard set; real-LLM investigator eval (`--llm nvidia_nim`) | — | **no human labels**; not run with a real LLM |
| Short evaluation period | `rolling_eval.py` | 3 windows on OLX (M3) | ran, but 2 of 3 windows shared a test day (fixed, not re-run) |
| Unverified GPU integrations | `check_gpu_parity.py` | **Colab T4** (no A100 available) | 9/9 backends match PyTorch; ORT-TensorRT didn't activate |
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
