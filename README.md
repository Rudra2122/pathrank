# PathRank — Job Recommendations and Notification Targeting

PathRank is an end-to-end, personalized job recommendation and notification system built as a multi-stage ranker: embedding-based retrieval (a two-tower deep learning model with FAISS) and a graph neural network (LightGCN), a LightGBM LambdaRank ranker with SHAP explanations, notification models for the user lifecycle (a classifier for who to notify, a regression for when), an LLM agent that writes the notification behind code-level guardrails, a Feast feature store, ONNX/Triton export, and MLOps (data validation, MLflow experiment tracking and a registry with a statistical promotion gate, drift monitoring).

It runs on **real job-board data: 65.5M events from OLX Jobs Interactions (Kaggle)**, trained on a MacBook Air M3, an NVIDIA A100 and a Tesla T4 (Google Colab). All numbers below come from the reports in `results/` and `benchmarks/results/`.

**v2 in one paragraph:** I went back over the streaming path asking "how would I know the output is wrong, and what happens when it fails?", rebuilt it around stable event ids, a commit protocol and id-level reconciliation, then ran everything on real hardware. The real runs found 25 problems, from a 50× slowdown to a data-loss case Spark's own safety check misses, and each one is written up with its root cause, fix and evidence ([findings table](docs/engineering_evolution.md#findings-from-the-laptop-cluster-and-gpu-runs-m3--colab-t4-2026-11-27-to-11-29)). Highlights are in [What I measured on real hardware](#what-i-measured-on-real-hardware-macbook-air-m3-3-broker-docker-cluster-colab-t4).

---

## Dataset

OLX Jobs Interactions: clicks, saves and contact events on a job board over two weeks of 2020. It has **no job text, user profiles or locations**, only who interacted with which job and when.

- 65.5M events → 2.57M users (≥2 interactions) × 176,644 jobs → **46.4M user-job pairs**
- Time-based split: train Feb 12–22, test Feb 23–25
- All features are computed as of a cutoff time, using only earlier data

The CareerBuilder dataset (with job text and locations) was the original target, but the competition no longer accepts downloads (Kaggle returns `403 Forbidden`). Loaders for CareerBuilder and XING are kept in `pathrank/data/`.

---

## Key results

| Metric | Full data (2.57M users) | 300K-user sample |
|---|---|---|
| Ranker NDCG@10 (popularity baseline) | **0.0169** (0.0018), **9.4×** | 0.0179 (0.0019), 9.3× |
| Ranker MAP@10 (popularity baseline) | 0.0075 (0.0008) | 0.0077 (0.0008) |
| Ranker v2 vs v1, paired bootstrap | **+10.2%**, 95% CI [+0.0005, +0.0026] | +40.2%, CI [+0.0039, +0.0064] |
| Same comparison as a simulated 50/50 A/B | p = 0.136 (not significant) | p < 0.001 |
| Two-tower recall@100 | 0.039 | 0.010 |
| LightGCN recall@100 | 0.065 | 0.080 |
| Test interactions reaching the ranker | 16.8% | 16.1% |
| Notification classifier AUC (recency baseline) | **0.865** (0.815) | 0.864 (0.815) |
| Users notified to reach 80% of next-2-day applicants | 39.2% (61% fewer sends) | 40.1% |
| Feast online lookup, p50 | 0.68 ms | 1.01 ms |
| LightGCN training, one A100 | 34.8M edges, ~47 s/epoch | 4.1M edges, ~3.8 s/epoch |

- The absolute NDCG is low because each user has ~160K open jobs and a 3-day test window; the 9.4× lift over popularity is the meaningful number.
- Experimentation: ranker v2 beats v1 on the same users at full scale, but a 50/50 A/B test on 10K users would not detect the gain (p = 0.136). An online test would need more traffic.
- The two-tower model (ID embeddings only, since there is no job text) improved 3.7× with more data.
- **Retrieval is the bottleneck:** only ~17% of test interactions reach the candidate set.

### Additional results (300K sample, `results/RESULTS_olx_300k_mac_extras.md`)

| Component | Result |
|---|---|
| Return-time regression | MAE 0.646 days vs 0.711 for a median baseline (small gain); drives send timing |
| TensorFlow/Keras two-tower | recall@100 0.016 vs 0.011 for the PyTorch tower on the same users; both close to popularity (0.009) |
| LLM agent (OpenAI gpt-4o-mini) | 50/50 messages passed guardrails on the first try, 3/3 adversarial cases caught, 3.0 s p50. Judge score 0.858 [0.825, 0.887] (self-graded, so a sanity check only) |
| Evidently drift report | 5 of 21 features flagged vs 1 by PSI; both rank `job_age_days` highest |
| Analytics report | Cohort retention, daily activity, notification targeting curve (`analytics.html`); the click → bookmark → contact funnel is in `pathrank/analytics/funnels.py` (OLX has no apply event) |

### Not measurable on this dataset

| Component | Reason |
|---|---|
| Text retrieval (NLP: sentence-transformers / TF-IDF embeddings) | No job text |
| Location popularity | No locations |
| Fairness re-rank (responsible AI: job exposure across locations and degree types) | No locations or degree data |
| Sponsored-slot rule (Python) | No ad data; now ported to Java and exercised end to end with simulated clicks in [`ads/`](ads/README.md) |
| Notification click-through | No notification logs |

---

## Streaming path: Kafka → Spark → S3

The OLX events are also replayed as a stream: a Java producer sends all 65.5M events into Kafka (KRaft, keyed by `user_id`, idempotent), Spark Structured Streaming computes hourly job popularity and user activity and writes Parquet to S3 (MinIO), and a Spark batch job recomputes the same features over the full Parquet to check them against the pandas features the models use. Details: [`streaming/README.md`](streaming/README.md).

```mermaid
flowchart LR
    P[events.parquet<br/>65.5M] --> J[Java producer] --> K[Kafka<br/>job-events] --> S[Spark Structured<br/>Streaming] --> M[(MinIO / S3<br/>bronze + features)]
    P --> B[Spark batch] --> C{parity<br/>max diff = 0?}
    P --> D[pandas AsOf] --> C
    M --> C
```

<!-- streaming-results:start -->
| Metric | Result |
|---|---|
| End-to-end lag, Kafka -> S3 (p50 / p95) | **5,067 ms / 7,483 ms** (p99 8,585 ms) at a 36,000 events/s replay, trigger 5 seconds, 65,502,201 events in 364 micro-batches (v2.1, best of 3 sustained reps; all 3 below) |
| Spark batch vs pandas, same features + data | **Spark 75.0 s (warm) vs pandas 47.8 s** (0.64x; 46,441,920 user-job pairs, Spark local[*] on 8 cores, both writing to local disk) |
| Feature parity, Spark vs pandas `AsOf` | **max diff 0** over job_pop_all, job_pop_7d, user_n_apps, user_last (2,570,548 users, 176,644 jobs, cutoff 2020-02-23 00:00:00); PASS |
| Stream vs batch windows (1 h) | max diff 0; 17,284,050 job windows + 16,874,174 user windows matched; 0 closed windows missing; PASS |
| Accounting, same run | 65,502,201 in = 65,502,201 accepted + 0 quarantined + 0 deduplicated; every acked offset committed |
<!-- streaming-results:end -->

**Lag vs trigger interval and replay rate** (first 5M events, 1 h windows, MacBook Air M3, 8 cores; `results/RESULTS_streaming_sweep.md`):

| Trigger | Replay rate | Spark processed | Lag p50 | p95 | p99 | Keeps up? |
|---|---|---|---|---|---|---|
| 5 s | 50K/s | 48.4K/s | 5.9 s | 8.7 s | 9.5 s | yes |
| 1 s | 50K/s | 49.0K/s | **1.5 s** | 4.0 s | 5.3 s | yes |
| 1 s | 150K/s | 127.9K/s | 7.2 s | 10.5 s | 11.3 s | no, backlog grows |

- **Producer:** 1.49M events/s with idempotence and `acks=all` (1.69M/s on an earlier run). Reading Parquet alone runs at 2.96M/s, so the broker is the limit, not the reader.
- **Lag:** at a load Spark can handle, lag is set by the trigger interval. Going from 5 s to 1 s cut p50 by 4×. p95 only halved, because the tail is now per-batch work (three queries plus an S3 write), not waiting for the next trigger.
- **Ceiling:** about 128K events/s on the laptop. At 150K/s, Spark batches grow (8 batches of ~625K rows) and lag climbs.
- **Spark vs pandas:** in v1 I measured Spark 2.2× slower, but Spark was writing to MinIO and pandas to local disk. With both writing locally (v2.1) pandas is still ~1.6× faster (47.8 s vs 75.0 s warm). 46M pairs fit in RAM, so pandas has no shuffle cost, while Spark local mode pays for shuffles and the JVM. The point of this check is the parity: Spark produces the same features with max diff 0, so it can take over when the data stops fitting on one box, without changing a single value.
- **Correctness (v1 claim, corrected):** stream and batch windows match exactly, and Spark matches the pandas `AsOf` features on 2.57M users. The v1 "every acked event landed in S3 once" check compared row counts and unique `(partition, offset)` pairs. That misses a replayed producer (same events, new offsets), and it can pass with one event missing and another one extra. v2 below replaces it with id-level reconciliation. I re-ran v1 on the same M3 before measuring v2: 1.5–1.84M events/s from the producer, p95 6.5–7.8 s at 50K/s and ~128K/s at 150K/s, in line with the table.

Reproduce with `make stream-bench` (MacBook Air M3, Docker Desktop, Java 17). Both parity checks also run in `make stream-smoke`, `tests/test_streaming.py` and the `streaming` CI workflow on synthetic data.

---

## v2: correctness, failure handling, telemetry

After a design review I went back through the streaming path and the API and asked, for each piece, "what happens when it fails, and how would I know the output is wrong?" This is what changed. The contract is in [`docs/guarantees.md`](docs/guarantees.md), the 44-scenario failure checklist with an honest status per row is in [`docs/failure_modes.md`](docs/failure_modes.md), and the 12 design decisions (with what I'd change and when) are in [`docs/decisions/`](docs/decisions/).

**What I changed**
- **Event identity:** every event gets `event_id = sha256(file)[:16]:row`. Java and Python build byte-identical envelopes (tested), so a replayed producer run is caught even though Kafka gives it new offsets, and two real clicks with the same payload stay two events.
- **Validation + quarantine:** each record is accepted or quarantined with one reason (12 reasons). The Spark rule and an independent Python version agree on 23 edge cases. Per batch, input = accepted + quarantined + deduplicated.
- **Commit protocol:** the sink no longer overwrites `batch_id=N`. Data goes to write-once attempt directories, one manifest per micro-batch is created exclusively, and readers only see what a manifest names. A replay after a crash compares Kafka offsets with the manifest. A lost checkpoint or a second writer raises `CommitConflict` instead of silently overwriting. I chose this over Delta/Iceberg for now because I could test every crash point; ADR-003 has the trade-off and when I'd switch.
- **Reconciliation:** source ids vs committed bronze by joins (missing, unexpected, duplicate, payload mismatch), offset continuity, and hourly windows vs an *independent* pandas implementation. I tested the checker on deliberately corrupted data (deleted, duplicated, modified, replaced, nulled), and it fails on every one.
- **Run safety:** runs are isolated by `run_id`, and `--reset` is double-guarded. Benchmark mode stops only once every acked offset is committed, and a timeout is a failed run (exit 2). Continuous mode never stops just because the producer is quiet. Late events stay in bronze and a `recompute` job fixes the windows.
- **Telemetry:** a `StreamingQueryListener`, a JVM sampler and the sink export streaming metrics to Prometheus (bounded labels, latency as histograms), and the listener writes a progress log. With the API metrics that's 37 documented metrics. I added 15 alert rules, a provisioned Grafana dashboard, and a generated [metric catalog](docs/metric_catalog.md).
- **API:** a Redis quota with reserve/commit/release (Lua-atomic). The agent's cap check is a real check now (it was `lambda u: True`). `POST /notify` requires an `Idempotency-Key` (the GET returns 410), it fails closed when Redis is down, and LLM calls get timeouts, retries, a circuit breaker and a fallback. I also added `/health/live` + `/health/ready`, metrics for every status, bounded inputs, bearer auth and a rate limit.
- **Analytics + investigator:** a read-only analytics API (exact percentiles from merged histograms, bootstrap regression checks, an honest click → bookmark → contact funnel), a React/TypeScript console, and an investigator where Python computes every number and an LLM may only reword. Any number not in the evidence gets the draft rejected.
- **Benchmarks:** a harness with a manifest per run (commit, dataset sha256, hardware, versions, exact command), ≥5 repetitions, bootstrap CIs, instrumentation on/off, and the backpressure model. Spark-vs-pandas timers now cover the same work (read → compute → write). Also power tooling (`powermetrics`/RAPL, µJ per committed event).

**Engineering scorecard: V1 → V2.** The full record per improvement (initial limitation, root cause, alternatives, results, remaining trade-offs) is in [`docs/engineering_evolution.md`](docs/engineering_evolution.md).

| Dimension | V1 | V2 | Status |
|---|---|---|---|
| Event identity | Kafka offsets | stable source ids (Java = Python bytes) | verified |
| Storage | Parquet batch overwrite | write-once attempts + exclusive manifest commits | verified (crash tests + 4 Kafka/MinIO faults on a 3-broker cluster) |
| Correctness | count + offset checks | id joins, payloads, offsets, independent window reference | verified; caught a wrong validation rule on real data |
| Recovery | checkpoint only | 4 crash points, storage error, lost checkpoint, 2nd writer, retention loss | verified; Kafka/MinIO faults n=1 each |
| Streaming topology | three independent queries | single_read (one Kafka read, additive window partials), **default since v2.1** | measured on the M3 (below) |
| Benchmarking | one run per number | manifests, interleaved reps, bootstrap CIs, must reconcile | used for every M3 number below |
| Observability | benchmark JSON + API metrics | listener metrics, per-batch stage + CPU attribution, alerts, Grafana | proof passed on the M3; Grafana found 3 of my own metric bugs |
| Analytics | static HTML | API + React console (local lake, MinIO, or the run summary) | used on M3 runs; 5 bugs found and fixed |
| AI | notification generation | evidence-checked investigator | synthetic + 2 real incidents; **no human labels** |
| Power | none | powermetrics/RAPL, µJ per committed event | measured on the M3 |
| GPU | A100 training (v1) | ONNX / TensorRT parity + latency benchmark | measured on a Colab **T4** |

### What I measured on real hardware (MacBook Air M3, 3-broker Docker cluster, Colab T4)

I wrote v2 in a container that couldn't pull Docker images, so none of the Kafka, cluster, power
or GPU code had ever run when I first wrote this section. Then I ran all of it. Most of what's
interesting below is what broke.

**v2.0 made the pipeline slower, and it took a sustained run to see why.** [M3, 50K events/s offered]

| | v1 rerun | v2.0 three_queries | v2.0 single_read |
|---|---|---|---|
| p95 Kafka → storage lag | 6.5–7.8 s | **235–426 s** | 10.5–13.8 s |
| Throughput under overload | ~128K/s | ~16.6K/s | ~106K/s median (≈83% of v1) |

v2 does a lot more per batch than v1 (validation, quarantine, cross-batch dedup, a commit
protocol), so some cost was expected, but not 50×. Two causes:
1. three_queries reads and parses Kafka three times. single_read reads it once, so it's the
   default now.
2. Cross-batch dedup re-read every committed batch from the last 2 days of event time. On a
   time-ordered replay that's *the whole run so far*, so dedup went from 1–5 s to **37 s per batch**
   over a sustained run. My first guess ("re-reading ids from MinIO is slow") had looked wrong in the
   container because those runs were too short for the growth to show.

The v2.1 fix: a duplicate carries its source row's event time (that's how `event_id` is built), so
a batch only needs the committed batches that contain *its own* event seconds. That's exact for
duplicates of any age and the work per batch no longer grows with the run (a test with 500
committed batches reads 1 manifest instead of 500).

**Before and after, the same 30-minute sustained run** [M3; the full 65.5M-event OLX file replayed at
36K events/s; v2.0 = three_queries + old dedup, v2.1 = single_read + new dedup, so two changes at once]:

| | v2.0 (2 reps) | v2.1 (3 reps) |
|---|---|---|
| finished? | 1 of 2 (the other hit the time limit at 20.8M events) | 3 of 3, all 65,502,201 events accepted |
| throughput | 15.6K/s and 5.4K/s | 34.2–36.0K/s (kept up with the 36K/s input) |
| p95 Kafka → storage lag | 50 min and 53 min | **7.5 s**, 12.5 s, 109 s |
| dedup, largest batch | 237 s and 485 s | 3.1 s, 3.9 s, 33.7 s |
| dedup cost per event | 29 µs | 4.1–6.2 µs |

The 109 s rep had a cause I could see in the per-batch CPU attribution: something outside the
pipeline was using 73–82% of the CPU near the end (21–49% in the other reps), the host was at
95–99% busy, the stream fell behind, and batches grew from ~180K rows to the 2M cap. Dedup per
*row* stayed about the same (~6.5 µs vs ~5 µs), so dedup now scales with batch size, not with how
long the run has been going, which is what the fix was for. p95 under 10 s happened in 1 rep of 3;
the median rep was 12.5 s.

**Failure tests on a 3-broker Kafka cluster** (RF 3, min ISR 2, MinIO, Spark local mode; M3, one run each):

| Fault | Result | Resume |
|---|---|---|
| Broker killed for 20 s | reconciled: 0 missing, 0 duplicate | stream kept committing; finished 145 s after the broker returned |
| Preferred leader election + broker restart | reconciled | finished 207 s after |
| One broker off the network for 30 s | reconciled | finished 213 s after; ~55K rows/s burst when the backlog arrived |
| MinIO paused 40 s | reconciled | batches stretched to ~2.3 min, then caught up; finished 130 s after |
| Kafka deletes records the stream hasn't read yet | **detected**: exit 3, `DATA LOSS ... missing [0, 9999]` per partition | — |

The "finished N s after" numbers are mostly the time to drain the rest of the replay, not recovery
time (I misnamed them `recovery_s` at first; the script now also records time-to-first-commit and
the longest commit gap). The retention test failed on the first two attempts: Spark's
`failOnDataLoss` only fires when offsets vanish under an existing checkpoint, and a fresh run just
starts at whatever's left. The stream now compares what it committed with the offsets the producer
says Kafka acknowledged.

**Energy per event** [M3, `powermetrics` SoC power, 10K events/s offered, 1M events, 3 interleaved reps each]:

| | single_read | three_queries |
|---|---|---|
| µJ per committed event (median, range) | **777** (658–789) | 932 (919–1203) |
| events/s per W | 1,287 | 1,073 |
| kept up with 10K/s? | yes (9.4–9.7K/s) | no (6.9–8.9K/s) |

About 17% less energy per event, ranges not overlapping, but n=3, so I'd call it suggestive. It's
SoC power, which includes Kafka and MinIO in Docker's VM but not the display, SSD or power supply.

**GPU: Colab T4** (I couldn't get an A100 that day; everything is labeled T4). Same OLX config as the M3 run:

| | M3 CPU | T4 | |
|---|---|---|---|
| LightGCN, 10 epochs | 4,809 s | **212 s** | 22.7× |
| Two-tower, 3 epochs | 105 s | 28 s | 3.8× |

User tower, batch 1024, T4: PyTorch FP32 1.11 ms, ONNX Runtime CUDA 0.96 ms, **TensorRT FP16
0.61 ms (1.8×, 1.67M rows/s; 2.97M rows/s at batch 4096)**. All 9 backends that ran match PyTorch
(max abs diff ≤ 0.00099, cosine ≥ 0.999999), and the exported model's top-10 lists were 100%
identical. Two things I didn't expect: at batch 1 ONNX Runtime *on the CPU* is fastest (0.10 ms vs
0.3–0.7 ms on the GPU, because launch overhead dominates a model this small), and plain PyTorch FP16
was *slower* than FP32 (0.83×); FP16 only paid off inside TensorRT's fused engine. ONNX Runtime's own
TensorRT provider didn't activate on Colab (probably a TensorRT version mismatch; not confirmed).

**ML on the M3 and the T4** (OLX, 300K users): ranker v2 NDCG@10 0.0194 (M3) / 0.0206 (T4), about
10× popularity; v2 beats v1 by +0.0075 NDCG (95% CI [0.0049, 0.0100], T4 run). Notification
classifier AUC 0.865 vs 0.815 for a recency baseline. **Cold start isn't solved:** cold users get
0.0011 vs 0.0256 for warm users, and none of the cold-start retrievers (decayed popularity,
trending, blends) beat plain popularity. OLX has no job text or profiles (100% empty descriptions in
data validation), so there's nothing to match a new user on.

**Things I'm not claiming:**
- *Investigator accuracy.* I started hand-labeling the 72 synthetic incidents and stopped after 13:
  every one is decided by three mechanical rules, so my labels would just confirm the generator. I
  added 24 hard incidents with no generator label (`labeling/GUIDE.md`); nobody has labeled them yet.
- *An LLM judge score.* The default agent backend is a template, so its judge score (0.875 with a
  zero-width CI) means nothing. v2.1 adds NVIDIA's hosted models as a backend (`NVIDIA_API_KEY`), not
  run yet.
- *That Spark is faster than pandas for the batch features.* On the M3, with both writing to local
  disk, pandas took 47.8 s and Spark 75.0 s (warm) on the full OLX file (46.4M user-job pairs), with
  identical output. Spark is here for parity with the stream, not single-machine speed.
- *Instrumentation overhead.* Not measurable at n=3 on either machine.
- *A p95 under 10 s as a stable number.* It was 7.5 s in one sustained rep, 12.5 s in another, and
  109 s in the rep where the CPU was contended. The 50K/s table above is still v2.0's (not re-run).
- *Rolling evaluation.* 0.0183 ± 0.0010 over 3 windows, but two of them had the same test day (my
  bug, fixed, not re-run).

Every bug the real runs found, with root cause and fix, is in the "Findings" table of
[`docs/engineering_evolution.md`](docs/engineering_evolution.md#findings-from-the-laptop-cluster-and-gpu-runs-m3--colab-t4-2026-11-27-to-11-29)
(25 rows). The checklist with an honest status per failure scenario is
[`docs/failure_modes.md`](docs/failure_modes.md): 32 of 44 verified, 4 of them on the cluster with n=1.

---

## Sponsored jobs (ads): Spring Boot auction + Flink CTR loop

[`ads/`](ads/README.md) adds paid job promotion on top of the ranker. A Java Spring Boot service takes a user's organic list and runs a generalized second-price auction (bid × pCTR, Thompson sampling for exploration, daily budgets, frequency caps), then blends winners in with a Java port of the `sponsored_slot` rule. Every impression and click goes to Kafka; a Flink job counts them per ad in event-time windows and writes CTRs to Redis (idempotent per window), and the auction reads them back. A click simulator replays real OLX users with a hidden per-ad CTR to check the loop actually learns. Tests: JUnit 5, Mockito, a Flink mini-cluster test, and Testcontainers (Kafka + Redis). On a MacBook Air M3 with real OLX users and simulated clicks: **27-29K auction requests/s at 5-6 ms p99**, **6.1 s p95** event-to-CTR freshness, and with budgets off the auction moved **22% -> 82%** of impressions to the best quarter of ads and lifted sponsored CTR **68%** over 200K requests ([details](ads/README.md#results-macbook-air-m3-real-olx-users-simulated-clicks)). v2 moves budgets into PostgreSQL / CockroachDB (Spring Data JPA, optimistic locking) so several ad servers can share them: two server processes, 10,000 concurrent charges against a budget that fits 5,000, **0 overspend on both databases** (CockroachDB needed about 2x the retries at 2.6x lower throughput). It also moves the server to Java 21, where virtual threads gave **+26% throughput and 22% lower p99 at 256 concurrent users** (a tie at 32, median of 3 runs), adds Spring Security JWT roles with per-advertiser isolation (**658/658** unauthorized requests rejected in a live probe, 620 of them cross-tenant), Valkey as a drop-in Redis replacement (whole loop ran unchanged, 0 errors), and a React/TypeScript advertiser console (Webpack, Jest, Playwright on Chromium and WebKit, Lighthouse 100/100/96) ([v2](ads/README.md#v2-results)).

---

## Issues found and fixed

**v2, found by running on real hardware** (25 in total, each with root cause and evidence in the
[findings table](docs/engineering_evolution.md#findings-from-the-laptop-cluster-and-gpu-runs-m3--colab-t4-2026-11-27-to-11-29)). The ones I'd talk about first:

1. **50× slower than v1.** Dedup re-read every committed batch from the last two days, which on a replay is the whole run. Fixed by matching only batches with the same event seconds: dedup cost per event 29 µs → 4–6 µs, p95 50 min → 7.5–12.5 s at 36K/s (109 s in a third rep where another program was using the CPU).
2. **Data loss Spark didn't catch.** When Kafka deleted records the stream hadn't read, `failOnDataLoss` stayed silent (fresh checkpoint). The stream now compares its committed offsets with what the producer says Kafka acknowledged and exits 3 with the exact missing ranges.
3. **A wrong validation rule.** It rejected id 0, which OLX really uses (21 events). Reconciliation caught it; a test now covers it.
4. **A benchmark that measured nothing.** Every repetition replayed the same file into one shared lake, so cross-run dedup removed everything (0 accepted). Benchmarks now get their own lake prefix.
5. **My dashboard lied twice.** p95 drawn flat at "5 min" was really the histogram's last bucket, and Kafka lag read 0 while the stream was minutes behind. Buckets now reach 1 h; lag is measured against the broker's end offsets.
6. **My power sampler lost every sample.** It buffered `powermetrics` output and wrote it at exit, but was stopped before exit. It now writes each sample as it arrives.
7. **A misnamed metric.** `recovery_s` measured "time to finish the replay", not recovery. Split into time-to-first-commit, longest commit gap, and drain time.
8. **An unfair comparison.** Spark wrote to MinIO, pandas to local disk. Same storage now (pandas still wins on one machine).
9. **Console bugs.** Cohorts were built from the first 2M rows (the first few hours of a two-week dataset); Kafka runs didn't show at all. Fixed; the console now reads a local lake, MinIO, or the run summary.
10. **A GPU benchmark crash.** Building the CUDA backend moved the shared model to the GPU in place, so the CPU backend crashed. One model copy per backend.

**v1, found by monitoring and review:**

1. **Label leak.** OLX has no posting dates, so job end dates were estimated from the last interaction, which can fall after the cutoff. This leaked into the open-job filter and the `job_days_left` feature. PSI monitoring flagged it (PSI 9.2). Fixed in `job_window` with a regression test; the leak-free model beat the leaky one (paired +0.0033 NDCG, CI [+0.0019, +0.0047]).
2. **Misleading merge metric.** Recall@100 after merging candidate sources looked worse than LightGCN alone, but the ranker sees all ~660 candidates. Added `union_candidates_recall_all` to measure the full set.
3. **Stale feature store.** The full-data config reused the 300K sample's output folder. Each config now has separate output directories.
4. **Non-reproducible sampling.** User sampling depended on pandas tie ordering, so Mac and Colab runs used different users. User IDs are now sorted before sampling.
5. **Empty column broke Evidently.** After the leak fix, `job_days_left` is always empty on OLX and Evidently rejected it. Empty columns are now dropped and listed in the report.

---

## Architecture

```mermaid
flowchart LR
    A[OLX events<br/>65.5M] --> B[Data validation<br/>22 checks]
    B --> C[Feature pipeline<br/>as-of cutoffs]
    C --> D[Feast<br/>offline + online store]
    C --> E1[LightGCN]
    C --> E2[Two-tower + FAISS]
    C --> E3[Popularity]
    E1 & E2 & E3 --> F[~660 candidates/user]
    F --> G[LightGBM LambdaRank<br/>v1 / v2]
    G --> H[Top-10 + SHAP reasons]
    C --> N[Notification model<br/>who to notify, when]
    N --> AG[LangGraph agent<br/>LLM + guardrails]
    G --> X[ONNX export<br/>Triton model repo]
    G --> R[MLflow registry<br/>paired-bootstrap gate]
    G --> M[PSI + Evidently<br/>drift monitor]
    D --> S[FastAPI<br/>/recommend /notify /features]
```

**Design notes**

- One feature implementation (`AsOf`) serves training, evaluation and the API, so training and serving cannot diverge.
- Feast offline and online values are checked against the pipeline on every run (max difference 0.0).
- A model is promoted only if its paired-bootstrap NDCG gain over the champion is above zero.
- LightGCN CPU training is deterministic (custom backward pass, enforced by a test).
- ONNX towers match PyTorch within 1.8e-7.

---

## evalwright SDK

A tracing and evaluation SDK in Python and TypeScript with one shared wire protocol (`sdk/`), used for the agent eval and API tracing. It has no runtime dependencies and includes retries, a circuit breaker and idempotent delivery; a contract test shows zero loss and zero duplicates under 30% injected failures. It surfaced two concurrency bugs in PathRank (a shared SQLite connection in Feast and a non-atomic frequency cap), both fixed. See [`sdk/README.md`](sdk/README.md).

---

## Limitations

- Interactions-only data: cold-start users score NDCG ~0.001 vs ~0.026 for users with history, and nothing I tried beat popularity for them.
- Two-week window with a ~3-day test period.
- Notification results measure targeting, not causal uplift (no randomized sends in the data).
- v2.1 was re-timed with a 30-min sustained run (3 reps); the 50K/s end-to-end and overload tables are still v2.0's. p95 under 10 s held in 1 of 3 reps (median 12.5 s).
- No human labels for the investigator yet, and the LLM backends haven't been evaluated with a real model.
- GPU numbers are from one Colab T4 session; Triton isn't benchmarked (Colab can't run Docker); the Cloud Run deploy script has not been run.
- Full list: [`docs/remaining_limitations.md`](docs/remaining_limitations.md).

## Next steps

1. Re-time v2.1 at 50K/s and under overload (the sustained run is done: dedup stays flat), and get p95 under 10 s reliably: dedup, the window partials and validation now take similar shares of each batch (26–29% each in the best rep), so there's no single stage left to fix.
2. Get the 24 hard investigator incidents labeled by two people who didn't build this, and report Cohen's kappa before any accuracy number.
3. Run the agent and the investigator against a real model (`NVIDIA_API_KEY`), with a judge model different from the writer.
4. Cold start needs content features: a dataset with job text (or OLX category metadata if I can get it).
5. Raise retrieval recall above 17%: filter already-seen jobs, allocate more LightGCN candidates.
6. Energy across rates and triggers instead of one operating point; an A100 run when one is available.

---

## Tech stack

| Area | Tools |
|---|---|
| Models | PyTorch, TensorFlow/Keras, LightGBM, scikit-learn, FAISS, SHAP |
| Data / features | pandas, PyArrow, Feast (SQLite / Redis) |
| Streaming | Kafka (KRaft), Java producer (kafka-clients, Maven), Spark Structured Streaming (PySpark 4.0), MinIO (S3A) |
| Ads | Java 17, Spring Boot 3.3, Apache Flink 1.20, Kafka, Redis, Micrometer/Prometheus, JUnit 5, Mockito, Testcontainers, k6 |
| Serving | FastAPI, ONNX Runtime, Triton, TensorRT, Prometheus |
| Experiment tracking / MLOps | MLflow, PSI + Evidently, GitHub Actions, Docker, Cloud Run (script) |
| Agent | LangGraph, OpenAI / Anthropic / NVIDIA hosted (OpenAI-compatible) APIs, evalwright |
| Hardware | MacBook Air M3, NVIDIA A100 40 GB and Tesla T4 (Colab) |

---

## Running it

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -U pip uv && uv pip install -r requirements.txt
make smoke            # full pipeline on small synthetic data
make test             # unit + end-to-end tests
```

**OLX, 300K-user sample** (Kaggle token in `~/.kaggle/access_token`; ~1.5 h on an M3):

```bash
uv pip install "kaggle>=1.8"
make olx
```

**Optional extras:**

```bash
uv pip install -r requirements-extra.txt
make tf-baseline CFG=configs/olx.yaml                                              # Keras baseline
python scripts/run_pipeline.py --config configs/olx.yaml --stages monitor,report   # Evidently report
export OPENAI_API_KEY=...          # or ANTHROPIC_API_KEY, or NVIDIA_API_KEY + NVIDIA_MODEL (build.nvidia.com)
make agent-eval CFG=configs/olx.yaml                                               # LLM agent eval
```

**Full dataset** (Colab A100, High-RAM, ~50 min):

```bash
python scripts/run_pipeline.py --config configs/olx_full.yaml --stages all
```

**Streaming path** (Docker, Java 17+, `pip install -r requirements-streaming.txt`):

```bash
make stream-up && make stream-producer-build && make stream-events
make stream-bench          # producer throughput, Kafka -> S3 lag, Spark vs pandas, parity -> README table
make stream-smoke          # no Docker: synthetic events, both parity checks + reconciliation
make chaos                 # failure injection (crash points, replays, corruption), no Docker
make chaos-kafka           # broker / network / MinIO failures against the cluster profile
bash tests/chaos/compose/retention_loss.sh   # Kafka deletes unread records -> the stream must exit 3
```

**Analytics console** (any run in `results/streaming/`, including Kafka runs after `make stream-down`):

```bash
uvicorn pathrank.analytics.api:app --port 8090 &
cd dashboard && npm install && npm run dev       # http://localhost:5173
```

**API:**

```bash
PATHRANK_CONFIG=configs/olx.yaml uvicorn pathrank.serve.app:app --port 8080
curl localhost:8080/recommend/<user_id>
```

---

## Repository layout

```
pathrank/
├── data/          OLX, XING, CareerBuilder loaders; synthetic generator
├── features/      as-of feature pipeline, leak-free job catalog
├── retrieval/     LightGCN, two-tower, popularity, FAISS
├── ranking/       LambdaRank ranker, features, SHAP
├── notify/        notification models, frequency cap
├── featurestore/  Feast definitions and online context
├── inference/     ONNX export, Triton repository
├── mlops/         data validation, registry + promotion gate
├── monitoring/    PSI + Evidently drift
├── agent/         LangGraph agent + guardrails, LLM resilience, investigator/ (evidence-backed analytics agent)
├── streaming/     identity, validation, commit-protocol sink, stream job, reconciliation, parity, report
├── telemetry/     StreamingQueryListener -> Prometheus, JVM sampler
├── analytics/     analytics API, exact percentiles, regressions, funnel, metric catalog, static report
└── serve/         FastAPI app
streaming/producer/   Java Kafka producer (Maven)
dashboard/            React + TypeScript analytics console (Vite, Vitest)
benchmarks/           manifests, repeated runs + bootstrap CIs, backpressure model, power/
docs/                 guarantees, failure modes, ADRs, metric catalog, methodology, threat model, runbook
deploy/               dev compose, 3-broker cluster profile, prod-like profile, observability/
ads/                  sponsored jobs: ads-core, Spring Boot ad-server, Flink ctr-aggregator, console (React), click sim, k6 (Maven)
configs/   tf_baseline/   results/   sdk/   tests/
```

---

**Rudra Brahmbhatt** · MS Computer Science, Texas State University · [github.com/Rudra2122](https://github.com/Rudra2122)
