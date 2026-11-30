# Remaining limitations (after the M3, cluster and Colab T4 runs)

- **v2.1 partly re-measured:** the 30-min sustained run (36K/s, 3 reps) confirms dedup no longer
  grows with run length; p95 was 7.5 / 12.5 / 109 s (the last under CPU contention). The 50K/s
  end-to-end and overload numbers are still v2.0's.
- **Commit protocol:** check-then-write on S3A, so it's safe for one writer per run. Use Delta or
  Iceberg for more than one. No compaction of window partials.
- **Batch Spark vs pandas:** on the M3 with the full OLX file, pandas is ~1.6× faster than Spark
  (47.8 s vs 75.0 s warm), with identical output. Spark is used for parity with the stream, not
  for single-machine speed; no multi-machine run.
- **Dedup:** exact on event time; a re-stamped duplicate is caught only by reconciliation.
- **Topology:** single_read gives up failure isolation between bronze and windows. three_queries
  drops late events from windows until `recompute` runs.
- **Kafka/MinIO failures:** 4 scenarios + retention ran once each on one host (n=1, not a
  distribution of recovery times). Spark worker crash not run (the stream uses Spark local mode).
- **Cluster:** one-host Docker = multi-process, not multi-machine.
- **CPU attribution:** host-level, so it can't name the competing process.
- **Investigator:** rule-based; no human labels (the synthetic set turned out rule-decidable; the
  24-incident hard set is unlabeled); the number checker verifies values exist, not which metric
  they belong to; not evaluated with a real LLM.
- **Cold start:** not solved on OLX (no content features); nothing beat popularity.
- **Power:** one rate and trigger, n=3 per topology, SoC not wall power.
- **GPU:** measured on a Colab T4 only (no A100 was available); ORT's TensorRT provider didn't
  activate (native TensorRT did).
- **Rolling evaluation:** the OLX run had two windows on the same test day (fixed, not re-run).
- **Security:** prod-like profile validated with `docker compose config` only; analytics API has no auth.
- **Regression gate:** needs a baseline from the dedicated machine and a self-hosted runner.
