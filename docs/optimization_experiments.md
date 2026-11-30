# Optimization experiments

| Experiment | Script / config | Status | Result |
|---|---|---|---|
| Topology: three queries vs single_read (file source) | `benchmarks/run_topology.py` | container n=3 | CPU −42% [−48, −34], wall −35%, rows read −67%, accepted/s +89%; laptop pending |
| Topology over Kafka | `benchmarks/configs/topology_kafka.yaml` | not run | — |
| Trigger × rate sweep | `trigger_sweep.yaml` | not run (v1 sweep exists, one run each) | — |
| Instrumentation on/off | `run_instrumentation.py`, `instrumentation.yaml` | container n=3, inconclusive | −1% [−38, +46] |
| Partitions / workers scaling | `scaling.yaml` (cluster profile) | not run | — |
| Overload and drain | `overload_recovery.yaml` + `backpressure.py --progress` | not run | model: 2.65M backlog after 120 s, 20.7 s drain |
| Dedup look-back cost | sustained run, per-batch `stage_ms.dedup` | **M3 (v2.0): 1–5 s → 37 s per batch over the run; 237 s max in the 30-min run** | v2.1 (bounded): 30-min run, 3 reps, dedup max 3.1–3.9 s (33.7 s under CPU contention), 4.1–6.2 µs per event vs 29 µs |
| Energy per event | `power_matrix.yaml` / `run_power.py` | not run | — |
| Cold-start retrievers | `cold_start_experiment.py` | CI data only | no improvement on synthetic data |

Rules: identical workload and hardware, interleaved repetitions, a run counts only if it reconciles,
and every repetition is reported (not just the best).
