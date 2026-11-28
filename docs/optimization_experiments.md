# Optimization experiments

| Experiment | Script / config | Status | Result |
|---|---|---|---|
| Topology: three queries vs single_read (file source) | `benchmarks/run_topology.py` | container n=3 | CPU −42% [−48, −34], wall −35%, rows read −67%, accepted/s +89%; laptop pending |
| Topology over Kafka | `benchmarks/configs/topology_kafka.yaml` | not run | — |
| Trigger × rate sweep | `trigger_sweep.yaml` | not run (v1 sweep exists, one run each) | — |
| Instrumentation on/off | `run_instrumentation.py`, `instrumentation.yaml` | container n=3, inconclusive | −1% [−38, +46] |
| Partitions / workers scaling | `scaling.yaml` (cluster profile) | not run | — |
| Overload and drain | `overload_recovery.yaml` + `backpressure.py --progress` | not run | model: 2.65M backlog after 120 s, 20.7 s drain |
| Dedup horizon cost | `--set streaming.dedup_horizon_s=…` | not run as a sweep | dedup = 51% of sink time at 2 days (container) |
| Energy per event | `power_matrix.yaml` / `run_power.py` | not run | — |
| Cold-start retrievers | `cold_start_experiment.py` | CI data only | no improvement on synthetic data |

Rules: identical workload and hardware, interleaved repetitions, a run counts only if it reconciles,
and every repetition is reported (not just the best).
