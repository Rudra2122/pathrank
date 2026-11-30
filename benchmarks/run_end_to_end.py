"""Kafka end-to-end experiments (needs `make stream-up` + the producer jar). One entry point for the
producer-only, consumer-only (preloaded backlog), end-to-end, sustained, burst, overload/recovery
and scaling experiments in benchmarks/configs/*.yaml. Each repetition gets its own run_id, topic
data and result dir; nothing is reused between repetitions.

  python benchmarks/run_end_to_end.py benchmarks/configs/end_to_end_50k.yaml
"""
from __future__ import annotations

import argparse
import itertools
import json
import sys
import time
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.common import ROOT, manifest, run, run_measured  # noqa: E402

JAR = "streaming/producer/target/olx-replay-producer.jar"


def grid(spec: dict) -> list[dict]:
    keys = list(spec.get("matrix", {}))
    return [dict(zip(keys, v)) for v in itertools.product(*spec["matrix"].values())] if keys else [{}]


def schedule(points: list[dict], reps: int) -> list[tuple[int, dict]]:
    """Interleaved, rotated order: rep 0 runs A B C, rep 1 runs B C A, ... so thermal drift, Docker
    state and background load spread over every configuration instead of hitting whichever config
    ran last (the first version ran all repetitions of A, then all of B)."""
    return [(r, points[(r + i) % len(points)]) for r in range(reps) for i in range(len(points))]


def run_one(spec: dict, point: dict, rep: int, out: Path) -> dict:
    p = {**spec.get("fixed", {}), **point}
    run_id = f"{spec['name']}-{'-'.join(f'{k}{v}' for k, v in point.items())}-r{rep}-{int(time.time())}"
    # timestamped: rerunning an experiment adds repetitions instead of overwriting earlier ones
    d = out / ("_".join(f"{k}={v}" for k, v in point.items()) or "default") / f"rep_{rep}_{time.strftime('%Y%m%d-%H%M%S')}"
    res = ROOT / "results" / "streaming"
    env = {"RUN_ID": run_id, "RATE": str(p.get("rate", 50000)), "LAG_N": str(p.get("events", 5_000_000)),
           "PARTITIONS": str(p.get("partitions", 12)), "CFG": p.get("config", "configs/olx_streaming.yaml"),
           "SKIP_FULL_PRODUCER": "1", "SKIP_BATCH_PARITY": "1",
           "SPARK_MASTER": p.get("spark_master", "local[*]")}
    sets = [f"streaming.trigger={p.get('trigger', '5 seconds')}", f"streaming.instrument={str(p.get('instrument', True)).lower()}",
            f"streaming.metrics_port={p.get('metrics_port', 9108)}",
            *([f"streaming.topology={p['topology']}"] if "topology" in p else []),      # else the config default
            f"streaming.lake_prefix=bench/{run_id}", f"streaming.dedup_state={p.get('dedup_state', 'reread')}"]     # isolated lake: repetitions never dedup each other
    env["STREAM_SET"] = ";".join(sets)
    cmd = ["bash", "scripts/stream_bench.sh"]
    manifest(d, spec["name"], p, cmd, p.get("events_parquet", "data/raw/olx/events.parquet"), rep, {"env": env})
    meas = run_measured(cmd, env=env, log=d / "bench.log")
    wall = meas["wall_s"]
    m = {"rc": meas["rc"], "wall_s": wall, "cpu_s": meas["cpu_s"], "peak_rss_bytes": meas["peak_rss_bytes"]}
    for name in (f"stream.{run_id}.json", "producer_lag.json", f"reconciliation.{run_id}.json"):
        f = res / name
        if f.exists():
            (d / name).write_text(f.read_text())
    s = json.loads((d / f"stream.{run_id}.json").read_text()) if (d / f"stream.{run_id}.json").exists() else {}
    pr = json.loads((d / "producer_lag.json").read_text()) if (d / "producer_lag.json").exists() else {}
    rec = json.loads((d / f"reconciliation.{run_id}.json").read_text()) if (d / f"reconciliation.{run_id}.json").exists() else {}
    lag = s.get("lag_ms", {})
    m.update(status=s.get("status"), accepted=s.get("events"), p50_ms=lag.get("p50"), p95_ms=lag.get("p95"),
             p99_ms=lag.get("p99"), producer_eps=pr.get("events_per_sec"),
             # sink throughput: accepted / (first micro-batch start -> last commit)
             sink_eps=s.get("accepted_per_s_in_sink_window"),
             # whole script incl. producer start, parity and reconciliation: NOT pipeline throughput
             events_per_bench_wall_s=(s.get("events") or 0) / wall if wall else None,
             reconciled=rec.get("pass"),
             stage_share=s.get("stage_share"))
    (d / "metrics.json").write_text(json.dumps(m, indent=1))
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("spec")
    a = ap.parse_args()
    spec = yaml.safe_load(open(a.spec))
    out = ROOT / "benchmarks" / "results" / spec["name"]
    for rep, point in schedule(grid(spec), spec.get("repetitions", 5)):
        print(point, rep, run_one(spec, point, rep, out))
    run([sys.executable, "benchmarks/analyze.py", *map(str, sorted(out.glob("*")))])


if __name__ == "__main__":
    main()
