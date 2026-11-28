"""Observability proof (failure item 6): inject a known cause into a REAL run and require that the
telemetry + investigator name the affected subsystem from the run's own files.

  python benchmarks/run_observability_proof.py --events <events.parquet> [--slow-ms 2000]

Scenarios (same workload, file source, Spark local):
  baseline          nothing injected
  storage_slowdown  PATHRANK_SLOW_WRITE_MS sleeps inside the bronze write stage of every batch
  cpu_contention    os.cpu_count() busy-loop processes run alongside the job
Each incident's label is the cause *I injected*, decided before the run, not by a generator that
also produces the evidence. Partition skew and Kafka backlog need a broker: run the Kafka variant on
the laptop (tests/chaos/compose + benchmarks/configs/overload_recovery.yaml).
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.common import ROOT, manifest, run_measured  # noqa: E402


def _burn(stop_at: float):
    while time.time() < stop_at:
        pass


def one(events, name, out: Path, chunk, cfg, env=None, burn=False):
    d = out / name
    files = d / "kafka"
    sets = ["--set", f"streaming.local_lake={d}/lake", f"streaming.results_dir={out}/results",
            f"streaming.checkpoint_dir={d}/ck", "streaming.sink=local", f"streaming.run_id={name}",
            "streaming.topology=single_read"]
    base = [sys.executable, "scripts/streaming.py"]
    if not files.exists():
        run_measured([*base, "kafka-files", "--config", cfg, "--events", events, "--out", str(files), "--chunk", str(chunk), *sets])
    cmd = [*base, "stream", "--config", cfg, "--source", "files", "--files-dir", str(files), "--mode", "benchmark",
           "--expect-offsets", f"{files}_expected_offsets.json", "--settle", "3", *sets]
    manifest(d, "observability_proof", {"scenario": name, "env": env or {}, "cpu_burners": os.cpu_count() if burn else 0},
             cmd, events, 0)
    procs = []
    if burn:
        procs = [mp.Process(target=_burn, args=(time.time() + 3600,)) for _ in range(os.cpu_count() or 2)]
        [p.start() for p in procs]
    try:
            m = run_measured(cmd, env=env, log=d / "stream.log")
    finally:
        [p.terminate() for p in procs]
    if m["rc"] != 0:
        # never analyze whatever files happen to be on disk: a failed run is a failed proof
        raise SystemExit(f"scenario {name} stream exited with rc={m['rc']}; see {d / 'stream.log'}")
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--chunk", type=int, default=50_000)
    ap.add_argument("--slow-ms", type=int, default=2000)
    ap.add_argument("--config", default="configs/streaming_smoke.yaml")
    ap.add_argument("--out", default="benchmarks/results/observability_proof")
    ap.add_argument("--overwrite", action="store_true", help="delete an existing --out first")
    a = ap.parse_args()
    out = ROOT / a.out
    if out.exists():
        if not a.overwrite:
            raise SystemExit(f"{out} exists: results from another run must not be mixed in. "
                             "Use --overwrite to delete it, or a different --out.")
        import shutil
        shutil.rmtree(out)
    runs = {"baseline": one(a.events, "baseline", out, a.chunk, a.config),
            "storage_slowdown": one(a.events, "storage_slowdown", out, a.chunk, a.config,
                                    env={"PATHRANK_SLOW_WRITE_MS": str(a.slow_ms)}),
            "cpu_contention": one(a.events, "cpu_contention", out, a.chunk, a.config, burn=True)}
    from pathrank.agent.investigator.graph import investigate
    from pathrank.agent.investigator.tools import RunTelemetry
    from pathrank.analytics.queries import RunStore
    expected = {"storage_slowdown": "storage_slowdown", "cpu_contention": "cpu_contention"}
    rep = {"runs": runs, "warmup_batches_excluded": 1, "incidents": {}}
    for name, label in expected.items():
        tel = RunTelemetry(RunStore(out / "results", out / name / "lake"), "baseline", name,
                           baseline_store=RunStore(out / "results", out / "baseline" / "lake"), warmup_batches=1)
        r = investigate("Why did micro-batch time increase?", tel)
        rep["incidents"][name] = {"injected": label, "got": r["hypothesis"], "correct": r["hypothesis"] == label,
                                  "confidence": r["confidence"], "answer": r["answer"],
                                  "evidence": [{k: e.get(k) for k in ("metric", "unit", "before", "after", "pct_change",
                                                                      "significant", "regression", "n_before", "n_after")}
                                               for e in r["evidence"]],
                                  "unsupported_numbers": r["unsupported_numbers_in_answer"]}
    rep["all_correct"] = all(v["correct"] for v in rep["incidents"].values())
    (out / "report.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps({k: {"injected": v["injected"], "got": v["got"], "answer": v["answer"]}
                      for k, v in rep["incidents"].items()}, indent=1))
    sys.exit(0 if rep["all_correct"] else 1)


if __name__ == "__main__":
    main()
