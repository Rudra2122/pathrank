"""ADR-004 experiment: three independent queries vs single_read, identical workload.

  python benchmarks/run_topology.py --events data/raw/olx/events_head5000000.parquet --reps 5

File source (Kafka-shaped Parquet, no broker) so it isolates Spark-side work: source rows read
(sum of numInputRows over every query), CPU seconds of the whole process tree (driver + JVM),
wall time, per-stage sink time, and window correctness (reconcile must PASS for a run to count).
For the same comparison over real Kafka use benchmarks/configs/topology_kafka.yaml.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.analyze import compare, summarize  # noqa: E402
from benchmarks.common import ROOT, manifest, run_measured  # noqa: E402

METRICS = ("wall_s", "cpu_s", "source_rows_read", "accepted_per_s", "mean_batch_write_s")


def one(events: str, topology: str, rep: int, out: Path, chunk: int, cfg: str, extra: list[str]) -> dict:
    tmp = Path(tempfile.mkdtemp(prefix="prtopo-"))
    try:
        files = tmp / "kafka"
        run_id = f"{topology}-r{rep}"
        sets = ["--set", f"streaming.local_lake={tmp}/lake", f"streaming.results_dir={tmp}/results",
                f"streaming.checkpoint_dir={tmp}/ck", "streaming.sink=local", f"streaming.run_id={run_id}",
                f"streaming.topology={topology}", *extra]
        base = [sys.executable, "scripts/streaming.py"]
        assert run_measured([*base, "kafka-files", "--config", cfg, "--events", events, "--out", str(files),
                             "--chunk", str(chunk), *sets])["rc"] == 0
        cmd = [*base, "stream", "--config", cfg, "--source", "files", "--files-dir", str(files), "--mode", "benchmark",
               "--expect-offsets", f"{files}_expected_offsets.json", "--settle", "3", *sets]
        d = out / topology / f"rep_{rep}"
        manifest(d, "topology", {"topology": topology, "chunk": chunk, "config": cfg, "extra": extra}, cmd, events, rep)
        m = run_measured(cmd, log=d / "stream.log")
        rec = run_measured([*base, "reconcile", "--config", cfg, "--events", events,
                            "--expect-offsets", f"{files}_expected_offsets.json", *sets], log=d / "reconcile.log")
        s = json.loads((tmp / "results" / f"stream.{run_id}.json").read_text())
        prog = [json.loads(x) for x in (tmp / "results" / f"progress.{run_id}.jsonl").read_text().splitlines() if x]
        for name in (f"stream.{run_id}.json", f"reconciliation.{run_id}.json", f"progress.{run_id}.jsonl"):
            if (tmp / "results" / name).exists():
                shutil.copy(tmp / "results" / name, d / name)
        res = {"rc": m["rc"], "reconciled": rec["rc"] == 0, "wall_s": m["wall_s"], "cpu_s": m["cpu_s"],
               "source_rows_read": sum(p.get("input_rows") or 0 for p in prog),
               "queries": len({p["query"] for p in prog}), "accepted": s["events"],
               "accepted_per_s": s["accepted_per_s_in_sink_window"],
               "mean_batch_write_s": sum(b["write_s"] for b in s["per_batch"]) / max(len(s["per_batch"]), 1),
               "stage_share": s.get("stage_share")}
        (d / "metrics.json").write_text(json.dumps(res, indent=1))
        return res
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--chunk", type=int, default=200_000)
    ap.add_argument("--config", default="configs/streaming_smoke.yaml")
    ap.add_argument("--out", default="benchmarks/results/topology")
    ap.add_argument("--set", nargs="*", default=[])
    a = ap.parse_args()
    out = ROOT / a.out
    res = {"three_queries": [], "single_read": []}
    for rep in range(a.reps):                                   # interleaved
        order = ("three_queries", "single_read") if rep % 2 == 0 else ("single_read", "three_queries")
        for t in order:
            res[t].append(one(a.events, t, rep, out, a.chunk, a.config, a.set))
    ok = {t: [r for r in v if r["rc"] == 0 and r["reconciled"]] for t, v in res.items()}
    rep = {"runs": {t: len(v) for t, v in res.items()}, "valid_runs": {t: len(v) for t, v in ok.items()},
           "note": "a run counts only if the stream completed AND reconciliation passed",
           **{t: {k: summarize([r[k] for r in v]) for k in METRICS} for t, v in ok.items()},
           "single_vs_three": {k: compare([r[k] for r in ok["three_queries"]], [r[k] for r in ok["single_read"]])
                               for k in METRICS if len(ok["three_queries"]) > 1 and len(ok["single_read"]) > 1}}
    (out / "report.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps({k: v for k, v in rep.items() if k not in ("three_queries", "single_read")}, indent=1))


if __name__ == "__main__":
    main()
