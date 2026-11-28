"""Instrumentation overhead: the same file-source workload with the per-row lag histogram on vs off.

  python benchmarks/run_instrumentation.py --events data/streaming_smoke/events.parquet --reps 5

No Kafka needed (Kafka-shaped files), so it isolates the sink's own extra Spark actions. Writes
benchmarks/results/instrumentation/{on,off}/rep_k/{manifest,metrics}.json, then compares medians.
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
from benchmarks.common import ROOT, manifest, run  # noqa: E402


def one(events: str, instrument: bool, rep: int, out: Path, chunk: int, cfg: str) -> dict:
    tmp = Path(tempfile.mkdtemp(prefix="prbench-"))
    try:
        files = tmp / "kafka"
        base = [sys.executable, "scripts/streaming.py"]
        sets = ["--set", f"streaming.local_lake={tmp}/lake", f"streaming.results_dir={tmp}/results",
                f"streaming.checkpoint_dir={tmp}/ck", f"streaming.instrument={str(instrument).lower()}",
                "streaming.sink=local", f"streaming.run_id=bench{rep}"]
        assert run([*base, "kafka-files", "--config", cfg, "--events", events, "--out", str(files),
                    "--chunk", str(chunk), *sets]) == 0
        cmd = [*base, "stream", "--config", cfg, "--source", "files", "--files-dir", str(files), "--mode", "benchmark",
               "--expect-offsets", f"{files}_expected_offsets.json", "--settle", "3", *sets]
        d = out / ("on" if instrument else "off") / f"rep_{rep}"
        manifest(d, "instrumentation", {"instrument": instrument, "chunk": chunk, "config": cfg}, cmd, events, rep)
        rc = run(cmd, log=d / "stream.log")
        s = json.loads((tmp / "results" / f"stream.bench{rep}.json").read_text())
        shutil.copy(tmp / "results" / f"stream.bench{rep}.json", d / "stream.json")
        m = {"rc": rc, "accepted": s["events"], "sink_window_s": s["sink_window_s"],
             "accepted_per_s": s["accepted_per_s_in_sink_window"], "wall_s": s["wall_since_job_start_s"],
             "mean_batch_write_s": sum(b["write_s"] for b in s["per_batch"]) / max(len(s["per_batch"]), 1)}
        (d / "metrics.json").write_text(json.dumps(m, indent=1))
        return m
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--chunk", type=int, default=100_000)
    ap.add_argument("--config", default="configs/streaming_smoke.yaml")
    ap.add_argument("--out", default="benchmarks/results/instrumentation")
    a = ap.parse_args()
    out = ROOT / a.out
    res = {True: [], False: []}
    for rep in range(a.reps):                      # interleave on/off so drift hits both equally
        for inst in (rep % 2 == 0, rep % 2 != 0):
            res[inst].append(one(a.events, inst, rep, out, a.chunk, a.config))
    rep = {"on": summarize([m["mean_batch_write_s"] for m in res[True]]),
           "off": summarize([m["mean_batch_write_s"] for m in res[False]]),
           "batch_write_time_change_on_vs_off": compare([m["mean_batch_write_s"] for m in res[False]],
                                                        [m["mean_batch_write_s"] for m in res[True]])}
    (out / "report.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps(rep, indent=1))


if __name__ == "__main__":
    main()
