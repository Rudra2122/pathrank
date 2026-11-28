"""Re-run the ORIGINAL v1 streaming benchmark on this machine, so "before" numbers are measured with
the same hardware and workload as "after" (the README v1 numbers came from a single earlier run).

  python benchmarks/run_v1_rerun.py --worktree ../pathrank-v1 --reps 5

Needs a git worktree of the v1.0-baseline tag (scripts/mac_validation.sh creates it) with its
producer jar built, and Kafka + MinIO up. For each repetition it runs v1's scripts/stream_bench.sh
twice: 50K/s with a 5 s trigger (lag) and 150K/s with a 1 s trigger (overload capacity, the README's
127.9K/s row). v1's own boundaries are kept (that is the point: measure v1 as it was), with CPU of the
whole process tree measured from outside.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.analyze import summarize  # noqa: E402
from benchmarks.common import ROOT, manifest, run_measured  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worktree", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--events", default="data/raw/olx/events.parquet")
    a = ap.parse_args()
    wt = Path(a.worktree).resolve()
    out = ROOT / "benchmarks" / "results" / "v1_rerun"
    ev = str((ROOT / a.events).resolve())
    runs = []
    for rep in range(a.reps):
        m = {}
        for tag, rate, trig in (("lag50k", 50000, "5 seconds"), ("overload150k", 150000, "1 second")):
            d = out / f"rep_{rep}" / tag
            env = {"EVENTS": ev, "RATE": str(rate), "LAG_N": "5000000", "CFG": "configs/olx_streaming.yaml"}
            cmd = ["bash", "-c", f"sed -i.bak 's/^  trigger: .*/  trigger: {trig}/' configs/olx_streaming.yaml && "
                                 "bash scripts/stream_bench.sh; rc=$?; mv configs/olx_streaming.yaml.bak configs/olx_streaming.yaml; exit $rc"]
            manifest(d, "v1_rerun", {"rate": rate, "trigger": trig, "worktree": str(wt)}, cmd, ev, rep)
            import os
            cwd = os.getcwd()
            os.chdir(wt)
            try:
                import benchmarks.common as bc
                old = bc.ROOT
                bc.ROOT = wt
                r = run_measured(cmd, env=env, log=d / "bench.log")
            finally:
                bc.ROOT = old
                os.chdir(cwd)
            for f in ("producer.json", "producer_lag.json", "stream.json", "stream_parity.json"):
                if (wt / "results" / "streaming" / f).exists():
                    shutil.copy(wt / "results" / "streaming" / f, d / f)
            s = json.loads((d / "stream.json").read_text()) if (d / "stream.json").exists() else {}
            pr = json.loads((d / "producer.json").read_text()) if (d / "producer.json").exists() else {}
            if tag == "lag50k":
                m.update(producer_eps=pr.get("events_per_sec"), p95_ms=(s.get("lag_ms") or {}).get("p95"),
                         cpu_s=r["cpu_s"], rc_lag=r["rc"])
            else:
                m.update(processed_rps_at_150k=s.get("rows_per_s"), rc_overload=r["rc"])
        (out / f"rep_{rep}" / "metrics.json").write_text(json.dumps(m, indent=1))
        runs.append(m)
        print(rep, m)
    keys = {k for r in runs for k, v in r.items() if isinstance(v, (int, float))}
    (out / "summary.json").write_text(json.dumps({k: summarize([r.get(k) for r in runs]) for k in keys}, indent=1))


if __name__ == "__main__":
    main()
