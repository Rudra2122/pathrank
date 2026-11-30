"""Energy per committed event for one streaming configuration.

  sudo -E python benchmarks/power/run_power.py --idle-s 60 --domain soc_combined -- \
       bash scripts/stream_bench.sh            (with RUN_ID, RATE, ... in the environment)

1) idle baseline for --idle-s seconds  2) start the sampler  3) run the workload  4) N = accepted
events from the run's stream.<run_id>.json, window = first batch start .. last commit (manifests)
5) energy_analysis.efficiency() with and without the idle baseline, plus thermal drift.
Repeat (benchmarks/configs/power_matrix.yaml) and compare with analyze.py, cold vs thermally soaked.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from benchmarks.common import ROOT, manifest  # noqa: E402
from benchmarks.power.energy_analysis import efficiency, integrate, thermal_drift  # noqa: E402


def read(path: Path, domain: str):
    t, p = [], []
    with open(path) as f:
        for r in csv.DictReader(f):
            if r["domain"] == domain:
                t.append(float(r["t_s"]))
                p.append(float(r["watts"]))
    return t, p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--idle-s", type=float, default=60)
    ap.add_argument("--domain", default="soc_combined")
    ap.add_argument("--out", default="benchmarks/results/power")
    ap.add_argument("--max-s", type=float, default=3600)
    ap.add_argument("cmd", nargs=argparse.REMAINDER)
    a = ap.parse_args()
    cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
    run_id = os.environ.get("RUN_ID") or f"power-{int(time.time())}"
    os.environ["RUN_ID"] = run_id
    out = ROOT / a.out / run_id
    collector = "collect_macos.py" if sys.platform == "darwin" else "collect_linux.py"
    manifest(out, "power", {"domain": a.domain, "idle_s": a.idle_s, "collector": collector}, cmd, None, 0)
    sampler = subprocess.Popen([sys.executable, str(Path(__file__).parent / collector), "--out",
                                str(out / "power.csv"), "--seconds", str(a.idle_s + a.max_s)])
    t_idle0 = time.time()
    time.sleep(a.idle_s)
    t_idle1 = time.time()
    rc = subprocess.run(cmd, cwd=ROOT).returncode
    time.sleep(2)
    sampler.terminate()
    sampler.wait(timeout=30)
    csv_path = out / "power.csv"
    if not csv_path.exists() or csv_path.stat().st_size < 64:
        raise SystemExit(f"no power samples in {csv_path}: powermetrics did not run (sudo? macOS version?). "
                         f"workload rc={rc}")
    run_json = ROOT / "results/streaming" / f"stream.{run_id}.json"
    if rc != 0 or not run_json.exists():
        raise SystemExit(f"workload failed (rc={rc}); power samples kept in {csv_path}, no efficiency computed")
    s = json.loads(run_json.read_text())
    pb = s["per_batch"]
    start, end = (min(b["commit_ms"] - b["write_s"] * 1000 for b in pb) / 1000, max(b["commit_ms"] for b in pb) / 1000)
    t, p = read(out / "power.csv", a.domain)
    idle_w = integrate(t, p, t_idle0, t_idle1) / (t_idle1 - t_idle0)
    rep = {"rc": rc, **efficiency(t, p, s["events"], start, end, idle_w, a.domain),
           "thermal": thermal_drift([x for x in t if start <= x <= end] or t, [y for x, y in zip(t, p) if start <= x <= end] or p),
           "lag_ms": s["lag_ms"]}
    (out / "metrics.json").write_text(json.dumps(rep, indent=1))
    print(json.dumps(rep, indent=1))


if __name__ == "__main__":
    main()
