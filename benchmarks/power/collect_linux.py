"""Sample Intel/AMD RAPL energy counters (/sys/class/powercap) into the same CSV format.

Counters are cumulative microjoules that wrap at max_energy_range_uj; power = delta / dt.
Reading them usually needs root. Domains: package-N, core, uncore, dram (whatever exists).
"""
from __future__ import annotations

import argparse
import csv
import time
from pathlib import Path


def zones():
    for z in sorted(Path("/sys/class/powercap").glob("intel-rapl:*")):
        if (z / "energy_uj").exists():
            yield (z / "name").read_text().strip(), z


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval-ms", type=int, default=500)
    ap.add_argument("--seconds", type=float, default=60)
    a = ap.parse_args()
    zs = list(zones())
    if not zs:
        raise SystemExit("no RAPL zones readable (/sys/class/powercap); VM or permissions?")
    prev = {n: (int((z / "energy_uj").read_text()), time.time()) for n, z in zs}
    wrap = {n: int((z / "max_energy_range_uj").read_text()) for n, z in zs}
    end = time.time() + a.seconds
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "domain", "watts", "thermal_pressure"])
        while time.time() < end:
            time.sleep(a.interval_ms / 1000)
            for n, z in zs:
                e, t = int((z / "energy_uj").read_text()), time.time()
                pe, pt = prev[n]
                de = e - pe if e >= pe else e + wrap[n] - pe
                w.writerow([t, n, de / 1e6 / (t - pt), ""])
                prev[n] = (e, t)


if __name__ == "__main__":
    main()
