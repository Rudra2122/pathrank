"""Sample Apple Silicon power with powermetrics (needs sudo) into a CSV: t_s, domain, watts.

  sudo python benchmarks/power/collect_macos.py --out power.csv --interval-ms 500 --seconds 600

powermetrics' plist output (-f plist) has, per sample, processor.{cpu_power, gpu_power, ane_power,
combined_power} in mW on M-series chips (field availability varies by macOS version: whatever is
present is recorded, nothing is invented). thermal_pressure is recorded too.
"""
from __future__ import annotations

import argparse
import csv
import plistlib
import subprocess
import sys
import time

FIELDS = {"cpu_power": "cpu", "gpu_power": "gpu", "ane_power": "ane", "combined_power": "soc_combined"}


def parse_samples(blob: bytes, t0: float | None = None):
    """powermetrics emits NUL-separated plist documents. Yields (t_s, domain, watts, thermal_pressure)."""
    for i, doc in enumerate(x for x in blob.split(b"\x00") if x.strip()):
        try:
            d = plistlib.loads(doc.strip())
        except Exception:  # noqa: BLE001  (truncated last sample)
            continue
        ts = d.get("timestamp")
        t = ts.timestamp() if hasattr(ts, "timestamp") else (t0 or 0) + i
        proc = d.get("processor", {})
        tp = d.get("thermal_pressure")
        for k, dom in FIELDS.items():
            if k in proc:
                yield t, dom, float(proc[k]) / 1000.0, tp


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval-ms", type=int, default=500)
    ap.add_argument("--seconds", type=float, default=60)
    a = ap.parse_args()
    if sys.platform != "darwin":
        raise SystemExit("powermetrics is macOS-only; use collect_linux.py")
    n = max(1, int(a.seconds * 1000 / a.interval_ms))
    t0 = time.time()
    r = subprocess.run(["powermetrics", "--samplers", "cpu_power,gpu_power,ane_power,thermal", "-f", "plist",
                        "-i", str(a.interval_ms), "-n", str(n)], capture_output=True, check=True)
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "domain", "watts", "thermal_pressure"])
        for row in parse_samples(r.stdout, t0):
            w.writerow(row)


if __name__ == "__main__":
    main()
