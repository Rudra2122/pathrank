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
import signal
import subprocess
import sys
import time

FIELDS = {"cpu_power": "cpu", "gpu_power": "gpu", "ane_power": "ane", "combined_power": "soc_combined"}


def parse_samples(blob: bytes, t0: float | None = None, t_fixed: float | None = None):
    """powermetrics emits NUL-separated plist documents. Yields (t_s, domain, watts, thermal_pressure)."""
    for i, doc in enumerate(x for x in blob.split(b"\x00") if x.strip()):
        try:
            d = plistlib.loads(doc.strip())
        except Exception:  # noqa: BLE001  (truncated last sample)
            continue
        ts = d.get("timestamp")
        t = t_fixed if t_fixed is not None else (ts.timestamp() if hasattr(ts, "timestamp") else (t0 or 0) + i)
        proc = d.get("processor", {})
        tp = d.get("thermal_pressure")
        for k, dom in FIELDS.items():
            if k in proc:
                yield t, dom, float(proc[k]) / 1000.0, tp


def _elapsed_s(doc: bytes, interval_ms: int) -> float:
    try:
        return plistlib.loads(doc.strip()).get("elapsed_ns", interval_ms * 1e6) / 1e9
    except Exception:  # noqa: BLE001
        return interval_ms / 1000


def main():
    """Streams samples to the CSV as powermetrics emits them (flushed per sample), so a SIGTERM from
    run_power.py at the end of the workload keeps everything sampled so far. (The first version
    buffered all output and wrote the CSV only when powermetrics exited; run_power.py terminates the
    sampler early, so no CSV was ever written. Found on the first M3 run.)"""
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval-ms", type=int, default=500)
    ap.add_argument("--seconds", type=float, default=60)
    a = ap.parse_args()
    if sys.platform != "darwin":
        raise SystemExit("powermetrics is macOS-only; use collect_linux.py")
    n = max(1, int(a.seconds * 1000 / a.interval_ms))
    t0 = time.time()
    proc = subprocess.Popen(["powermetrics", "--samplers", "cpu_power,gpu_power,ane_power,thermal", "-f", "plist",
                             "-i", str(a.interval_ms), "-n", str(n)], stdout=subprocess.PIPE)

    def _stop(*_):
        proc.terminate()                  # powermetrics exits -> stdout EOF -> loop below ends cleanly
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "domain", "watts", "thermal_pressure"])
        f.flush()
        buf, t_end = b"", t0
        # plist timestamps have 1 s resolution (two 500 ms samples would share one); each sample's
        # elapsed_ns is exact, so time = start + cumulative elapsed, stamped at the sample's end
        while True:
            chunk = proc.stdout.read1(1 << 16)
            if not chunk:
                break
            buf += chunk
            *docs, buf = buf.split(b"\x00")
            for doc in docs:
                t_end += _elapsed_s(doc, a.interval_ms)
                for row in parse_samples(doc, t_fixed=t_end):
                    w.writerow(row)
            f.flush()
        for row in parse_samples(buf, t_fixed=t_end + _elapsed_s(buf, a.interval_ms)):   # last one, if complete
            w.writerow(row)
    proc.wait()


if __name__ == "__main__":
    main()
