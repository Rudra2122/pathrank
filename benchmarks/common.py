"""Benchmark manifest + run helpers. Every result directory gets a manifest.json so a number can be
traced to: git commit, dirty flag, dataset checksum, hardware, OS, software versions, the full
config, the exact command, repetition index, and the raw artifacts next to it."""
from __future__ import annotations

import hashlib
import json
import os
import platform
import shlex
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _git(*a) -> str | None:
    try:
        return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True, timeout=10).stdout.strip() or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def sha256(path: str | Path, limit: int | None = None) -> str | None:
    p = Path(path)
    if not p.exists():
        return None
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while b := f.read(8 << 20):
            h.update(b)
    return h.hexdigest()


def hardware() -> dict:
    hw = {"platform": platform.platform(), "machine": platform.machine(), "processor": platform.processor(),
          "cpus": os.cpu_count(), "python": sys.version.split()[0]}
    if sys.platform == "darwin":
        for k in ("machdep.cpu.brand_string", "hw.memsize", "hw.perflevel0.physicalcpu", "hw.perflevel1.physicalcpu"):
            r = subprocess.run(["sysctl", "-n", k], capture_output=True, text=True)
            hw[k] = r.stdout.strip()
    elif Path("/proc/meminfo").exists():
        hw["mem_total"] = Path("/proc/meminfo").read_text().splitlines()[0]
    for tool, cmd in (("java", ["java", "-version"]), ("docker", ["docker", "--version"])):
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            hw[tool] = (r.stderr or r.stdout).strip().splitlines()[-1][:200]
        except (OSError, subprocess.TimeoutExpired, IndexError):
            hw[tool] = None
    try:
        import pyspark
        hw["pyspark"] = pyspark.__version__
    except ImportError:
        pass
    return hw


def manifest(out_dir: Path, experiment: str, config: dict, command: list[str], dataset: str | None, rep: int,
             extra: dict | None = None) -> dict:
    m = {"experiment": experiment, "repetition": rep, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
         "git_commit": _git("rev-parse", "HEAD"), "git_dirty": bool(_git("status", "--porcelain")),
         "dataset": dataset, "dataset_sha256": sha256(dataset) if dataset else None,
         "hardware": hardware(), "config": config, "command": " ".join(shlex.quote(c) for c in command),
         **(extra or {})}
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "manifest.json").write_text(json.dumps(m, indent=1))
    return m


def run(cmd: list[str], env: dict | None = None, log: Path | None = None, timeout: float | None = None) -> int:
    return run_measured(cmd, env, log, timeout)["rc"]


def run_measured(cmd: list[str], env: dict | None = None, log: Path | None = None, timeout: float | None = None,
                 sample_s: float = 0.5) -> dict:
    """rc, wall seconds, and CPU seconds of the whole process TREE (python driver + Spark JVM +
    anything they spawn), sampled with psutil every sample_s and summed per pid at its last sample.
    (getrusage(RUSAGE_CHILDREN) is not enough: it misses grandchildren like the JVM that the python
    driver never reaps.) Also peak summed RSS of the tree."""
    import psutil
    e = {**os.environ, **(env or {})}
    t0 = time.perf_counter()
    last: dict[int, float] = {}
    peak_rss = 0
    with open(log, "w") if log else open(os.devnull, "w") as f:
        p = subprocess.Popen(cmd, cwd=ROOT, env=e, stdout=f, stderr=subprocess.STDOUT)
        root = psutil.Process(p.pid)
        while p.poll() is None:
            rss = 0
            try:
                procs = [root, *root.children(recursive=True)]
            except psutil.NoSuchProcess:
                procs = []
            for q in procs:
                try:
                    ct = q.cpu_times()
                    last[q.pid] = ct.user + ct.system + getattr(ct, "children_user", 0) + getattr(ct, "children_system", 0)
                    rss += q.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            peak_rss = max(peak_rss, rss)
            if timeout and time.perf_counter() - t0 > timeout:
                p.kill()
            time.sleep(sample_s)
        rc = p.returncode
    return {"rc": rc, "wall_s": time.perf_counter() - t0, "cpu_s": sum(last.values()), "peak_rss_bytes": peak_rss,
            "cpu_sampling": f"psutil process tree every {sample_s}s (CPU after a process's last sample is not counted)"}
