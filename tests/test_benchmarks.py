import plistlib

import numpy as np

from benchmarks.analyze import bootstrap_ci, compare, summarize
from benchmarks.backpressure import fluid, retention_headroom
from benchmarks.power.collect_macos import parse_samples
from benchmarks.power.energy_analysis import efficiency, integrate, thermal_drift


def test_integrate_constant_and_clipped():
    t = np.arange(0, 11)
    assert integrate(t, np.full(11, 12.0)) == 120.0
    assert abs(integrate(t, np.full(11, 12.0), 2.5, 7.5) - 60.0) < 1e-9
    assert abs(integrate(t, t.astype(float)) - 50.0) < 1e-9          # linear ramp


def test_efficiency_matches_hand_calculation():
    # the reviewer's example: 12 W average, 3 W idle, 50K events/s for 10 s
    t = np.linspace(0, 10, 101)
    e = efficiency(t, np.full(101, 12.0), 500_000, 0, 10, 3.0, "soc_combined")
    assert abs(e["energy_per_event_uj"] - 240.0) < 1e-6
    assert abs(e["dynamic_energy_per_event_uj"] - 180.0) < 1e-6
    assert abs(e["events_per_s_per_w"] - 50_000 / 12) < 1e-6
    assert e["domain"] == "soc_combined"


def test_thermal_drift_detects_throttle():
    t = np.arange(0, 300)
    p = np.where(t < 150, 15.0, 11.0)
    assert thermal_drift(t, p)["relative_change"] < -0.2


def test_powermetrics_plist_parsing():
    docs = [plistlib.dumps({"processor": {"cpu_power": 4200.0, "gpu_power": 100.0, "combined_power": 4400.0},
                            "thermal_pressure": "Nominal"}) for _ in range(3)]
    rows = list(parse_samples(b"\x00".join(docs) + b"\x00<?xml trunc", t0=100.0))
    assert len(rows) == 9 and rows[0][1:] == ("cpu", 4.2, "Nominal")
    assert {r[1] for r in rows} == {"cpu", "gpu", "soc_combined"}


def test_fluid_model_matches_reported_overload():
    r = fluid(150_000, 127_900, 120)
    assert r["overloaded"] and abs(r["backlog_at_end"] - 2_652_000) < 1
    assert abs(r["drain_s"] - 2_652_000 / 127_900) < 1e-9
    assert fluid(40_000, 127_900, 120)["backlog_at_end"] == 0
    assert retention_headroom(22_100, 160, 7 * 86400, 50e9)["limit"] == "disk"


def test_stats_report_all_runs_and_ci():
    s = summarize([10, 11, 9, 10.5, 30])
    assert s["n"] == 5 and s["values"][-1] == 30 and s["median"] == 10.5 and not s["low_n"]
    lo, hi = bootstrap_ci([10, 11, 9, 10.5, 10.2])
    assert lo <= 10.2 <= hi
    c = compare([100, 101, 99, 100, 102], [80, 81, 79, 80, 82])
    assert c["significant"] and c["relative_change_median"] < -0.15
    assert not compare([100, 120, 80, 110, 90], [101, 119, 81, 111, 89])["significant"]


def test_end_to_end_schedule_interleaves_and_rotates():
    from benchmarks.run_end_to_end import schedule
    order = [p["t"] for _, p in schedule([{"t": "A"}, {"t": "B"}], 4)]
    assert order == ["A", "B", "B", "A", "A", "B", "B", "A"]          # never all-A-then-all-B


def test_analyze_groups_power_runs(tmp_path):
    import json
    from benchmarks.analyze import load_groups
    for name, e in [("power-x-10k-r1-1", 1.0), ("power-x-10k-r2-2", 2.0), ("power-y-10k-r1-3", 3.0)]:
        (tmp_path / name).mkdir()
        (tmp_path / name / "metrics.json").write_text(json.dumps({"energy_per_event_uj": e, "lag_ms": {"p95": 5}}))
    g = load_groups(tmp_path)
    assert sorted(g) == ["power-x-10k", "power-y-10k"] and len(g["power-x-10k"]) == 2
    assert g["power-y-10k"][0]["lag_ms.p95"] == 5
