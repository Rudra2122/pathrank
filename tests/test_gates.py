import json

from benchmarks.gate import gate
from pathrank.agent.investigator.labeling import export, kappa, score
from scripts.check_gpu_parity import check


def test_gate_fails_on_deliberate_regression_and_passes_on_noise():
    base = {"metrics": {"cpu_s": {"values": [100, 102, 99, 101, 100], "higher_is_worse": True},
                        "accepted_per_s": {"values": [5000, 5100, 4950, 5050, 5000], "higher_is_worse": False}}}
    same = [{"cpu_s": v, "accepted_per_s": w} for v, w in zip([101, 99, 100, 102, 100], [5020, 4980, 5060, 5000, 4990])]
    assert gate(base, same)["pass"]
    slower = [{"cpu_s": v * 1.25, "accepted_per_s": w} for v, w in zip([101, 99, 100, 102, 100], [5020, 4980, 5060, 5000, 4990])]
    g = gate(base, slower)
    assert not g["pass"] and g["checks"]["cpu_s"]["status"] == "regression"
    less = [{"cpu_s": 100, "accepted_per_s": w * 0.8} for w in [5020, 4980, 5060, 5000, 4990]]
    assert gate(base, less)["checks"]["accepted_per_s"]["status"] == "regression"
    assert gate(base, [{"cpu_s": 100}])["checks"]["cpu_s"]["status"] == "insufficient_data"


def test_gpu_parity_checker():
    res = {"user_tower": {"ort_cuda": {"parity": {"max_abs_diff": 3e-6, "min_cosine": 0.9999999}},
                          "tensorrt_fp16": {"parity": {"max_abs_diff": 8e-3, "min_cosine": 0.9995}},
                          "ort_bad": {"parity": {"max_abs_diff": 0.3, "min_cosine": 0.9}}},
           "skipped": {"item_tower.tensorrt": "no GPU"}}
    r = check(res)
    assert len(r["validated"]) == 2 and r["failed"][0]["backend"] == "user_tower.ort_bad"
    assert r["not_validated"] == ["item_tower.tensorrt"]


def test_labeling_export_hides_answers_and_scores_humans(tmp_path):
    out = tmp_path / "incidents.json"
    n = export(out, None)
    blob = out.read_text()
    assert n == 72 and "hypothesis" not in blob and '"label"' not in blob
    inc = json.loads(blob)["incidents"]
    key = json.loads((tmp_path / ".answer_key_do_not_open.json").read_text())
    from pathrank.agent.investigator.eval import KINDS
    truth = {"missing_telemetry": "insufficient_evidence", "malicious_input": "storage_slowdown", "llm_failure": "storage_slowdown"}
    lab = tmp_path / "labels_a.csv"
    lab.write_text("incident_id,label\n" + "\n".join(
        f"{r['incident_id']},{truth.get(KINDS[key[r['incident_id']] // 6], KINDS[key[r['incident_id']] // 6])}" for r in inc))
    s = score(out, [lab], None)
    assert s["labelers"]["labels_a"]["accuracy"] == 1.0 and s["labelers"]["labels_a"]["scored"] == 72
    assert kappa({"a": "x", "b": "y"}, {"a": "x", "b": "y"}) == 1.0
