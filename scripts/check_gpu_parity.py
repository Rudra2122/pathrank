"""Fail unless every GPU backend in gpu_benchmark.json matches PyTorch CPU numerically.

  python scripts/check_gpu_parity.py artifacts/<...>/gpu_benchmark.json

Thresholds: fp32 backends max |diff| <= 1e-4 and min cosine >= 0.99999; fp16/TensorRT max |diff|
<= 2e-2 and min cosine >= 0.999. Embedding parity is necessary but not sufficient: also run the
rank stage with TRITON_URL set and compare NDCG with the CPU result (README "Reproduction").
Backends listed under `skipped` are reported as NOT VALIDATED, never as passing.
"""
import json
import sys

FP16 = ("fp16", "tensorrt", "trt")


def check(res: dict) -> dict:
    out = {"validated": [], "failed": [], "not_validated": sorted(res.get("skipped", {}))}
    for tower in ("user_tower", "item_tower"):
        for name, row in (res.get(tower) or {}).items():
            p = row.get("parity") or {}
            loose = any(x in name for x in FP16)
            ok = p.get("max_abs_diff", 1) <= (2e-2 if loose else 1e-4) and p.get("min_cosine", 0) >= (0.999 if loose else 0.99999)
            (out["validated"] if ok else out["failed"]).append({"backend": f"{tower}.{name}", **p})
    return out


if __name__ == "__main__":
    r = check(json.load(open(sys.argv[1])))
    print(json.dumps(r, indent=1))
    sys.exit(1 if r["failed"] or not r["validated"] else 0)
