# Validating v2 on the MacBook (step by step)

Everything the docs mark **not measured yet** comes from these steps. Run them in order.

> **Status (2026-11-29):** steps 1–6 were run on my M3, the 3-broker cluster and a Colab T4 (no
> A100 was available). Results and the bugs they found: `docs/engineering_evolution.md`. The
> sustained part of the v2.1 re-timing below was run on 2026-11-30 (3 reps, ~4 h: each rep replays
> all 65.5M events); the 50K/s and overload configs and the human labels are still open.

## v2.1 re-timing (after applying fix8)

v2.1 changes the default topology and the dedup read, so the v2.0 streaming numbers no longer
describe the default. Re-time just the parts it affects (the sustained config alone is 3 reps x
~45 min; plugged in, apps closed, and don't use the Mac meanwhile: CPU contention shows up as lag):

```bash
make stream-up && sleep 30
python benchmarks/run_end_to_end.py benchmarks/configs/end_to_end_50k.yaml     # interleaved reps
python benchmarks/run_end_to_end.py benchmarks/configs/overload_recovery.yaml
python benchmarks/run_end_to_end.py benchmarks/configs/sustained_30min.yaml
# dedup per batch must stay flat over the sustained run:
python - <<'PY'
import glob, json
for f in sorted(glob.glob("benchmarks/results/sustained_30min/*/rep_*/stream.*.json")):
    b = json.load(open(f))["per_batch"]
    d = [x["stage_ms"].get("dedup", 0) / 1000 for x in b]
    print(f.split("/")[-2], "dedup s: first 5", [round(x, 1) for x in d[:5]], "last 5", [round(x, 1) for x in d[-5:]])
PY
make stream-down
```

## 1. Preserve v1, then apply v2 (in your real repo, not the zip)

```bash
cd ~/path/to/pathrank            # your git checkout of the original code
git status                       # must be clean
git tag -a v1.0-baseline -m "Original PathRank (before the v2 reliability work)"
git apply --check ~/Downloads/pathrank-v2.patch && git apply ~/Downloads/pathrank-v2.patch
git add -A && git commit -m "PathRank v2: correctness, failure handling, telemetry, analytics"
bash scripts/tag_versions.sh candidate
```

If `git apply --check` fails, your repo has changed since the zip I worked from. Apply with
`git apply --3way` and resolve the conflicts, or unzip `pathrank-v2.zip` next to your repo and copy
it over.

## 2. Tools

```bash
brew install openjdk@17 maven redis node
python3.12 -m venv .venv && source .venv/bin/activate
pip install -U pip && pip install -r requirements.txt -r requirements-streaming.txt
```

Docker Desktop: give it ≥ 8 GB RAM and ≥ 6 CPUs (the cluster phase runs 3 brokers + Spark workers).

## 3. Data

```bash
make stream-events                # data/raw/olx/events.parquet from the Kaggle CSV (needs your token)
```

## 4. Run, smallest first

```bash
bash scripts/mac_validation.sh tests chaos     # ~40 min: everything verified in the container, now on the Mac
bash scripts/mac_validation.sh v1 v2           # ~3-4 h: BEFORE (v1 tag) and AFTER (v2) on the same machine
bash scripts/mac_validation.sh cluster         # ~45 min: broker crash, leader change, partition, MinIO outage
bash scripts/mac_validation.sh power           # ~2 h, asks for sudo (powermetrics)
bash scripts/mac_validation.sh ml              # 4-6 h: OLX pipeline, cold start, rolling evaluation
bash scripts/mac_validation.sh docs            # regenerate docs/before_after_benchmarks.md from the results
```

For fair numbers: plugged in, other apps closed, Low Power Mode off, and don't use the laptop
while the `v1`, `v2` and `power` phases run.

## 5. GPU (Colab A100, or whatever GPU Colab gives you: the results record it)

Open `colab_gpu.ipynb` and run `scripts/gpu_benchmark.py`, then
`python scripts/check_gpu_parity.py <path>/gpu_benchmark.json`. Copy the JSON into
`benchmarks/results/gpu/`.

## 6. Human labels for the investigator

```bash
python -m pathrank.agent.investigator.labeling export      # labeling/incidents.json (no answers inside)
# you (and ideally a second person) fill labeling/labels_<name>.csv following labeling/GUIDE.md
python -m pathrank.agent.investigator.labeling score --labels labeling/labels_rudra.csv labeling/labels_<friend>.csv
```

## 7. Then, and only then

1. Read `docs/before_after_benchmarks.md` and `docs/failure_injection_results.md`.
2. Update the claims in `README.md` and `docs/engineering_evolution.md` from "not measured yet" to
   what the numbers say, including results that went the wrong way.
3. Run `bash scripts/tag_versions.sh validated`.
