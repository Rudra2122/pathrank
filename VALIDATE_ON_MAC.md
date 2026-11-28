# Validating v2 on the MacBook (step by step)

Everything the docs mark **not measured yet** comes from these steps. Run them in order.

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

## 5. GPU (Colab A100)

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
