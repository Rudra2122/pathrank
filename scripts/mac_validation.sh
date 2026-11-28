#!/usr/bin/env bash
# One command to produce every measurement the docs say is "not measured yet".
#   bash scripts/mac_validation.sh [phase ...]      phases: tests chaos v1 v2 cluster power ml docs   (default: all)
#
# Run on the MacBook Air M3, plugged in, other apps closed, Docker Desktop running (>= 8 GB RAM to
# Docker for the cluster phase). Every phase writes evidence under benchmarks/results/ or
# results/chaos/ and the docs are regenerated at the end. A phase that fails is reported and the
# script continues; nothing is written to the docs that the artifacts don't contain.
#
# Prereqs: Java 17, Maven, Python 3.12 venv with requirements.txt + requirements-streaming.txt,
# data/raw/olx/events.parquet (make stream-events), git tag v1.0-baseline on the ORIGINAL code.
# Rough durations: tests 25 min, chaos 15 min, v1 60 min, v2 2-3 h, cluster 45 min, power 2 h, ml 4-6 h.
set -uo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-python}
PHASES=${*:-tests chaos v1 v2 cluster power ml docs}
EV=data/raw/olx/events.parquet
HEAD5=data/raw/olx/events_head5000000.parquet
OUT=benchmarks/results
mkdir -p "$OUT/tests"
declare -a FAILED=()
phase() { echo; echo "================ $1 ================"; }
run() { echo "+ $*"; "$@" || { echo "!! failed: $*"; FAILED+=("$*"); return 1; }; }
has() { [[ " $PHASES " == *" $1 "* ]]; }

phase preflight
for t in java mvn docker git; do command -v $t >/dev/null || { echo "missing $t"; exit 1; }; done
[ -f "$EV" ] || { echo "missing $EV: run make stream-events"; exit 1; }
git rev-parse -q --verify v1.0-baseline >/dev/null || echo "WARNING: no v1.0-baseline tag; the v1 phase will be skipped (see docs/engineering_evolution.md#versioning)"
[ -f "$HEAD5" ] || $PY scripts/streaming.py head --config configs/olx_streaming.yaml --events "$EV" --n 5000000 --out "$HEAD5"
run make stream-producer-build

if has tests; then
  phase "tests (unit, integration, producer parity with the REAL jar)"
  run $PY -m pytest -q -p no:warnings tests --ignore=tests/chaos --junitxml "$OUT/tests/unit_integration.xml"
  run env PRODUCER_JAR=streaming/producer/target/olx-replay-producer.jar $PY -m pytest -q -p no:warnings tests/test_producer_parity.py --junitxml "$OUT/tests/producer_parity_real_jar.xml"
  (cd dashboard && npm ci && npm test) || FAILED+=("dashboard tests")
fi

if has chaos; then
  phase "local failure injection (Spark local, file source)"
  run $PY -m pytest -q -p no:warnings tests/chaos --junitxml "$OUT/tests/chaos_local.xml"
  run $PY benchmarks/run_observability_proof.py --events "$HEAD5" --chunk 250000 --slow-ms 2000 --overwrite
fi

if has v1 && git rev-parse -q --verify v1.0-baseline >/dev/null; then
  phase "v1 re-run (original code, same machine) = the BEFORE numbers"
  [ -d ../pathrank-v1 ] || run git worktree add ../pathrank-v1 v1.0-baseline
  (cd ../pathrank-v1 && make stream-producer-build) || FAILED+=("v1 producer build")
  run make stream-up
  run $PY benchmarks/run_v1_rerun.py --worktree ../pathrank-v1 --reps 5 --events "$EV"
fi

if has v2; then
  phase "v2 benchmarks (Kafka, dev profile) = the AFTER numbers"
  rm -rf "$OUT"/end_to_end_50k "$OUT"/overload_recovery "$OUT"/instrumentation_kafka "$OUT"/topology_kafka "$OUT"/dedup_state_kafka "$OUT"/sustained_30min
  run make stream-up
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/end_to_end_50k.yaml
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/overload_recovery.yaml
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/instrumentation.yaml
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/topology_kafka.yaml
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/dedup_state_kafka.yaml
  run $PY benchmarks/run_topology.py --events "$HEAD5" --reps 5 --out "$OUT/topology"
  run $PY benchmarks/run_instrumentation.py --events "$HEAD5" --reps 6 --out "$OUT/instrumentation"
  run $PY benchmarks/run_end_to_end.py benchmarks/configs/sustained_30min.yaml
  for t in single_read three_queries; do
    [ -f benchmarks/baselines/topology_$t.json ] || run $PY benchmarks/gate.py --baseline benchmarks/baselines/topology_$t.json \
        --candidate "$OUT/topology/$t" --write-baseline
  done
  run make stream-down
fi

if has cluster; then
  phase "cluster profile: 3 brokers RF3, Spark master+workers; broker/network/MinIO failures"
  run docker compose -f deploy/docker-compose.cluster.yml up -d --wait
  run bash tests/chaos/compose/run_all.sh
  run bash tests/chaos/compose/retention_loss.sh
  run env SPARK_MASTER=spark://localhost:7077 $PY benchmarks/run_end_to_end.py benchmarks/configs/scaling.yaml
  run docker compose -f deploy/docker-compose.cluster.yml down -v
fi

if has power; then
  phase "power (needs sudo for powermetrics)"
  run make stream-up
  for trig in "1 second" "5 seconds" "10 seconds"; do
    for rate in 25000 50000 100000; do
      for rep in 1 2 3 4 5; do
        RUN_ID="power-${trig// /}-$rate-r$rep" RATE=$rate LAG_N=5000000 SKIP_FULL_PRODUCER=1 SKIP_BATCH_PARITY=1 \
        STREAM_SET="streaming.trigger=$trig" run sudo -E $PY benchmarks/power/run_power.py --idle-s 60 --domain soc_combined \
          -- bash scripts/stream_bench.sh
      done
    done
  done
  run $PY benchmarks/analyze.py "$OUT/power"
  run make stream-down
fi

if has ml; then
  phase "ML: cold start + rolling temporal evaluation on OLX (long)"
  run $PY scripts/run_pipeline.py --config configs/olx.yaml --stages all
  run $PY scripts/cold_start_experiment.py --config configs/olx.yaml --users 10000
  run $PY scripts/rolling_eval.py --config configs/olx.yaml --windows 3
  echo "GPU: open colab_gpu.ipynb on an A100, run scripts/gpu_benchmark.py then scripts/check_gpu_parity.py <gpu_benchmark.json>"
fi

if has docs; then
  phase "regenerate evidence docs"
  run $PY scripts/build_evolution_docs.py
fi

echo
if [ ${#FAILED[@]} -eq 0 ]; then echo "ALL PHASES PASSED"; else printf 'FAILED STEPS:\n'; printf '  %s\n' "${FAILED[@]}"; exit 1; fi
