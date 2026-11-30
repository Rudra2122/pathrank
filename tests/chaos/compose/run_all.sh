#!/usr/bin/env bash
# Container-level failure injection (needs Docker + the producer jar). NOT run in this repo's CI
# yet and NOT executed when these scripts were written (no container registry access there):
# treat every scenario as unverified until you run it and keep its evidence directory.
#
#   docker compose -f deploy/docker-compose.cluster.yml up -d --wait
#   bash tests/chaos/compose/run_all.sh            # evidence -> results/chaos/<scenario>/
#
# Each scenario: replay N events with a unique run_id, inject the failure mid-run, let the
# benchmark-mode stream finish (it only stops when every ACKED offset is committed), then require
# `streaming.py reconcile` to PASS. A restart that "works" but loses or duplicates data FAILS.
set -uo pipefail
cd "$(dirname "$0")/../../.."
CFG=configs/olx_streaming_cluster.yaml
JAR=streaming/producer/target/olx-replay-producer.jar
EVENTS=${EVENTS:-data/chaos/events.parquet}
N=${N:-2000000}
PY=${PY:-python}
C="docker compose -f deploy/docker-compose.cluster.yml"
mkdir -p results/chaos data/chaos
[ -f "$EVENTS" ] || $PY scripts/streaming.py synth --config "$CFG" --n "$N" --out "$EVENTS"
pass=0; fail=0

scenario() {   # name, inject-function
  local name=$1 inject=$2 run="chaos-$1-$(date +%s)" out="results/chaos/$1"
  mkdir -p "$out"
  java -jar "$JAR" --bootstrap localhost:9092,localhost:9094,localhost:9096 --topic "job-events-$name" \
       --partitions 12 --replication 3 --min-isr 2 --recreate-topic --create-only
  java -jar "$JAR" --parquet "$EVENTS" --bootstrap localhost:9092,localhost:9094,localhost:9096 \
       --topic "job-events-$name" --rate 40000 --replay-run-id "$run" --out "$out/producer.json" \
       --wait-file "results/streaming/stream.$run.ready" > "$out/producer.log" 2>&1 &
  local prod=$!
  # own lake prefix per scenario: every scenario replays the same file, so a shared lake would
  # deduplicate everything after the first scenario and nothing would actually be tested
  SPARK_MASTER=${SPARK_MASTER:-local[*]} $PY scripts/streaming.py stream --config "$CFG" --run-id "$run" \
       --set "streaming.topic=job-events-$name" "streaming.lake_prefix=chaos/$run" --mode benchmark --expect-offsets "$out/producer.json" \
       --max-wait 1800 > "$out/stream.log" 2>&1 &
  local st=$!
  sleep 25; local t_fault=$(date +%s); $inject; local t_heal=$(date +%s)
  wait $prod; echo "producer rc=$?" >> "$out/result.txt"
  wait $st;   echo "stream rc=$?"   >> "$out/result.txt"
  # v2.0 wrote recovery_s = (stream finished - fault healed): that is mostly "time to drain the rest
  # of the replay", not recovery. Now, from the committed batches: resume_s = fault healed -> first
  # commit after it; max_commit_gap_s = longest pause between commits (the stall the fault caused);
  # finish_after_heal_s = the old number, kept for comparison.
  $PY - "$run" "$t_fault" "$t_heal" >> "$out/result.txt" <<'PY'
import json, sys
run, t_fault, t_heal = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
s = json.load(open(f"results/streaming/stream.{run}.json"))
c = sorted(b["commit_ms"] / 1000 for b in s["per_batch"])
after = [x for x in c if x > t_heal]
gaps = [b - a for a, b in zip(c, c[1:])]
print(f"fault_s={t_heal - t_fault}")
print(f"resume_s={round(after[0] - t_heal, 1) if after else 'none'}")
print(f"max_commit_gap_s={round(max(gaps), 1) if gaps else 'none'}")
print(f"finish_after_heal_s={round(c[-1] - t_heal, 1) if c else 'none'}")
PY
  if $PY scripts/streaming.py reconcile --config "$CFG" --run-id "$run" --events "$EVENTS" \
        --set "streaming.lake_prefix=chaos/$run" \
        --expect-offsets "$out/producer.json" > "$out/reconcile.json" 2>"$out/reconcile.log"; then
    echo "PASS $name"; pass=$((pass+1))
  else
    echo "FAIL $name (see $out)"; fail=$((fail+1))
  fi
}

kill_broker()     { $C kill kafka-2; sleep 20; $C start kafka-2; }
leader_change()   { docker exec "$($C ps -q kafka-1)" /opt/kafka/bin/kafka-leader-election.sh \
                      --bootstrap-server localhost:19092 --election-type preferred --all-topic-partitions || true; \
                    $C restart kafka-1; }
net_partition()   { local n; n=$(docker network ls --format '{{.Name}}' | grep -m1 deploy_default); \
                    docker network disconnect "$n" "$($C ps -q kafka-3)"; sleep 30; \
                    docker network connect "$n" "$($C ps -q kafka-3)"; }
minio_outage()    { $C pause minio; sleep 40; $C unpause minio; }
spark_worker_crash() { $C kill spark-worker-1; sleep 10; $C start spark-worker-1; }

scenario broker_crash kill_broker
scenario leader_change leader_change
scenario network_partition net_partition
scenario minio_outage minio_outage
# worker_crash is disabled: the stream runs Spark in local mode on the host, so killing a cluster
# worker container doesn't touch it. Re-enable once the stream runs with SPARK_MASTER=spark://...

# retention removes offsets the stream still needs -> the stream must FAIL loudly (failOnDataLoss),
# never skip silently. Expected: stream rc != 0 and the log names the lost offsets.
echo "retention scenario: see tests/chaos/compose/retention_loss.sh (expects a failure, not a pass)"
echo "passed=$pass failed=$fail"
[ "$fail" = 0 ]
