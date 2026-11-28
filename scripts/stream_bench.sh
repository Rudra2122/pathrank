#!/usr/bin/env bash
# End-to-end streaming benchmark: the four numbers in the README streaming table.
#
# Prereqs (see streaming/README.md):
#   make stream-up                 Kafka (KRaft) + MinIO in Docker
#   make stream-producer-build     Java producer fat jar (Maven, JDK 17+)
#   make stream-events             data/raw/olx/events.parquet from the Kaggle CSV
#
# Knobs: EVENTS (full replay file), LAG_N (events in the lag run), RATE (lag-run replay rate),
#        CFG, PY. Results land in results/streaming/*.json, then the report fills the README table.
set -euo pipefail
CFG=${CFG:-configs/olx_streaming.yaml}
EVENTS=${EVENTS:-data/raw/olx/events.parquet}
LAG_N=${LAG_N:-5000000}
LAG_EVENTS=${LAG_EVENTS:-${EVENTS%.parquet}_head${LAG_N}.parquet}
RATE=${RATE:-50000}
PARTITIONS=${PARTITIONS:-12}
PY=${PY:-python}
JAR=streaming/producer/target/olx-replay-producer.jar
OUT=results/streaming
mkdir -p "$OUT"
[ -f "$JAR" ] || { echo "missing $JAR: run make stream-producer-build"; exit 1; }
[ -f "$EVENTS" ] || { echo "missing $EVENTS: run make stream-events"; exit 1; }

# extra --set overrides for the stream job, ';'-separated (values may contain spaces: "streaming.trigger=1 second")
IFS=';' read -ra SETS <<< "${STREAM_SET:-}"
if [ -z "${SKIP_FULL_PRODUCER:-}" ]; then
echo "== 1/5 producer throughput: full replay at max rate (topic job-events-bench)"
java -jar "$JAR" --parquet "$EVENTS" --dry-run --out "$OUT/producer_dryrun.json" >/dev/null
java -jar "$JAR" --parquet "$EVENTS" --topic job-events-bench --partitions "$PARTITIONS" \
     --recreate-topic --rate 0 --out "$OUT/producer.json"
fi

echo "== 2/5 lag run: $LAG_N events at $RATE events/s, Kafka -> Spark -> MinIO"
[ -f "$LAG_EVENTS" ] || $PY scripts/streaming.py head --config "$CFG" --events "$EVENTS" --n "$LAG_N" --out "$LAG_EVENTS"
java -jar "$JAR" --topic job-events --partitions "$PARTITIONS" --recreate-topic --create-only
RUN_ID=${RUN_ID:-lag-$(date +%Y%m%d-%H%M%S)}       # unique per run: never overwrites another run
rm -f "$OUT/stream.$RUN_ID.ready" "$OUT/producer_lag.json"   # a stale summary would end the run early
# the stream starts first and waits; it stops only once every offset the producer acked is committed
java -jar "$JAR" --parquet "$LAG_EVENTS" --topic job-events --partitions "$PARTITIONS" --replay-run-id "$RUN_ID" \
     --rate "$RATE" --out "$OUT/producer_lag.json" --wait-file "$OUT/stream.$RUN_ID.ready" &
PPID_=$!
$PY scripts/streaming.py stream --config "$CFG" --run-id "$RUN_ID" --mode benchmark --producer-rate "$RATE" \
     ${SETS[@]+--set "${SETS[@]}"} \
     --expect-offsets "$OUT/producer_lag.json" --max-wait 7200 || { echo "stream run FAILED/INCOMPLETE"; exit 2; }
wait $PPID_

status=0
echo "== 3/5 stream vs batch windows, Kafka -> S3 completeness"
$PY scripts/streaming.py stream-parity --config "$CFG" --run-id "$RUN_ID" --events "$LAG_EVENTS" ${SETS[@]+--set "${SETS[@]}"} \
     --expect-offsets "$OUT/producer_lag.json" || { echo "stream parity FAILED"; status=1; }
$PY scripts/streaming.py reconcile --config "$CFG" --run-id "$RUN_ID" --events "$LAG_EVENTS" ${SETS[@]+--set "${SETS[@]}"} \
     --expect-offsets "$OUT/producer_lag.json" || { echo "reconciliation FAILED"; status=1; }
if [ -z "${SKIP_BATCH_PARITY:-}" ]; then
echo "== 4/5 Spark batch vs pandas, full events"
$PY scripts/streaming.py batch-parity --config "$CFG" --events "$EVENTS" || { echo "batch parity FAILED"; status=1; }
fi
echo "== 5/5 report"
$PY scripts/streaming.py report --config "$CFG"
exit $status
