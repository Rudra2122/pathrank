#!/usr/bin/env bash
# Records the stream has not read yet disappear from Kafka (what retention does). PASS = the stream
# refuses to finish and exits 3 with "DATA LOSS".
#
# Why not just set retention.ms and sleep: the broker only applies retention every
# log.retention.check.interval.ms (default 5 min), so whether anything was deleted depended on when
# the cluster was started (first cluster run: everything deleted -> 300 s timeout; second run:
# nothing deleted yet -> clean pass with nothing to detect). kafka-delete-records.sh advances the
# log start offset exactly like retention does, but deterministically, and the script checks that
# it happened before starting the stream.
#
# Spark's failOnDataLoss only fires when offsets vanish under an existing checkpoint; on a fresh run
# startingOffsets=earliest silently starts at whatever survived. So the stream compares what it
# committed with the producer's acked first/last offsets.
set -uo pipefail
cd "$(dirname "$0")/../../.."
CFG=configs/olx_streaming_cluster.yaml; JAR=streaming/producer/target/olx-replay-producer.jar
T=job-events-retention; RUN=chaos-retention-$(date +%s); DEL_BEFORE=${DEL_BEFORE:-10000}
K1=$(docker compose -f deploy/docker-compose.cluster.yml ps -q kafka-1)
kexec() { docker exec -i "$K1" "$@"; }
kbin() { kexec /opt/kafka/bin/"$@"; }
earliest() { kbin kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic $T --time -2; }

java -jar "$JAR" --bootstrap localhost:9092 --topic $T --partitions 3 --replication 3 --recreate-topic --create-only
java -jar "$JAR" --parquet data/chaos/events.parquet --bootstrap localhost:9092 --topic $T --limit 200000 --out /tmp/p.json \
  > /tmp/retention_producer.log 2>&1 || { echo "FAIL: producer"; tail -5 /tmp/retention_producer.log; exit 1; }

echo "earliest offsets before deletion:"; earliest
printf '{"version":1,"partitions":[%s]}' \
  "$(for p in 0 1 2; do printf '{"topic":"%s","partition":%d,"offset":%d}' $T $p $DEL_BEFORE; [ $p -lt 2 ] && printf ','; done)" \
  | kexec sh -c 'cat > /tmp/del.json'
kexec cat /tmp/del.json >/dev/null || { echo "FAIL: could not write the delete-records file in the broker"; exit 1; }
kbin kafka-delete-records.sh --bootstrap-server localhost:19092 --offset-json-file /tmp/del.json | tail -4
echo "earliest offsets after deletion:"; E=$(earliest); echo "$E"
if [ "$(echo "$E" | awk -F: -v d=$DEL_BEFORE 'NF==3 && $3 >= d' | wc -l | tr -d ' ')" != 3 ]; then
  echo "INCONCLUSIVE: the log start offset did not move, so there was nothing to detect"; exit 1
fi

python - <<'PY'
import json
a = json.load(open("/tmp/p.json"))
# the topic was recreated above, so every partition started at offset 0 (older producer jars
# don't write first_offsets)
a.setdefault("first_offsets", {p: 0 for p in a["last_offsets"]})
json.dump(a, open("/tmp/p.json", "w"))
PY

python scripts/streaming.py stream --config "$CFG" --run-id "$RUN" --set "streaming.topic=$T" "streaming.lake_prefix=chaos/$RUN" --mode benchmark \
  --expect-offsets /tmp/p.json --max-wait 300 > /tmp/retention.log 2>&1
rc=$?
grep -E "DATA LOSS|OffsetOutOfRange" /tmp/retention.log | tail -2 | cut -c1-400
if [ $rc -ne 0 ] && grep -qiE "data loss|OffsetOutOfRange|failOnDataLoss" /tmp/retention.log; then
  echo "PASS: stream failed loudly on lost offsets (rc=$rc)"
else
  echo "FAIL: rc=$rc; the stream did not detect the deleted offsets (log: /tmp/retention.log)"; exit 1
fi
