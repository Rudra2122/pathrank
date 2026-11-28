#!/usr/bin/env bash
# Kafka retention deletes offsets before the stream reads them. PASS = the stream refuses to continue.
set -uo pipefail
cd "$(dirname "$0")/../../.."
CFG=configs/olx_streaming_cluster.yaml; JAR=streaming/producer/target/olx-replay-producer.jar
T=job-events-retention; RUN=chaos-retention-$(date +%s)
java -jar "$JAR" --bootstrap localhost:9092 --topic $T --partitions 3 --replication 3 --recreate-topic --create-only
java -jar "$JAR" --parquet data/chaos/events.parquet --bootstrap localhost:9092 --topic $T --limit 200000 --out /tmp/p.json
docker exec "$(docker compose -f deploy/docker-compose.cluster.yml ps -q kafka-1)" /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:19092 --alter --entity-type topics --entity-name $T --add-config retention.ms=1000,segment.ms=1000
sleep 90   # let the log cleaner delete the old segments
python scripts/streaming.py stream --config "$CFG" --run-id "$RUN" --set "streaming.topic=$T" "streaming.lake_prefix=chaos/$RUN" --mode benchmark \
  --expect-offsets /tmp/p.json --max-wait 300 > /tmp/retention.log 2>&1
rc=$?
if [ $rc -ne 0 ] && grep -qiE "data loss|OffsetOutOfRange|failOnDataLoss" /tmp/retention.log; then
  echo "PASS: stream failed loudly on lost offsets (rc=$rc)"
else
  echo "FAIL: rc=$rc; the stream did not detect the deleted offsets"; exit 1
fi
