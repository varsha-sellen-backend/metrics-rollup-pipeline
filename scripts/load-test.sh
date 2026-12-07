#!/usr/bin/env bash
# Runs the simulator at a given rate against an aggregator that is already running
# (docker compose up -d, then java -jar target/*.jar), and samples progress every 5 seconds.
#
# Usage: scripts/load-test.sh <rate> <series> <seconds>
# Lag is read from Kafka with kafka-consumer-groups (the aggregator also commits its
# offsets to Kafka after each batch, for tooling like this; the database stays the source of truth).
set -euo pipefail

RATE=${1:-5000}
SERIES=${2:-1000}
SECONDS_TO_RUN=${3:-60}
JAR=$(ls target/metrics-rollup-pipeline-*.jar | head -1)
METRICS=http://localhost:8080/actuator/prometheus

metric() {
  curl -s "$METRICS" | awk -v name="$1" '$1 ~ "^"name"({|$)" {sum += $2} END {printf "%.0f", sum}'
}

lag() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group rollup-aggregator 2>/dev/null | awk '$1 == "rollup-aggregator" && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum + 0}'
}

start_ingested=$(metric samples_ingested_total)
start_writes=$(metric rollup_write_seconds_count)
start_write_sum=$(curl -s "$METRICS" | awk '$1 == "rollup_write_seconds_sum" {print $2}')
start_time=$(date +%s)

java -jar "$JAR" --spring.profiles.active=simulator \
  --simulator.rate="$RATE" --simulator.series="$SERIES" --simulator.duration="${SECONDS_TO_RUN}s" \
  2>&1 | grep -o "Simulator done.*" &
SIM=$!

echo "time_s ingested lag"
max_lag=0
while kill -0 $SIM 2>/dev/null; do
  sleep 5
  l=$(lag); [ "$l" -gt "$max_lag" ] && max_lag=$l
  echo "$(( $(date +%s) - start_time )) $(( $(metric samples_ingested_total) - start_ingested )) $l"
done

# Wait for the aggregator to drain the backlog.
while [ "$(lag)" != "0" ]; do sleep 1; done
end_time=$(date +%s)

total=$(( $(metric samples_ingested_total) - start_ingested ))
writes=$(( $(metric rollup_write_seconds_count) - start_writes ))
write_sum=$(curl -s "$METRICS" | awk '$1 == "rollup_write_seconds_sum" {print $2}')
echo "ingested=$total wall_s=$(( end_time - start_time )) avg_ingest_rate=$(( total / (end_time - start_time) ))/s max_lag_seen=$max_lag"
awk -v n="$writes" -v a="$start_write_sum" -v b="$write_sum" -v t="$total" \
  'BEGIN {printf "batches=%d avg_batch=%.0f records avg_batch_write=%.1f ms\n", n, t / n, (b - a) / n * 1000}'
