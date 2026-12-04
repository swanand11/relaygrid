#!/bin/sh
set -eu

topic=${KAFKA_OUTBOX_TOPIC:-relaygrid.events}
output=$(mktemp)
consumer_id="relaygrid-smoke-$(date +%s)"
cleanup() {
  if [ -n "${consumer_pid:-}" ]; then
    kill "$consumer_pid" 2>/dev/null || true
  fi
  rm -f "$output"
}
trap cleanup EXIT INT TERM

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic "$topic" \
  --group "$consumer_id" \
  --timeout-ms 15000 >"$output" 2>&1 &
consumer_pid=$!
sleep 2
printf 'relaygrid smoke %s\n' "$consumer_id" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic "$topic"
wait "$consumer_pid" || true
consumer_pid=
grep -F "relaygrid smoke $consumer_id" "$output"
