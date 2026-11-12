#!/usr/bin/env bash
# Wipes all consumer + Kafka state so the next run starts from scratch:
#   - stops the dockerized consumer and drops its named volume (RocksDB state)
#   - deletes the Kafka topics the producer/consumer use
#   - removes the local IntelliJ-run state directory
#
# Idempotent: safe to re-run, and silently skips steps whose targets don't exist.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

CONSUMER_COMPOSE="$REPO_ROOT/src/modules/kafka-consumer/docker-compose.yml"
LOCAL_STATE_DIR="$REPO_ROOT/src/modules/kafka-consumer/state"
KAFKA_CONTAINER="kafka"
TOPICS=("debezium.ucc_ind" "debezium.fds")

echo "==> Stopping consumer container and dropping its volume"
docker compose -f "$CONSUMER_COMPOSE" down -v --remove-orphans

echo "==> Deleting Kafka topics"
for topic in "${TOPICS[@]}"; do
    if docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server localhost:9092 \
            --delete --topic "$topic" 2>/dev/null; then
        echo "    deleted '$topic'"
    else
        echo "    '$topic' did not exist (or kafka not running) — skipped"
    fi
done

echo "==> Wiping local state at $LOCAL_STATE_DIR"
rm -rf "$LOCAL_STATE_DIR"
mkdir "$LOCAL_STATE_DIR"

echo "==> Done."
