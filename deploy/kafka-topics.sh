#!/usr/bin/env bash
# Create the Kafka topics (safe to run again).
#
#   usage-events  one message per gateway request, keyed by request_id.
#                 3 partitions so ClickHouse could read in parallel; kept 7 days
#                 so a ClickHouse outage can be replayed.
set -euo pipefail

kubectl -n tokenfactory exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic usage-events \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000

kubectl -n tokenfactory exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic usage-events
