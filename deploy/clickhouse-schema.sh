#!/usr/bin/env bash
# Create the metering tables in ClickHouse (safe to run again).
set -euo pipefail
cd "$(dirname "$0")"

kubectl -n tokenfactory exec -i clickhouse-0 -- sh -c \
  'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' \
  < clickhouse-schema.sql

kubectl -n tokenfactory exec clickhouse-0 -- sh -c \
  'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SHOW TABLES FROM metering"'
