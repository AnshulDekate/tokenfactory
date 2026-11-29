-- Metering schema. Safe to run again (everything is IF NOT EXISTS).
--
--   Kafka "usage-events" ──▶ usage_queue ──usage_mv──▶ usage_events ──▶ billing_hourly
--                             (reads Kafka)  (copies)   (stores, dedups)  (bills)
--                                  └──usage_errors_mv──▶ usage_errors (bad messages)
--
-- Prices are micro-USD per 1K tokens, copied into every event by the gateway,
-- so changing a model's price never rewrites old bills.

CREATE DATABASE IF NOT EXISTS metering;

-- 1. Real storage. ReplacingMergeTree keeps one row per sorting key, so an event
--    delivered twice (producer retry) is billed once. Duplicates are removed in
--    background merges; queries that must be exact use FINAL.
--    A retried event has the same ts, so it lands in the same hour and partition.
CREATE TABLE IF NOT EXISTS metering.usage_events
(
    request_id           String,
    tenant               LowCardinality(String),
    model                LowCardinality(String),
    prompt_tokens        UInt32,
    completion_tokens    UInt32,
    input_micros_per_1k  UInt64,
    output_micros_per_1k UInt64,
    status               UInt16,
    complete             Bool,
    duration_ms          UInt32,
    ts                   DateTime64(3, 'UTC'),
    ingested_at          DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant, toStartOfHour(ts), request_id);

-- 2. Messages that could not be parsed: kept for a week instead of blocking the queue.
CREATE TABLE IF NOT EXISTS metering.usage_errors
(
    at        DateTime DEFAULT now(),
    topic     String,
    partition UInt64,
    offset    UInt64,
    raw       String,
    error     String
)
ENGINE = MergeTree
ORDER BY at
TTL at + INTERVAL 7 DAY;

-- 3. The window into Kafka. Stores nothing: reading it consumes messages and
--    moves the consumer group's offset. Only the materialized views read it.
CREATE TABLE IF NOT EXISTS metering.usage_queue
(
    request_id           String,
    tenant               String,
    model                String,
    prompt_tokens        UInt32,
    completion_tokens    UInt32,
    input_micros_per_1k  UInt64,
    output_micros_per_1k UInt64,
    status               UInt16,
    complete             Bool,
    duration_ms          UInt32,
    ts_ms                Int64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka.tokenfactory.svc.cluster.local:9092',
    kafka_topic_list = 'usage-events',
    kafka_group_name = 'clickhouse-metering',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream'; -- bad message → _error column, not a stuck queue

-- 4. The movers. They run automatically on every batch read from Kafka.
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_mv TO metering.usage_events AS
SELECT
    request_id, tenant, model, prompt_tokens, completion_tokens,
    input_micros_per_1k, output_micros_per_1k, status, complete, duration_ms,
    fromUnixTimestamp64Milli(ts_ms, 'UTC') AS ts
FROM metering.usage_queue
WHERE length(_error) = 0 AND request_id != '';

CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_errors_mv TO metering.usage_errors AS
SELECT
    _topic AS topic, _partition AS partition, _offset AS offset,
    _raw_message AS raw,
    if(length(_error) > 0, _error, 'missing request_id') AS error
FROM metering.usage_queue
WHERE length(_error) > 0 OR request_id = '';

-- 5. The bill: cost per tenant, hour and model. FINAL removes duplicates at query
--    time, so this is exact even before background merges run.
--    Cost is summed in micro-USD × 1000 and divided once, so rounding never adds up.
CREATE VIEW IF NOT EXISTS metering.billing_hourly AS
SELECT
    tenant,
    toStartOfHour(ts) AS hour,
    model,
    count()                AS requests,
    -- (named differently from the columns, or ClickHouse would read the cost
    -- formula below as a sum of these sums)
    sum(prompt_tokens)     AS input_tokens,
    sum(completion_tokens) AS output_tokens,
    intDiv(sum(toUInt64(prompt_tokens) * input_micros_per_1k
             + toUInt64(completion_tokens) * output_micros_per_1k), 1000) AS cost_micros,
    round(cost_micros / 1e6, 6) AS cost_usd
FROM metering.usage_events FINAL
GROUP BY tenant, hour, model;
