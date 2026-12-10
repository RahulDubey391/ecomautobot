CREATE DATABASE IF NOT EXISTS analytics;

-- 1. Raw Events destination table with Partitioning and TTL
CREATE TABLE IF NOT EXISTS analytics.events_raw
(
    tenant_id       LowCardinality(String),
    event_id        UUID,
    event_type      LowCardinality(String),
    user_id         String,
    duration_ms     UInt32,
    metadata        String,
    timestamp       DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (tenant_id, event_type, timestamp, event_id)
TTL timestamp + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- 2. Real-time Roll-up for Sub-Second Multi-Tenant Dashboarding
CREATE TABLE IF NOT EXISTS analytics.tenant_hourly_stats
(
    hour            DateTime('UTC'),
    tenant_id       LowCardinality(String),
    event_type      LowCardinality(String),
    event_count     UInt64,
    total_duration  UInt64,
    max_duration    UInt32
)
ENGINE = SummingMergeTree((event_count, total_duration))
PARTITION BY toYYYYMM(hour)
ORDER BY (tenant_id, event_type, hour);

-- 3. ClickHouse Kafka Engine Table (Ingestion Pipe)
CREATE TABLE IF NOT EXISTS analytics.events_kafka
(
    tenant_id       String,
    event_id        String,
    event_type      String,
    user_id         String,
    duration_ms     UInt32,
    metadata        String,
    timestamp       String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'telemetry_events',
         kafka_group_name = 'clickhouse_consumer_group',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 2;

-- 4. Materialized View: Kafka Engine -> Raw Partitioned Store
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.mv_events_kafka TO analytics.events_raw AS
SELECT
    tenant_id,
    toUUID(event_id) AS event_id,
    event_type,
    user_id,
    duration_ms,
    metadata,
    parseDateTime64BestEffort(timestamp, 3, 'UTC') AS timestamp
FROM analytics.events_kafka;

-- 5. Materialized View: Raw Stream -> Summing Aggregation Table
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.mv_tenant_hourly_stats TO analytics.tenant_hourly_stats AS
SELECT
    toStartOfHour(timestamp) AS hour,
    tenant_id,
    event_type,
    count() AS event_count,
    sum(duration_ms) AS total_duration,
    max(duration_ms) AS max_duration
FROM analytics.events_raw
GROUP BY tenant_id, event_type, hour;
