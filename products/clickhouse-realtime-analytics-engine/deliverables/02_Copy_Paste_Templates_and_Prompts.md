# Module 2: Ready-to-Use Templates, Configurations & DDL

This module contains copy-pasteable, production-validated templates for the ClickHouse analytical engine: server security configurations, table engines, materialized view aggregation patterns, Kafka integration pipelines, Python streaming bulk loaders, and tuning configurations.

---

## 1. Security-Hardened XML Server Configurations

### 1.1 `config.d/security.xml`
Place this configuration in `/etc/clickhouse-server/config.d/security.xml`. It enforces explicit network interfaces, disables cleartext protocols where required, sets strict memory constraints, and configures production-grade logging.

```xml
<clickhouse>
    <!-- Network & Port Bindings -->
    <listen_host>0.0.0.0</listen_host>
    <http_port>8123</http_port>
    <tcp_port>9000</tcp_port>
    <mysql_port remove="1"/>
    <postgresql_port remove="1"/>
    <interserver_http_port>9009</interserver_http_port>

    <!-- Maximum Connection Constraints -->
    <max_connections>4096</max_connections>
    <keep_alive_timeout>10</keep_alive_timeout>
    <max_concurrent_queries>200</max_concurrent_queries>

    <!-- Global Resource Allocations -->
    <!-- Max memory usage is set at 80% of host capacity (64GB reference host: ~51.2GB) -->
    <max_server_memory_usage>54975581388</max_server_memory_usage>
    <max_table_size_to_drop>107374182400</max_table_size_to_drop> <!-- 100 GB Safety Floor -->
    <max_partition_size_to_drop>53687091200</max_partition_size_to_drop> <!-- 50 GB Floor -->

    <!-- Core Engine Engine Parameters -->
    <mark_cache_size>5368709120</mark_cache_size> <!-- 5 GB Mark Cache -->
    <uncompressed_cache_size>0</uncompressed_cache_size> <!-- Avoid OS page cache pollution -->

    <!-- Structured JSON Logging to Local Storage -->
    <logger>
        <level>information</level>
        <log>/var/log/clickhouse-server/clickhouse-server.json.log</log>
        <errorlog>/var/log/clickhouse-server/clickhouse-server.err.json.log</errorlog>
        <size>1000M</size>
        <count>10</count>
        <formatter>
            <type>JSON</type>
        </formatter>
    </logger>

    <!-- Enforce ZooKeeper Session Stability -->
    <zookeeper>
        <node index="1">
            <host>zk-node-01.internal.net</host>
            <port>2181</port>
        </node>
        <node index="2">
            <host>zk-node-02.internal.net</host>
            <port>2181</port>
        </node>
        <node index="3">
            <host>zk-node-03.internal.net</host>
            <port>2181</port>
        </node>
        <session_timeout_ms>30000</session_timeout_ms>
        <operation_timeout_ms>10000</operation_timeout_ms>
        <root>/clickhouse/production_cluster</root>
    </zookeeper>

    <macros>
        <cluster>production_analytics_cluster</cluster>
        <shard>01</shard>
        <replica>replica_01</replica>
    </macros>
</clickhouse>
```

### 1.2 `users.d/profiles.xml`
Place this configuration in `/etc/clickhouse-server/users.d/profiles.xml`. It defines granular profiles: `production_etl`, `bi_readonly`, and `system_admin`, applying resource isolation and memory tracking controls.

```xml
<clickhouse>
    <profiles>
        <!-- Ingestion / ETL Engine Profile -->
        <production_etl>
            <max_memory_usage>17179869184</max_memory_usage> <!-- 16GB Limit -->
            <use_uncompressed_cache>0</use_uncompressed_cache>
            <load_balancing>in_order</load_balancing>
            <max_execution_time>600</max_execution_time>
            <throw_if_no_data_to_insert>1</throw_if_no_data_to_insert>
            <distributed_deadlock_detection>1</distributed_deadlock_detection>
            <async_insert>0</async_insert> <!-- Rely on batch generation on caller end -->
            <wait_for_async_insert>1</wait_for_async_insert>
            <optimize_on_insert>0</optimize_on_insert> <!-- Prevent manual partition compaction -->
        </production_etl>

        <!-- Fast BI / Dashboard Profile -->
        <bi_readonly>
            <readonly>2</readonly>
            <max_memory_usage>8589934592</max_memory_usage> <!-- 8GB Limit -->
            <max_execution_time>30</max_execution_time> <!-- Sub-minute timeout -->
            <priority>1</priority>
            <max_threads>8</max_threads>
            <max_network_bandwidth>104857600</max_network_bandwidth> <!-- 100 MB/s -->
            <overflow_mode>throw</overflow_mode>
            <log_queries>1</log_queries>
            <log_query_threads>1</log_query_threads>
        </bi_readonly>
    </profiles>

    <users>
        <!-- Service Account for Bulk Streaming (ETL) -->
        <etl_service_user>
            <password_sha256_hex>8c6976e5b5410415bde908bd4dee15dfb167a9c873fc4bb8a81f6f2ab448a918</password_sha256_hex> <!-- admin -->
            <networks>
                <ip>10.0.0.0/8</ip>
                <ip>172.16.0.0/12</ip>
            </networks>
            <profile>production_etl</profile>
            <quota>default</quota>
            <allow_databases>
                <database>analytics_raw</database>
                <database>analytics_mvs</database>
            </allow_databases>
        </etl_service_user>

        <!-- Read-Only Account for Grafana / Looker / Superset -->
        <bi_read_user>
            <password_sha256_hex>2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824</password_sha256_hex> <!-- hello -->
            <networks>
                <ip>10.0.0.0/8</ip>
            </networks>
            <profile>bi_readonly</profile>
            <quota>default</quota>
            <allow_databases>
                <database>analytics_mvs</database>
            </allow_databases>
        </bi_read_user>
    </users>
</clickhouse>
```

---

## 2. DDL Templates: Core Analytical Table Engines

### 2.1 Low-Level Raw Event Log Engine (`ReplacingMergeTree` with Deduplication Version)

```sql
CREATE DATABASE IF NOT EXISTS analytics_raw;

CREATE TABLE analytics_raw.user_interactions_local ON CLUSTER production_analytics_cluster
(
    event_time      DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    event_date      Date MATERIALIZED toDate(event_time),
    user_id         UInt64 CODEC(DoubleDelta, LZ4),
    session_id      UUID CODEC(T64, ZSTD(1)),
    action_type     LowCardinality(String) CODEC(ZSTD(1)),
    platform        LowCardinality(String) CODEC(ZSTD(1)),
    environment     LowCardinality(String) CODEC(ZSTD(1)),
    app_version     LowCardinality(String) CODEC(ZSTD(1)),
    payload_json    String CODEC(ZSTD(6)),
    client_ip       IPv4 CODEC(LZ4),
    mutation_ver    UInt64 CODEC(DoubleDelta, LZ4)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/user_interactions_local',
    '{replica}',
    mutation_ver
)
PARTITION BY toYYYYMM(event_date)
PRIMARY KEY (platform, action_type, user_id)
ORDER BY (platform, action_type, user_id, session_id, event_time)
SAMPLE BY user_id
SETTINGS 
    index_granularity = 8192,
    clean_deleted_rows = 'Always',
    ttl_only_drop_parts = 1;

-- Distributed Table Proxy for Cluster Wide Ingestion
CREATE TABLE analytics_raw.user_interactions_distributed ON CLUSTER production_analytics_cluster
AS analytics_raw.user_interactions_local
ENGINE = Distributed(
    production_analytics_cluster,
    analytics_raw,
    user_interactions_local,
    jumpConsistentHash(user_id, 64)
);
```

### 2.2 Financial Transactions Ledger Engine (`CollapsingMergeTree`)

```sql
CREATE DATABASE IF NOT EXISTS analytics_ledger;

CREATE TABLE analytics_ledger.wallet_balance_events_local ON CLUSTER production_analytics_cluster
(
    transaction_id    UUID,
    wallet_id         UInt64,
    currency          LowCardinality(String),
    amount_cents      Int64,
    event_timestamp   DateTime64(6, 'UTC'),
    sign              Int8 -- 1 for initial state/increase, -1 for canceling row
)
ENGINE = ReplicatedCollapsingMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/wallet_balance_events_local',
    '{replica}',
    sign
)
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (wallet_id, currency, transaction_id)
SETTINGS index_granularity = 8192;

CREATE TABLE analytics_ledger.wallet_balance_events_distributed ON CLUSTER production_analytics_cluster
AS analytics_ledger.wallet_balance_events_local
ENGINE = Distributed(
    production_analytics_cluster,
    analytics_ledger,
    wallet_balance_events_local,
    cityHash64(wallet_id)
);
```

---

## 3. High-Throughput Aggregation: Real-Time Materialized View Pipelines

Materialized views run on the local target tables during block insertion. They extract and compress aggregations before physical commit to disk.

```
                      INCOMING RAW BATCH
                              │
                              ▼
               ┌──────────────────────────────┐
               │  analytics_raw.events_local  │
               └──────────────┬───────────────┘
                              │
           ┌──────────────────┴──────────────────┐
           │ (Internal Implicit Trigger on Part) │
           ▼                                     ▼
 ┌──────────────────────┐             ┌──────────────────────┐
 │ mv_session_duration  │             │   mv_hourly_metrics  │
 └──────────┬───────────┘             └──────────┬───────────┘
            │                                    │
            ▼                                    ▼
┌───────────────────────────┐        ┌───────────────────────────┐
│ agg_session_duration_local│        │  agg_hourly_metrics_local │
│  (AggregatingMergeTree)   │        │   (SummingMergeTree)      │
└───────────────────────────┘        └───────────────────────────┘
```

### 3.1 Target Pre-Aggregated Tables

```sql
CREATE DATABASE IF NOT EXISTS analytics_mvs;

-- Hourly Aggregation Engine (SummingMergeTree)
CREATE TABLE analytics_mvs.events_hourly_summary_local ON CLUSTER production_analytics_cluster
(
    metric_hour    DateTime CODEC(DoubleDelta, LZ4),
    platform       LowCardinality(String),
    action_type    LowCardinality(String),
    total_events   UInt64,
    distinct_users UInt64,
    latency_sum    Float64
)
ENGINE = ReplicatedSummingMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/events_hourly_summary_local',
    '{replica}',
    (total_events, latency_sum)
)
PARTITION BY toYYYYMM(metric_hour)
ORDER BY (metric_hour, platform, action_type)
SETTINGS index_granularity = 8192;

-- Precise Mathematical State Engine (AggregatingMergeTree)
CREATE TABLE analytics_mvs.session_retention_aggregates_local ON CLUSTER production_analytics_cluster
(
    window_date      Date CODEC(DoubleDelta, LZ4),
    platform         LowCardinality(String),
    unique_visitors  AggregateFunction(uniqExact, UInt64),
    hll_approximated AggregateFunction(uniqHLL12, UInt64),
    duration_quant   AggregateFunction(quantilesExactWeighted(0.50, 0.95, 0.99), UInt32, UInt32)
)
ENGINE = ReplicatedAggregatingMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/session_retention_aggregates_local',
    '{replica}'
)
PARTITION BY toYYYYMM(window_date)
ORDER BY (window_date, platform)
SETTINGS index_granularity = 8192;
```

### 3.2 Materialized View Injection Logic

```sql
-- Pipeline 1: SummingMergeTree Pipeline
CREATE MATERIALIZED VIEW analytics_mvs.mv_events_hourly_summary ON CLUSTER production_analytics_cluster
TO analytics_mvs.events_hourly_summary_local
AS SELECT
    toStartOfHour(event_time) AS metric_hour,
    platform,
    action_type,
    count() AS total_events,
    0 AS distinct_users, -- Leave complex metrics to AggregateFunction tables
    sum(JSONExtractFloat(payload_json, 'duration_ms')) AS latency_sum
FROM analytics_raw.user_interactions_local
GROUP BY
    metric_hour,
    platform,
    action_type;

-- Pipeline 2: AggregatingMergeTree Pipeline with Aggregation States
CREATE MATERIALIZED VIEW analytics_mvs.mv_session_retention ON CLUSTER production_analytics_cluster
TO analytics_mvs.session_retention_aggregates_local
AS SELECT
    toDate(event_time) AS window_date,
    platform,
    uniqExactState(user_id) AS unique_visitors,
    uniqHLL12State(user_id) AS hll_approximated,
    quantilesExactWeightedState(0.50, 0.95, 0.99)(
        CAST(JSONExtractInt(payload_json, 'session_duration_s') AS UInt32),
        CAST(1 AS UInt32)
    ) AS duration_quant
FROM analytics_raw.user_interactions_local
GROUP BY
    window_date,
    platform;
```

### 3.3 Consuming Data From State Pipelines

```sql
-- Querying exact quantiles and distinct user structures
SELECT
    window_date,
    platform,
    uniqExactMerge(unique_visitors) AS real_distinct_users,
    uniqHLL12Merge(hll_approximated) AS fast_estimate_users,
    quantilesExactWeightedMerge(0.50, 0.95, 0.99)(duration_quant) AS latencies
FROM analytics_mvs.session_retention_aggregates_local
WHERE window_date >= today() - 7
GROUP BY window_date, platform
ORDER BY window_date DESC, platform ASC;
```

---

## 4. End-to-End Kafka Engine Consumer Pipeline

This ingestion pattern routes Apache Kafka streams straight to a local buffer table through internal queues.

```
┌────────────────────────────────┐
│      Apache Kafka Topic        │
└──────────────┬─────────────────┘
               │
               ▼
┌────────────────────────────────┐
│   Engine = Kafka (Stateless)   │
└──────────────┬─────────────────┘
               │
               ▼
┌────────────────────────────────┐
│   Materialized View Pipeline   │
└──────────────┬─────────────────┘
               │
               ▼
┌────────────────────────────────┐
│  Target Storage (MergeTree)   │
└────────────────────────────────┘
```

### 4.1 Step 1: Ingestion Target Storage Table
```sql
CREATE DATABASE IF NOT EXISTS analytics_streaming;

CREATE TABLE analytics_streaming.orders_target_local ON CLUSTER production_analytics_cluster
(
    order_id         UUID,
    buyer_id         UInt64,
    order_status     LowCardinality(String),
    total_amount     Decimal64(4),
    item_count       UInt16,
    ordered_at       DateTime64(3, 'UTC')
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/orders_target_local',
    '{replica}'
)
PARTITION BY toYYYYMM(ordered_at)
ORDER BY (ordered_at, buyer_id, order_id)
SETTINGS index_granularity = 8192;
```

### 4.2 Step 2: Kafka Engine Connector Configuration
```sql
CREATE TABLE analytics_streaming.orders_kafka_source ON CLUSTER production_analytics_cluster
(
    order_id     UUID,
    buyer_id     UInt64,
    order_status String,
    total_amount Decimal64(4),
    item_count   UInt16,
    ordered_at   String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-broker-01.internal.net:9092,kafka-broker-02.internal.net:9092',
    kafka_topic_list = 'ecom.transactions.order-events',
    kafka_group_name = 'clickhouse_orders_consumer_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2,
    kafka_max_block_size = 65536,
    kafka_skip_broken_messages = 100,
    kafka_auto_offset_reset = 'latest';
```

### 4.3 Step 3: Materialized View Engine Consumer
```sql
CREATE MATERIALIZED VIEW analytics_streaming.mv_orders_dispatcher ON CLUSTER production_analytics_cluster
TO analytics_streaming.orders_target_local
AS SELECT
    order_id,
    buyer_id,
    order_status,
    total_amount,
    item_count,
    parseDateTimeBestEffort(ordered_at) AS ordered_at
FROM analytics_streaming.orders_kafka_source;
```

---

## 5. High-Performance Bulk Streaming Loader (Python 3)

This script loads data into ClickHouse via its Native TCP client using `clickhouse-connect`. It includes streaming chunk generation, automatic retries with exponential backoff, and optimal micro-batch sizes.

```python
#!/usr/bin/env python3
import time
import random
import uuid
from datetime import datetime, timezone
import clickhouse_connect
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError

# Cluster Connectivity Constants
CLICKHOUSE_HOST = "clickhouse-lb.internal.net"
CLICKHOUSE_PORT = 8123  # HTTP Interface for clickhouse-connect
CLICKHOUSE_USER = "etl_service_user"
CLICKHOUSE_PASS = "admin"
CLICKHOUSE_DATABASE = "analytics_raw"
CLICKHOUSE_TARGET_TABLE = "user_interactions_local"

BATCH_SIZE = 100_000
MAX_RETRIES = 5
BASE_RETRY_INTERVAL_SECONDS = 1.0

def build_client() -> Client:
    """Instantiates the ClickHouse optimized connection pool."""
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASS,
        database=CLICKHOUSE_DATABASE,
        compress="lz4",
        connect_timeout=15,
        send_receive_timeout=300,
        settings={
            "insert_quorum": "auto",
            "insert_quorum_timeout_ms": "60000",
            "async_insert": 0,  # Explicit client-side batching
        }
    )

def generate_synthetic_event_block(row_count: int) -> list:
    """Generates a structured multi-record payload block matching the destination DDL."""
    platforms = ["web", "ios", "android", "smart_tv"]
    actions = ["click", "view", "add_to_cart", "checkout", "search"]
    environments = ["production", "staging"]
    app_versions = ["1.0.0", "1.0.4", "1.1.2", "2.0.0"]

    now = datetime.now(timezone.utc)
    records = []

    for _ in range(row_count):
        records.append([
            now,                                      # event_time
            random.randint(1_000_000, 999_999_999),   # user_id
            uuid.uuid4(),                             # session_id
            random.choice(actions),                   # action_type
            random.choice(platforms),                 # platform
            random.choice(environments),              # environment
            random.choice(app_versions),              # app_version
            '{"event_source": "synthetic_client", "duration_ms": ' + str(random.randint(1, 12000)) + '}',
            f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}",
            1                                         # mutation_ver
        ])
    return records

def stream_insert_with_retry(client: Client, column_names: list, rows: list) -> None:
    """Inserts a batch into ClickHouse with exponential backoff on transient errors."""
    delay = BASE_RETRY_INTERVAL_SECONDS
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            start_time = time.perf_counter()
            client.insert(
                table=CLICKHOUSE_TARGET_TABLE,
                data=rows,
                column_names=column_names
            )
            elapsed = time.perf_counter() - start_time
            rate = len(rows) / elapsed
            print(f"Committed {len(rows):,} rows in {elapsed:.3f}s ({rate:,.0f} rows/s)")
            return
        except (OperationalError, DatabaseError) as transient_error:
            print(f"[Attempt {attempt}/{MAX_RETRIES}] Network or Server Exception: {str(transient_error)}")
            if attempt == MAX_RETRIES:
                print("Final retry exhausted. Elevating exception to caller.")
                raise transient_error
            time.sleep(delay)
            delay *= 2.0  # Exponential Backoff

def main():
    print("Initiating streaming ETL loader pipeline...")
    client = build_client()
    columns = [
        "event_time", "user_id", "session_id", "action_type", 
        "platform", "environment", "app_version", "payload_json", 
        "client_ip", "mutation_ver"
    ]

    total_streamed = 0
    try:
        while True:
            chunk = generate_synthetic_event_block(BATCH_SIZE)
            stream_insert_with_retry(client, columns, chunk)
            total_streamed += len(chunk)
            print(f"Total rows committed to ClickHouse storage: {total_streamed:,}")
    except KeyboardInterrupt:
        print("\nShutdown signal caught. Ingestion terminated cleanly.")

if __name__ == "__main__":
    main()
```

---

## 6. S3 Cold Data Tiering (Volume Policy DDL)

To automatically move older, read-rare parts to cheaper object stores (such as AWS S3, MinIO, or Google Cloud Storage), add this storage configuration:

### 6.1 `config.d/storage_tiered.xml`
Place this configuration in `/etc/clickhouse-server/config.d/storage_tiered.xml`.

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <!-- Hot local NVMe SSD Tier -->
            <nvme_hot>
                <type>local</type>
                <path>/var/lib/clickhouse/disks/nvme_hot/</path>
            </nvme_hot>

            <!-- Warm Cold Object Storage Tier -->
            <s3_cold>
                <type>s3</type>
                <endpoint>https://s3.us-east-1.amazonaws.com/company-analytics-tier-cold/data/</endpoint>
                <access_key_id>MINIO_OR_AWS_KEY_ID_PRODUCTION</access_key_id>
                <secret_access_key>MINIO_OR_AWS_SECRET_KEY_PRODUCTION</secret_access_key>
                <metadata_path>/var/lib/clickhouse/disks/s3_cold_metadata/</metadata_path>
                <cache_enabled>1</cache_enabled>
                <cache_path>/var/lib/clickhouse/disks/s3_cold_cache/</cache_path>
                <cache_size>21474836480</cache_size> <!-- 20GB local disk read cache -->
            </s3_cold>
        </disks>

        <policies>
            <tiered_hot_cold_policy>
                <volumes>
                    <hot_nvme_volume>
                        <disk>nvme_hot</disk>
                        <max_data_part_size_bytes>10737418240</max_data_part_size_bytes>
                    </hot_nvme_volume>
                    <cold_s3_volume>
                        <disk>s3_cold</disk>
                    </cold_s3_volume>
                </volumes>
                <move_factor>0.10</move_factor> <!-- Offload to S3 when hot disk drops below 10% space free -->
            </tiered_hot_cold_policy>
        </policies>
    </storage_configuration>
</clickhouse>
```

### 6.2 Table DDL with Explicit TTL Tiering Rules

Apply the storage policy directly using the table settings. The TTL policy moves older parts automatically.

```sql
CREATE TABLE analytics_raw.hardware_telemetry_local ON CLUSTER production_analytics_cluster
(
    timestamp        DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    device_id        UUID CODEC(T64, ZSTD(1)),
    cpu_utilization  Float32 CODEC(Gorilla, ZSTD(1)),
    mem_utilization  Float32 CODEC(Gorilla, ZSTD(1)),
    thermal_celsius  Int8 CODEC(T64, ZSTD(1))
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/production_cluster/tables/{shard}/hardware_telemetry_local',
    '{replica}'
)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (device_id, timestamp)
TTL 
    timestamp + INTERVAL 14 DAY TO VOLUME 'cold_s3_volume',
    timestamp + INTERVAL 365 DAY DELETE
SETTINGS 
    storage_policy = 'tiered_hot_cold_policy',
    index_granularity = 8192;
```

---

## 7. Performance Diagnostics & Sizing Reference

Keep these diagnostic queries and best-practice rules handy during operational maintenance.

### 7.1 Real-Time System Health and Performance Queries

```sql
-- Track Real-time Ingestion Compression Efficiency across Engines
SELECT
    table,
    formatReadableSize(sum(data_compressed_bytes)) AS compressed_size,
    formatReadableSize(sum(data_uncompressed_bytes)) AS raw_size,
    round(sum(data_uncompressed_bytes) / sum(data_compressed_bytes), 2) AS compress_ratio,
    sum(rows) AS total_rows
FROM system.parts
WHERE active AND (database = 'analytics_raw' OR database = 'analytics_mvs')
GROUP BY table
ORDER BY sum(data_compressed_bytes) DESC;

-- Pinpoint Partition Merging Load & Read/Write Amplification
SELECT
    table,
    elapsed,
    progress,
    num_parts_to_merge,
    formatReadableSize(total_size_bytes_compressed) AS size_merging,
    result_part_name
FROM system.merges;

-- Identify Long-Running, Memory-Heavy Analytical Workloads
SELECT
    query_id,
    user,
    elapsed,
    formatReadableSize(memory_usage) AS current_ram,
    query
FROM system.processes
WHERE is_cancelled = 0
ORDER BY memory_usage DESC
LIMIT 10;
```

### 7.2 Production Verification Checklist

| Architectural Parameter | Validation Rule | Impact If Misconfigured |
| :--- | :--- | :--- |
| **Batch Size (Ingest)** | Minimum 50,000 to 100,000 records per block, or flush every 1–2 seconds. | "Too many parts" error (`DB::Exception: Too many parts in all data parts in table`), leading to degraded merge engine performance. |
| **`PRIMARY KEY` vs `ORDER BY`** | Keep `PRIMARY KEY` minimal (3–5 fields) to fit marks in RAM; specify larger sort keys in `ORDER BY`. | Excessive RAM usage by mark caches (`*.mrk2`), leading to unexpected query crashes. |
| **Codec Strategy** | Use `DoubleDelta` / `T64` / `Gorilla` before general compression like `ZSTD`. | 3× to 5× increase in disk I/O bottlenecks during broad scans. |
| **LowCardinality Usage** | Only use for columns with **under 100,000 unique values**. | Large string dictionary allocations that degrade insertion throughput and memory safety. |
| **S3 Volume Move Factor** | Set `move_factor` to `0.10` or higher to preserve disk headroom. | Read-only filesystem errors caused by sudden ingestion spikes that fill up hot NVMe storage before background merges can run. |
