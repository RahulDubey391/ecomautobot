# Module 3: Advanced Workflows, Real-World Case Studies & Pipelines

This module provides production-grade reference implementations for mission-critical ClickHouse data engineering patterns: real-time streaming telemetry ingestion at scale, transactional Change Data Capture (CDC) deduplication, hybrid data lakehouse federation with Apache Iceberg, and native Approximate Nearest Neighbor (ANN) vector similarity search.

---

## 1. Real-Time Web Telemetry Pipeline

High-throughput telemetry architectures require decoupled, zero-data-loss ingestion that isolates network spikes from analytical storage. This pattern uses the ClickHouse `Kafka` engine as an ephemeral streaming queue consumer, a `Materialized View` as a persistent stream processor, and an `AggregatingMergeTree` table as the query-optimized analytical target.

```
┌─────────────────┐      JSON Events       ┌────────────────────────┐
│  Kafka Brokers  │ ─────────────────────> │  Kafka Engine (Buffer) │
└─────────────────┘                        └────────────────────────┘
                                                       │
                                            Materialized View (Transform)
                                                       │
                                                       ▼
                                           ┌────────────────────────┐
                                           │  AggregatingMergeTree  │
                                           │    (State Aggregates)  │
                                           └────────────────────────┘
```

### 1.1 Kafka Source Table Engine

This table does not store data on disk; it acts as a managed consumer of the Kafka topic `telemetry.web.events`.

```sql
CREATE DATABASE IF NOT EXISTS telemetry;

CREATE TABLE telemetry.kafka_web_events_queue
(
    event_timestamp UInt64,
    tenant_id       UUID,
    user_id         String,
    session_id      String,
    url             String,
    device_type     LowCardinality(String),
    country_code    FixedString(2),
    duration_ms     UInt32,
    http_status     UInt16
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092',
    kafka_topic_list = 'telemetry.web.events',
    kafka_group_name = 'clickhouse_telemetry_agg_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_max_block_size = 65536,
    kafka_flush_interval_ms = 1000,
    kafka_handle_error_mode = 'stream';
```

### 1.2 Target AggregatingMergeTree Schema

To serve sub-second dashboard queries across billions of rows, compute metric states (quantiles, exact uniques) incrementally at insertion time.

```sql
CREATE TABLE telemetry.daily_tenant_metrics
(
    event_date        Date,
    tenant_id         UUID,
    device_type       LowCardinality(String),
    country_code      FixedString(2),
    
    -- State columns for aggregations
    page_views        SimpleAggregateFunction(sum, UInt64),
    unique_users      AggregateFunction(uniqExact, String),
    unique_sessions   AggregateFunction(uniqHLL12, String),
    duration_quantiles AggregateFunction(quantilesExactWeighted(0.50, 0.90, 0.95, 0.99), UInt32, UInt32),
    error_count       SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(event_date)
PRIMARY KEY (tenant_id, event_date)
ORDER BY (tenant_id, event_date, country_code, device_type)
TTL event_date + INTERVAL 365 DAY DELETE
SETTINGS index_granularity = 8192;
```

### 1.3 Streaming Materialized View

The Materialized View continuously consumes blocks from `kafka_web_events_queue`, transforms the payloads, and appends aggregate states into `daily_tenant_metrics`.

```sql
CREATE MATERIALIZED VIEW telemetry.mv_kafka_web_events TO telemetry.daily_tenant_metrics AS
SELECT
    toDate(toDateTime(intDiv(event_timestamp, 1000))) AS event_date,
    tenant_id,
    device_type,
    country_code,
    
    count() AS page_views,
    uniqExactState(user_id) AS unique_users,
    uniqHLL12State(session_id) AS unique_sessions,
    quantilesExactWeightedState(0.50, 0.90, 0.95, 0.99)(duration_ms, 1) AS duration_quantiles,
    sum(if(http_status >= 400, 1, 0)) AS error_count
FROM telemetry.kafka_web_events_queue
WHERE event_timestamp > 0
GROUP BY
    event_date,
    tenant_id,
    device_type,
    country_code;
```

### 1.4 Production Consumer Query Interface

Query the pre-aggregated target table using the corresponding `-Merge` combinators to retrieve exact metrics across multi-tenant splits:

```sql
SELECT
    tenant_id,
    event_date,
    sum(page_views) AS total_views,
    uniqExactMerge(unique_users) AS exact_dau,
    uniqHLL12Merge(unique_sessions) AS estimated_sessions,
    quantilesExactWeightedMerge(0.50, 0.90, 0.95, 0.99)(duration_quantiles) AS latency_p50_p90_p95_p99,
    round((sum(error_count) / sum(page_views)) * 100, 2) AS error_rate_percentage
FROM telemetry.daily_tenant_metrics
WHERE tenant_id = 'a3c8e412-1f4a-4b92-8012-123456789abc'
  AND event_date >= today() - 30
GROUP BY tenant_id, event_date
ORDER BY event_date ASC;
```

---

## 2. CDC Stream Deduplication & Late-Arriving Updates

When replicating transactional state from OLTP stores (e.g., PostgreSQL, MySQL) via Debezium, messages arrive out of sequence, contain updates, or represent explicit deletions. The `ReplacingMergeTree` engine paired with deterministic versioning and tombstone markers provides an eventually consistent analytical store without destructive table rewrites.

### 2.1 The Debezium Ingestion Target

Debezium JSON payloads map record operations using an `op` flag:
- `c` (Create)
- `u` (Update)
- `d` (Delete)
- `r` (Snapshot Read)

The column `is_deleted` tracks the tombstone state, while `version` guarantees state monotonicity using the source database transaction commit timestamp or sequence ID.

```sql
CREATE DATABASE IF NOT EXISTS cdc;

CREATE TABLE cdc.raw_orders
(
    order_id        UInt64,
    customer_id     UInt64,
    order_status    LowCardinality(String),
    order_total     Decimal(12, 2),
    updated_at_utc  DateTime64(3, 'UTC'),
    version         UInt64,
    is_deleted      UInt8
)
ENGINE = ReplacingMergeTree(version, is_deleted)
PARTITION BY toYYYYMM(toDate(updated_at_utc))
PRIMARY KEY (customer_id)
ORDER BY (customer_id, order_id)
SETTINGS clean_deleted_rows = 'Always';
```

### 2.2 Kafka Consumer Engine for CDC

```sql
CREATE TABLE cdc.kafka_orders_queue
(
    before Tuple(
        order_id UInt64,
        customer_id UInt64,
        order_status String,
        order_total Decimal(12, 2),
        updated_at Int64
    ),
    after Tuple(
        order_id UInt64,
        customer_id UInt64,
        order_status String,
        order_total Decimal(12, 2),
        updated_at Int64
    ),
    op LowCardinality(String),
    ts_ms UInt64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092',
    kafka_topic_list = 'cdc.mysql_shop.orders',
    kafka_group_name = 'clickhouse_cdc_orders_consumer',
    kafka_format = 'JSONEachRow';
```

### 2.3 Unpacking Debezium CDC via Materialized View

This pipeline maps inserts, updates, and deletes directly into operational append batches:

```sql
CREATE MATERIALIZED VIEW cdc.mv_kafka_orders TO cdc.raw_orders AS
SELECT
    if(op = 'd', before.order_id, after.order_id) AS order_id,
    if(op = 'd', before.customer_id, after.customer_id) AS customer_id,
    if(op = 'd', 'DELETED', after.order_status) AS order_status,
    if(op = 'd', 0.00, after.order_total) AS order_total,
    toDateTime64(if(op = 'd', ts_ms / 1000.0, after.updated_at / 1000.0), 3, 'UTC') AS updated_at_utc,
    ts_ms AS version,
    if(op = 'd', 1, 0) AS is_deleted
FROM cdc.kafka_orders_queue
WHERE op IN ('c', 'u', 'd', 'r');
```

### 2.4 Query Strategies for Deduplication

`ReplacingMergeTree` cleans up duplicates asynchronously during background merges. To guarantee immediate, strongly consistent reads over recent data, choose between two optimization patterns based on analytical complexity:

#### Strategy A: Point-in-Time Final Execution (Optimized for Small Scopes)
```sql
-- Using the FINAL modifier with partition pruning enabled
SELECT 
    order_id,
    customer_id,
    order_status,
    order_total,
    updated_at_utc
FROM cdc.raw_orders FINAL
WHERE customer_id = 948102
  AND is_deleted = 0;
```

#### Strategy B: Analytical Aggregation (High-Throughput Scans)
For large-scale metric scans where `FINAL` produces memory overhead, resolve duplicates at query time via `argMax()` aggregate functions:

```sql
SELECT
    order_status,
    count() AS active_orders_count,
    sum(order_total) AS total_revenue
FROM (
    SELECT
        order_id,
        argMax(order_status, version) AS order_status,
        argMax(order_total, version) AS order_total,
        argMax(is_deleted, version) AS latest_is_deleted
    FROM cdc.raw_orders
    WHERE updated_at_utc >= now() - INTERVAL 7 DAY
    GROUP BY customer_id, order_id
)
WHERE latest_is_deleted = 0
GROUP BY order_status;
```

---

## 3. Lakehouse Tiering & Federated Queries (Apache Iceberg)

In a unified Lakehouse architecture, hot telemetry data lives in ClickHouse NVMe-backed local storage, while warm/cold data transitions to columnar Parquet representations in an object store (e.g., MinIO, AWS S3) governed by an Apache Iceberg catalog.

```
       Federated Query: "SELECT ... FROM analytics.hot_and_cold_sessions"
                                    │
               ┌────────────────────┴────────────────────┐
               ▼                                         ▼
   Local Fast NVMe Storage                   S3-Compatible Object Store
  ┌────────────────────────┐                ┌────────────────────────┐
  │ ClickHouse MergeTree   │                │ Iceberg Metadata &     │
  │ (Past 14 Days Hot Data)│                │ Parquet Data Files     │
  └────────────────────────┘                └────────────────────────┘
```

### 3.1 ClickHouse S3 Storage Configuration

Add the object store endpoint and credentials to the cluster configuration file `/etc/clickhouse-server/config.d/lakehouse_storage.xml`:

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <s3_lakehouse>
                <type>s3</type>
                <endpoint>https://s3.us-east-1.amazonaws.com/lakehouse-prod-warehouse/iceberg/</endpoint>
                <access_key_id>CH_STORAGE_PROD_KEY</access_key_id>
                <secret_access_key>K8x7!aB9901#zLpQw817a001mNopQ_SECRET</secret_access_key>
                <region>us-east-1</region>
                <metadata_path>/var/lib/clickhouse/disks/s3_lakehouse/</metadata_path>
            </s3_lakehouse>
        </disks>
    </storage_configuration>
</clickhouse>
```

### 3.2 Hot Layer Table (ClickHouse Engine)

```sql
CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE analytics.hot_sessions
(
    session_id      UUID,
    user_id         String,
    start_time      DateTime('UTC'),
    engagement_sec  UInt32,
    conversion_val  Decimal(10, 2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(start_time)
ORDER BY (start_time, user_id, session_id)
TTL start_time + INTERVAL 14 DAY;
```

### 3.3 Cold Layer Federated Iceberg Table

Expose historical data stored in Apache Iceberg using ClickHouse's native table engine:

```sql
CREATE TABLE analytics.cold_sessions_iceberg
(
    session_id      UUID,
    user_id         String,
    start_time      DateTime('UTC'),
    engagement_sec  UInt32,
    conversion_val  Decimal(10, 2)
)
ENGINE = Iceberg(
    'https://s3.us-east-1.amazonaws.com/lakehouse-prod-warehouse/iceberg/analytics/historical_sessions/',
    'CH_STORAGE_PROD_KEY',
    'K8x7!aB9901#zLpQw817a001mNopQ_SECRET'
);
```

### 3.4 Unified View with Predicate Pushdown

Create a zero-copy abstraction layer that transparently routes queries between local NVMe and S3 Iceberg:

```sql
CREATE VIEW analytics.all_sessions AS
SELECT 
    session_id, user_id, start_time, engagement_sec, conversion_val,
    'hot_nvme' AS data_source
FROM analytics.hot_sessions
UNION ALL
SELECT 
    session_id, user_id, start_time, engagement_sec, conversion_val,
    'cold_iceberg' AS data_source
FROM analytics.cold_sessions_iceberg
WHERE start_time < now() - INTERVAL 14 DAY;
```

### 3.5 Predicate Pushdown and Pruning Verification

Run an `EXPLAIN` query to verify that the query planner pushes filters down directly into the Iceberg manifest, avoiding full object storage scans:

```sql
EXPLAIN actions = 1, indexes = 1
SELECT
    toStartOfWeek(start_time) AS week_bucket,
    count() AS total_sessions,
    sum(conversion_val) AS gross_revenue
FROM analytics.all_sessions
WHERE start_time BETWEEN '2023-01-01 00:00:00' AND '2024-01-01 00:00:00'
GROUP BY week_bucket
ORDER BY week_bucket ASC;
```

---

## 4. Native Vector & Similarity Search Indexing

ClickHouse supports native dense vector storage and Approximate Nearest Neighbor (ANN) search indices using Hierarchical Navigable Small World (HNSW) structures, enabling sub-second hybrid semantic filtering on datasets of over 100 million embeddings.

### 4.1 Schema Definition for Vectors and Metadata

This schema stores 384-dimensional embeddings (e.g., generated by `sentence-transformers/all-MiniLM-L6-v2`) alongside structured product attributes.

```sql
CREATE DATABASE IF NOT EXISTS vector_engine;

CREATE TABLE vector_engine.catalog_embeddings
(
    item_id         UInt64,
    category_id     UInt32,
    in_stock        UInt8,
    price           Decimal(10, 2),
    embedding       Array(Float32),
    item_title      String,
    
    -- Cosine distance vector similarity index
    INDEX idx_ann_embedding embedding TYPE vector_similarity('hnsw', 'cosineDistance', 384, 16, 200) GRANULARITY 2
)
ENGINE = MergeTree()
PRIMARY KEY (category_id)
ORDER BY (category_id, item_id);
```

Index Parameters:
- `hnsw`: Algorithmic graph construction method.
- `cosineDistance`: Metric space (`cosineDistance`, `L2Distance`, or `dotProduct`).
- `384`: Explicit vector dimensionality.
- `16`: $M$ parameter, the max number of bidirectional links per graph node.
- `200`: `ef_construction`, size of the dynamic candidate list during index construction.

### 4.2 Data Ingestion

Embeddings are inserted as standard ClickHouse primitive arrays:

```sql
INSERT INTO vector_engine.catalog_embeddings (item_id, category_id, in_stock, price, embedding, item_title)
VALUES 
(
    10041,
    48,
    1,
    149.99,
    [0.0245, -0.0123, 0.0984, 0.0411, /* ... remaining dimensions ... */ -0.0118],
    'Noise-Cancelling Wireless Headphones'
);
```

### 4.3 High-Performance Hybrid Query: Semantic Matching with Structured Filtering

Combine fast primary key index lookups (filtering by category and stock) with cosine distance vector ranking:

```sql
-- Target: Find the top 5 semantically similar products priced under $200 within category 48
WITH [0.0210, -0.0110, 0.0950, 0.0450, /* 384-element query vector */ -0.0105]::Array(Float32) AS query_vector
SELECT
    item_id,
    item_title,
    price,
    cosineDistance(embedding, query_vector) AS similarity_distance
FROM vector_engine.catalog_embeddings
WHERE category_id = 48 
  AND in_stock = 1 
  AND price <= 200.00
ORDER BY similarity_distance ASC
LIMIT 5
SETTINGS 
    index_granularity = 8192;
```

---

## 5. Operational Production Checklist & Runbook

| Critical Area | Metric / Setting Indicator | Threshold / Baseline Target | Severity | Operational Remediation Protocol |
| :--- | :--- | :--- | :--- | :--- |
| **Kafka Engine** | Consumer Lag (`ClickHouseMetrics_KafkaConsumersLag`) | $> 100,000$ messages or continuous growth for $>5\text{ min}$ | HIGH | Increase `kafka_num_consumers` up to matching topic partition count. Check `kafka_max_block_size` and optimize materialized view aggregate dependencies. |
| **ReplacingMergeTree** | Part Count per Partition (`system.parts`) | $> 300$ active parts per partition | CRITICAL | Out-of-order writes or micro-batching under 1,000 rows. Re-batch incoming stream using client-side buffers (10k-100k rows) or adjust `max_insert_block_size`. |
| **Materialized Views** | Insert Thread Execution Time | Over $80\%$ of query processing thread allocation | MEDIUM | Reduce computational weight of scalar functions. Decouple single monolithic MV into multiple isolated parallel views reading from a single stream. |
| **HNSW Vector Index** | Memory Footprint (`system.vector_indices`) | Exceeds $60\%$ allocated cluster RAM | HIGH | Reduce HNSW parameter $M$ from 32 down to 16. Switch distance function to `dotProduct` if embeddings can be pre-normalized at ingestion. |
| **Object Lake / S3** | Read Throttling / HTTP 503 Errors | $> 1\%$ total fetch calls from Iceberg tables | HIGH | Increase S3 request retries in `config.xml`: set `<s3_max_put_retries>10</s3_max_put_retries>` and optimize prefix distribution using object hash pathing. |

### Production Prometheus Alert Rules

Use these alert rules to catch pipeline degradation before it affects real-time analytical workloads:

```yaml
groups:
  - name: clickhouse_pipeline_alerts
    rules:
      - alert: ClickHouseKafkaConsumerLagging
        expr: sum by (table) (ClickHouseMetrics_KafkaConsumersLag) > 100000
        for: 5m
        labels:
          severity: critical
          infrastructure: clickhouse-data-plane
        annotations:
          summary: "ClickHouse Kafka engine is dropping behind target partitions"
          description: "Kafka engine consuming on table {{ $labels.table }} has high lag for >5 minutes. Review target engine block sizes."

      - alert: ClickHouseTooManyPartsPerPartition
        expr: max by (table, partition) (ClickHouseAsyncMetrics_PartsPerPartition) > 300
        for: 2m
        labels:
          severity: warning
          infrastructure: clickhouse-storage
        annotations:
          summary: "Partition part count approaching limit"
          description: "Table {{ $labels.table }} partition {{ $labels.partition }} has exceeded 300 parts. Risk of 'Too many parts in all data parts in table' write rejection (standard threshold 600)."

      - alert: ClickHouseMemoryTrackingPressure
        expr: (ClickHouseMetrics_MemoryTracking / ClickHouseAsyncMetrics_OSMemoryTotal) > 0.85
        for: 1m
        labels:
          severity: page
          infrastructure: clickhouse-compute
        annotations:
          summary: "Severe memory pressure in ClickHouse cluster"
          description: "ClickHouse memory allocation has crossed 85% of total system memory. Check vector index builds or unbounded hash aggregations."
