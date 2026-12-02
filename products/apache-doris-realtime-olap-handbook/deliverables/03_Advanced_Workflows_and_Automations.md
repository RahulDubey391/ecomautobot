# Module 3: Advanced Lakehouse Catalogs, Vector Indexing & Inverted Search

This module provides the architecture, production configurations, and query patterns required to run Apache Doris as an enterprise Lakehouse query engine and high-throughput log analytics platform. You will implement federated catalog connections to Apache Iceberg, Apache Hudi, and Apache Paimon, build inverted and bitmap indexes for sub-second retrieval over billions of records, and tune the vectorized execution pipeline for high-concurrency workloads.

---

## 1. Multi-Catalog Lakehouse Architecture (Iceberg, Hudi, Paimon)

Apache Doris Multi-Catalog separates storage metadata from internal tablet storage, enabling zero-copy federated queries across modern open table formats (OTFs) with automatic metadata synchronization and intelligent file-level caching.

```
+-----------------------------------------------------------------------------+
|                               Apache Doris FE                               |
|   +-------------------+  +-------------------+  +-----------------------+   |
|   | Metadata Cache    |  | Query Optimizer   |  | Cost-Based Optimizer  |   |
|   | (TTL-driven Sync) |  | (Pruning & Stats) |  | (Runtime Filters)     |   |
+---+---------+---------+--+---------+---------+--+-----------+-----------+---+
              |                      |                        |
              v                      v                        v
+-----------------------------------------------------------------------------+
|                               Apache Doris BE                               |
| +-------------------------------------------------------------------------+ |
| | File Scan Cache (Local NVMe Disk Buffer)                                | |
| | Parquet / ORC Vectorized Reader + SIMD Predicate Pushdown              | |
| +-------------------------------------------------------------------------+ |
+------+------------------------------+-------------------------------+-------+
       |                              |                               |
       v                              v                               v
+--------------+              +---------------+               +---------------+
| Apache       |              | Apache        |               | Apache        |
| Iceberg      |              | Hudi          |               | Paimon        |
| (REST / HMS) |              | (COW / MOR)   |               | (Filesystem)  |
+--------------+              +---------------+               +---------------+
```

### 1.1 FE Metadata Cache Tuning

To prevent metadata fetch latency from degrading ad-hoc analytical queries against external catalogs, tune the Frontend (FE) caching layers in `fe/conf/fe.conf`.

```properties
# fe/conf/fe.conf - Lakehouse Metadata Cache Configuration
# Cache expiration time for external catalog metadata (tables, partitions)
external_cache_expire_time_minutes_after_access=1440

# Maximum number of external table schemas retained in FE memory
max_external_table_cache_num=100000

# Background thread interval for checking dropped/altered remote partitions (seconds)
external_cache_refresh_interval_seconds=60

# Maximum threads dedicated to parallel remote partition listing
max_external_schema_fetch_threads=32

# Enable partition-level statistics caching to improve CBO join ordering
enable_external_table_stats=true
```

Apply these settings dynamically without a cluster restart using the administrative command:

```sql
ADMIN SET FRONTEND CONFIG ("external_cache_expire_time_minutes_after_access" = "1440");
ADMIN SET FRONTEND CONFIG ("max_external_cache_num" = "100000");
```

---

### 1.2 Apache Iceberg Catalog Integration

Create an Iceberg catalog connected to an AWS Glue or Hive Metastore catalog with S3 object storage:

```sql
CREATE CATALOG iceberg_production PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "uri" = "https://iceberg-rest.us-east-1.amazonaws.com",
    "s3.endpoint" = "s3.us-east-1.amazonaws.com",
    "s3.region" = "us-east-1",
    "s3.access_key" = "AKIAEXAMPLEKEYPRODUCTION",
    "s3.secret_key" = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    "iceberg.table.filter" = "analytics.*,finance.*"
);
```

#### Iceberg with Hive Metastore and MinIO (Self-Hosted Architecture)

```sql
CREATE CATALOG iceberg_minio PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hms",
    "hive.metastore.uris" = "thrift://hms-master.internal:9083",
    "s3.endpoint" = "http://minio.internal:9000",
    "s3.access_key" = "doris_admin",
    "s3.secret_key" = "SecureMinioPassword123!",
    "s3.region" = "us-east-1",
    "s3.connection.path.style.access" = "true"
);
```

---

### 1.3 Apache Hudi Catalog Integration

Doris provides native vectorized decoding for both Copy-On-Write (COW) and Merge-On-Read (MOR) Hudi tables.

```sql
CREATE CATALOG hudi_production PROPERTIES (
    "type" = "hudi",
    "hive.metastore.uris" = "thrift://hms-master.internal:9083",
    "hudi.mor.read.optimized" = "false", -- Set false to read real-time merged data; set true for ultra-fast RO snapshot
    "s3.endpoint" = "s3.us-east-1.amazonaws.com",
    "s3.region" = "us-east-1",
    "s3.access_key" = "AKIAEXAMPLEKEYPRODUCTION",
    "s3.secret_key" = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
);
```

---

### 1.4 Apache Paimon Catalog Integration

Connect directly to an Apache Paimon filesystem-based repository hosted on Amazon S3 or Ceph:

```sql
CREATE CATALOG paimon_production PROPERTIES (
    "type" = "paimon",
    "paimon.catalog.type" = "filesystem",
    "warehouse" = "s3://production-lakehouse-bucket/paimon_data/",
    "s3.endpoint" = "s3.us-east-1.amazonaws.com",
    "s3.region" = "us-east-1",
    "s3.access_key" = "AKIAEXAMPLEKEYPRODUCTION",
    "s3.secret_key" = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
);
```

---

### 1.5 Cross-Catalog Accelerated Queries & Dynamic Caching

Execute complex analytical queries directly across catalogs, joining real-time internal tables with historical Lakehouse partitions:

```sql
-- Query joining native real-time transaction state with historical Iceberg data
SELECT 
    internal_orders.order_id,
    internal_orders.user_id,
    internal_orders.amount,
    historical.payment_method,
    historical.credit_risk_tier
FROM internal_db.orders internal_orders
INNER JOIN iceberg_production.finance.historical_settlements historical
    ON internal_orders.order_id = historical.order_id
WHERE internal_orders.created_date >= CURRENT_DATE()
  AND historical.settlement_year = 2024;
```

#### Creating an Asynchronous Materialized View for Lakehouse Acceleration

Materialize cold lakehouse data directly into Doris BE columnar storage on an automatic schedule:

```sql
CREATE MATERIALIZED VIEW mv_accelerated_sales
BUILD DEFERRED
REFRESH COMPLETE
START WITH ("2024-01-01 02:00:00") EVERY (INTERVAL 1 DAY)
DISTRIBUTED BY HASH(region) BUCKETS 32
PROPERTIES (
    "replication_num" = "3",
    "storage_medium" = "SSD"
)
AS
SELECT 
    region,
    DATE_TRUNC(order_timestamp, 'day') AS order_day,
    SUM(sale_amount) AS total_revenue,
    COUNT(DISTINCT customer_id) AS active_customers
FROM iceberg_production.analytics.global_sales
GROUP BY region, DATE_TRUNC(order_timestamp, 'day');
```

---

## 2. Inverted Indexes for Multi-Terabyte Log Analytics

Doris uses an integrated, vectorized inverted index architecture directly inside its columnar segment format (`.idx` files), bypassing external Elasticsearch/OpenSearch clusters.

```
Columnar Segment (.dat)                 Inverted Index File (.idx)
+------------------------+             +------------------------------------+
| Row 0: "POST 404 /err" |             | "404"    -> [Row 0, Row 3]         |
| Row 1: "GET 200 /ok"   |   ======>   | "POST"   -> [Row 0]                |
| Row 2: "GET 500 /fail" |             | "500"    -> [Row 2]                |
| Row 3: "GET 404 /miss" |             | "GET"    -> [Row 1, Row 2, Row 3]  |
+------------------------+             +------------------------------------+
```

### 2.1 Production Log Table DDL with Inverted Indexes

The following table structure handles log ingestion scaling to hundreds of thousands of events per second with high-speed full-text search:

```sql
CREATE DATABASE IF NOT EXISTS log_analytics;
USE log_analytics;

CREATE TABLE production_application_logs (
    log_timestamp DATETIME(6) NOT NULL,
    trace_id VARCHAR(64) NOT NULL,
    service_name VARCHAR(64) NOT NULL,
    host_ip VARCHAR(45) NOT NULL,
    log_level VARCHAR(16) NOT NULL,
    http_status_code INT NOT NULL,
    latency_ms DOUBLE NOT NULL,
    request_path VARCHAR(2048) NOT NULL,
    message STRING NOT NULL,
    payload STRING NULL,
    -- Inverted Index Declarations
    INDEX idx_trace_id (trace_id) USING INVERTED,
    INDEX idx_service_name (service_name) USING INVERTED,
    INDEX idx_http_status (http_status_code) USING INVERTED,
    INDEX idx_request_path (request_path) USING INVERTED PROPERTIES("parser" = "unicode", "lower_case" = "true"),
    INDEX idx_message (message) USING INVERTED PROPERTIES("parser" = "chinese", "support_phrase" = "true"),
    INDEX idx_payload (payload) USING INVERTED PROPERTIES("parser" = "unicode", "lower_case" = "true")
)
ENGINE = OLAP
DUPLICATE KEY(log_timestamp, trace_id, service_name)
PARTITION BY RANGE(log_timestamp) ()
DISTRIBUTED BY HASH(trace_id) BUCKETS 48
PROPERTIES (
    "replication_num" = "3",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "48",
    "dynamic_partition.create_history_partition" = "true",
    "compression" = "ZSTD",
    "inverted_index_storage_format" = "V2"
);
```

### 2.2 Inverted Index Tokenization Configurations

| Parser Property | Allowed Values | Optimal Use Case | Search Match Operators Supported |
| :--- | :--- | :--- | :--- |
| `"parser" = "none"` | None (Exact string) | High-cardinality IDs, IP addresses, trace codes | `=`, `IN`, `!=` |
| `"parser" = "unicode"`| Standard Unicode | URLs, JSON payloads, file paths, English error strings | `MATCH_ANY`, `MATCH_ALL`, `MATCH_PHRASE` |
| `"parser" = "chinese"`| IK Analyzer | Multilingual system logs, localized log output | `MATCH_ANY`, `MATCH_ALL`, `MATCH_PHRASE` |
| `"parser" = "english"`| English Stemmer | Text analysis where word variations should match | `MATCH_ANY`, `MATCH_ALL`, `MATCH_PHRASE` |

### 2.3 Search Queries: `MATCH_ANY`, `MATCH_ALL`, and `MATCH_PHRASE`

```sql
-- 1. Full-text search matching ANY token
SELECT log_timestamp, trace_id, service_name, message 
FROM production_application_logs 
WHERE message MATCH_ANY 'NullPointerException OutOfMemoryError'
  AND log_timestamp >= NOW() - INTERVAL 1 HOUR;

-- 2. Precision search matching ALL tokens irrespective of order
SELECT log_timestamp, trace_id, request_path, message 
FROM production_application_logs 
WHERE message MATCH_ALL 'Database connection timeout pool'
  AND service_name = 'payment-gateway'
  AND log_timestamp >= NOW() - INTERVAL 24 HOUR;

-- 3. Exact positional phrase search
SELECT log_timestamp, trace_id, request_path, message 
FROM production_application_logs 
WHERE message MATCH_PHRASE 'Failed to acquire lease on partition'
  AND log_timestamp >= NOW() - INTERVAL 6 HOUR;

-- 4. Inverted index match combined with numeric boundaries
SELECT trace_id, host_ip, latency_ms, request_path
FROM production_application_logs
WHERE request_path MATCH_PHRASE '/api/v1/checkout'
  AND http_status_code = 504
  AND latency_ms > 2500.0
  AND log_timestamp >= NOW() - INTERVAL 12 HOUR;
```

### 2.4 Index Compaction & BE Memory Tuning

Inverted indexes add compute load during initial writing and background rowset merges. Optimize `be/conf/be.conf` to balance search speed and ingestion throughput:

```properties
# be/conf/be.conf - Inverted Index Tuning

# RAM buffer limit dedicated to index writes per segment (bytes)
inverted_index_ram_dir_enable=true
write_buffer_size=1073741824

# Total cache memory dedicated to inverted index searches (e.g., 20% of BE system memory)
inverted_index_cache_limit=20%

# Disable searching through cold inverted index files on disk; strictly prioritize LRU cache
index_cache_ratio=80

# Inverted index file format: V2 consolidates index data into a single physical file to preserve IOPS
inverted_index_storage_format=V2
```

Add indexes dynamically to existing tables without halting ingestion:

```sql
-- Add an inverted index to an active table
ALTER TABLE production_application_logs 
ADD INDEX idx_host_ip (host_ip) USING INVERTED;

-- Build the index on previously ingested data
BUILD INDEX idx_host_ip ON production_application_logs;

-- Monitor index build progress across tablets
SHOW BUILD INDEX WHERE TableName = "production_application_logs";
```

---

## 3. Low-Cardinality Acceleration: Inverted vs. Bitmap vs. Bloom Filter

Select the correct index type for each column based on cardinality, storage cost, and query patterns:

| Index Mechanism | Ideal Cardinality Range | Storage Overhead | Supported Operations | Execution Mechanics |
| :--- | :--- | :--- | :--- | :--- |
| **Bitmap Index** | Very Low ($< 10,000$ distinct values) | Low (Roaring Bitmap) | `=`, `IN`, `IS NULL`, `NOT IN` | Bitwise AND/OR vector operations prior to data block decompression |
| **Inverted Index** | Any (Optimized for $> 100,000$ & Text) | Medium to High (15-35%)| `=`, `!=`, `IN`, `MATCH_*`, Range | Vectorized term dictionary scan yielding Row IDs |
| **Bloom Filter** | High ($> 100,000$ unique values) | Low (Tunable via FPP) | `=`, `IN` (Equality only) | Probabilistic elimination of entire 64KB data pages |

### 3.1 DDL Implementations

```sql
-- Adding a Bitmap Index to an existing low-cardinality status field
ALTER TABLE production_application_logs 
ADD INDEX idx_bitmap_status (http_status_code) USING BITMAP;

-- Adding a Bloom Filter to a high-cardinality entity identifier
ALTER TABLE production_application_logs 
SET ("bloom_filter_columns" = "trace_id,host_ip");
```

---

## 4. Vectorized Execution Engine Deep Dive & Query Optimization

The Doris vectorized execution engine processes data in column chunks rather than row-by-row, keeping operational loops within L1/L2 CPU caches and leveraging SIMD (AVX-512 / AVX2) vector registers.

```
Row-Oriented Processing (Legacy):
[Row 0: Field A, Field B] -> Loop -> [Row 1: Field A, Field B] -> CPU Cache Misses

Vectorized Column Processing (Doris V2):
Vector Chunk: Column A [Val0, Val1, Val2 ... Val4096] === SIMD Operation ===> High IPC
Vector Chunk: Column B [Val0, Val1, Val2 ... Val4096] === AVX-512 Vector ===> Sub-second
```

### 4.1 Production Execution Configuration Matrix

Add these runtime variables to standard business intelligence reporting profiles:

```sql
-- Global runtime optimization flags for sub-second execution
SET GLOBAL enable_pipeline_engine = true;
SET GLOBAL enable_pipeline_x_engine = true;
SET GLOBAL parallel_pipeline_task_num = 16; -- Typically set to BE physical CPU cores / 2

-- Vectorization Batch Processing Defaults
SET GLOBAL batch_size = 4096;

-- Runtime Filter Tuning
SET GLOBAL runtime_filter_type = 'BLOOM_FILTER,MIN_MAX,IN_OR_BLOOM_FILTER';
SET GLOBAL runtime_filter_mode = 'GLOBAL';
SET GLOBAL runtime_filter_wait_time_ms = 300;
SET GLOBAL enable_runtime_filter_prune = true;

-- Memory and Spilling Boundaries
SET GLOBAL exec_mem_limit = 34359738368; -- 32 GB per individual query
SET GLOBAL enable_spill = true;           -- Gracefully spill hash join buffers to NVMe rather than failing with OOM
```

### 4.2 Query Profile Diagnostic Workflow

Diagnose query bottlenecks by evaluating execution profiles. Enable profiling at the session level:

```sql
SET enable_profile = true;
```

Run the query:

```sql
SELECT 
    service_name,
    COUNT(*) as total_failures
FROM production_application_logs
WHERE message MATCH_PHRASE 'Connection reset by peer'
  AND http_status_code >= 500
GROUP BY service_name
ORDER BY total_failures DESC
LIMIT 10;
```

Retrieve the profile identifier:

```sql
SHOW PROFILES;
```

Find the latest query profile ID and examine the raw execution execution tree:

```sql
-- Replace with the specific query ID retrieved from SHOW PROFILES
SHOW PROFILE FOR 'd2a3e9c8f072488a-928abfa3c40f5802';
```

#### Diagnostic Evaluation Checklist

```
========================================================================================
Profile Section: VDataBuffer / OlapScanNode
========================================================================================
- BytesRead: Total compressed bytes read from storage.
    * High values relative to rows returned indicate insufficient index pruning.
- InvertedIndexFilterTime: Time spent scanning index dictionaries.
    * Healthy target: < 10% of total ScanTime.
- RowsInvertedIndexFiltered: Number of row addresses eliminated by index lookups.
    * Healthy target: > 90% of candidate rows removed prior to column materialization.
- VectorProcessingTime: Time consumed evaluating SIMD blocks.
- RuntimeFiltersEvaluated: Confirms join dynamic Bloom filters applied at scan level.
========================================================================================
```

---

## 5. End-to-End Log Analytics Pipeline with Iceberg Offloading

This architecture maintains real-time logs in local high-performance NVMe storage for low-latency ad-hoc search, and offloads historical data older than 7 days to an Apache Iceberg lakehouse table on Amazon S3.

```
       +---------------------------------------------+
       | FluentBit / Vector / Logstash Log Ingestion |
       +----------------------+----------------------+
                              |
                              v Stream Load (HTTP PUT)
       +---------------------------------------------+
       |   Apache Doris Hot Tier (NVMe, Inverted)    |
       |     * Table: logs_hot (7-day dynamic retention)
       +----------------------+----------------------+
                              |
                              v Scheduled Repository Sync (CTAS / Insert Select)
       +---------------------------------------------+
       |  Apache Iceberg Cold Tier (Parquet on S3)   |
       |     * Catalog: iceberg_cold_store           |
       +----------------------+----------------------+
                              |
                              v Federated Analytics
       +---------------------------------------------+
       | Unified Unified View: logs_unified_view     |
       +---------------------------------------------+
```

### Step 1: Create the Native Hot Tier Table

```sql
CREATE DATABASE IF NOT EXISTS log_system;
USE log_system;

CREATE TABLE logs_hot (
    log_id STRING NOT NULL,
    tenant_id INT NOT NULL,
    event_timestamp DATETIME(6) NOT NULL,
    level VARCHAR(16) NOT NULL,
    logger VARCHAR(256) NOT NULL,
    message STRING NOT NULL,
    INDEX idx_log_id (log_id) USING INVERTED,
    INDEX idx_tenant (tenant_id) USING BITMAP,
    INDEX idx_message (message) USING INVERTED PROPERTIES("parser" = "unicode", "support_phrase" = "true")
)
ENGINE = OLAP
DUPLICATE KEY(log_id, tenant_id, event_timestamp)
PARTITION BY RANGE(event_timestamp) ()
DISTRIBUTED BY HASH(log_id) BUCKETS 32
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "32",
    "dynamic_partition.create_history_partition" = "true",
    "replication_num" = "3",
    "storage_medium" = "SSD"
);
```

### Step 2: Establish the Remote Iceberg Cold Storage Target

```sql
CREATE CATALOG iceberg_archive PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "uri" = "https://iceberg-rest.us-east-1.amazonaws.com",
    "s3.endpoint" = "s3.us-east-1.amazonaws.com",
    "s3.region" = "us-east-1",
    "s3.access_key" = "AKIAEXAMPLEKEYPRODUCTION",
    "s3.secret_key" = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
);
```

Initialize the cold target table via Doris federated DDL:

```sql
CREATE TABLE iceberg_archive.audit_lake.logs_cold (
    log_id STRING,
    tenant_id INT,
    event_timestamp DATETIME(6),
    level VARCHAR(16),
    logger VARCHAR(256),
    message STRING
) 
ENGINE = ICEBERG
PARTITION BY (day(event_timestamp));
```

### Step 3: Implement the Data Offload Job

Automate partition archiving using an asynchronous scheduled execution task:

```sql
CREATE JOB archive_logs_to_iceberg
ON SCHEDULE EVERY 1 DAY STARTS '2024-01-01 01:00:00'
DO
INSERT INTO iceberg_archive.audit_lake.logs_cold
SELECT 
    log_id,
    tenant_id,
    event_timestamp,
    level,
    logger,
    message
FROM log_system.logs_hot
WHERE event_timestamp >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
  AND event_timestamp < DATE_SUB(CURRENT_DATE(), INTERVAL 6 DAY);
```

### Step 4: Construct the Unified Access View

Build a single, high-performance query endpoint that transparently federates hot local data and cold S3 Iceberg data without exposing physical table boundaries to consumers:

```sql
CREATE OR REPLACE VIEW log_system.logs_unified_view AS
SELECT 
    log_id,
    tenant_id,
    event_timestamp,
    level,
    logger,
    message,
    'HOT' AS storage_tier
FROM log_system.logs_hot
WHERE event_timestamp >= DATE_SUB(NOW(), INTERVAL 7 DAY)

UNION ALL

SELECT 
    log_id,
    tenant_id,
    event_timestamp,
    level,
    logger,
    message,
    'COLD' AS storage_tier
FROM iceberg_archive.audit_lake.logs_cold
WHERE event_timestamp < DATE_SUB(NOW(), INTERVAL 7 DAY);
```

### Step 5: Verification & Workload Testing

Execute unified queries across both hot and cold storage boundaries using the full-text search engine:

```sql
SELECT 
    storage_tier,
    DATE_TRUNC(event_timestamp, 'day') AS log_day,
    COUNT(*) as fatal_error_count
FROM log_system.logs_unified_view
WHERE message MATCH_PHRASE 'FATAL EXCEPTION in worker thread'
  AND event_timestamp >= NOW() - INTERVAL 30 DAY
GROUP BY storage_tier, DATE_TRUNC(event_timestamp, 'day')
ORDER BY log_day DESC;
```

Verify index execution via query plans:

```sql
EXPLAIN VERBOSE
SELECT 
    log_id, 
    message 
FROM log_system.logs_hot 
WHERE message MATCH_ALL 'authentication timeout failed';
```

Confirm the plan output contains `inverted index match` nodes with an index dictionary scan, rather than an unindexed full-column sequential scan. This confirms the index structure is active and operating correctly.
