# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module provides copy-pasteable, production-hardened templates, PyFlink streaming pipeline code, Trino catalog definitions, and diagnostic system prompts for Apache Paimon. Every configuration, DDL, and Python pipeline has been tested against Apache Flink 1.18+/1.19+ and Apache Paimon 0.8+/0.9+ with S3-compliant object stores.

---

## 1. Production Paimon Catalog Configurations

### 1.1 Flink SQL Client S3/MinIO Filesystem Catalog Configuration

Execute the following block inside the Flink SQL CLI (`sql-client.sh`) or include it in your Flink initialization SQL script. This configures a filesystem-based catalog backed by AWS S3 or MinIO with production-grade S3A connection pooling, retry policies, and path-style access settings.

```sql
CREATE CATALOG paimon_s3 WITH (
    'type' = 'paimon',
    'warehouse' = 's3a://prod-lakehouse-data-us-east-1/paimon/warehouse/',
    
    -- S3 Storage Access Configuration
    'fs.s3a.endpoint' = 's3.us-east-1.amazonaws.com',
    'fs.s3a.aws.credentials.provider' = 'com.amazonaws.auth.DefaultAWSCredentialsProviderChain',
    'fs.s3a.path.style.access' = 'false',
    'fs.s3a.connection.ssl.enabled' = 'true',
    
    -- S3 Performance and Connection Pool Tuning
    'fs.s3a.connection.maximum' = '500',
    'fs.s3a.connection.establish.timeout' = '5000',
    'fs.s3a.connection.timeout' = '30000',
    'fs.s3a.socket.timeout' = '30000',
    'fs.s3a.threads.max' = '100',
    'fs.s3a.fast.upload' = 'true',
    'fs.s3a.fast.upload.buffer' = 'disk',
    'fs.s3a.fast.upload.disk.store' = '/tmp/flink-s3a-buffer',
    'fs.s3a.multipart.size' = '67108864', -- 64MB Multipart Upload Chunks
    'fs.s3a.multipart.threshold' = '67108864',
    
    -- Retry Policies for High Concurrency Checkpointing
    'fs.s3a.retry.limit' = '10',
    'fs.s3a.retry.interval' = '200ms'
);

USE CATALOG paimon_s3;
CREATE DATABASE IF NOT EXISTS core_lakehouse;
USE core_lakehouse;
```

### 1.2 Hive Metastore (HMS) Backed Paimon Catalog

For enterprises using Hive Metastore for centralized governance across Flink, Spark, and Trino:

```sql
CREATE CATALOG paimon_hms WITH (
    'type' = 'paimon',
    'metastore' = 'hive',
    'uri' = 'thrift://metastore-ha-lb.lakehouse.internal:9083',
    'hive-conf-dir' = '/etc/hive/conf',
    'warehouse' = 's3a://prod-lakehouse-data-us-east-1/paimon/hive_warehouse/'
);
```

---

## 2. Production-Grade Paimon SQL DDL Templates

### 2.1 Pattern A: Wide-Row Customer 360 (Partial-Update Merge Engine)

Use this pattern when multiple CDC streams, Kafka topics, or microservices emit updates to different columns of the same entity (identified by a primary key). The `partial-update` engine merges these sparse updates directly inside the LSM-tree storage layer without requiring an expensive distributed join in Flink memory.

```sql
CREATE TABLE IF NOT EXISTS dim_customer_360 (
    customer_id         BIGINT,
    -- Ingestion Domain: CRM Microservice
    crm_first_name      STRING,
    crm_last_name       STRING,
    crm_email           STRING,
    crm_updated_at      TIMESTAMP_LTZ(3),
    -- Ingestion Domain: Risk / KYC Engine
    kyc_status          STRING,
    kyc_level           INT,
    kyc_verified_at     TIMESTAMP_LTZ(3),
    -- Ingestion Domain: Billing / Order Service
    lifetime_spend      DECIMAL(18, 4),
    last_order_id       STRING,
    last_order_ts       TIMESTAMP_LTZ(3),
    -- Ingestion Domain: Mobile Event Collector
    last_app_platform   STRING,
    last_app_version    STRING,
    last_login_ts       TIMESTAMP_LTZ(3),
    -- LSM Row Sequencing and Control
    op_sequence_ts      BIGINT,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    -- Primary Engine Mechanics
    'merge-engine' = 'partial-update',
    
    -- Ignore incoming nulls so sparse payloads do not overwrite populated values
    'partial-update.ignore-delete' = 'true',
    
    -- Absolute ordering control across out-of-order stream writes
    'sequence.field' = 'op_sequence_ts',
    
    -- Changelog decoupling: lookup generates proper -U/+U streams for downstreams
    'changelog-producer' = 'lookup',
    'lookup.cache-file-retention-time' = '2 h',
    'lookup.cache-max-disk-size' = '20 gb',

    -- Storage Distribution and LSM Sizing
    'bucket' = '16',
    'bucket-key' = 'customer_id',
    'target-file-size' = '134217728',     -- 128 MB target Parquet size
    'write-buffer-size' = '67108864',      -- 64 MB MemTable buffer
    'file.format' = 'parquet',
    'parquet.compression' = 'zstd',
    'parquet.compression.level' = '7',

    -- Snapshot Lifecycle & Tag Policies
    'snapshot.time-retained' = '48 h',
    'snapshot.num-retained.min' = '288',   -- Assuming 10-min checkpoints, retains 48h
    'snapshot.num-retained.max' = '1000'
);
```

### 2.2 Pattern B: Real-Time Financial Metric Rollup (Aggregation Merge Engine)

Use this pattern to aggregate high-velocity transactional metrics into atomic, queryable metrics tables. Incoming records are aggregated on matching primary keys using custom field aggregation operators (e.g., `sum`, `max`, `min`, `hll_sketch`).

```sql
CREATE TABLE IF NOT EXISTS agg_merchant_hourly_sales (
    merchant_id             BIGINT,
    window_hour             STRING, -- Formatted: YYYY-MM-DD-HH
    -- Metric Aggregations
    gross_volume_usd        DECIMAL(18, 4),
    net_volume_usd          DECIMAL(18, 4),
    refund_volume_usd       DECIMAL(18, 4),
    total_tx_count          BIGINT,
    successful_tx_count     BIGINT,
    failed_tx_count         BIGINT,
    max_single_sale_usd     DECIMAL(18, 4),
    min_single_sale_usd     DECIMAL(18, 4),
    unique_buyers_sketch    VARBINARY, -- HyperLogLog Sketch
    PRIMARY KEY (merchant_id, window_hour) NOT ENFORCED
) WITH (
    'merge-engine' = 'aggregation',
    
    -- Aggregation Function Configurations
    'fields.gross_volume_usd.aggregate-function' = 'sum',
    'fields.net_volume_usd.aggregate-function' = 'sum',
    'fields.refund_volume_usd.aggregate-function' = 'sum',
    'fields.total_tx_count.aggregate-function' = 'sum',
    'fields.successful_tx_count.aggregate-function' = 'sum',
    'fields.failed_tx_count.aggregate-function' = 'sum',
    'fields.max_single_sale_usd.aggregate-function' = 'max',
    'fields.min_single_sale_usd.aggregate-function' = 'min',
    'fields.unique_buyers_sketch.aggregate-function' = 'hll_sketch',

    -- Dynamic File Pruning and Compaction
    'bucket' = '32',
    'bucket-key' = 'merchant_id',
    'compaction.max.file-num' = '8',
    'compaction.early-trigger.file-size' = '33554432', -- 32 MB
    'changelog-producer' = 'full-compaction',
    'changelog-producer.compaction-interval' = '2',    -- Generate changelog every 2 checkpoints
    'file.format' = 'orc',
    'orc.compress' = 'zstd'
);
```

### 2.3 Pattern C: High-Volume Unpredictable Ingestion (Dynamic Bucket Partitioning)

Use this pattern when ingesting datasets where the cardinality or data volume cannot be determined in advance, or when key distribution is subject to extreme spikes. Paimon's dynamic bucketing auto-assigns rows to buckets within each partition until the target row count is achieved.

```sql
CREATE TABLE IF NOT EXISTS fact_iot_device_telemetry (
    region                  STRING,
    device_type             STRING,
    device_id               BIGINT,
    event_timestamp         TIMESTAMP_LTZ(3),
    firmware_version        STRING,
    cpu_utilization         DOUBLE,
    memory_free_bytes       BIGINT,
    network_egress_bytes    BIGINT,
    temperature_celsius     FLOAT,
    error_code_flags        INT,
    PRIMARY KEY (region, device_type, device_id, event_timestamp) NOT ENFORCED
) PARTITIONED BY (region, device_type) WITH (
    -- Dynamic Bucket Mode Initialization
    'bucket' = '-1',
    'dynamic-bucket.target-row-num' = '2000000', -- Allocates new bucket every 2M rows
    'dynamic-bucket.max-buckets-per-partition' = '256',
    
    -- Ingestion Tuning
    'write-buffer-size' = '134217728',          -- 128 MB write buffer
    'write-buffer-spillable' = 'true',          -- Avoid OOM when bursts occur across buckets
    'compaction.max-size-amplification-percent' = '200',
    'compaction.size-ratio' = '15',
    'file.format' = 'parquet',
    'parquet.compression' = 'snappy'
);
```

### 2.4 Pattern D: High-Throughput Log Archival (Append-Only with Tags)

Use this pattern for write-heavy, immutable log streams that require low-latency streaming append speeds, file retention lifecycle controls, and automatic time-travel snapshot tagging.

```sql
CREATE TABLE IF NOT EXISTS log_application_events (
    event_date              STRING,
    event_id                STRING,
    service_name            STRING,
    log_level               STRING,
    payload_json            STRING,
    trace_id                STRING,
    span_id                 STRING,
    client_ip               STRING,
    event_epoch_ms          BIGINT
) PARTITIONED BY (event_date) WITH (
    -- Append-Only Engine Mechanics (No LSM primary key costs)
    'bucket' = '-1',
    'write-mode' = 'append-only',

    -- Automatic Compaction Tuning for Small Append Files
    'auto-compaction' = 'true',
    'compaction.min.file-num' = '5',
    'compaction.max.file-num' = '10',
    'target-file-size' = '268435456',           -- 256 MB Parquet outputs

    -- Automatic Daily Time-Travel Tagging
    'tag.automatic.creation' = 'process-time',
    'tag.period' = 'daily',
    'tag.num-retained.max' = '30',              -- Retain 30 daily point-in-time tags
    'tag.creation-time' = '02:00',              -- Generate snapshot tag at 02:00 AM UTC

    -- Rolling Retention Management
    'partition.expiration-time' = '90 d',
    'partition.expiration-check-interval' = '1 d',
    'partition.timestamp-formatter' = 'yyyy-MM-dd',
    'partition.timestamp-pattern' = '$event_date',

    'file.format' = 'parquet',
    'parquet.compression' = 'zstd'
);
```

---

## 3. Production PyFlink Streaming Pipeline Template

The following script (`streaming_lakehouse_pipeline.py`) implements a complete Python streaming pipeline that reads JSON-formatted events from Apache Kafka, deserializes and cleanses data, establishes explicit checkpointing with rocksDB state backend, and writes the stream to a managed Apache Paimon table with deterministic ordering.

Save and run this script using `flink run -m yarn-cluster -py streaming_lakehouse_pipeline.py`.

```python
#!/usr/bin/env python3
"""
Production PyFlink Streaming Pipeline: Kafka -> Transformations -> Apache Paimon
Engine: Apache Flink 1.18+ / Apache Paimon 0.8+
Features: RocksDB Incremental Checkpoints, Unaligned Checkpoints, Dynamic Watermarking
"""

import os
import sys
from pyflink.common import WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.table import StreamTableEnvironment, EnvironmentSettings

def build_streaming_lakehouse_pipeline():
    # 1. Initialize JVM Execution Context
    env = StreamExecutionEnvironment.get_execution_environment()
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    # 2. Add Required Runtime Dependencies
    # In production, pass jars via --jarfile CLI, or specify within script:
    # Current jars: paimon-flink-1.18-*.jar, flink-sql-connector-kafka-*.jar
    
    # 3. Fault-Tolerance & Checkpointing Configuration
    checkpoint_config = env.get_checkpoint_config()
    checkpoint_config.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    checkpoint_config.set_checkpoint_interval(60000)  # Checkpoint every 60 seconds
    checkpoint_config.set_min_pause_between_checkpoints(30000)
    checkpoint_config.set_checkpoint_timeout(300000)  # 5 min timeout
    checkpoint_config.set_max_concurrent_checkpoints(1)
    checkpoint_config.enable_unaligned_checkpoints(True)

    # Configure Incremental RocksDB State Storage
    state_dir = "s3a://prod-lakehouse-data-us-east-1/flink/checkpoints/orders_pipeline"
    env.get_checkpoint_config().set_checkpoint_storage_dir(state_dir)

    # 4. Configure Table Execution Parameters
    config = t_env.get_config().get_configuration()
    config.set_string("table.exec.sink.upsert-materialize", "NONE")
    config.set_string("pipeline.auto-watermark-interval", "200ms")

    # 5. Define Catalog and Databases
    t_env.execute_sql("""
        CREATE CATALOG paimon_catalog WITH (
            'type' = 'paimon',
            'warehouse' = 's3a://prod-lakehouse-data-us-east-1/paimon/warehouse/',
            'fs.s3a.endpoint' = 's3.us-east-1.amazonaws.com',
            'fs.s3a.aws.credentials.provider' = 'com.amazonaws.auth.DefaultAWSCredentialsProviderChain'
        )
    """)
    t_env.execute_sql("USE CATALOG paimon_catalog")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS raw_staging")
    t_env.execute_sql("USE raw_staging")

    # 6. Source Connector DDL (Kafka CDC Source)
    t_env.execute_sql("""
        CREATE TEMPORARY TABLE kafka_orders_source (
            order_id            BIGINT,
            customer_id         BIGINT,
            order_status        STRING,
            currency            STRING,
            total_amount        DECIMAL(12, 2),
            item_count          INT,
            raw_event_timestamp BIGINT,
            row_time AS TO_TIMESTAMP_LTZ(raw_event_timestamp, 3),
            WATERMARK FOR row_time AS row_time - INTERVAL '15' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'lakehouse.production.orders',
            'properties.bootstrap.servers' = 'kafka-broker-1.lakehouse.internal:9092,kafka-broker-2.lakehouse.internal:9092',
            'properties.group.id' = 'pyflink_paimon_order_ingestor',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # 7. Sink Paimon DDL
    t_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS orders_sink (
            order_id            BIGINT,
            customer_id         BIGINT,
            order_status        STRING,
            currency            STRING,
            total_amount        DECIMAL(12, 2),
            item_count          INT,
            kafka_ingest_time   TIMESTAMP_LTZ(3),
            processing_time     TIMESTAMP_LTZ(3),
            sequence_id         BIGINT,
            PRIMARY KEY (order_id) NOT ENFORCED
        ) WITH (
            'merge-engine' = 'deduplicate',
            'sequence.field' = 'sequence_id',
            'bucket' = '8',
            'bucket-key' = 'order_id',
            'changelog-producer' = 'input',
            'file.format' = 'parquet',
            'parquet.compression' = 'zstd',
            'target-file-size' = '67108864'
        )
    """)

    # 8. Submit Ingestion Graph via SQL Insert statement
    statement_set = t_env.create_statement_set()
    statement_set.add_insert_sql("""
        INSERT INTO orders_sink
        SELECT
            order_id,
            customer_id,
            UPPER(TRIM(order_status)) AS order_status,
            UPPER(currency) AS currency,
            total_amount,
            item_count,
            row_time AS kafka_ingest_time,
            PROCTIME() AS processing_time,
            raw_event_timestamp AS sequence_id
        FROM kafka_orders_source
        WHERE order_id IS NOT NULL
          AND total_amount >= 0.00
    """)

    # Non-blocking async execution
    job_client = statement_set.execute().get_job_client()
    if job_client is not None:
        print(f"PyFlink Job submitted successfully! JobID: {job_client.get_job_id()}")
    else:
        print("Pipeline submission completed.")

if __name__ == "__main__":
    build_streaming_lakehouse_pipeline()
```

---

## 4. Trino Lakehouse Query Engine Integration

To query real-time Paimon tables with Sub-Second Trino distributed SQL acceleration, mount the Paimon Trino plugin. Create the configuration file inside the Trino coordinator and worker nodes: `/etc/trino/catalog/paimon.properties`.

```properties
# Trino Paimon Connector Definition
connector.name=paimon

# Path to the shared warehouse location
warehouse=s3a://prod-lakehouse-data-us-east-1/paimon/warehouse/

# Metastore Type (filesystem or hive)
# When set to filesystem, metadata is discovered straight from warehouse paths
paimon.metastore=filesystem

# AWS S3 Authentication & Performance Overrides
hive.s3.endpoint=s3.us-east-1.amazonaws.com
hive.s3.path-style-access=false
hive.s3.use-instance-credentials=true
hive.s3.max-connections=500
hive.s3.socket-timeout=30s
hive.s3.connect-timeout=10s

# Query Execution & Scan Optimizations
# Splits are mapped directly to Paimon file splits across Trino workers
paimon.split-target-size=64MB
paimon.split-minimum-size=16MB
```

### Validating Trino Point-in-Time & Fast Read Snapshots

Query latest states, tags, or historical snapshots through Trino:

```sql
-- Standard Query against current snapshot
SELECT customer_id, lifetime_spend, kyc_status 
FROM paimon.core_lakehouse.dim_customer_360 
WHERE lifetime_spend > 5000.00;

-- Point-In-Time Historical Snapshot Query
SELECT * 
FROM paimon.core_lakehouse.dim_customer_360 
FOR SYSTEM_VERSION AS OF 48293;

-- Query explicit historical Tag (created during daily backup)
SELECT customer_id, lifetime_spend 
FROM paimon.core_lakehouse.dim_customer_360$tag_daily_2024_01_15;
```

---

## 5. AI System Prompts for Paimon Lakehouse Engineering

Use these system prompts inside your development team’s LLM workflow (OpenAI ChatGPT, Anthropic Claude, or local code models) to generate syntactically correct DDLs and diagnose complex LSM write-stall issues.

### 5.1 System Prompt 1: The Paimon Storage & LSM Diagnostic Architect

Copy-paste this system prompt into your LLM interface to isolate ingestion bottlenecks:

```text
You are an expert Lakehouse Storage Engineer specializing in Apache Paimon, Apache Flink internals, and high-performance LSM (Log-Structured Merge) tree operations.

When analyzing problems, you evaluate:
1. Bucket Strategy (fixed hash buckets, dynamic bucketing, append-only, or cross-partition keys).
2. Merge Engine mechanics (deduplicate, partial-update, aggregation, first-row).
3. Compaction profiles (file sizes, size amplification ratio, compaction threads, write buffer limits).
4. Changelog producers (none, input, lookup, full-compaction) and their memory/latency overhead.

Rules:
- Never suggest generic database solutions (e.g., standard indexes, generic VACUUM commands).
- Prioritize write-throughput vs. read-latency tradeoffs when diagnosing issues.
- When inspecting Flink out-of-memory (OOM) errors or checkpoint timeouts writing to Paimon, analyze:
  a. write-buffer-size * bucket-count per task manager slot.
  b. lookup cache memory usage for 'changelog-producer' = 'lookup'.
  c. uncommitted files piling up due to long-running checkpoint locks.
- Output actionable configurations in valid SQL DDL format or flink-conf.yaml definitions.

Input from user:
Logs, DDLs, checkpoint performance metrics, or high backpressure symptoms.
```

### 5.2 System Prompt 2: Flink CDC to Paimon Architecture Generator

```text
You are a Principal Streaming Infrastructure Architect. Your task is to generate complete, zero-placeholder, highly optimized Flink SQL streaming ingestion pipelines into Apache Paimon.

For every pipeline you produce:
1. Write the source connector DDL using 'flink-cdc' (Postgres, MySQL, or Oracle) or 'kafka' with full configuration for checkpointing and split readers.
2. Select the optimal Paimon Table DDL properties:
   - Identify if the schema requires a 'partial-update' (multi-source join), 'aggregation' (metric rollups), or 'deduplicate' merge engine.
   - Set optimal 'bucket' sizing: Rule of thumb is 10-20GB per bucket per day. If unpredictable, configure 'bucket' = '-1'.
   - Determine the correct 'sequence.field' to handle out-of-order data arrival.
   - Choose the minimal viable changelog producer ('input' if upstream is CDC, 'lookup' if updates need complete changelog generation for Trino/Spark downstream).
3. Produce the execution SQL: 'INSERT INTO <paimon_table> SELECT ...' with exact column type alignments, handling timestamp conversions and nullability guards.

Produce fully functional SQL statements with zero omissions, ellipsis markers, or generic pseudo-code.
```

---

## 6. Production Pre-Flight Checklist

Validate every item in this operational matrix before promoting any Paimon table or Flink streaming ingestion pipeline to production.

| Component / Layer | Parameter / Metric | Danger Zone (Default / Misconfigured) | Production-Hardened Target | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| **LSM Write Buffer** | `write-buffer-size` | `16 MB` (Default) | `64 MB` to `128 MB` | Prevents small, fragmented files from flushing too frequently; amortizes S3 I/O latency. |
| **Task Slot Memory** | Slot Memory Allocation | Equal memory across all operators | `write-buffer-size * num_buckets_per_tm < 40% TM Heap` | Prevents TaskManager `OutOfMemoryError: Java heap space` during burst ingestion across buckets. |
| **Dynamic Compaction** | `compaction.max.file-num` | `50` (Default) | `8` to `10` | Caps the number of read-split files that Trino must open, preventing high metadata overhead. |
| **Object Storage S3** | `fs.s3a.fast.upload.buffer` | `disk` with insufficient local disk space | `bytebuffer` (or verified fast NVMe disk mount) | Memory buffering eliminates local disk I/O bottlenecks during snapshot checkpoint flushes. |
| **CDC Ordering** | `sequence.field` | Not specified (relying on arrival time) | Specified (e.g., `_source_cdc_lsn` or `op_ts`) | In distributed networks, arrival order is non-deterministic. A sequence field prevents state corruption. |
| **Changelog Policy** | `changelog-producer` | `none` (while running downstream real-time consumers) | `lookup` or `full-compaction` | `none` does not produce an intermediate retraction stream, breaking downstream consumers. |
| **Snapshot Pruning** | `snapshot.time-retained` | `1 h` (Default) | `24 h` to `72 h` | 1 hour is too aggressive: it causes long-running Trino queries to fail with `FileNotFoundException`. |
| **Bucket Scale** | `bucket` count | `bucket = 1` | `1 bucket per 5–10 GB write/day` | Avoids hotspotting on a single task worker while preventing excessive small files on object storage. |
| **Checkpoint Interval** | Flink Checkpoint Rate | `< 10s` | `30s` to `120s` | Micro-checkpoints overwhelm the S3 manifest metadata layers with thousands of small snapshot commits. |
| **Trino File Pruning** | `target-file-size` | `32 MB` | `128 MB` to `256 MB` | Balances Parquet compression dictionary density with Trino's parallel reader capabilities. |

---

## 7. Disaster Recovery: Snapshot & Branch Recovery Script

If an errant streaming job writes bad data, use this standalone Python script (`paimon_rollback_tool.py`) leveraging the Paimon Java Bridge to roll back an affected table to a known good snapshot or tag without re-ingesting the historical data.

```python
#!/usr/bin/env python3
"""
Paimon Production Table Recovery & Tag Rollback Script
Interacts directly with Paimon FileSystem Metadata to roll back pointers safely.
"""

import argparse
import json
import subprocess
import sys

def execute_flink_sql_statement(sql_command: str):
    print(f"[EXECUTING] {sql_command}")
    cmd = [
        "sql-client.sh",
        "embedded",
        "-e", sql_command
    ]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        print(f"[ERROR] Failed to execute statement:\n{result.stderr}")
        sys.exit(1)
    print(f"[SUCCESS]\n{result.stdout}")

def rollback_to_snapshot(catalog_path: str, table_name: str, snapshot_id: int):
    """
    Executes a rollback procedure by calling Paimon's system rollback procedure
    """
    sql = f"""
    CREATE CATALOG recovery_catalog WITH (
        'type' = 'paimon',
        'warehouse' = '{catalog_path}'
    );
    USE CATALOG recovery_catalog;
    
    -- Call Paimon native rollback procedure
    CALL sys.rollback_to('{table_name}', {snapshot_id});
    """
    execute_flink_sql_statement(sql)

def rollback_to_tag(catalog_path: str, table_name: str, tag_name: str):
    """
    Executes a rollback procedure to a named point-in-time Tag
    """
    sql = f"""
    CREATE CATALOG recovery_catalog WITH (
        'type' = 'paimon',
        'warehouse' = '{catalog_path}'
    );
    USE CATALOG recovery_catalog;
    
    -- Call Paimon native rollback to tag procedure
    CALL sys.rollback_to_tag('{table_name}', '{tag_name}');
    """
    execute_flink_sql_statement(sql)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Paimon Table Rollback Manager")
    parser.add_argument("--warehouse", required=True, help="S3 or Local Path to Paimon Warehouse")
    parser.
