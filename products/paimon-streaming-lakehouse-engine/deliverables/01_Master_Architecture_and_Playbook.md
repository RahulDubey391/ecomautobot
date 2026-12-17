# Module 1: Complete Architecture & Core Playbook

This module delivers the complete storage, compute, and transaction model for the **Production Apache Paimon Streaming Lakehouse Engine**. It details the physical layout on S3/MinIO, the log-structured merge-tree (LSM) implementation, changelog generation semantics, merge engine trade-offs, and end-to-end integration across Apache Flink and Trino.

---

## 1. Physical Storage Architecture & Object Store Layout

Apache Paimon structures data as a distributed multi-bucket Log-Structured Merge-tree (LSM) directly on top of raw blob storage (Amazon S3, MinIO, Google Cloud Storage, or Azure Data Lake Storage Gen2). Unlike traditional data lakes (such as Apache Iceberg or Apache Hudi) that operate primarily on Copy-on-Write (CoW) or position/equality-delete merge-on-read paradigms, Paimon adopts an LSM storage engine per bucket. This design provides high-throughput streaming writes and low-latency point/range lookups.

### 1.1 Object Storage Directory Layout

Every Paimon table resides within a deterministic directory tree governed by its partitioning strategy and bucket allocation. Below is the physical layout for a table partitioned by `dt` with 2 buckets per partition, backed by an S3 bucket:

```text
s3://lakehouse-warehouse/analytics.db/orders/
├── schema/
│   ├── schema-0
│   └── schema-1
├── snapshot/
│   ├── EARLIEST
│   ├── LATEST
│   ├── snapshot-1
│   ├── snapshot-2
│   └── snapshot-3
├── manifest/
│   ├── manifest-list-4a2b1c8e-snapshot-1
│   ├── manifest-list-8f3e2d1a-snapshot-2
│   ├── manifest-3c2b1a0f-0
│   └── manifest-7d8e9f0a-1
└── dt=2025-01-15/
    ├── bucket-0/
    │   ├── data-4e3f2a1b-0.orc          <-- Level 0 (L0)
    │   ├── data-9d8c7b6a-0.orc          <-- Level 0 (L0)
    │   ├── data-1a2b3c4d-1.orc          <-- Level 1 (L1)
    │   ├── data-5e6f7a8b-2.orc          <-- Level 2 (L2)
    │   └── changelog-4e3f2a1b-0.orc     <-- Out-of-band Changelog (if enabled)
    └── bucket-1/
        ├── data-3b2a1c0d-0.orc
        └── data-7f8e9d0c-1.orc
```

### 1.2 Metadata and Data Components

1. **`schema/` Directory**:
   - Contains immutable schema files named monotonically (`schema-0`, `schema-1`).
   - Every schema change (e.g., `ALTER TABLE ADD COLUMN`) appends a new immutable JSON schema file. The table metadata references the active `schema-id`.

2. **`snapshot/` Directory**:
   - Snapshot metadata drives Atomicity, Consistency, and Isolation (ACID).
   - `snapshot-N`: A JSON file documenting the state at commit $N$. Contains pointers to:
     - `baseManifestList`: The baseline manifest list for the snapshot.
     - `deltaManifestList`: Files added, updated, or marked for deletion in this specific transaction.
     - `changelogManifestList`: Pointers to changelog files (when external changelog producers are active).
     - Commit user, commit identifier, watermark timestamp, and snapshot type (`Append`, `Compact`, or `Overwrite`).
   - `EARLIEST` and `LATEST`: Single-line atomic pointer files containing the current integer sequence IDs for snapshot lifecycle tracking and retention management.

3. **`manifest/` Directory**:
   - Manifest Lists reference individual Manifest Files.
   - Manifest Files contain binary Avro entries detailing the physical data files (`data-*.orc` or `data-*.parquet`).
   - Each manifest entry records: File name, file size, bucket ID, level (L0 to $L_{max}$), minimum/maximum statistics per column, and null value counts.

4. **Partition / `bucket-N/` Directory**:
   - Data is routed to `bucket-N` via:
     $$\text{Bucket} = \left( \text{MurmurHash3}(\text{bucket\_key}) \pmod{\text{num\_buckets}} \right)$$
   - Inside each bucket, files are strictly segregated into LSM Levels ($0 \le L \le N$).

### 1.3 LSM-Tree Internal Mechanics per Bucket

```
+-------------------------------------------------------------------------+
|                              BUCKET-0                                   |
|                                                                         |
|  +-------------------------------------------------------------------+  |
|  | In-Memory Write Buffer (SortBuffer / SkipList)                     |  |
|  | Capacity: write-buffer-size (e.g., 64MB)                           |  |
|  +-------------------------------------------------------------------+  |
|                                |                                        |
|                          Flush | (spill)                                |
|                                v                                        |
|  +-------------------------------------------------------------------+  |
|  | Level 0 (L0): Multiple unmerged ORC/Parquet files                  |  |
|  | Key ranges overlap. Requires merge-on-read across all L0 files.   |  |
|  | [data-A.orc: K1..K100]  [data-B.orc: K20..K80]                     |  |
|  +-------------------------------------------------------------------+  |
|                                |                                        |
|              Compaction Action | Minor Compaction (Size-Tiered/Leveled) |
|                                v                                        |
|  +-------------------------------------------------------------------+  |
|  | Level 1 (L1): Sorted, strictly non-overlapping key ranges          |  |
|  | [data-C.orc: K1..K49]   [data-D.orc: K50..K100]                    |  |
|  +-------------------------------------------------------------------+  |
|                                |                                        |
|              Compaction Action | Major Compaction                       |
|                                v                                        |
|  +-------------------------------------------------------------------+  |
|  | Level 2 (L2 - Max Level): Compacted Base Data                      |  |
|  | [data-E.orc: K1..K500]  [data-F.orc: K501..K1000]                  |  |
|  +-------------------------------------------------------------------+  |
+-------------------------------------------------------------------------+
```

* **Level 0 (L0)**: Incoming records are buffered in an in-memory `SortBuffer`. Once full (or on a Flink checkpoint), the buffer is sorted by `(primary_key, sequence_field)` and flushed to L0. L0 files have overlapping key spaces.
* **Level 1 to Level Max**: Background or inline compaction merges overlapping L0 files into L1, and cascades down to $L_{max}$. Any Level $L \ge 1$ guarantees that **no two data files have overlapping key intervals**, allowing binary search pruning via manifest min/max statistics during scan phases.

---

## 2. Table Engine Architecture: Primary Key vs. Append-Only

Paimon provides two primary storage engines configured via `'type' = 'table'` (default) or `'type' = 'append-only'`.

```
                            Table Type Selection
                                     │
                 ┌───────────────────┴───────────────────┐
                 ▼                                       ▼
        Primary Key Table                       Append-Only Table
  ('type'='table', with PK)                 ('type'='append-only')
                 │                                       │
      ┌──────────┴──────────┐                     ┌──────┴──────┐
      ▼                     ▼                     ▼             ▼
LSM Engine           Merge Engine              Append      Scalable Log
(Key-based point     (Resolution Logic)       (No PK,      (Batch write,
 lookups & updates)         │               Fast ingest)   time-series)
             ┌──────────────┼──────────────┬──────────────┐
             ▼              ▼              ▼              ▼
        Deduplicate   Partial-Update  Aggregation     First-Row
        (Keep latest  (Field-level    (Pre-aggregate (Keep initial
         or by seq)    in-place)       via metrics)   record)
```

### 2.1 Primary Key Tables

Primary key tables are required when records undergo CDC modifications (`+I`, `-U`, `+U`, `-D`). A primary key table enforces uniqueness over the key columns and applies an internal merge engine to resolve conflicts during compaction or read-merge phases.

#### Merge Engines Matrix

| Merge Engine | Operational Mechanism | Changelog Compatibility | Latency Impact | Optimal Use Case |
| :--- | :--- | :--- | :--- | :--- |
| `deduplicate` (Default) | Keeps the latest record based on the highest `sequence.field` value. If no sequence field is defined, it defaults to the order of arrival. Discards earlier versions. | Direct compatibility with `lookup`, `full-compaction`, and `input`. | Lowest write-amplification; fast compaction. | Standard CDC replication from OLTP DBs (PostgreSQL, MySQL Debezium). |
| `partial-update` | Updates a subset of columns in place. Null values in incoming records do not overwrite existing non-null values (unless explicit null-override configs are supplied). | Requires `changelog-producer = 'lookup'` to reconstruct the pre-image. | Higher memory usage during write; requires read lookup for updates. | Multiple independent upstream streams populating different attributes of the same entity (e.g., user profiles). |
| `aggregation` | Aggregates column values according to pre-defined relational aggregate functions (e.g., `sum`, `min`, `max`, `replace_if_not_null`, `collect`). | Requires `changelog-producer = 'lookup'` if consumed by downstream streaming retraction jobs. | CPU-intensive during compaction; memory-bound with large aggregate states. | Pre-aggregated real-time metrics, streaming rollups, real-time counters. |
| `first-row` | Preserves the first row received for a given primary key; all subsequent mutations for that key are discarded. | Generates only `+I` inserts; does not support deletion/updates. | Near zero compaction overhead; fast deduping. | Clickstream event de-duplication, initial user acquisition tracking. |

#### Complete Flink DDL: Primary Key Table with Partial-Update

```sql
CREATE TABLE orders_merged_profile (
    order_id STRING,
    user_id BIGINT,
    order_status STRING,
    payment_method STRING,
    total_amount DECIMAL(10, 2),
    shipping_address STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket' = '4',
    'bucket-key' = 'order_id',
    'merge-engine' = 'partial-update',
    'sequence.field' = 'updated_at',
    'partial-update.ignore-delete' = 'true',
    'fields.order_status.sequence-group' = 'status_group',
    'fields.payment_method.sequence-group' = 'status_group',
    'fields.total_amount.sequence-group' = 'payment_group',
    'fields.shipping_address.sequence-group' = 'shipping_group',
    'changelog-producer' = 'lookup',
    'lookup.cache-file-retention' = '1h',
    'lookup.cache-max-disk-size' = '100gb'
);
```

### 2.2 Append-Only Tables

Append-Only tables (`'type' = 'append-only'`) discard the LSM key-sorting requirement. Incoming writes are written sequentially into files within buckets.

* **Bucket Modes**:
  * `bucket = -1` (Unaware Bucket Mode): Flink tasks write data files independently without hash routing. Eliminates data skew caused by key distribution. Compaction tasks run independently via dedicated compaction coordinators.
  * `bucket = N` ($N \ge 1$): Data is routed by hash partitions. Suitable if downstream batch engines require clustered scans on specific keys.
* **Small File Management**:
  * Paimon automatically launches small file auto-compaction during continuous streaming writes. When the cumulative size of small files crosses `compaction.min.file-num`, they are combined into target-sized files (`target-file-size` = 128MB).

#### Complete Flink DDL: High-Throughput Append-Only Logs

```sql
CREATE TABLE system_telemetry_events (
    event_id STRING,
    host_name STRING,
    metric_name STRING,
    metric_value DOUBLE,
    log_payload STRING,
    event_timestamp TIMESTAMP(3)
) PARTITIONED BY (host_name) WITH (
    'type' = 'append-only',
    'bucket' = '-1',
    'file.format' = 'parquet',
    'target-file-size' = '128 mb',
    'compaction.min.file-num' = '5',
    'compaction.max.file-num' = '20',
    'auto-compaction' = 'true',
    'compaction.early.max.file-num' = '50'
);
```

---

## 3. Changelog Producer Mechanics

When downstream consumers (such as Flink streaming SQL queries, Kafka export tasks, or materialized view processors) read from a Paimon Primary Key table as a dynamic stream, Paimon must supply changelog records containing before-images (`-U`) and after-images (`+U`).

```
                              Incoming Record (+U / Update)
                                            │
               ┌────────────────────────────┴────────────────────────────┐
               ▼                                                         ▼
       changelog-producer = 'none'                               changelog-producer = 'input'
  +---------------------------------------+                 +---------------------------------------+
  | No changelog files generated.         |                 | Relies directly on upstream stream.   |
  | Downstream sees only after-image (+I).|                 | Must be a complete CDC source.        |
  | Retraction queries produce INCORRECT  |                 | Zero read amplification on write.     |
  | downstream aggregations!              |                 | Preserves (-U, +U, -D) input records. |
  +---------------------------------------+                 +---------------------------------------+
               │                                                         │
               ▼                                                         ▼
       changelog-producer = 'lookup'                        changelog-producer = 'full-compaction'
  +---------------------------------------+                 +---------------------------------------+
  | Ingests data -> Looks up old record   |                 | Buffers delta writes in LSM.          |
  | in local RocksDB/SSD cache or files.  |                 | Generates changelog ONLY when full    |
  | Emits (-U Old, +U New) immediately.   |                 | compaction completes at checkpoint.   |
  | High fidelity, slightly higher write  |                 | High checkpoint-to-checkpoint         |
  | amplification.                        |                 | latency (e.g., 5-10 minutes).         |
  +---------------------------------------+                 +---------------------------------------+
```

### 3.1 Deep Comparative Analysis

| Mode | Mechanism | Checkpoint / Flush Behavior | Disk / Memory Overhead | E2E Latency |
| :--- | :--- | :--- | :--- | :--- |
| `none` | No intermediate changelog files are generated. Only data files are emitted. Downstream readers perform scans and infer changes only across snapshot diffs. | Default write path. Data flushed directly to L0. | Zero overhead. | Not suitable for downstream retractions. |
| `input` | Preserves and writes incoming changelog frames (`-U`, `+U`, `-D`, `+I`) directly to dedicated `changelog-*.orc` files. Requires the ingestion source to be an explicit CDC stream (e.g., Flink CDC, Debezium, Kafka Canal). | Incoming records are dual-written: row values update the write-buffer; original CDC operations are written to the changelog buffer. | Modest; negligible compute overhead, ~1.5x disk I/O. | Equal to Flink Checkpoint Interval ($O(\text{seconds})$). |
| `lookup` | Before committing an update into the LSM buffer, Paimon queries its local RocksDB-backed lookup cache (and on cache-miss, the on-disk LSM tree) to extract the old value, and emits both `-U` and `+U`. | Every update performs a point-lookup on the key. If found, a `-U` is constructed and sent to the changelog stream alongside `+U`. | Moderate to High. Requires SSD space for RocksDB local cache storage (`lookup.cache-max-disk-size`). | Real-time / Equal to Flink Checkpoint Interval ($O(\text{seconds})$). |
| `full-compaction` | Compares data snapshots via background full compactions. Reconstructs changelog data strictly during scheduled full LSM compactions. | Decoupled from fast-path flushes. Postpones changelog generation until all levels are fully compacted and resolved. | Low write-path amplification, but bursts of high CPU and I/O during scheduled compaction cycles. | High latency. Driven by `full-compaction.delta-commits` interval ($O(\text{minutes})$ to $O(\text{hours})$). |

### 3.2 Decision Engine: Selecting the Producer

```
Is the source an exact CDC feed (Postgres/MySQL CDC)?
    ├── YES ──> Use `changelog-producer = 'input'`
    └── NO  ──> Do you use `partial-update` or `aggregation` merge-engines?
                  ├── YES ──> Use `changelog-producer = 'lookup'`
                  └── NO  ──> Can downstream accept high latency (e.g., minutes)?
                                ├── YES ──> Use `changelog-producer = 'full-compaction'`
                                └── NO  ──> Use `changelog-producer = 'lookup'`
```

---

## 4. Production Engine Integration Matrix: Apache Flink & Trino

### 4.1 Apache Flink 1.18+ Production Configuration

Flink serves as the primary streaming ingestion and mutation engine for Paimon. It requires high-throughput state backends and synchronized checkpoint intervals to govern S3 commit visibility.

#### Production Flink SQL Session Setup

```sql
-- 1. Create S3-Backed Paimon Catalog
CREATE CATALOG paimon_s3 WITH (
    'type' = 'paimon',
    'warehouse' = 's3a://production-lakehouse-data/warehouse',
    'fs.s3a.endpoint' = 's3.us-east-1.amazonaws.com',
    'fs.s3a.fast.upload' = 'true',
    'fs.s3a.fast.upload.buffer' = 'bytebuffer',
    'fs.s3a.multipart.size' = '67108864', -- 64MB
    'fs.s3a.connection.maximum' = '200'
);

USE CATALOG paimon_s3;

-- 2. Define Highly Optimized Streaming Sink Table
CREATE TABLE production_order_events (
    order_id STRING,
    customer_id BIGINT,
    order_status STRING,
    total_price DECIMAL(12, 4),
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket' = '16',
    'bucket-key' = 'order_id',
    'file.format' = 'orc',
    'orc.compress' = 'snappy',
    'write-buffer-size' = '128 mb',
    'write-buffer-spillable' = 'true',
    'lookup.cache-file-retention' = '2 h',
    'changelog-producer' = 'input',
    'snapshot.num-retained.min' = '10',
    'snapshot.num-retained.max' = '30',
    'snapshot.time-retained' = '2 h',
    'continuous.discovery-interval' = '10 s'
);
```

#### Production Flink StreamExecutionEnvironment Settings (Java API / Environment Properties)

When executing continuous writes, tune the Flink engine parameters directly inside `flink-conf.yaml`:

```yaml
# Memory Sizing
taskmanager.memory.process.size: 8192m
taskmanager.memory.framework.heap.size: 1024m
taskmanager.memory.task.heap.size: 3072m
taskmanager.memory.managed.fraction: 0.4

# Checkpoint Mechanics (Governs Snapshot Emission Frequency)
execution.checkpointing.interval: 30s
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.timeout: 5min
execution.checkpointing.min-pause-between-checkpoints: 10s
execution.checkpointing.max-concurrent-checkpoints: 1
state.backend: rocksdb
state.backend.incremental: true

# S3 Object Storage Resiliency
fs.s3a.attempts.maximum: 10
fs.s3a.connection.timeout: 50000
fs.s3a.retry.limit: 10
```

### 4.2 Apache Trino (v435+) Analytics Integration

Trino natively discovers and queries Paimon tables via the official `paimon` connector. It executes cost-based pruning by parsing manifest metadata, eliminating the need to spin up JVM execution runtimes or read uncommitted L0 data.

#### Trino Catalog Configuration (`/etc/trino/catalog/paimon.properties`)

```properties
connector.name=paimon
warehouse=s3a://production-lakehouse-data/warehouse

# S3 Configuration
hive.s3.endpoint=https://s3.us-east-1.amazonaws.com
hive.s3.path-style-access=false
hive.s3.ssl.enabled=true
hive.s3.aws-access-key=AKIAIOSFODNN7EXAMPLE
hive.s3.aws-secret-key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY

# Query Execution Optimizations
paimon.max-split-size=128MB
paimon.split-scan-parallelism=64
```

#### Analytical Query Patterns in Trino

```sql
-- Standard Analytical Point/Aggregation Query
SELECT 
    order_status,
    COUNT(order_id) AS total_orders,
    SUM(total_price) AS aggregate_gross_revenue
FROM paimon.analytics_db.production_order_events
WHERE event_time >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
GROUP BY order_status;

-- Time-Travel Query via Snapshot ID
SELECT * FROM paimon.analytics_db.production_order_events 
/*+ VERSION AS OF 142 */
WHERE order_id = 'ORD_94820194';

-- Time-Travel Query via Timestamp (UTC)
SELECT * FROM paimon.analytics_db.production_order_events 
/*+ TIMESTAMP AS OF '2025-01-15 00:00:00 UTC' */
WHERE customer_id = 992415;
```

---

## 5. Deployment Topology & Local Infrastructure Blueprint

Below is an environment configuration running MinIO, Apache Flink, and Trino locally with Apache Paimon for local development and continuous integration pipelines.

### 5.1 Docker Compose Infrastructure Blueprint

```yaml
version: '3.8'

services:
  minio:
    image: minio/minio:RELEASE.2024-01-18T22-51-28Z
    container_name: lakehouse-minio
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password123
    ports:
      - "9000:9000"
      - "9001:9001"
    command: server /data --console-address ":9001"
    volumes:
      - minio_data:/data

  minio-init:
    image: minio/mc:RELEASE.2024-01-17T20-50-40Z
    container_name: lakehouse-minio-init
    depends_on:
      - minio
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set localminio http://minio:9000 admin password123;
      /usr/bin/mc mb localminio/warehouse;
      /usr/bin/mc anonymous set public localminio/warehouse;
      exit 0;
      "

  jobmanager:
    image: flink:1.18.1-scala_2.12-java17
    container_name: flink-jobmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: jobmanager
        state.backend: filesystem
        state.checkpoints.dir: s3a://warehouse/flink-checkpoints
        s3.endpoint: http://minio:9000
        s3.path-style-access: true
        s3.access-key: admin
        s3.secret-key: password123
        classloader.resolve-order: parent-first
    ports:
      - "8081:8081"
    command: jobmanager

  taskmanager:
    image: flink:1.18.1-scala_2.12-java17
    container_name: flink-taskmanager
    depends_on:
      - jobmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: jobmanager
        taskmanager.numberOfTaskSlots: 4
        s3.endpoint: http://minio:9000
        s3.path-style-access: true
        s3.access-key: admin
        s3.secret-key: password123
    command: taskmanager

  trino:
    image: trinodb/trino:435
    container_name: lakehouse-trino
    ports:
      - "8080:8080"
    volumes:
      - ./trino-catalog:/etc/trino/catalog

volumes:
  minio_data:
```

---

## 6. Production Tuning, Sizing, and Validation Playbook

### 6.1 Capacity Sizing Rules of Thumb

1. **Bucket Cardinality Rule**:
   * Set target file sizes to **128 MB** or **256 MB**.
   * Calculate bucket allocations based on peak ingestion throughput:
     $$\text{Target Buckets} = \left\lceil \frac{\text{Daily Input Volume (MB)}}{1024 \times 2} \right\rceil$$
   * For continuous streaming writes via Flink, provision roughly:
     $$\text{Number of Buckets} = k \times \text{TaskManager VCPUs}$$
     *(where $k \in [0.5, 1.0]$ to balance parallelism without incurring excessive write handles).*

2. **Memory Allocation**:
   * Configure `write-buffer-size`: Set to **64MB** or **128MB** per bucket.
   * If memory pressure triggers out-of-memory errors on task managers:
     ```sql
     'write-buffer-spillable' = 'true',
     'write-buffer-spill-disk-paths' = '/tmp/paimon-spill'
     ```

### 6.2 LSM Compaction Tuning Matrix

| Tuning Flag | Default | Recommended Production Value | Architectural Rationale |
| :--- | :--- | :--- | :--- |
| `compaction.max-level` | `5` | `4` or `5` | Controls LSM depth. Smaller values decrease read amplification at the cost of higher compaction write overhead. |
| `compaction.min.file-num` | `5` | `4` | Minimum number of overlapping L0 files required to trigger a minor compaction cycle. |
| `compaction.max.file-num` | `10` | `8` | Maximum number of files processed during a single compaction task to prevent CPU/IO spikes. |
| `target-file-size` | `128 mb` | `128 mb` (Fast Read) / `256 mb` (Bulk Batch) | Controls output size for fully compacted level data files. |
| `num-sorted-run.stop-trigger` | `11` | `8` | Backpressure mechanism: pauses flushes if too many uncompacted sorted runs exist, preventing unbounded write amplification. |

### 6.3 Pre-Production Validation Runbook

Run these checks to confirm the deployment is stable:

```bash
# 1. Validate that Flink checkpoints complete within acceptable duration
# The delta between triggers should not diverge; duration must remain under 50% of the checkpoint window.
curl -s http://localhost:8081/jobs/<JOB_ID>/checkpoints | jq '.latest.completed.end_to_end_duration'

# 2. Confirm no uncontrolled Small-File Sprawl occurs on S3
# Monitor total file counts vs. overall partition byte-sizes.
aws --endpoint-url http://localhost:9000 s3 ls s3://warehouse/analytics.db/orders/dt=2025-01-15/ --recursive --summarize

# 3. Detect LSM Write Stalls in Flink TaskManager logs
# Look for: "Too many sorted runs, wait for compaction finished..."
# Remediate by scaling up task manager memory, increasing bucket counts, or enabling dedicated compaction workers:
# Run: 'num-sorted-run.compaction-trigger' = '4'
```

### 6.4 Production Deployment Checklist

```text
[ ] Catalog S3 credentials verified (IAM roles configured via WebIdentityToken or AssumeRole; no raw keys).
[ ] Exactly-Once checkpointing enabled in Flink with an interval between 1
