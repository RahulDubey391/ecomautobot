# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Enterprise Change Data Capture (CDC) Architecture Blueprint

Capturing changes from mission-critical OLTP datastores directly into an analytics lakehouse requires an architecture that guarantees exactly-once delivery, deterministic deduplication, out-of-order event handling, and automatic schema evolution. 

The architecture below bypasses traditional Kafka-centric intermediate landing buffers by running a high-throughput, distributed Apache Flink CDC runtime directly into Primary Key Apache Paimon tables managed on Amazon S3 or S3-compatible object storage.

```
+------------------------------------+
|  Aurora MySQL / PostgreSQL Engine  |
|  (binlog_format=ROW / pgoutput)    |
+-----------------+------------------+
                  |
                  | Direct Netty TCP Streams (No Intermediate Kafka)
                  v
+-----------------+---------------------------------------------------+
| Flink CDC Stream Pipeline Job (RocksDB State Backend)                |
| - Schema Evolution Detection (DDL sync)                             |
| - Primary Key Hash Routing                                          |
| - Changelog Normalization                                           |
+-----------------+---------------------------------------------------+
                  |
                  | Direct Two-Phase Commit Writes
                  v
+-----------------+---------------------------------------------------+
| Apache Paimon Primary Key Lakehouse Table                           |
| - Changelog Producer: Lookup / Full-Compaction                      |
| - File Format: Apache ORC with ZSTD Compression                     |
| - Storage: AWS S3 / MinIO Object Storage Engine                     |
+---------------------------------------------------------------------+
```

### Production Flink CDC to Paimon DDL Blueprint

This deployment script instantiates an end-to-end continuous CDC pipeline from a production MySQL transaction store into an ACID-compliant Paimon primary key table. It incorporates an explicit `sequence.field` to reconcile out-of-order network arrival and a `lookup` changelog producer for continuous downstream streaming consumption.

```sql
-- Step 1: Create Flink CDC Source Connector Table
CREATE TABLE default_catalog.default_database.mysql_customer_orders_cdc (
    order_id            BIGINT NOT NULL,
    customer_id         BIGINT NOT NULL,
    order_status        VARCHAR(32) NOT NULL,
    total_amount        DECIMAL(12, 2) NOT NULL,
    currency            VARCHAR(3) NOT NULL,
    payment_method      VARCHAR(32),
    shipping_address    STRING,
    billing_address     STRING,
    metadata_json       STRING,
    created_at          TIMESTAMP(3) NOT NULL,
    updated_at          TIMESTAMP(3) NOT NULL,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector'                         = 'mysql-cdc',
    'hostname'                          = 'aurora-mysql-writer.internal.net',
    'port'                              = '3306',
    'username'                          = 'lakehouse_cdc_user',
    'password'                          = 'P@1m0n_Prod_Secure_K3y!9',
    'database-name'                     = 'ecommerce_platform',
    'table-name'                        = 'orders',
    'server-id'                         = '54001-54004',
    'scan.startup.mode'                 = 'initial',
    'scan.incremental.snapshot.enabled' = 'true',
    'scan.incremental.snapshot.chunk.size.mb' = '64',
    'scan.snapshot.fetch.size'          = '4096',
    'connect.timeout'                   = '30s',
    'heartbeat.interval.ms'             = '10000',
    'debezium.snapshot.locking.mode'    = 'none'
);

-- Step 2: Register Paimon Catalog
CREATE CATALOG paimon_s3_catalog WITH (
    'type'                      = 'paimon',
    'warehouse'                 = 's3://production-lakehouse-warehouse/paimon/',
    'metastore'                 = 'hive',
    'uri'                       = 'thrift://hive-metastore.internal.net:9083',
    's3.endpoint'               = 'https://s3.us-east-1.amazonaws.com',
    'fs.s3a.aws.credentials.provider' = 'com.amazonaws.auth.DefaultAWSCredentialsProviderChain'
);

-- Step 3: Define Production-Grade Paimon Sink Table
CREATE TABLE paimon_s3_catalog.lakehouse_core.customer_orders (
    order_id            BIGINT NOT NULL,
    customer_id         BIGINT NOT NULL,
    order_status        VARCHAR(32) NOT NULL,
    total_amount        DECIMAL(12, 2) NOT NULL,
    currency            VARCHAR(3) NOT NULL,
    payment_method      VARCHAR(32),
    shipping_address    STRING,
    billing_address     STRING,
    metadata_json       STRING,
    created_at          TIMESTAMP(3) NOT NULL,
    updated_at          TIMESTAMP(3) NOT NULL,
    order_date          VARCHAR(10) NOT NULL,
    PRIMARY KEY (order_date, order_id) NOT ENFORCED
) PARTITIONED BY (order_date) WITH (
    'bucket'                            = '16',
    'bucket-key'                        = 'order_id',
    'sequence.field'                    = 'updated_at',
    'changelog-producer'                = 'lookup',
    'lookup.cache-file-retention'       = '1 h',
    'lookup.cache-max-disk-size'        = '50 gb',
    'file.format'                       = 'orc',
    'orc.compress'                      = 'zstd',
    'orc.compress.zstd.level'           = '7',
    'write-buffer-size'                 = '256 mb',
    'write-buffer-spillable'            = 'true',
    'target-file-size'                  = '128 mb',
    'snapshot.num-retained.min'         = '120',
    'snapshot.num-retained.max'         = '240',
    'snapshot.time-retained'            = '24 h'
);

-- Step 4: Execute Continuous Streaming Ingestion with Partition Extraction
INSERT INTO paimon_s3_catalog.lakehouse_core.customer_orders
SELECT 
    order_id,
    customer_id,
    order_status,
    total_amount,
    currency,
    payment_method,
    shipping_address,
    billing_address,
    metadata_json,
    created_at,
    updated_at,
    DATE_FORMAT(created_at, 'yyyy-MM-dd') AS order_date
FROM default_catalog.default_database.mysql_customer_orders_cdc;
```

### Schema Evolution Handling & Propagation

When upstream OLTP systems undergo structural mutations (such as adding columns, dropping non-key attributes, or changing column lengths), streaming pipelines must prevent downstream corruption without requiring hard pipeline restarts.

Paimon natively synchronizes schema definitions via its built-in schema manager. For automated zero-downtime evolution across an entire database, use the Flink CDC Schema Evolution action runner:

```bash
/opt/flink/bin/flink run \
    -d \
    -m yarn-cluster \
    -yjm 4096m \
    -ytm 8192m \
    -ys 4 \
    /opt/flink/lib/paimon-flink-action-0.8.2.jar \
    mysql-sync-database \
    --warehouse s3://production-lakehouse-warehouse/paimon/ \
    --database lakehouse_core \
    --mysql-conf hostname=aurora-mysql-writer.internal.net \
    --mysql-conf port=3306 \
    --mysql-conf username=lakehouse_cdc_user \
    --mysql-conf password=P@1m0n_Prod_Secure_K3y!9 \
    --mysql-conf database-name=ecommerce_platform \
    --including-tables "orders|payments|inventory_units" \
    --table-conf bucket=16 \
    --table-conf changelog-producer=lookup \
    --table-conf sequence.field=updated_at \
    --table-conf file.format=orc \
    --table-conf orc.compress=zstd
```

#### Schema Mutation Rules and Engine Behaviors

| MySQL Alter Operation | Paimon Engine Action | Downstream Impact | Handling Policy |
| :--- | :--- | :--- | :--- |
| `ADD COLUMN col_name TYPE` | Automatically commits new schema version to Lakehouse metadata; reads backfill `NULL` for older files. | Zero down-time, non-blocking. | Safe. Propagated in real-time. |
| `DROP COLUMN col_name` | Removes column from catalog metadata. Underlying data in legacy ORC files is ignored during column projection. | Zero data rewrite required immediately. | Safe. Deleted logically from lake. |
| `RENAME COLUMN old_name TO new_name` | Paimon updates column ID mappings without moving physical Parquet/ORC data files. | Preserves ID lineage natively. | Supported across table format specs. |
| `CHANGE TYPE (INT to BIGINT)` | Promotes schema field. Widening numeric types is accepted natively by the ORC vectorized reader. | Seamlessly parsed. | Supported for numeric expansions. |
| `CHANGE TYPE (Narrowing/Incompatible)` | Paimon throws schema validation exception `IncompatibleSchemaMutationException`. | Job crashes to prevent data loss. | Requires operational manual schema migration step. |

---

## 2. Dedicated Compaction Daemon Architecture

Decoupling data ingestion from the computational cost of merging Log-Structured Merge-tree (LSM) layers is essential for achieving sub-minute end-to-end latency. If writer threads perform multi-way merges of overlapping sorted runs, the write pipeline experiences backpressure, checkpoint durations increase, and CDC lag grows unbounded.

```
+-----------------------------------------------------------------------------------+
| WRITER TOPOLOGY: Latency-Optimized Writer Engine                                  |
| - write-only = true                                                               |
| - Flushes memory tables to Level 0 fast-delta files                               |
| - Commits lightweight checkpoints to object store every 15s                       |
+-----------------------------------------------------------------------------------+
                                   |
                             Writes Files
                                   v
+-----------------------------------------------------------------------------------+
| APACHE PAIMON LSM STORAGE ENGINE (S3 STORAGE LAYER)                                |
| Level 0: [Delta File A] [Delta File B] [Delta File C] [Delta File D]             |
| --------------------------------------------------------------------------------- |
| Level 1: [Sorted Run 1 (Compacted)]     [Sorted Run 2 (Compacted)]               |
| --------------------------------------------------------------------------------- |
| Level 2+: [Deep Fully Consolidated Base ORC Files]                                |
+-----------------------------------------------------------------------------------+
                                   ^
                              Merges Files
+-----------------------------------------------------------------------------------+
| DEDICATED COMPACTOR TOPOLOGY: Background Compaction Engine Daemon                 |
| - Runs asynchronously on isolated compute nodes                                   |
| - Picks overlapping sorted runs via LSM heuristic compaction picking policies     |
| - Generates fully merged Level 1/Level 2 runs & writes snapshot changes           |
+-----------------------------------------------------------------------------------+
```

### Writer Table Configuration

To decouple your stream-ingestion writers from deep compaction tasks, enable the `write-only` property on your high-velocity ingestion pipelines:

```sql
ALTER TABLE paimon_s3_catalog.lakehouse_core.customer_orders 
SET (
    'write-only' = 'true',
    'compaction.max.file-num' = '50',
    'write-buffer-size' = '512 mb',
    'write-buffer-spillable' = 'true'
);
```

### Dedicated Standalone Compaction Job Submission

Launch this independent compaction daemon via Apache Flink. It continuously monitors metadata commits in the object catalog, detects LSM level fragmentation, and executes merges without consuming writer cluster resources.

```bash
/opt/flink/bin/flink run \
    -d \
    -m yarn-cluster \
    -p 16 \
    -yjm 4096m \
    -ytm 16384m \
    -ys 2 \
    -ynm "paimon-compaction-daemon-customer_orders" \
    /opt/flink/lib/paimon-flink-action-0.8.2.jar \
    compact \
    --warehouse s3://production-lakehouse-warehouse/paimon/ \
    --database lakehouse_core \
    --table customer_orders \
    --table-conf "compaction.min.file-num=5" \
    --table-conf "compaction.max.file-num=25" \
    --table-conf "compaction.max-size-amplification-percent=50" \
    --table-conf "compaction.size-ratio=15" \
    --table-conf "num-sorted-run.compaction-trigger=5" \
    --table-conf "num-sorted-run.stop-trigger=12" \
    --table-conf "sort-spill-threshold=16"
```

### LSM Memory & Compaction Tuning Matrix

Fine-tune these core parameters to match production write patterns and storage constraints:

| Configuration Property | Default Value | Production Optimized | Mechanical Impact & Tuning Rationale |
| :--- | :--- | :--- | :--- |
| `write-buffer-size` | `64 mb` | `256 mb` - `512 mb` | Size of the write buffer per bucket in memory. Increasing reduces the total number of written small files, lowering compaction pressure. |
| `write-buffer-spillable` | `false` | `true` | Permits memory buffer to write blocks to local SSD disk rather than triggering JVM GC thrashing or throwing unrecoverable OOM errors under unexpected ingestion bursts. |
| `num-sorted-run.compaction-trigger` | `5` | `4` | Number of sorted runs within an LSM level that triggers a compaction run. Smaller values enforce aggressive flattening, speeding up read queries. |
| `num-sorted-run.stop-trigger` | `10` | `8` | Upper threshold of sorted runs. If reached, the writer throttles incoming data to let compaction catch up, preventing uncontrolled file amplification. |
| `max-sorted-run.compaction-trigger` | `2147483647` | `10` | When the total number of sorted runs exceeds this threshold, the compactor executes an immediate deep merge down to base levels, reclaiming storage space. |
| `sort-spill-threshold` | `2147483647` | `8` | Maximum number of files processed during a single sort-merge iteration. Limits disk I/O and RAM overhead on compaction workers. |
| `lookup.cache-file-retention` | `1 h` | `4 h` | Retention period for local RocksDB SST files used in lookup changelog operations, minimizing repeated object store downloads. |

---

## 3. Automated Tag Management, Snapshots & Time-Travel Workflows

Tags in Apache Paimon are immutable point-in-time references bound to specific snapshots. They protect data against snapshot expiration algorithms and provide deterministic references for audit verification, Machine Learning training baselines, and historical time-travel analysis.

```
Snapshots (Rotated aggressively, retained for hours):
[SS_101] ---> [SS_102] ---> [SS_103] ---> [SS_104] ---> [SS_105] (Active Writer Tail)
     |                           |                           |
     v                           v                           v
Tag: 2024-10-26-00          Tag: 2024-10-26-06          Tag: 2024-10-26-12
(Daily Audit Retained)      (Scheduled Snapshot)         (Latest Checkpoint)
```

### Production Automatic Tag Configuration

To avoid maintaining external cron jobs and API scripts, configure native snapshot-to-tag automation directly in the table properties:

```sql
ALTER TABLE paimon_s3_catalog.lakehouse_core.customer_orders 
SET (
    -- Automatically materialize tags based on commit timestamps
    'tag.automatic-creation'             = 'process-time',
    'tag.creation-period'                = 'daily',
    'tag.creation-time'                  = '00:00',
    'tag.num-retained-max'               = '90',
    
    -- Snapshot retention constraints
    'snapshot.time-retained'             = '24 h',
    'snapshot.num-retained.min'          = '120',
    'snapshot.num-retained.max'          = '480',
    
    -- Automatic batch tag extraction for disaster recovery
    'tag.default-time-zone'              = 'UTC'
);
```

### Manual Tag Lifecycle Management via Flink SQL

Run these system procedures using Flink SQL to manage point-in-time tags:

```sql
-- Explicitly capture an immutable tag before a schema migration or batch backfill
CALL sys.create_tag(
    '`lakehouse_core`.`customer_orders`', 
    'release_2024_10_26_pre_migration', 
    10485760
);

-- Delete an obsolete tag to reclaim underlying storage space
CALL sys.delete_tag(
    '`lakehouse_core`.`customer_orders`', 
    'release_2024_09_01_pre_migration'
);

-- Rollback the table state to a known-valid tag after upstream corruption
CALL sys.rollback_to(
    '`lakehouse_core`.`customer_orders`', 
    'release_2024_10_26_pre_migration'
);
```

### Time-Travel Query Execution

Once tags and snapshots are recorded, downstream execution runtimes can query point-in-time states using standard SQL constructs:

#### Dynamic Tag-Based Query (Flink SQL)

```sql
-- Read historical state precisely locked to an immutable tag
SELECT 
    order_status,
    COUNT(order_id) AS total_orders,
    SUM(total_amount) AS total_volume_usd
FROM paimon_s3_catalog.lakehouse_core.customer_orders 
/*+ OPTIONS('scan.tag-name' = 'release_2024_10_26_pre_migration') */
WHERE order_date = '2024-10-25'
GROUP BY order_status;
```

#### Snapshot-Based Time-Travel (Flink SQL)

```sql
-- Read state precisely locked to a specific physical snapshot identifier
SELECT 
    customer_id, 
    order_status, 
    updated_at 
FROM paimon_s3_catalog.lakehouse_core.customer_orders 
/*+ OPTIONS('scan.snapshot-id' = '10485700') */
WHERE customer_id = 988451;
```

#### Timestamp-Based Historical Point-in-Time Traversal

```sql
-- Traversal via human-readable UTC timestamp
SELECT 
    COUNT(*) AS total_unfulfilled
FROM paimon_s3_catalog.lakehouse_core.customer_orders 
/*+ OPTIONS('scan.timestamp-millis' = '1729900800000') */
WHERE order_status = 'PENDING';
```

---

## 4. Interactive Trino Query Federation & BI Acceleration Blueprint

To expose streaming Paimon tables to production BI dashboards (e.g., Superset, Tableau, PowerBI) with sub-second execution latencies, configure an enterprise-grade Trino cluster using the native Paimon Trino connector.

```
+-----------------------------------+-----------------------------------+
| Apache Superset / Metabase BI     | Ad-hoc Engineering Analytics      |
+-----------------+-----------------+-----------------+-----------------+
                  |                                   |
                  +-----------------+-----------------+
                                    |
                                    v
                     +-----------------------------+
                     | Trino Coordinator Engine    |
                     +--------------+--------------+
                                    |
     +------------------------------+------------------------------+
     |                              |                              |
     v                              v                              v
+----+----------------------+ +----+----------------------+ +----+----------------------+
| Trino Worker 01           | | Trino Worker 02           | | Trino Worker 03           |
| Dynamic Split Ingestion   | | Dynamic Split Ingestion   | | Dynamic Split Ingestion   |
| Local Alluxio SSD Cache   | | Local Alluxio SSD Cache   | | Local Alluxio SSD Cache   |
+----+----------------------+ +----+----------------------+ +----+----------------------+
     |                              |                              |
     +------------------------------+------------------------------+
                                    |
                                    v
            +-----------------------------------------------+
            | Shared Lakehouse Storage Base                 |
            | - s3://production-lakehouse-warehouse/paimon/ |
            | - Hive Metastore Server (Thrift RPC: 9083)    |
            +-----------------------------------------------+
```

### Trino Connector Configuration

Create `/etc/trino/catalog/paimon.properties` across all Trino coordinator and worker nodes:

```properties
connector.name=paimon
warehouse=s3://production-lakehouse-warehouse/paimon/
metastore=hive
hive.metastore.uri=thrift://hive-metastore.internal.net:9083

# Object Storage Transport Configuration
hive.s3.endpoint=https://s3.us-east-1.amazonaws.com
hive.s3.aws-credentials-provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain
hive.s3.path-style-access=false
hive.s3.ssl.enabled=true
hive.s3.max-connections=500
hive.s3.multipart.min-file-size=32MB
hive.s3.multipart.min-part-size=16MB

# Engine Performance & Vectorization Directives
paimon.max-split-size=128MB
paimon.split-target-chunk-size=65536
paimon.orc.bloom-filters.enabled=true
paimon.orc.max-read-block-size=16MB
```

### Production BI Optimization: Local Cache Acceleration

To accelerate repeated BI dashboard queries, enable Trino's built-in file system caching in `/etc/trino/catalog/paimon.properties`. This avoids repeated network calls to S3 by caching hot column projections locally on fast NVMe instance storage:

```properties
# Local SSD Read Cache Acceleration Layer
paimon.fs.cache.enabled=true
paimon.fs.cache.base-directory=/mnt/nvme0n1/trino-cache/paimon
paimon.fs.cache.max-cache-size=1800GB
paimon.fs.cache.percentage-data-to-cache=100
paimon.fs.cache.ttl=48h
```

### Analytical BI Queries

The following real-world production queries demonstrate partition pruning, tag-based time travel, and cross-catalog federated joins in Trino.

#### Federated Cross-Catalog Analytical Join

This query performs a distributed join between a high-frequency real-time Paimon table and an internal PostgreSQL enterprise catalog, without moving data between storage systems.

```sql
-- Real-time reconciliation: Aggregate current Paimon order volume joined with Postgres operational supplier dimensions
SELECT 
    paimon_orders.order_date,
    paimon_orders.order_status,
    postgres_supplier.supplier_region,
    COUNT(paimon_orders.order_id) AS total_orders,
    ROUND(SUM(paimon_orders.total_amount), 2) AS gross_revenue_usd,
    ROUND(AVG(paimon_orders.total_amount), 2) AS avg_basket_size_usd
FROM paimon.lakehouse_core.customer_orders paimon_orders
JOIN postgresql.enterprise_scm.dim_merchants postgres_supplier 
    ON CAST(JSON_EXTRACT_SCALAR(paimon_orders.metadata_json, '$.merchant_id') AS BIGINT) = postgres_supplier.merchant_id
WHERE paimon_orders.order_date >= DATE_FORMAT(CURRENT_DATE - INTERVAL '7' DAY, '%Y-%m-%d')
  AND paimon_orders.order_status IN ('COMPLETED', 'SHIPPED')
  AND postgres_supplier.is_active = TRUE
GROUP BY 
    paimon_orders.order_date,
    paimon_orders.order_status,
    postgres_supplier.supplier_region
ORDER BY 
    paimon_orders.order_date DESC, 
    gross_revenue_usd DESC;
```

#### Auditing Discrepancies via Immutable Tags

Run this comparative query to audit end-of-day balances and quantify drift between real-time updates and an immutable snapshot tag:

```sql
-- Contrast live table state against end-of-month financial settlement tag
WITH current_metrics AS (
    SELECT 
        order_date,
        COUNT(order_id) AS current_total_count,
        SUM(total_amount) AS current_total_revenue
    FROM paimon.lakehouse_core.customer_orders
    WHERE order_date = '2024-10-25'
    GROUP BY order_date
),
tagged_audit_metrics AS (
    SELECT 
        order_date,
        COUNT(order_id) AS audit_total_count,
        SUM(total_amount) AS audit_total_revenue
    FROM paimon.lakehouse_core."customer_orders$tag$release_2024_10_26_pre_migration"
    WHERE order_date = '2024-10-25'
    GROUP BY order_date
)
SELECT 
    cur.order_date,
    cur.current_total_count,
    aud.audit_total_count,
    (cur.current_total_count - aud.audit_total_count) AS post_audit_order_delta,
    cur.current_total_revenue,
    aud.audit_total_revenue,
    (cur.current_total_revenue - aud.audit_total_revenue) AS post_audit_currency_drift
FROM current_metrics cur
JOIN tagged_audit_metrics aud 
    ON cur.order_date = aud.order_date;
```

---

## 5. End-to-End Production Verification & Troubleshooting Matrix

### Pre-Flight Production Deployment Checklist

```
[ ] 1. OLTP Database Flags Validated
       - MySQL: binlog_format=ROW, binlog_row_image=FULL, gtid_mode=ON.
       - PostgreSQL: wal_level=logical, max_replication_slots >= 4.
[ ] 2. Object Storage Configuration
       - S3 bucket versioning is strictly DISABLED (Paimon handles versioning via its own metadata).
       - Enforce aggressive multipart upload cleanup rules (abort incomplete uploads after 24h).
[ ] 3. Flink Runtime Environment
       - High-Availability metadata enabled via ZooKeeper or native Kubernetes.
       - RocksDB State Backend allocated with sufficient local NVMe storage (`state.backend.rocksdb.localdir`).
       - Exactly-once checkpointing interval established between 10s and 30s.
[ ] 4. Paimon Physical Design
       - Sequence field (`sequence.field`) mapped explicitly to an incrementing transaction ID or UTC update timestamp.
       - Number of buckets assigned according to projected daily data volume (1 bucket ~ 1-2 GB max target size per partition).
[ ] 5. Dedicated Compaction Isolated
       - Writer streaming jobs run with `write-only = true`.
       - Standalone compaction daemon jobs deployed to a dedicated compute queue.
```

### Production Troubleshooting Matrix

```
                                      DIAGNOSTIC WORKFLOW TREE
                                                  |
                  +-------------------------------+-------------------------------+
                  |                                                               |
     Compaction Lag Symptoms                                           Data Corruption Symptoms
                  |                                                               |
   +--------------+--------------+                                 +--------------+--------------+
   |                             |                                 |                             |
LSM L0 Accumulation       Commit Conflicts                  Out-of-Order Delivery          Schema Divergence
   |                             |                                 |                             |
   v                             v                                 v                             v
Tune:                         Tune:                             Configure:                    Execute:
- Increase Compaction         - Enable Single-Actor             - Explicit sequence.field      - Run Flink CDC
  Parallelism                   Compaction Daemon                 (Row update timestamp)        Sync Pipeline Action
- Raise Compactor Memory      - Isolate Writer with             - Enforce strict monotonic    - Run Paimon ALTER TABLE
- Lower compaction.trigger      'write-only=true'                 source extraction             Metadata Realignment
```

The table below covers common failure patterns encountered when operating high-volume Paimon streaming lakehouses, along with specific remediation steps:

| Observed Symptom | Primary Root Cause | Critical Diagnostics | Precision Remediation Plan |
| :--- | :--- | :--- | :--- |
| **Stream-writer backpressure; checkpoint failures increase rapidly.** | Compaction contention within the writer JVM. LSM compaction passes consume worker threads and block the ingest pipeline. | Inspect Flink UI: Identify operators showing high backpressure on the Paimon Sink; check CPU consumption in writer task slots. | 1. Set `'write-only' = 'true'` on the writer table.<br>2. Deploy the dedicated background compaction daemon.<br>3. Increase `state.backend.rocksdb.thread.num` to `8`. |
| **Paimon Table contains outdated column values after concurrent updates.** | Out-of-order network arrival across multiple Flink source slots. Upsert records overwrite newer records with older data. | Query the target table using Trino: Compare downstream records against primary datastore timestamps to identify discrepancies. | 1. Configure `'sequence.field' = 'updated_at'`.<br>2. Ensure the upstream source guarantees monotonic timestamps across transactions.<br>3. If timestamps collide, append a sequence counter column to break ties deterministically. |
| **Trino query returns `SplitGenerationException: Snapshot not found`.** | Trino initiated query planning using a snapshot that was purged by Flink before the query finished scheduling splits. | Check Trino logs for `SnapshotNotFoundException
