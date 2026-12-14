# Module 4: Performance Tuning, Clean-up Audits & Troubleshooting Swipe File

This module is an operational reference and production swipe file for low-latency streaming lakehouses built on Apache Hudi. It provides configurations, sizing heuristics, failure runbooks, and cost-control templates for Apache Spark and Apache Flink engines querying Amazon S3, Google Cloud Storage (GCS), or Azure Data Lake Storage Gen2 (ADLS Gen2).

---

## 1. Production Performance Tuning Checklist

Apply this validation checklist before promoting any Hudi pipeline (DeltaStreamer, Spark Structured Streaming, or Flink CDC) to production.

| Pipeline Phase | Parameter / Verification Item | Target Setting / Heuristic | Operational Failure Mode If Missed |
| :--- | :--- | :--- | :--- |
| **Ingress Partitioning** | `hoodie.datasource.write.partitionpath.field` | Low-to-medium cardinality path (e.g., `year-month-day` or `region/tenant`). | Uncontrolled partition explosion; driver OOM during partition listing; high object store metadata costs. |
| **Indexing** | `hoodie.index.type` | `BUCKET` for known key volumes; `RECORD_LEVEL_INDEX` for massive random CDC keys; `BLOOM` for append-mostly. | Full table scans on upsert; unbounded shuffle read/write phases. |
| **Bucket Index Tuning** | `hoodie.bucket.index.num.buckets` | $\text{Num Buckets} = \frac{\text{Projected Partition Size}}{\text{Target File Size (128MB)}}$. Example: 2.5GB partition = 20 buckets. | Skewed buckets; uncontrolled file growth beyond standard block sizes. |
| **Shuffle Parallelism** | `hoodie.upsert.shuffle.parallelism`<br>`hoodie.insert.shuffle.parallelism` | Match total executor vCores $\times 2$ to $\times 3$. Set minimum `200`. | Spark single-task bottlenecks, write-skew timeouts, and underutilized clusters. |
| **Memory Allocation** | `spark.executor.memoryOverhead` | $\ge 25\%$ of `spark.executor.memory` for Merge-on-Read (MoR) and RocksDB state backends. | Exit code 137 (`Killed by YARN / OOM Killer`) during off-heap merge and log file decoding. |
| **Write Memory Fraction** | `hoodie.memory.merge.fraction`<br>`hoodie.memory.compaction.fraction` | Set `0.60` for ingest merge; `0.70` for compaction jobs. | Spilling append-logs to disk; 10x throughput degradation on log merges. |
| **Small File Handling** | `hoodie.parquet.small.file.limit` | Set to `104857600` (100MB) when `hoodie.parquet.max.file.size` is `134217728` (128MB). | Millions of 10KB–5MB files leading to metastore and query degradation. |
| **Compaction Trigger** | `hoodie.compact.inline.max.delta.commits` | Set between `4` and `8` for balanced write amplification vs. query scan speed. | MoR query latency degradation as scan engines traverse long `.log` chains. |
| **Cleaner Policy** | `hoodie.cleaner.policy` | `KEEP_LATEST_COMMITS` with `hoodie.cleaner.commits.retained = 10`. | Active queries fail with `FileNotFoundException` if retained commits are too low. |
| **Metadata Table** | `hoodie.metadata.enable` | `true` across all read/write jobs, alongside `hoodie.metadata.index.column.stats.enable = true`. | S3 listing rate limits (`503 Slow Down`) triggered by raw file listing. |

---

## 2. Small-File Mitigation & Auto-Sizing Heuristics Matrix

Small files degrade read latencies and exceed cloud storage API thresholds. Use this matrix to implement proper file sizing.

```
+----------------------------------------------------------------------------------------------------+
|                                    TARGET HUDI BASE FILE (128MB)                                   |
|                                                                                                    |
|  [Existing Parquet Base File: 82MB] <--- (Small File Candidate: < 100MB threshold)                 |
|                                 ^                                                                  |
|                                 | Hudi Upsert / Insert Bin-Packing                                 |
|                                 |                                                                  |
|  [Incoming Records Grouped into Commit: 46MB] ----------------------------------------------------+
|                                                                                                    |
|  RESULT: Perfectly Sized Unified Base File (~128MB) upon write completion.                         |
+----------------------------------------------------------------------------------------------------+
```

### Auto-Sizing Mathematical Rules

1. **Parquet Maximum File Size**: Target uncompressed in-memory size before flush.
   $$\text{hoodie.parquet.max.file.size} = 134217728 \quad (128\text{ MB})$$
2. **Small File Threshold**: Any file below this size is prioritized as a candidate for append/rewrite bin-packing.
   $$\text{hoodie.parquet.small.file.limit} = 104857600 \quad (100\text{ MB})$$
3. **Record Size Approximation**:
   $$\text{Record Sizing Factor} = \frac{\text{Total Bytes Written Across Sample Window}}{\text{Total Records Written}}$$
   Configure `hoodie.copyonwrite.record.size.estimate` explicitly if schema contains variable-length arrays or JSON strings.

### Strategy Implementation Matrix

| Engine | Table Type | Ingestion Pattern | Configuration Strategy |
| :--- | :--- | :--- | :--- |
| **Spark Engine** | CoW | Random Inserts & Upserts | Enable small file auto-sizing via bin-packing into existing records:<br>`hoodie.copyonwrite.insert.auto.split=true`<br>`hoodie.copyonwrite.insert.split.size=134217728`<br>`hoodie.parquet.small.file.limit=104857600` |
| **Spark Engine** | MoR | Streaming High-Frequency Ingest | Do not compact inline. Route incoming records to delta logs, schedule background asynchronous clustering and compaction:<br>`hoodie.compact.inline=false`<br>`hoodie.compact.schedule.inline=true`<br>`hoodie.clustering.async.enabled=true` |
| **Flink Engine** | MoR | High-Throughput Database CDC | Rely on bucket index to eliminate runtime shuffle and bound writes to pre-determined file sizes:<br>`index.type='BUCKET'`<br>`hoodie.bucket.index.num.buckets='64'`<br>`write.task.max.size='1024'` (MB) |
| **Spark Engine** | CoW / MoR | Bulk Insert / Append Only | Bypass standard path; run sorting by record key or partition key:<br>`hoodie.bulkinsert.sort.mode='GLOBAL_SORT'`<br>`hoodie.bulkinsert.shuffle.parallelism=200` |

---

## 3. Write-Amplification Mitigation Playbook

Write amplification ($WA$) in Hudi is calculated as:

$$WA = \frac{\text{Bytes Written to Physical Object Storage}}{\text{Bytes of Logical Ingest Data Received}}$$

CoW tables often yield $WA > 20\times$ in update-heavy workloads. MoR trades query read amplification for write efficiency ($WA \approx 1.2\text{--}2.5\times$).

```
                    WRITE-AMPLIFICATION TRADEOFF MATRIX
Low Write Amp                                                    High Write Amp
High Read Amp                                                     Low Read Amp
<---------------------------------------------------------------------------->
MoR: Log Only Append    MoR: Lazy Compact         CoW: Bin-Packed     CoW: Direct Rewrite
(hoodie.compact.       (hoodie.compact.          (auto.split=true)   (Rewrite base file
inline=false)          inline.max.delta=8)                            per single row)
```

### 1. Merge-on-Read Optimization
Never run inline compaction within streaming Spark DeltaStreamer or Flink pipelines. Detach the write path from the compaction path:

```bash
# Ingestion execution command (Spark Streaming / DeltaStreamer)
# Write fast, skip inline compaction completely, only schedule it.
--conf spark.hoodie.compact.inline=false \
--conf spark.hoodie.compact.schedule.inline=true \
--conf spark.hoodie.compact.inline.max.delta.commits=5
```

Execute a dedicated compaction job as an independent cluster daemon:

```bash
spark-submit --class org.apache.hudi.utilities.HoodieCompactor \
  --master yarn \
  --driver-memory 8G \
  --executor-memory 16G \
  --executor-cores 4 \
  --conf spark.executor.memoryOverhead=4096 \
  hudi-utilities-bundle_2.12-0.14.0.jar \
  --base-path s3://prod-lakehouse-data/core_entities \
  --table-name core_entities \
  --schema-provider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --continuous \
  --hoodie-conf hoodie.compaction.strategy=org.apache.hudi.table.action.compact.strategy.BoundedIOCompactionStrategy \
  --hoodie-conf hoodie.compaction.target.io=1048576 \
  --hoodie-conf hoodie.compaction.logfile.num.threshold=2
```

### 2. Index Selection for Write-Amplification Elimination

```
                                +-------------------+
                                | Select Index Type |
                                +---------+---------+
                                          |
             +----------------------------+----------------------------+
             |                                                         |
    Is Primary Key Hashed /                  Are Record Keys Monotonically
    Predictable & Partitioned?               Increasing (Timestamps / UUIDs)?
             |                                                         |
            YES                                                       YES
             v                                                         v
    +------------------+                                      +------------------+
    |   BUCKET INDEX   |                                      |   BLOOM INDEX    |
    |  (Zero Shuffle)  |                                      |  (Bounded Range) |
    +------------------+                                      +------------------+
             |                                                         |
            NO                                                        NO
             +----------------------------+----------------------------+
                                          |
                                          v
                              +------------------------+
                              |  RECORD LEVEL INDEX    |
                              | (Ultra-Fast Point Lookups)
                              +------------------------+
```

* **Bucket Indexing**: Eliminates the index shuffle phase. Records route directly to static buckets calculated by hash code:
  ```properties
  hoodie.index.type=BUCKET
  hoodie.index.bucket.engine=SIMPLE
  hoodie.bucket.index.hash.field=customer_id
  hoodie.bucket.index.num.buckets=128
  ```
* **Record Level Index (RLI)**: Uses Hudi's metadata table (backed by internal HFiles) to perform index lookups instead of scanning Bloom filters across every Parquet footer. Set:
  ```properties
  hoodie.metadata.record.index.enable=true
  hoodie.index.type=RECORD_INDEX
  ```

---

## 4. Cloud Object Store Cost & IOPS Optimization Audit

Improper timeline, metadata, and write configurations can lead to high S3/GCS/ADLS costs due to excessive `LIST` and `PUT` request rates and uncleaned multi-version objects.

### Cloud Storage Performance and Cost Controls

```
                        CLOUD OBJECT STORE DEFENSIVE DESIGN
                        
       Prefix Hotspot Protection                 Storage Lifecycle Rule
  +---------------------------------+      +---------------------------------+
  | Partition: customer_id_hash=4a/ |      | .hoodie/ (Timeline Metadata)   |
  | Target S3 Request Limits:       |      | -> Retain for 30 days           |
  | > 3,500 PUT/POST/DELETE per sec |      | Active Base/Log Parquet Files   |
  | > 5,500 GET per sec per prefix  |      | -> Transition to Glacier/Cold   |
  +---------------------------------+      |    after 90 days via lifecycle  |
                                           +---------------------------------+
```

1. **Mitigate S3 503 Slow Down (Prefix Partitioning)**:
   * S3 allows 3,500 `PUT`/`POST`/`DELETE` and 5,500 `GET` requests per second per prefix.
   * If not partitioning by date, avoid static partition names. Use `hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.CustomKeyGenerator` and inject hash prefixes into high-throughput ingestion paths.

2. **Reduce LIST API Charges via the Metadata Table**:
   * Standard Spark file listing executes deep recursive `LIST` calls. For a 10TB table, this can generate millions of billable API requests every few minutes.
   * Enforce direct reads from the internal metadata partition:
     ```properties
     hoodie.metadata.enable=true
     hoodie.metadata.index.column.stats.enable=true
     hoodie.file.listing.parallelism=200
     ```

3. **Active Cleaner & Archival Automation**:
   * Set timeline controls to avoid storing hundreds of uncleaned commits. Each uncleaned commit keeps obsolete base and log files on the cloud store, driving up GB-month charges.

```properties
# Sane Enterprise Retention Configurations
hoodie.cleaner.policy=KEEP_LATEST_COMMITS
hoodie.cleaner.commits.retained=10
hoodie.clean.async=true
hoodie.cleaner.parallelism=128

# Archival Boundaries (Keep timeline files count below 200)
hoodie.keep.min.commits=24
hoodie.keep.max.commits=30
hoodie.archive.async=true
```

---

## 5. Production Troubleshooting Runbook & Swipe File

Use these operational runbooks for immediate triage during production incidents.

### Runbook 1: S3/GCS HTTP 503 "Slow Down" Rate Exceeded
* **Symptom**: Ingestion or compaction fails with `AmazonS3Exception: 503 Slow Down` or `GoogleJsonResponseException: 429 Too Many Requests`.
* **Root Cause**: High parallelism configurations (`hoodie.cleaner.parallelism`, `hoodie.metadata.listing.parallelism`, or write tasks) exceed the cloud object store's per-prefix request ceiling.
* **Immediate Mitigation**:
  1. Reduce cleaner and listing concurrency.
  2. Throttle the max retry backoff in your Spark cluster.

```properties
# Add to spark-defaults.conf
spark.hadoop.fs.s3a.connection.maximum=500
spark.hadoop.fs.s3a.paging.maximum=1000
spark.hadoop.fs.s3a.retry.limit=20
spark.hadoop.fs.s3a.retry.interval=500ms

# Add to Hudi Properties
hoodie.cleaner.parallelism=16
hoodie.file.listing.parallelism=16
hoodie.metadata.dir.listing.parallelism=16
```

---

### Runbook 2: Spark Executor Out of Memory (OOM Exit Code 137)
* **Symptom**: Container killed by YARN/K8s: `ExecutorLostFailure (exit code 137, cause: Container killed on request. Exit code is 137)`. Disk spill sizes exceed multiple gigabytes per task during indexing or MoR delta log reads.
* **Root Cause**: Memory constraints during the write merge phase, or off-heap allocations for RocksDB/Parquet decoding exceeding default container boundaries.
* **Immediate Mitigation**:
  1. Increase container memory overhead to accommodate off-heap buffers.
  2. Reduce max memory allocated to in-flight appends.

```bash
# Correcting via spark-submit arguments
--conf spark.executor.memory=12g \
--conf spark.executor.memoryOverhead=4096 \
--conf spark.sql.shuffle.partitions=400 \
--conf spark.hoodie.memory.merge.fraction=0.40 \
--conf spark.hoodie.memory.compaction.fraction=0.40 \
--conf spark.hoodie.memory.merge.max.size=1073741824 \
--conf spark.hoodie.upsert.shuffle.parallelism=400
```

---

### Runbook 3: Driver Freeze / Endless Garbage Collection on Timeline Listing
* **Symptom**: The Spark driver becomes unresponsive before writing any data. Thread dumps show the driver thread stuck in `HoodieActiveTimeline.readCommitMetadata()`.
* **Root Cause**: Unmanaged Hudi timeline. Thousands of small metadata files have accumulated in `.hoodie/` because archiving is failing or disabled.
* **Immediate Mitigation**:
  1. Trigger an emergency compaction and archival run via the Hudi CLI.
  2. Force smaller archive boundaries.

```bash
# Connect with Hudi CLI to diagnose
hudi-cli.sh
hudi:core_entities> connect --path s3://prod-lakehouse-data/core_entities
hudi:core_entities> show rollbacks
hudi:core_entities> show compactions
# If commits > 1,000, trigger force archive
hudi:core_entities> archive run --minCommits 10 --maxCommits 20
```

To permanently prevent recurrence, inject this into the pipeline write options:

```properties
hoodie.archive.automatic=true
hoodie.keep.min.commits=20
hoodie.keep.max.commits=28
hoodie.commits.archival.batch=10
```

---

### Runbook 4: Asynchronous Compaction Starvation on Streaming Ingest
* **Symptom**: Streaming queries read slowly; base files are surrounded by 40+ delta log files (`.log.1`, `.log.2` ... `.log.40`). Asynchronous compaction jobs fail to complete or fall behind ingest commits.
* **Root Cause**: Ingestion commit rates exceed compaction throughput, resulting in unbounded compaction debt.
* **Immediate Mitigation**:
  1. Cap the compaction run duration using a bounded I/O strategy.
  2. Restrict compaction candidate selection to the most log-heavy partitions.

```properties
# Enforce bounded compaction execution
hoodie.compaction.strategy=org.apache.hudi.table.action.compact.strategy.BoundedIOCompactionStrategy
# Limit total I/O to process per run (in MB): e.g., 500GB max per run
hoodie.compaction.target.io=524288
# Target partitions with the deepest log degradation first
hoodie.compaction.logfile.num.threshold=3
# Prevent compaction from picking up brand-new commits mid-flight
hoodie.compaction.lazy.block.read=true
```

---

## 6. Production-Ready Configuration Profiles

These configuration profiles are pre-validated templates ready for copy-paste deployment.

### Profile A: High-Throughput CDC Streaming Ingest (Flink MoR with Bucket Index)

Use this pattern for database CDC ingestion (e.g., Debezium to Kafka to Hudi MoR) processing 10,000+ operations/second without partition skew.

```sql
CREATE CATALOG hudi_catalog WITH (
  'type' = 'hudi',
  'mode' = 'hms'
);

USE CATALOG hudi_catalog;

CREATE TABLE default.cdc_orders_mor (
  order_id VARCHAR(64) PRIMARY KEY NOT ENFORCED,
  customer_id VARCHAR(64),
  order_status VARCHAR(32),
  order_amount DECIMAL(10, 2),
  updated_at TIMESTAMP(3),
  order_date VARCHAR(10)
)
PARTITIONED BY (order_date)
WITH (
  'connector' = 'hudi',
  'path' = 's3a://prod-lakehouse-data/cdc_orders_mor',
  'table.type' = 'MERGE_ON_READ',
  
  -- Indexing Tuning (Bucket Index: Hash partition, zero shuffle overhead)
  'index.type' = 'BUCKET',
  'hoodie.bucket.index.hash.field' = 'order_id',
  'hoodie.bucket.index.num.buckets' = '32',
  
  -- Target File Sizing Options
  'write.task.max.size' = '1024',
  'write.parquet.max.file.size' = '134217728',
  'write.parquet.small.file.limit' = '104857600',
  
  -- Async Cleaning and Timeline Protections
  'clean.async.enabled' = 'true',
  'clean.retain_commits' = '8',
  'archive.min_commits' = '16',
  'archive.max_commits' = '24',
  
  -- Async Compaction via Write Pipeline (Inline schedule, external runner)
  'compaction.schedule.enabled' = 'true',
  'compaction.async.enabled' = 'false',
  'compaction.trigger.strategy' = 'NUM_COMMITS',
  'compaction.delta_commits' = '5',
  
  -- S3 Rate Limit / Write Memory Guardrails
  'write.rate.limit' = '0',
  'write.merge.max_memory' = '512'
);
```

---

### Profile B: Enterprise CDC DeltaStreamer Micro-Batch (Spark MoR with RLI)

Use this configuration for a production Spark DeltaStreamer job ingesting JSON or Avro events from Kafka into an enterprise MoR table using the Record Level Index (RLI).

Save this as `delta_streamer_production.properties`:

```properties
# ----------------------------------------------------------------------
# Table Architecture Base Configuration
# ----------------------------------------------------------------------
hoodie.database.name=core_lakehouse
hoodie.table.name=customer_events_mor
hoodie.datasource.write.recordkey.field=event_id
hoodie.datasource.write.partitionpath.field=event_region
hoodie.datasource.write.precombine.field=event_timestamp
hoodie.datasource.write.table.type=MERGE_ON_READ
hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.SimpleKeyGenerator

# ----------------------------------------------------------------------
# Record Level Index (RLI) Configuration: Eliminates Bloom Scans
# ----------------------------------------------------------------------
hoodie.metadata.enable=true
hoodie.metadata.record.index.enable=true
hoodie.index.type=RECORD_INDEX
hoodie.metadata.index.column.stats.enable=true

# ----------------------------------------------------------------------
# File Sizing & Bin Packing Protections
# ----------------------------------------------------------------------
hoodie.parquet.max.file.size=134217728
hoodie.parquet.small.file.limit=104857600
hoodie.parquet.compression.codec=zstd
hoodie.parquet.compression.level=3

# ----------------------------------------------------------------------
# Write Memory Buffers & Spill Bounds
# ----------------------------------------------------------------------
hoodie.memory.merge.fraction=0.60
hoodie.memory.merge.max.size=1073741824
hoodie.upsert.shuffle.parallelism=256
hoodie.insert.shuffle.parallelism=256

# ----------------------------------------------------------------------
# Compaction Strategy: Decoupled & Scheduled Only
# ----------------------------------------------------------------------
hoodie.compact.inline=false
hoodie.compact.schedule.inline=true
hoodie.compact.inline.max.delta.commits=6

# ----------------------------------------------------------------------
# Cleaner and Archival Tuning (Strict retention for cloud storage cost control)
# ----------------------------------------------------------------------
hoodie.cleaner.policy=KEEP_LATEST_COMMITS
hoodie.cleaner.commits.retained=12
hoodie.clean.async=true
hoodie.cleaner.parallelism=64
hoodie.keep.min.commits=20
hoodie.keep.max.commits=28
hoodie.archive.async=true
```

Run the pipeline using this launch script:

```bash
#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="/usr/lib/spark"
HUDI_UTILITIES_JAR="/usr/lib/hudi/hudi-utilities-bundle_2.12-0.14.0.jar"

${SPARK_HOME}/bin/spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-stream-customer-events" \
  --driver-memory 8G \
  --driver-cores 2 \
  --executor-memory 12G \
  --executor-cores 4 \
  --num-executors 16 \
  --conf spark.executor.memoryOverhead=3072 \
  --conf spark.sql.shuffle.partitions=256 \
  --conf spark.default.parallelism=256 \
  --conf spark.driver.maxResultSize=4G \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.kryoserializer.buffer.max=512m \
  --conf spark.sql.streaming.forceDeleteTempCheckpointLocation=true \
  --conf spark.hadoop.fs.s3a.fast.upload=true \
  --conf spark.hadoop.fs.s3a.connection.maximum=200 \
  --class org.apache.hudi.utilities.streamer.HoodieStreamer \
  ${HUDI_UTILITIES_JAR} \
  --table-type MERGE_ON_READ \
  --target-base-path s3a://prod-lakehouse-data/customer_events_mor \
  --target-table customer_events_mor \
  --props file:///etc/hudi/conf/delta_streamer_production.properties \
  --source-class org.apache.hudi.utilities.sources.JsonKafkaSource \
  --source-ordering-field event_timestamp \
  --schemaprovider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --continuous \
  --min-sync-interval-seconds 30 \
  --enable-hive-sync \
  --hoodie-conf hoodie.datasource.hive_sync.use_jdbc=false \
  --hoodie-conf hoodie.datasource.hive_sync.mode=hms \
  --hoodie-conf hoodie.datasource.hive_sync.database=core_lakehouse \
  --hoodie-conf hoodie.datasource.hive_sync.table=customer_events_mor
