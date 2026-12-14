# Module 1: Complete Hudi Lakehouse Architecture & Storage Engine

This playbook is the production blueprint for designing, deploying, and operating high-throughput, low-latency streaming lakehouses powered by Apache Hudi. It provides deep architectural analysis, storage engine mechanics, low-level configuration matrices, and end-to-end operational code.

---

## 1. Engine Fundamentals & Storage Topologies

Apache Hudi abstracts physical cloud storage (S3, GCS, ADLS) into structured, mutable datasets. To eliminate write amplification while providing microsecond record lookups, Hudi structures its data model into a strict hierarchy: **Table → Partition → File Group → File Slice**.

```
[Target Lakehouse Partition: region=us-east/year=2025/month=03]
 │
 ├── File Group: fg_a1b2c3d4-0001
 │    │
 │    ├── File Slice 1 (Compacted / Base Commit: 20250330100000)
 │    │    └── base_a1b2c3d4-0001_1-0-1_20250330100000.parquet
 │    │
 │    └── File Slice 2 (Active Ingestion / Delta Commit: 20250330100500)
 │         ├── base_a1b2c3d4-0001_1-0-1_20250330100000.parquet (Shared Base)
 │         ├── .fg_a1b2c3d4-0001_20250330100000.log.1_1-0-1 (Avro Log Block)
 │         └── .fg_a1b2c3d4-0001_20250330100000.log.2_1-0-2 (Avro Log Block: Inserts/Updates)
 │
 └── File Group: fg_e5f6g7h8-0002
      └── File Slice 1 (Base Commit: 20250330100000)
           └── base_e5f6g7h8-0002_1-0-1_20250330100000.parquet
```

### The File Group & File Slice Lifecycle

1. **File Group (`HoodieFileGroup`)**: A unique identity (`fileId`) mapped to a discrete subset of keys within a single partition. A file group handles its own distinct lifecycle across time.
2. **File Slice (`HoodieFileSlice`)**: A point-in-time materialization of a File Group. Every write operation that generates a base file or initiates a new commit sequence creates or mutates a file slice. A file slice comprises:
   - A single columnar **Base File** (Apache Parquet or Apache ORC) containing snapshot-compacted records.
   - Zero or more **Delta Log Files** (`.log.*`) containing forward append-only changes (Avro log blocks, delete blocks, or command blocks).
3. **Log Block Mechanics**: Log files use custom binary encodings. Each file consists of sequential blocks:
   - `HoodieDataBlock`: Contains vectorized Avro records containing inserts or updates.
   - `HoodieDeleteBlock`: Contains lightweight key-tombstones (`<RecordKey, OrderingVal>`) to purge deleted data without rewriting Parquet columns.
   - `HoodieCommandBlock`: Injects control markers (e.g., rolling back aborted transactions).

---

## 2. Copy-on-Write (CoW) vs. Merge-on-Read (MoR) Decision Engine

Hudi table types define how modifications are written to storage and how read queries stitch those files together into a cohesive state.

### Low-Level Execution Mechanics

- **Copy-on-Write (CoW)**:
  - *Write Phase*: Ingested updates identify target Parquet base files via the index, read existing records, merge changes in memory, and serialize brand-new versions of the Parquet base files (creating a new File Slice per updated group).
  - *Read Phase*: Pure Parquet column scanning. Zero merge overhead during read execution. Maximum scan efficiency for analytical workloads.
- **Merge-on-Read (MoR)**:
  - *Write Phase*: Ingested records route directly into append-only `.log` files appended to the current File Slice. Base Parquet files remain untouched. Ingestion latency drops from minutes to sub-second streaming cadences.
  - *Read Phase*:
    - **Snapshot Queries**: Execute a dynamic, vectorized merge (`HoodieMergedLogRecordScanner`) matching Base Parquet row identifiers with uncompacted log deltas using an in-memory hash-map or spillable RocksDB map.
    - **Read-Optimized Queries**: Skip delta logs entirely and read only the latest Parquet base file. Yields CoW-level read latency at the expense of data freshness.
    - **Incremental Queries**: Read only the log blocks and rewritten files registered on the Timeline between two specific commit timestamps ($t_{start}$ to $t_{end}$).

### Architectural Comparison Matrix

| Architectural Vector | Copy-on-Write (CoW) | Merge-on-Read (MoR) |
| :--- | :--- | :--- |
| **Write Amplification** | Extreme ($10\times$–$100\times$). A 1 KB update rewrites a 120 MB Parquet file. | Minimal ($1\times$–$2\times$). Appends byte payloads straight to log blocks. |
| **Ingestion SLA** | Batch cadences (15 mins – 24 hours). Unviable for sub-minute streaming. | Continuous streaming (1 second – 1 minute checkpointing intervals). |
| **P95 Analytical Scan Query** | Baseline ($1.0\times$ reference speed). Vectorized column pruning and dictionary pushdown. | $1.2\times$–$3.5\times$ slower on Snapshot Queries due to real-time log-merging cost. |
| **Storage Footprint** | Low (Aggressive snappy/zstd compression over structured Parquet). | Variable. Base Parquet is small, but unbounded log files cause temporary storage bloat. |
| **Compaction Requirement** | None. Base files are constantly replaced during normal write cycles. | Mandatory background or async compaction engine (`hoodie-compact`). |
| **Primary Target Workload** | Read-heavy dimensional tables, batch loads, BI reporting marts. | Change Data Capture (CDC), clickstream ingestion, IoT sensor streams. |

---

## 3. Record-Level Global Indexing Architecture

Indexes route incoming writes (Inserts, Updates, Deletes) to specific File Groups. Choosing the wrong indexing strategy degrades pipeline throughput and triggers OOM exceptions.

```
Incoming Record Key: "usr_998471a"
         │
         ▼
[Global Index Lookup Engine]
 ├── Step 1: Scan Metadata Record Index (HFile-backed Key-Value Store)
 ├── Step 2: Extract Location: Partition -> "region=eu", FileId -> "fg_bc219-0"
 │
 └── Routing Action:
      ├── IF Found: Route incoming payload as an UPDATE to "fg_bc219-0" Delta Log
      └── IF Not Found: Route payload as an INSERT to lowest-size File Group (or create new)
```

### Comprehensive Indexing Comparison Matrix

| Index Implementation | Scope | Performance Profile | Lookup Mechanism | Target Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **Bloom Index (Default)** | Partition-level | Fast write, slow lookup on skew. False positives force Parquet footer scans. | Bloom filter check in Parquet footer, falls back to direct scan. | Batch loads with deterministic partition keys (e.g., event logs keyed by `event_date`). |
| **Global Bloom Index** | Global | Degrades linearly as total partitions scale. Massive driver memory pressure. | Scans Bloom filters across *all* partitions in the dataset. | Slowly changing dimensions where updates cross partition boundaries. |
| **Simple Index** | Partition-level | CPU-heavy, zero memory pressure. Scales via distributed join operations. | Left outer join between incoming keys and extracted base file keys. | Large batch updates targeting massive tables where Bloom filters exceed memory budgets. |
| **Global Simple Index** | Global | Extremely high write amplification. Executes full distributed shuffle joins. | Full cross-table shuffle join against the entire dataset key catalog. | Small datasets ($<10$M keys) without partition keys in the incoming payload. |
| **HBase Index** | Global | Ultra-low latency ($<5$ ms), but introduces an external operational dependency. | Remote RPC query against an external, stateful Apache HBase cluster. | High-frequency update engines requiring sub-second external key validation. |
| **Record-Level Index (RLI)** | Global | High throughput, deterministic $<10$ ms internal lookups. No external dependencies. | Embedded HFile key-value lookups stored directly in the Hudi Metadata Table (`.hoodie/metadata`). | High-scale streaming CDC ($100\text{M} - 10\text{B}+$ keys) with partition changes or unknown partitions. |

### Deep Dive: The Metadata Table (MDT) & Record-Level Index (RLI)

Hudi avoids expensive object storage scans (`ListObjectsV2`) and external key engines through its internal Metadata Table. The MDT is implemented as an internal Merge-on-Read table using the `HFile` base format.

The RLI partition (`.hoodie/metadata/record_index`) indexes every record key to its exact location:

$$\text{RecordKey} \longrightarrow \langle \text{PartitionPath}, \text{FileID}, \text{InstantTime} \rangle$$

HFile structures this index into fixed-size data blocks sorted lexicographically by record key, followed by an in-memory B-Tree index block. When an upsert arrives without a partition path:
1. Hudi executes a binary search over the HFile Index Block to find the corresponding Leaf Data Block.
2. The specific Data Block is loaded into the off-heap cache, yielding $O(\log N)$ point lookups.
3. The record is routed directly to the existing File Group, turning a global cross-partition search into an indexed point lookup.

---

## 4. The Hudi Timeline Metadata Service & State Machine

Every write, compaction, clean, and clustering action is coordinated by the **Hudi Active Timeline** located in the `.hoodie` folder. The timeline consists of monotonically increasing timestamped *instants*.

### Instant Anatomy & File Naming Scheme

An instant is materialized as files adhering to the format:
$$\mathbf{Timestamp\_Action.State}$$

- **Timestamp**: Represents the action's commit time (e.g., `20250330101530123`). Format: `yyyyMMddHHmmssSSS`.
- **Action**:
  - `commit`: CoW write completed, Parquet base file finalized.
  - `deltacommit`: MoR write appended to a delta log file or processed inline.
  - `compaction`: Asynchronous process merging base Parquet files and delta logs into a new base Parquet file.
  - `clean`: Purge operation removing obsolete File Slices based on retention policies.
  - `replacecommit`: Structural rewrite (Clustering, Insert Overwrite, or Bulk Insert).
  - `rollback`: Reversal of an incomplete, failed, or aborted action.
- **State Transition Flow**:
  1. `.requested`: Intent registered. The coordinator allocates commit metadata and locks access.
  2. `.inflight`: Operation currently executing on worker executors. Data is being staged.
  3. `.commit` / `.deltacommit` / Completed State: Operation completed successfully. Atomic state flip via file rename. Readers can now query this snapshot.

```
       Timeline State Transition Architecture
       
    [ Operation Triggered ]
               │
               ▼
   [ 20250330101500.deltacommit.requested ]
               │
               ▼ (Executor stage begins)
   [ 20250330101500.deltacommit.inflight ]
               │
      ┌────────┴────────┐
      │ (Success)       │ (Failure / OOM)
      ▼                 ▼
   [ 20250330101500.deltacommit ]   [ Rollback Triggered ]
                                      │
                                      ▼
                      [ 20250330101505.rollback.inflight ]
                                      │
                                      ▼
                      [ 20250330101505.rollback ]
                      (Removes 20250330101500 artifacts)
```

### Concurrency & Consistency Control

Hudi supports multi-writer configurations via **Optimistic Concurrency Control (OCC)** or **Non-Blocking Concurrency Control (NBCC)**:
- **OCC (Lock Provider required)**: Uses distributed locks (AWS DynamoDB, Apache ZooKeeper, or Hive Metastore). If two writers touch the *same file group* during overlapping windows, the second transaction throws a `HoodieWriteConflictException` and rolls back.
- **NBCC (Compaction vs. Ingestion)**: Delta commit appenders and background compactor threads operate concurrently on the *same file group* without locking:
  - Streaming writes append to newer log files (e.g., `.log.2`).
  - Compaction reads older log files (`.log.1`) and the old Base Parquet file, creating a new File Slice with a new Base File.
  - The completion commit transparently pivots future snapshot scans to the new base file.

---

## 5. Production Spark Streaming Engine Blueprint

This production-grade PySpark Structured Streaming pipeline reads CDC records from an Apache Kafka topic, utilizes the Record-Level Index, and upserts data into a Merge-on-Read Hudi table with async background compaction.

```python
#!/usr/bin/env python3
"""
Production Hudi Merge-on-Read (MoR) Streaming Ingestion Engine
Features:
 - Kafka CDC Stream Source
 - Record-Level Index (RLI) Enabled
 - Out-of-Order De-duplication using Event Timestamp
 - Non-blocking Concurrent Asynchronous Compaction
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType, LongType

# 1. Initialize Vectorized Spark Session
spark = SparkSession.builder \
    .appName("Hudi_MoR_CDC_Infra_Engine") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .config("spark.kryoserializer.buffer.max", "512m") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Schema Definition matching CDC payload
cdc_schema = StructType() \
    .add("order_id", StringType()) \
    .add("customer_id", StringType()) \
    .add("order_status", StringType()) \
    .add("order_amount", DoubleType()) \
    .add("updated_at", LongType()) \
    .add("region", StringType())

# 3. Read Stream from Kafka Broker
kafka_bootstrap = "broker1.production.internal:9092,broker2.production.internal:9092"
kafka_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap) \
    .option("subscribe", "cdc.orders.v1") \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", 50000) \
    .option("failOnDataLoss", "false") \
    .load()

# 4. Extract & Parse Structured Event Payload
parsed_df = kafka_stream_df \
    .select(from_json(col("value").cast("string"), cdc_schema).alias("data")) \
    .select("data.*") \
    .withColumn("order_timestamp", (col("updated_at") / 1000).cast("timestamp"))

# 5. Production Hudi Configuration Setup
target_table_path = "s3a://production-lakehouse-data/orders_mor"
checkpoint_dir = "s3a://production-lakehouse-checkpoints/orders_mor_checkpoint"

hudi_options = {
    # Core Table Architecture
    "hoodie.table.name": "orders_mor",
    "hoodie.datasource.write.table.type": "MERGE_ON_READ",
    "hoodie.datasource.write.operation": "upsert",
    
    # Key, Partition, and Deduplication Routing
    "hoodie.datasource.write.recordkey.field": "order_id",
    "hoodie.datasource.write.partitionpath.field": "region",
    "hoodie.datasource.write.precombine.field": "updated_at",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
    "hoodie.datasource.write.hive_style_partitioning": "true",

    # Metadata & Record-Level Index (RLI) Configuration
    "hoodie.metadata.enable": "true",
    "hoodie.metadata.index.async": "false",
    "hoodie.metadata.record.index.enable": "true",
    "hoodie.index.type": "RECORD_INDEX",

    # File Sizing & Allocation Strategy
    "hoodie.parquet.max.file.size": str(128 * 1024 * 1024),      # Target 128 MB Parquet Files
    "hoodie.parquet.small.file.limit": str(64 * 1024 * 1024),    # Re-route writes to files < 64 MB
    "hoodie.logfile.max.size": str(1024 * 1024 * 1024),          # Roll log file at 1 GB
    
    # Compaction Strategy (Decoupled & Scheduled)
    "hoodie.compact.inline": "false",                            # Never block streaming ingestion
    "hoodie.compact.schedule.inline": "true",                    # Generate compaction plan on timeline
    "hoodie.compact.inline.max.delta.commits": "5",              # Plan every 5 delta commits
    "hoodie.compaction.payload.class": "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",

    # Cleaning and Retention Configuration
    "hoodie.clean.automatic": "true",
    "hoodie.clean.async": "true",
    "hoodie.cleaner.policy": "KEEP_LATEST_COMMITS",
    "hoodie.cleaner.commits.retained": "10",

    # Concurrency and Dynamic Memory Control
    "hoodie.write.concurrency.mode": "OPTIMISTIC_CONCURRENCY_CONTROL",
    "hoodie.write.lock.provider": "org.apache.hudi.aws.transaction.lock.DynamoDBBasedLockProvider",
    "hoodie.write.lock.dynamodb.table": "hudi_locks_orders_mor",
    "hoodie.write.lock.dynamodb.partition_key": "orders_mor_stream",
    "hoodie.write.lock.dynamodb.region": "us-east-1",
    "hoodie.memory.merge.max.size": "1073741824"                 # 1 GB Buffer before RocksDB spill
}

# 6. Stream Execution Execution Block
query = parsed_df.writeStream \
    .format("hudi") \
    .options(**hudi_options) \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_dir) \
    .trigger(processingTime="15 seconds") \
    .start(target_table_path)

query.awaitTermination()
```

---

## 6. Production Flink Streaming Engine Blueprint

For true sub-minute, real-time ingestion pipelines, Apache Flink paired with Hudi provides sub-second processing without Spark micro-batch overhead.

### Complete Flink SQL Ingestion Script

```sql
-- Set execution parameters to handle continuous micro-commits
SET 'execution.checkpointing.interval' = '10000ms';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.timeout' = '120000ms';
SET 'table.exec.state.ttl' = '86400000';

-- Define Kafka CDC Source via Catalog
CREATE TABLE kafka_orders_source (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    order_amount DOUBLE,
    updated_at BIGINT,
    region STRING,
    proctime AS PROCTIME(),
    event_time AS TO_TIMESTAMP_LTZ(updated_at, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'cdc.orders.v1',
    'properties.bootstrap.servers' = 'broker1.production.internal:9092,broker2.production.internal:9092',
    'properties.group.id' = 'flink-hudi-ingest-group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);

-- Define Target Production Hudi MoR Table
CREATE TABLE hudi_orders_mor_sink (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    order_amount DOUBLE,
    updated_at BIGINT,
    region STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) PARTITIONED BY (region) WITH (
    'connector' = 'hudi',
    'path' = 's3a://production-lakehouse-data/flink_orders_mor',
    'table.type' = 'MERGE_ON_READ',
    
    -- Partitioning and Key Extraction
    'hoodie.datasource.write.recordkey.field' = 'order_id',
    'hoodie.datasource.write.partitionpath.field' = 'region',
    'hoodie.datasource.write.keygenerator.class' = 'org.apache.hudi.keygen.SimpleAvroKeyGenerator',
    'hive_style_partitioning' = 'true',
    
    -- Write Performance Tuning
    'write.operation' = 'upsert',
    'write.precombine.field' = 'updated_at',
    'write.task.max.size' = '1024',
    'write.batch.size' = '128',
    'write.merge.max_memory' = '512',
    
    -- Embedded Record Index Engine
    'index.type' = 'FLINK_STATE',
    'index.state.ttl' = '7', -- Retain state for 7 days to deduplicate bounded CDC windows
    
    -- Asynchronous Non-blocking Compaction within Flink
    'compaction.async.enabled' = 'true',
    'compaction.trigger.strategy' = 'num_or_time',
    'compaction.delta_commits' = '5',
    'compaction.delta_seconds' = '300',
    'compaction.max_memory' = '1024',
    
    -- Archival & File Management
    'clean.async.enabled' = 'true',
    'clean.retain_commits' = '10'
);

-- Continuous CDC Processing Stream
INSERT INTO hudi_orders_mor_sink
SELECT 
    order_id,
    customer_id,
    order_status,
    order_amount,
    updated_at,
    region
FROM kafka_orders_source;
```

---

## 7. Failure Modes, Anti-Patterns & Operational Runbooks

### Runbook 1: Small File Proliferation Remediation

- **Root Cause**: Streaming workloads running against wide partition structures create millions of tiny files ($<16$ MB) if file sizing parameters are misconfigured, degrading metadata operations and analytical query throughput.
- **Diagnostic Command**:
  ```bash
  # Execute Hudi CLI File Level Inspection
  hudi-cli:orders_mor> files check-level --path /production-lakehouse-data/orders_mor
  ```
- **Remediation Workflow**: Execute an ad-hoc Spark job deploying **Clustering** to consolidate small files into optimized 128 MB blocks without blocking writes.

```python
# clustering_runner.py
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Hudi_Manual_Clustering_Job") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

clustering_options = {
    "hoodie.table.name": "orders_mor",
    "hoodie.datasource.write.operation": "cluster",
    "hoodie.clustering.inline": "true",
    "hoodie.clustering.plan.strategy.target.file.max.bytes": str(128 * 1024 * 1024), # 128 MB
    "hoodie.clustering.plan.strategy.small.file.limit": str(64 * 1024 * 1024),      # Files < 64MB targeted
    "hoodie.clustering.plan.strategy.sort.columns": "customer_id",                  # Co-locate data physically
    "hoodie.clustering.execution.strategy.class": "org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy"
}

spark.read.format("hudi").load("s3a://production-lakehouse-data/orders_mor") \
    .write.format("hudi") \
    .options(**clustering_options) \
    .mode("append") \
    .save("s3a://production-lakehouse-data/orders_mor")
```

---

### Runbook 2: Compaction Lag and Delta Log Blowup

- **Root Cause**: Decoupled compaction instances falling behind high-volume ingestion streams. The accumulation of `.log.*` files (exceeding 20 log files per file group) leads to analytical query timeouts and high memory pressure during scanning.
- **Diagnostic Query**:
  ```sql
  SELECT 
    _hoodie_file_name, 
    count(1) as total_records 
  FROM hudi_orders_mor_snapshot 
  GROUP BY _hoodie_file_name 
  HAVING count(1) > 500000;
  ```
- **Remediation Shell Script**: Trigger an off-band, dedicated Spark Compactor utility.

```bash
#!/usr/bin/env bash
set -eo pipefail

HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.0.jar"
SPARK_MASTER="yarn"
TARGET_PATH="s3a://production-lakehouse-data/orders_mor"

spark-submit \
  --class org.apache.hudi.utilities.HoodieCompactor \
  --master ${SPARK_MASTER} \
  --driver-memory 16G \
  --executor-memory 32G \
  --executor-cores 4 \
  --conf spark.driver.maxResultSize=4G \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.memory.fraction=0.8 \
  --conf spark.memory.storageFraction=0.2 \
  ${HUDI_UTILITIES_JAR} \
  --base-path ${TARGET_PATH} \
  --table-name orders_mor \
  --schema-provider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --instant-time $(date +%Y%m%d%H%M%S) \
  --mode "execute" \
  --parallelism 256
```

---

### Runbook 3: Timeline Instant Corruption Recovery

- **Root Cause**: Hard termination of Spark/Flink executor drivers during the transition phase between `.inflight` and completed metadata actions, leaving an unfinalized state that halts subsequent commits with an invalid state exception.
- **Diagnostic Signatures**:
  - `org.apache.hudi.exception.HoodieException: Found uncommitted instant...`
  - Long pipeline stalls during write initialization.
- **Remediation Protocol using Hudi CLI**:

```bash
# 1. Connect Hudi-CLI to the target corrupted S3 table path
/opt/hudi/bin/hudi-cli.sh

# 2. Connect to the Lakehouse instance
hudi-cli> connect --path s3a://production-lakehouse-data/orders_mor

# 3. Inspect the active timeline for aborted/corrupted actions
hudi-cli:orders_mor> timeline show

# Sample Output identifying broken instant:
# ==============================================================================
# Instant Time       Action        State
# ==============================================================================
# 20250330101500     deltacommit   INFLIGHT  <-- (Hanging worker crashed)
# 20250330101000     deltacommit   COMPLETED

# 4. Trigger explicit rollback targeting the hanging inflight instant
hudi-cli:orders_mor> rollback --instant 20250330101500

# 5. Validate that the rollback executed clean block marker deletion
hudi-cli:orders_mor> show rollbacks

# 6. Re-index and force validate metadata table consistency
hudi-cli:orders_mor> repair clean-duplicate-commit-metadata --dry-run false
hudi-cli:orders_mor> metadata validate-files
```

---

## 8. Architectural Best-Practice Production Checklist

Before deploying this Hudi storage engine to production environments, verify that your topology meets each requirement below:

- [ ] **Table Type Selection**: Selected `MERGE_ON_READ` for continuous CDC/streaming ingestion ($<15$ min latency) or `COPY_ON_WRITE` for strictly batch/analytical read-heavy datasets.
- [ ] **Indexing Strategy**: Enabled `RECORD_INDEX` backed by the internal Metadata Table (MDT) for datasets exceeding $100\text{M}$ global records where updates span multiple partitions.
- [ ] **Decoupled Compaction**: Disabled inline compaction (`hoodie.compact.inline = false`) on the critical write path; scheduled compaction requests as an async process or dedicated off-band Spark cluster.
- [ ] **File Size Governance**: Config
