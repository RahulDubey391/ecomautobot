# Module 1: Delta Lake Architecture & Lakehouse Foundations

## 1. Delta Lake 3.x Engine Internals & Transaction Log Protocol

Delta Lake provides ACID transactional guarantees on top of cloud object storage (Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage) by abstracting physical Parquet files through a write-ahead log: the Delta Log (`_delta_log/`).

### 1.1 Physical Storage Topology and the Commit Log

Every transaction executed on a Delta Lake table produces an atomic commit file within the `_delta_log/` directory, serialized as zero-padded 20-digit JSON documents:

```
s3://production-lakehouse-us-east-1/silver/orders/
├── _delta_log/
│   ├── 00000000000000000000.json
│   ├── 00000000000000000001.json
│   ├── 00000000000000000002.json
│   ├── ...
│   ├── 00000000000000000010.json
│   ├── 00000000000000000010.checkpoint.parquet
│   └── _last_checkpoint
├── part-00000-7c08a9f2-25bd-44c2-9e90-28e469e38d72-c000.snappy.parquet
├── part-00001-c85d8984-6014-46d4-8ceb-607217db58d0-c000.snappy.parquet
└── part-00002-38cf5618-2e09-4ee2-b43a-7a548d4e92eb-c000.snappy.parquet
```

#### Protocol Action Structs
Each commit file contains a deterministic sequence of single-line JSON records containing discrete action objects:
- `protocol`: Defines the minimum reader and writer engine versions required to interact with the table.
- `metaData`: Declares table identity (UUID), schema definition, partition columns, and configuration key-values.
- `add`: Registers a newly written Parquet data file along with file path, size in bytes, modification timestamp, partition values, and column-level data-skipping statistics (`numRecords`, `minValues`, `maxValues`, `nullCount`).
- `remove`: Marks an existing Parquet data file as logically deleted at a specific timestamp. The file remains physically present on disk until purged by a `VACUUM` command passing the retention threshold.
- `commitInfo`: Captures transactional provenance metadata including engine identity, user credentials, execution parameters, operation metrics, and isolation level.

#### Concrete Commit File Anatomy
Below is an authentic extract of `_delta_log/00000000000000000001.json` following an atomic write operation:

```json
{"commitInfo":{"timestamp":1710500123000,"userId":"1092837482910","userName":"pipeline-engine-sa@corp.internal","operation":"MERGE","operationParameters":{"predicate":"(target.order_id = source.order_id)","matchedPredicates":"[{\"actionType\":\"update\"}]","notMatchedPredicates":"[{\"actionType\":\"insert\"}]"},"notebook":{"notebookId":"8291039"},"clusterId":"0315-182301-fail42","isolationLevel":"WriteSerializable","isBlindAppend":false,"operationMetrics":{"numTargetRowsCopied":"0","numTargetRowsDeleted":"0","numTargetFilesAdded":"2","numTargetFilesRemoved":"1","numTargetRowsUpdated":"450","numOutputRows":"1250","numTargetRowsInserted":"800"},"engineInfo":"Databricks-Runtime/14.3.x-scala2.12","txnId":"7d6fb5a4-32c0-4822-ba72-d5cb3fbde728"}}
{"metaData":{"id":"f47ac10b-58cc-4372-a567-0e02b2c3d479","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\",\"nullable\":false,\"metadata\":{}},{\"name\":\"customer_id\",\"type\":\"string\",\"nullable\":false,\"metadata\":{}},{\"name\":\"order_timestamp\",\"type\":\"timestamp\",\"nullable\":false,\"metadata\":{}},{\"name\":\"total_amount\",\"type\":\"decimal(18,2)\",\"nullable\":false,\"metadata\":{}},{\"name\":\"order_status\",\"type\":\"string\",\"nullable\":false,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.enableChangeDataFeed":"true","delta.autoOptimize.optimizeWrite":"true","delta.autoOptimize.autoCompact":"true"},"createdTime":1710500000000}}
{"remove":{"path":"part-00000-7c08a9f2-25bd-44c2-9e90-28e469e38d72-c000.snappy.parquet","deletionTimestamp":1710500123000,"dataChange":true,"extendedFileMetadata":true,"partitionValues":{},"size":1249821}}
{"add":{"path":"part-00001-c85d8984-6014-46d4-8ceb-607217db58d0-c000.snappy.parquet","partitionValues":{},"size":849204,"modificationTime":1710500122000,"dataChange":true,"stats":"{\"numRecords\":600,\"minValues\":{\"order_id\":\"ORD-000100\",\"customer_id\":\"CUST-00012\",\"order_timestamp\":\"2024-03-15T00:00:00.000Z\",\"total_amount\":12.50,\"order_status\":\"CANCELLED\"},\"maxValues\":{\"order_id\":\"ORD-000700\",\"customer_id\":\"CUST-09822\",\"order_timestamp\":\"2024-03-15T12:00:00.000Z\",\"total_amount\":1450.00,\"order_status\":\"SHIPPED\"},\"nullCount\":{\"order_id\":0,\"customer_id\":0,\"order_timestamp\":0,\"total_amount\":0,\"order_status\":0}}"}}
{"add":{"path":"part-00002-38cf5618-2e09-4ee2-b43a-7a548d4e92eb-c000.snappy.parquet","partitionValues":{},"size":912300,"modificationTime":1710500122000,"dataChange":true,"stats":"{\"numRecords\":650,\"minValues\":{\"order_id\":\"ORD-000701\",\"customer_id\":\"CUST-00045\",\"order_timestamp\":\"2024-03-15T12:00:01.000Z\",\"total_amount\":5.00,\"order_status\":\"DELIVERED\"},\"maxValues\":{\"order_id\":\"ORD-001350\",\"customer_id\":\"CUST-09999\",\"order_timestamp\":\"2024-03-15T23:59:59.000Z\",\"total_amount\":3200.75,\"order_status\":\"PROCESSING\"},\"nullCount\":{\"order_id\":0,\"customer_id\":0,\"order_timestamp\":0,\"total_amount\":0,\"order_status\":0}}"}}
```

### 1.2 State Reconstruction via Checkpoints and Compaction

Reading an enterprise Delta table cannot require evaluating thousands of JSON files at runtime. Delta Lake enforces deterministic state reconstruction through Parquet checkpoints:

1. **Checkpoint Interval Mechanics**: By default (`delta.checkpointInterval = 10`), every 10th commit triggers a background task that reads all previous commit files and the last available checkpoint. It merges them into a consolidated Parquet file: `00000000000000000010.checkpoint.parquet`.
2. **Reconciliation Logic**:
   - The checkpoint consolidates all active `add` records that have not been balanced by a matching `remove` record.
   - It captures the finalized `metaData` and `protocol` states.
3. **The `_last_checkpoint` Pointer File**:
   An atomic pointer file is persisted at `_delta_log/_last_checkpoint` containing:
   ```json
   {"version":10,"size":14302,"parts":1}
   ```
4. **State Construction Algorithmic Sequence**:
   - The reader inspects `_last_checkpoint` to find the baseline version ($V_{base} = 10$).
   - The reader reads `00000000000000000010.checkpoint.parquet`.
   - The reader lists the `_delta_log/` directory strictly for commit files where $V > 10$.
   - Any commit file within range $[V_{base} + 1, V_{current}]$ is replayed sequentially in memory. 
   - Files matching `remove` operations are dropped from the active candidate pool.
   - The resulting set constitutes the immutable point-in-time snapshot of the table.

---

## 2. ACID Isolation Levels & Concurrency Control

Delta Lake relies on Optimistic Concurrency Control (OCC) to mediate parallel data operations. OCC presumes that transactions rarely collide; therefore, write locks are not acquired up front. Instead, transactions perform modifications in isolation, then validate validity at commit time.

```
TRANSACTION A (Update Status)             TRANSACTION B (Append Rows)
         │                                            │
         ├──────── Record Snapshot V_10 ──────────────┤
         │                                            │
   Modify Data Files                            Write New Files
         │                                            │
   Attempt Commit V_11                          Attempt Commit V_11
         │                                            │
  ┌──────┴──────┐                             ┌───────┴───────┐
  │ WINS RACE   │                             │ LOSES RACE    │
  │ Commits V_11│                             │ Re-evaluates  │
  └─────────────┘                             └───────┬───────┘
                                                      │
                                             Check Conflicts against
                                             V_11 Actions (OCC Check)
                                                      │
                                              No file overlap?
                                              Auto-advances to V_12
                                                      │
                                               Commit V_12 SUCCEEDS
```

### 2.1 OCC Conflict Detection Matrix

When two transactions write simultaneously, the second committing transaction checks the operations committed since its snapshot. If a conflict exists, the transaction fails with a `ConcurrentModificationException` or triggers an automatic internal retry.

| Transaction Attempting Commit | Conflicting Transaction (Committed Prior) | Conflict Status | Root Condition / Cause |
| :--- | :--- | :--- | :--- |
| **Append** | **Append** | **No Conflict** | Blind appends add unique files; no overlapping operations. |
| **Append** | **Update / Delete / Merge** | **No Conflict** | The append does not depend on rows modified or deleted by the concurrent writer. |
| **Update / Delete / Merge** | **Append** | **Conditional Conflict** | Conflict occurs if the append adds rows matching the update/delete predicate, causing an inconsistent data set (Write Skew). |
| **Update / Delete / Merge** | **Update / Delete / Merge** | **Direct Conflict** | Both transactions attempt to rewrite or remove the exact same physical Parquet data file. |
| **Optimize / Compact** | **Update / Delete / Merge** | **No Conflict (Auto-resolved)** | Optimize only reorganizes physical layout. OCC tracks original source data and rewrites the lineage reference. |
| **Optimize / Compact** | **Append** | **No Conflict** | The newly appended files remain untouched; uncompacted files are replaced cleanly. |

### 2.2 WriteSerializable vs. Serializable Isolation

Delta Lake supports two levels of transactional isolation configured via `spark.databricks.delta.isolationLevel`:

```sql
ALTER TABLE silver.orders SET TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');
-- Options: 'WriteSerializable' (Default) | 'Serializable'
```

#### WriteSerializable (Default Engine Semantics)
- Guarantees that the final state of the table matches *an* execution order where all write operations occurred serially.
- Allows read operations to witness a snapshot that might not correspond to a serial sequence of reader-writer operations.
- Appends execute as blind writes, avoiding write-side conflict aborts when concurrent data modifications target adjacent rows.

#### Serializable (Strict Database Semantics)
- Enforces full serializability: readers and writers execute as if the operations were processed in a strictly sequential, non-concurrent queue.
- If a reader transaction examines a range of data, a concurrent writer cannot append or modify records within that range without causing the concurrent transaction to abort.
- Prevents write skew anomalies, which can occur under `WriteSerializable` when multiple parallel pipelines validate business predicates:

```sql
-- Transaction A: Target account balance must remain positive
-- Snapshot at V_5: Balance = $1,000. Transaction A withdraws $800.
UPDATE silver.accounts SET balance = balance - 800 WHERE account_id = 'ACC-01' AND balance >= 800;

-- Transaction B (Concurrent): Target account balance must remain positive
-- Snapshot at V_5: Balance = $1,000. Transaction B withdraws $500.
UPDATE silver.accounts SET balance = balance - 500 WHERE account_id = 'ACC-01' AND balance >= 500;
```
*Outcome under `WriteSerializable`:* If both read $1,000 at $V_5$ and modify disjoint partition targets or execute sequentially via OCC file replacement, both updates may commit, leaving the balance at $-\$300$. Under `Serializable`, Transaction B aborts with an isolation failure because the predicate read state was modified by Transaction A before Transaction B could complete its commit.

---

## 3. Physical Layout Optimization: Legacy Partitioning vs. Z-Order vs. Liquid Clustering

The physical layout of Parquet data determines read performance, query pruning, and I/O efficiency. Delta Lake has evolved across three paradigms:

```
┌───────────────────────────┐      ┌───────────────────────────┐      ┌───────────────────────────┐
│ 1. Hive-Style Partitions  │  ──> │ 2. Z-Ordering (Multidim)  │  ──> │ 3. Liquid Clustering      │
│ Directory-bound splits    │      │ Space-filling curves      │      │ Flexible micro-clustering │
│ Suffer from small files   │      │ Static, expensive rebuilds│      │ Dynamic, incremental      │
└───────────────────────────┘      └───────────────────────────┘      └───────────────────────────┘
```

### 3.1 The Architectural Deficiencies of Hive-Style Partitioning

Legacy Hive partitioning segments datasets by hard disk directory structures:
`/silver/orders/order_date=2024-03-15/country=US/part-0.parquet`.

This approach breaks down at enterprise scale due to three architectural limits:
1. **Partition Explosion & Small File Proliferation**: A cardinality of 365 days $\times$ 50 countries $\times$ 24 hours yields 438,000 distinct directory paths per year. Cloud object storage APIs (e.g., S3 `GET`/`LIST` requests) choke on multi-prefix scans, introducing 200–500ms network round-trip overheads per directory.
2. **Structural Rigidity**: Query pruning only benefits filtering clauses targeting the static partition key. Queries filtering on `customer_id` must scan every single partition directory.
3. **Partition Skew**: Skewed data (e.g., 80% of orders originating from `US`) results in massive data imbalance. Some partition directories contain hundreds of gigabytes, while others hold kilobytes, rendering Spark core distribution inefficient.

### 3.2 Z-Order Curves (Delta 1.x / 2.x)

Z-Ordering maps multi-dimensional data attributes into a 1-dimensional space-filling curve (Peano curve) within Parquet data files. It preserves the spatial locality of points, allowing readers to prune Parquet files along multiple predicates using row-group metadata.

#### The Operational Bottlenecks of Z-Ordering
- **Full File Rewrites**: Executing `OPTIMIZE silver.orders ZORDER BY (customer_id, order_timestamp)` requires rewriting all candidate files. The compute cost scales with total table volume, rather than newly written deltas.
- **Degradation from Streaming Appends**: Incremental inserts land in newly appended files that bypass the existing Z-Order layout. Unless an expensive `OPTIMIZE ... ZORDER BY` sweep runs frequently, data-skipping efficiency rapidly degrades.

### 3.3 Liquid Clustering (Delta Lake 3.x / Databricks 13.3+ LTS)

Liquid Clustering replaces physical directory partitioning with dynamic, non-destructive micro-clustering. It breaks the link between table structure and cloud directory layouts, clustering records across columns without directory splits.

```sql
-- Creating an enterprise Delta Lake table backed by Liquid Clustering
CREATE TABLE silver.orders (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_timestamp TIMESTAMP NOT NULL,
    channel STRING NOT NULL,
    total_amount DECIMAL(18,2) NOT NULL,
    order_status STRING NOT NULL
)
USING DELTA
CLUSTER BY (customer_id, order_timestamp, channel);
```

#### Core Mechanics of Liquid Clustering
- **Fast Writes, Zero Rebuilds**: Writers execute fast appends without forcing strict clustering up front. Write amplification drops significantly.
- **Incremental Clustering Operations**: Running `OPTIMIZE silver.orders;` clusters only newly appended or fragmented files. It does not rewrite well-clustered historical data.
- **Dynamic Key Re-alignment**: Clustering keys can be altered over time without rewriting historical data:
  ```sql
  ALTER TABLE silver.orders CLUSTER BY (customer_id, order_status);
  ```
  Future runs of `OPTIMIZE` apply the new clustering keys exclusively to newly touched data files.

### 3.4 Deep Architectural Comparison

| Dimension | Legacy Hive Partitioning | Z-Ordering (via OPTIMIZE) | Liquid Clustering (Delta 3.x) |
| :--- | :--- | :--- | :--- |
| **Physical Manifestation** | Deep nested directories | Flat or partitioned directories | Flat directory structure |
| **Max Practical Key Cardinality** | Low (< 10,000 unique paths) | High (unlimited cardinality) | High (unlimited cardinality) |
| **Optimal Number of Keys** | 1 to 2 keys | 2 to 4 keys | 1 to 4 keys |
| **Write Latency Penalty** | Low to moderate | Low (during ingestion) | Minimal |
| **Maintenance Cost (`OPTIMIZE`)** | Low (only merges files) | Extreme (rewrites full partition) | Low (incremental and amortized) |
| **Data Skew Resilience** | Poor (creates uneven directories) | Moderate | High (breaks files by size targets) |
| **Key Mutability** | Impossible without full table rewrite | Dynamic per batch, but brittle | Fully dynamic (`ALTER TABLE ... CLUSTER BY`) |

---

## 4. Multi-Tier Medallion Lakehouse Topology

The Medallion Architecture guarantees data quality, consistency, and low latency across the lakehouse.

```
       INGESTION
           │
           ▼
┌─────────────────────────────────────┐
│             BRONZE TIER             │
│   Raw Ingestion / Append-Only       │
│   Schema-on-Read / String Preservation│
└──────────────────┬──────────────────┘
                   │
                   ▼  Cleanse, Deduplicate, Merge (SCD)
┌─────────────────────────────────────┐
│             SILVER TIER             │
│   Enforced Types & Liquid Clustering │
│   Change Data Feed Enabled          │
└──────────────────┬──────────────────┘
                   │
                   ▼  Aggregate, Model (Star Schema)
┌─────────────────────────────────────┐
│              GOLD TIER              │
│   Business Analytics / Dimensional   │
│   Strict SLAs & Bi-Directional Lookups│
└─────────────────────────────────────┘
```

### 4.1 Bronze Tier: Enterprise Append-Only Ledger
- **Intent**: Verifiable, append-only landing zone. Captures upstream payload data with exact source-system fidelity.
- **Design Pattern**: 
  - Schemas remain permissive to avoid upstream ingest failures. 
  - All payload columns are preserved as native JSON strings or un-cast binary formats.
  - Metadata columns (`_rescued_data`, `_ingest_timestamp`, `_source_file`) capture lineage and catch unparsed attributes.
- **Retention**: Time-to-Live (TTL) managed via table features. Hard retention varies by regulatory compliance (e.g., 90–365 days) before invocation of cold storage archiving.

### 4.2 Silver Tier: Cleansed, Conformed, and Validated Domain Models
- **Intent**: Serves as the single source of truth for downstream domain logic.
- **Design Pattern**:
  - Strongly typed, enforced schemas. Column constraints (`CHECK` constraints) block invalid records.
  - Deduplicated using primary-key matching or merged using Slowly Changing Dimension (SCD Type 1 or Type 2) patterns.
  - Partitioning is replaced by Liquid Clustering on high-cardinality join and filter keys.
  - Change Data Feed (CDF) is enabled to propagate incremental downstream mutations.

### 4.3 Gold Tier: Dimensional Aggregates & Production Data Products
- **Intent**: Powers low-latency analytical queries, executive dashboards, machine learning features, and consumption APIs.
- **Design Pattern**:
  - Star schemas (fact and dimension tables) or fully denormalized wide reporting models.
  - Aggregations are calculated incrementally from the Silver tier's Change Data Feed.
  - Aggressively compacted to hit target file sizes of 512MB–1GB to optimize downstream BI concurrency.

---

## 5. End-to-End Production Pipeline Implementation

The following complete PySpark codebase processes an operational order stream end-to-end:
1. Ingests raw JSON landing files into a **Bronze** Delta table using Structured Streaming and Auto Loader.
2. Incrementally processes, validates, types, and dedupes the data, executing a high-performance `MERGE` into a **Silver** Delta table configured with Liquid Clustering.
3. Incrementally aggregates metrics into a **Gold** table using the Silver table's Change Data Feed.

```python
"""
production_medallion_pipeline.py
Production-grade Delta Lake 3.x Medallion Architecture Implementation.
Runtime: Databricks Runtime 14.3 LTS+ / Delta Lake 3.x / Apache Spark 3.5+
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, input_file_name, from_json, 
    to_timestamp, schema_of_json, when, sum as _sum, count as _count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, LongType, TimestampType
)
from delta.tables import DeltaTable

# -------------------------------------------------------------------------
# 0. INITIALIZATION & SESSION CONFIGURATION
# -------------------------------------------------------------------------
spark = SparkSession.builder \
    .appName("DeltaLake-Medallion-ProductionPipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.databricks.delta.schema.autoMerge.enabled", "false") \
    .config("spark.databricks.delta.optimizeWrite.enabled", "true") \
    .config("spark.databricks.delta.autoCompact.enabled", "true") \
    .getOrCreate()

# Base Paths (Using Cloud Object Storage Schemas)
BASE_PATH = "s3://production-lakehouse-us-east-1"
LANDING_ZONE = f"{BASE_PATH}/raw/orders_stream"
BRONZE_PATH = f"{BASE_PATH}/bronze/orders"
SILVER_PATH = f"{BASE_PATH}/silver/orders"
GOLD_PATH   = f"{BASE_PATH}/gold/customer_order_aggregates"

CHECKPOINT_BRONZE = f"{BASE_PATH}/checkpoints/bronze_orders"
CHECKPOINT_SILVER = f"{BASE_PATH}/checkpoints/silver_orders"

# -------------------------------------------------------------------------
# 1. DDL SPECIFICATIONS (WITH LIQUID CLUSTERING & CDF)
# -------------------------------------------------------------------------

# Bronze: Raw landing, unconstrained, metadata-tagged
spark.sql(f"""
CREATE TABLE IF NOT EXISTS bronze_orders (
    raw_payload STRING,
    ingest_timestamp TIMESTAMP,
    source_file STRING
)
USING DELTA
LOCATION '{BRONZE_PATH}'
TBLPROPERTIES (
    'delta.appendOnly' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
""")

# Silver: Conformed, typed, constraints enforced, Liquid Clustered, CDF enabled
spark.sql(f"""
CREATE TABLE IF NOT EXISTS silver_orders (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_timestamp TIMESTAMP NOT NULL,
    total_amount DOUBLE NOT NULL,
    order_status STRING NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    CONSTRAINT check_positive_amount CHECK (total_amount >= 0.0)
)
USING DELTA
CLUSTER BY (customer_id, order_timestamp)
LOCATION '{SILVER_PATH}'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.isolationLevel' = 'WriteSerializable',
    'delta.autoOptimize.autoCompact' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
""")

# Gold: Analytical aggregate engine
spark.sql(f"""
CREATE TABLE IF NOT EXISTS gold_customer_order_aggregates (
    customer_id STRING NOT NULL,
    total_spend DOUBLE NOT NULL,
    order_count LONG NOT NULL,
    last_order_timestamp TIMESTAMP NOT NULL
)
USING DELTA
CLUSTER BY (customer_id)
LOCATION '{GOLD_PATH}'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true'
)
""")

# -------------------------------------------------------------------------
# 2. BRONZE INGESTION: CLOUD AUTO-LOADER TO DELTA BRONZE
# -------------------------------------------------------------------------
bronze_streaming_df = spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.format", "text") \
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BRONZE}_schema") \
    .load(LANDING_ZONE) \
    .select(
        col("value").alias("raw_payload"),
        current_timestamp().alias("ingest_timestamp"),
        input_file_name().alias("source_file")
    )

bronze_query = bronze_streaming_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", CHECKPOINT_BRONZE) \
    .toTable("bronze_orders")

# -------------------------------------------------------------------------
# 3. SILVER PIPELINE: TYPED PARSING, DEDUPLICATION, & ATOMIC MERGE
# -------------------------------------------------------------------------
payload_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_timestamp", StringType(), False),
    StructField("total_amount", DoubleType(), False),
    StructField("order_status", StringType(), False)
])

def merge_to_silver(micro_batch_df, batch_id):
    """
    Micro-batch execution logic applying Type 1 Upserts (MERGE)
    and intra-batch deduplication to prevent target row multiple-match collisions.
    """
    if micro_batch_df.isEmpty():
        return

    # 1. Parse payload and handle typing
    parsed_batch = micro_batch_df \
        .select(from_json(col("raw_payload"), payload_schema).alias("data"), col("ingest_timestamp")) \
        .select(
            col("data.order_id").alias("order_id"),
            col("data.customer_id").alias("customer_id"),
            to_timestamp(col("data.order_timestamp")).alias("order_timestamp"),
            col("data.total_amount").alias("total_amount"),
            col("data.order_status").alias("order_status"),
            col("ingest_timestamp").alias("updated_at")
        ) \
        .filter("order_id IS NOT NULL AND customer_id IS NOT NULL")

    # 2. Windowed Intra-Batch Deduplication (Pick latest record for each key)
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number

    window
