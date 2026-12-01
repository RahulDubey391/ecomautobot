# Module 1: Complete Architecture & Core Playbook

Welcome to the foundational architecture deliverable of **The Apache Iceberg & Lakehouse Architecture Handbook**. This module details the storage primitives, metadata tree mechanics, concurrency controls, mutation engines, catalog tradeoffs, and production engine connection profiles required to operate an enterprise lakehouse.

---

## 1. Iceberg Metadata Tree Internals

Apache Iceberg replaces the file-listing paradigm of traditional object-store data lakes with an explicit, immutable metadata tree. Traditional architectures (such as Hive Metastore scanning an S3 prefix) scale at $O(N)$ with the number of files, incurring high network I/O, eventual consistency penalties, and partition-pruning latency. Iceberg resolves this via an immutable, hierarchical pointer structure evaluated at query compile time.

```
Table Metadata Pointer (Catalog: points to current vN.metadata.json)
                  │
                  ▼
         v3.metadata.json
   ┌──────────────┴──────────────┐
   │ Current Snapshot ID: 1002    │
   │ Snapshot History            │
   │ Schemas, Partitions, Sorts  │
   └──────────────┬──────────────┘
                  ▼
        snap-1002.avro (Manifest List)
   ┌──────────────┴──────────────┐
   │ Manifest File: m0.avro      │ ──► [Partition Spec: date=2023-10-27, Bounds: id[1..5000]]
   │ Manifest File: m1.avro      │ ──► [Partition Spec: date=2023-10-28, Bounds: id[5001..10000]]
   └──────────────┬──────────────┘
                  ▼
              m0.avro (Manifest File)
   ┌──────────────┴──────────────────────────────┐
   │ Data File: part-00.parquet (Stats, Min/Max) │
   │ Delete File: del-00.parquet (Positional)    │
   └─────────────────────────────────────────────┘
```

### The Four Tiers of the Metadata Tree

#### Tier 1: The Catalog Reference & Table Metadata File (`v<N>.metadata.json`)
The catalog maintains an atomic pointer to the current `v<N>.metadata.json`. When a transaction commits, the catalog updates this pointer via an atomic compare-and-swap (CAS) operation.

The table metadata file contains:
- Complete table schema history and field ID mapping (ensuring safe column renames, drops, and reorders).
- Partition specifications, tracking partition evolution without requiring data rewrites.
- Sort order specifications.
- A snapshot log tracking every commit with a timestamp and 64-bit integer snapshot ID.

```json
{
  "format-version": 2,
  "table-uuid": "c3d9ef45-8c7a-4df2-a7f4-d57be91dfb12",
  "location": "s3://lakehouse-gold-us-east-1/finance/ledger",
  "last-sequence-number": 42,
  "last-updated-ms": 1698422400000,
  "last-column-id": 8,
  "current-schema-id": 1,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {"id": 1, "name": "transaction_id", "required": true, "type": "string"},
        {"id": 2, "name": "account_id", "required": true, "type": "long"},
        {"id": 3, "name": "amount", "required": true, "type": "decimal(18, 4)"},
        {"id": 4, "name": "event_timestamp", "required": true, "type": "timestamptz"}
      ]
    }
  ],
  "default-spec-id": 0,
  "partition-specs": [
    {
      "spec-id": 0,
      "fields": [
        {"source-id": 4, "field-id": 1000, "name": "event_timestamp_day", "transform": "day"}
      ]
    }
  ],
  "current-snapshot-id": 8492049182301928371,
  "snapshots": [
    {
      "sequence-number": 42,
      "snapshot-id": 8492049182301928371,
      "timestamp-ms": 1698422400000,
      "summary": {
        "operation": "append",
        "spark.app.id": "app-20231027160000-0001",
        "added-data-files": "12",
        "added-records": "450000",
        "total-data-files": "240",
        "total-records": "9200000"
      },
      "manifest-list": "s3://lakehouse-gold-us-east-1/finance/ledger/metadata/snap-8492049182301928371-1-manifest-list.avro"
    }
  ]
}
```

#### Tier 2: The Manifest List (`snap-<snapshot_id>.avro`)
Each snapshot references exactly one manifest list. The manifest list is an Avro file indexing the manifest files that comprise that specific snapshot. It stores:
- Path to each manifest file.
- Manifest file sequence number and added snapshot ID.
- Partition spec ID used when writing the manifest.
- The summary of added/existing/deleted data files and rows.
- Partition field lower and upper bounds for each manifest file.

**Query Optimization Mechanism:** When a query engine reads an Iceberg table, it parses the manifest list first. If a query filters on `event_timestamp >= '2023-10-27'`, the engine checks the partition boundaries in the manifest list. Manifest files outside this range are pruned immediately without reading their contents.

#### Tier 3: The Manifest File (`<hash>-m<N>.avro`)
A manifest file tracks individual data files and delete files. It provides:
- The exact file system path to each Parquet/ORC/Avro data file.
- File status: `0` (EXISTING), `1` (ADDED), or `2` (DELETED).
- Sequence numbers: Data sequence number and file sequence number.
- Column-level metrics: Non-null counts, null value counts, NaN counts, lower bounds, and upper bounds per column ID.

```
Manifest File Schema (Excerpt):
├── status: int
├── snapshot_id: long
├── sequence_number: long
├── file_sequence_number: long
└── data_file: struct
    ├── file_path: string (e.g., s3://.../data/00000-0-data.parquet)
    ├── file_format: string
    ├── partition: struct (values corresponding to partition spec)
    ├── record_count: long
    ├── file_size_in_bytes: long
    ├── column_sizes: map<int, long>
    ├── value_counts: map<int, long>
    ├── null_value_counts: map<int, long>
    ├── lower_bounds: map<int, binary>
    └── upper_bounds: map<int, binary>
```

#### Tier 4: Data & Delete Files (Storage Layer)
The terminal nodes of the tree are the columnar data files (typically Apache Parquet with Snappy or ZSTD compression) and delete files (equality deletes or positional deletes). The files contain the raw data rows mapped strictly by Iceberg Field IDs rather than column names, enabling schema evolution without data corruption.

---

## 2. ACID Guarantees & Optimistic Concurrency Control (OCC)

Apache Iceberg delivers full ACID transactions across multi-engine environments (Spark, Trino, Flink, DuckDB) using **Snapshot Isolation** and **Optimistic Concurrency Control (OCC)**.

### The Linearizable Atomic Commit Algorithm
Every mutating operation follows an explicit, five-step lifecycle:

```
[1. Read Phase]    ──► Load current vN.metadata.json; record Base Snapshot ID
[2. Write Phase]   ──► Write new Parquet data/delete files to storage
[3. Stage Phase]   ──► Generate new Manifests and candidate Manifest List
[4. Validate Phase]──► Execute conflict-detection logic against concurrent commits
[5. Commit Phase]  ──► Atomic CAS in Catalog: Swap vN.metadata.json -> vN+1.metadata.json
```

1. **Read & Base Identification:** The engine reads the catalog pointer, identifies the current snapshot (e.g., Snapshot `100`), and derives table schema and partition specs.
2. **Execution & Write:** Data files, position delete files, or equality delete files are written to storage with unique UUID file names.
3. **Metadata Assembly:** New manifest files are written, and an in-memory candidate manifest list is assembled pointing to both new and existing manifests. A candidate `v101.metadata.json` is generated.
4. **Validation (OCC):** The engine checks if another transaction committed after Snapshot `100`. If Snapshot `100` is still current, step 5 executes immediately. If a new snapshot (e.g., Snapshot `101`) committed during step 2 or 3, a **Conflict Detection Evaluation** runs.
5. **Atomic Commit via CAS:** The engine instructs the catalog to point to `v101.metadata.json` conditional on the catalog currently pointing to `v100.metadata.json`. If the CAS operation succeeds, the transaction is durable and immediately visible. If the CAS fails, the engine retries steps 4 and 5 up to `commit.retry.num-retries`.

### Commit Conflict Resolution Matrix

The validation phase determines whether a commit must abort or can be cleanly rebased on top of a concurrent commit:

| Attempted Operation (Tx 2) | Concurrent Committed Operation (Tx 1) | Conflict Condition | Resolution / Action |
| :--- | :--- | :--- | :--- |
| **Append** | **Append** | None | **Auto-Rebase:** Tx 2 re-points its manifest list to include manifests from Tx 1; commits unconditionally. |
| **Dynamic Overwrite** | **Append** | Concurrent append wrote data to partitions targeted by Tx 2 | **Conflict:** Tx 2 aborts and raises `ValidationException` unless configured to isolate partitions cleanly. |
| **Row-Level Update / Delete (CoW)** | **Append** | Tx 1 added files containing records that Tx 2 targeted for rewrite | **Conflict:** Validates whether new files from Tx 1 match the predicate in Tx 2. If matched, Tx 2 retries; otherwise, rebase. |
| **Row-Level Update / Delete (MoR)** | **Append** | None (Positional deletes apply to specific file offsets; appends produce new files) | **Auto-Rebase:** Deletes apply only to target files existing at Tx 2 start time. Appended records remain unaffected. |
| **Row-Level Update / Delete (Any)** | **Row-Level Update / Delete** | Tx 1 and Tx 2 modified the same data file | **Fatal Conflict:** Cannot apply conflicting mutations to identical file offsets. Tx 2 aborts immediately. |
| **Rewrite (Compaction)** | **Row-Level Update / Delete** | Tx 2 deleted/updated rows inside a data file that Tx 1 compacted | **Commit Resolution:** If compaction preserves commit validation (`rewrite.validate-data-files-exist=true`), compaction aborts; data update proceeds. |

### Isolation Levels

- **Snapshot Isolation (Default):** Readers observe a consistent snapshot of the table at the time the query engine planned the read. Concurrent writes do not affect ongoing reads. Readers never block writers, and writers never block readers.
- **Serializable Isolation:** Applied when transactions must guarantee strict sequential execution. Iceberg enforces serializability by validating that no concurrently committed changes overlap with data read during the transaction. Enabled by setting `write.isolation-level = Serializable`.

---

## 3. Mutation Engines: Copy-on-Write (CoW) vs. Merge-on-Read (MoR)

Iceberg supports two mutation execution patterns for `UPDATE`, `DELETE`, and `MERGE INTO` SQL commands. Selecting the wrong engine results in either severe write amplification (degrading ingestion SLAs) or severe read amplification (increasing query latency).

### Mechanics Comparison

```
Copy-on-Write (CoW):
Input Row ──► Scan entire Parquet File ──► Rewrite 100% of data with updates applied ──► New Parquet File

Merge-on-Read (MoR):
Input Row ──► Locate Target File & Row Index ──► Write tiny Positional Delete File (.parquet)
              (Data file remains completely untouched on storage)
```

#### 1. Copy-on-Write (CoW)
- **Mechanism:** Any row modification requires reading the entire existing Parquet data file, modifying the affected records in engine memory, and writing a completely new replacement Parquet file. The original file is marked as `DELETED` in the new snapshot manifest.
- **Trade-off:** High write latency and significant storage I/O, but reads remain optimal because no file reconstruction is needed at query runtime.

#### 2. Merge-on-Read (MoR)
- **Mechanism:** When a row is modified or deleted, the original data file remains completely untouched. The engine writes a supplemental **Delete File**. During read operations, the query engine scans the base data file and reconciles the delete file on the fly.
- **Trade-off:** Minimal write latency and minimal storage I/O during ingestion, but higher query-time compute costs (read amplification) until background compaction consolidates the files.

### Delete File Architectures: Positional vs. Equality

Iceberg v2 tables support two distinct delete file implementations:

```
Positional Delete File Layout:
┌────────────────────────────────────────────────────────┬─────────────┐
│ file_path (string)                                     │ pos (long)  │
├────────────────────────────────────────────────────────┼─────────────┤
│ s3://.../data/00000-2-c9a8df71-data.parquet            │ 42          │
│ s3://.../data/00000-2-c9a8df71-data.parquet            │ 108         │
│ s3://.../data/00001-3-b1f4ee23-data.parquet            │ 7           │
└────────────────────────────────────────────────────────┴─────────────┘

Equality Delete File Layout:
┌───────────────────────┬─────────────────────────┐
│ id (field_id: 1)      │ tenant_id (field_id: 2) │
├───────────────────────┼─────────────────────────┤
│ "TX-892301"           │ "ENT-9901"              │
│ "TX-892302"           │ "ENT-9901"              │
└───────────────────────┴─────────────────────────┘
```

1. **Positional Deletes:** Contains the absolute file path and the zero-based record index (row ordinal `pos`) of the deleted row within that specific Parquet file.
   - *Advantage:* Highly optimized for readers. Query engines use vectorized bit-masks or anti-joins on `file_path` + `pos` to drop deleted rows at memory-bus speeds.
2. **Equality Deletes:** Contains one or more column values specifying that any row in any data file matching those values must be dropped at read time (e.g., `WHERE tenant_id = 'ENT-9901'`).
   - *Advantage:* Fast streaming writes (e.g., CDC streams from Kafka via Apache Flink) that emit deletes by primary key without looking up existing files.
   - *Disadvantage:* Extreme read amplification. Readers must perform distributed hash joins between *all* equality delete records and *all* incoming data records across the entire dataset.

### Engine Tradeoff & Production Sizing Matrix

| Metric / Dimension | Copy-on-Write (CoW) | Merge-on-Read (MoR - Positional) | Merge-on-Read (MoR - Equality) |
| :--- | :--- | :--- | :--- |
| **Write SLA / Latency** | High (Seconds to Minutes) | Ultra-Low (Sub-second to Seconds) | Lowest (Streaming native) |
| **Write Amplification** | Extreme ($O(\text{File Size})$) | Minimal ($O(\text{Mutated Rows})$) | Zero ($O(\text{Mutated Rows})$) |
| **Read Amplification** | None ($1.0\times$) | Low-to-Moderate ($1.1\times - 1.5\times$) | Severe ($2.0\times - 10.0\times+$) |
| **Vectorized Reader Support** | Full native Parquet vectorization | Supported in modern Spark/Trino | Often degrades to non-vectorized scan |
| **Compaction Urgency** | Low (Occasional small-file merges) | High (Mandatory hourly/daily runs) | Critical (Run continuously or avoid) |
| **Ideal Workload Profile** | Batch nightly ETL, GDPR/CCPA purges | Micro-batch (1-5 min) CDC upserts | High-throughput streaming ingest |

### Table Configuration Blueprint for CoW vs. MoR

To configure these behaviors in your table schema, apply these table properties via Spark SQL:

```sql
-- Pattern A: High-Throughput CDC Streaming Ingestion (Merge-on-Read Optimized)
ALTER TABLE lakehouse.telemetry.events SET TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read',
    'write.delete.isolation-level' = 'snapshot',
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
);

-- Pattern B: Analytics Gold Layer / Regulatory Reporting (Copy-on-Write Optimized)
ALTER TABLE lakehouse.finance.general_ledger SET TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.merge.mode' = 'copy-on-write',
    'write.isolation-level' = 'serializable',
    'write.parquet.compression-codec' = 'snappy'
);
```

---

## 4. Enterprise Catalog Selection & Architecture Matrix

The catalog is the single source of truth for the active metadata pointer. A failure or performance bottleneck in the catalog degrades all query engines reading from or writing to the lakehouse.

```
                              ┌────────────────────────────────────────┐
                              │           Engine Tier                  │
                              │     (PySpark / Trino / Flink)          │
                              └──────────────────┬─────────────────────┘
                                                 │
                                 Iceberg REST Catalog Protocol
                                                 │
                 ┌───────────────────────────────┴───────────────────────────────┐
                 ▼                                                               ▼
┌─────────────────────────────────┐                             ┌─────────────────────────────────┐
│         Project Nessie          │                             │         Apache Polaris          │
├─────────────────────────────────┤                             ├─────────────────────────────────┤
│ • Git-like Branch/Merge/Tag     │                             │ • Native Apache REST Standard   │
│ • Zero-copy isolated testing    │                             │ • Enterprise Cross-Engine RBAC  │
│ • Fast distributed CAS backing  │                             │ • Multi-Cloud Storage IAM Vending│
└─────────────────────────────────┘                             └─────────────────────────────────┘
```

### Detailed Catalog Architecture Comparison

#### 1. Project Nessie
Nessie brings Git-like semantics (branch, tag, commit, merge) to the lakehouse metadata tree. It acts as an Iceberg REST Catalog, using a transactional key-value store (e.g., DynamoDB, RocksDB, PostgreSQL) as its commit log. Nessie allows multi-table transactions: you can branch a catalog, execute an ETL pipeline across ten tables, validate data quality, and merge back to `main` atomically.

#### 2. Apache Polaris
Polaris is an open-source implementation of the Iceberg REST Catalog specification, originated by Snowflake. It provides fine-grained, cross-engine Role-Based Access Control (RBAC) and credential vending. Instead of granting wide cloud IAM permissions to query engines, Polaris dispenses short-lived, down-scoped credentials tied directly to specific table subpaths.

#### 3. AWS Glue Data Catalog
AWS Glue is a fully managed catalog that supports Iceberg by storing the current metadata location inside a Glue Table parameter (`metadata_location`). Concurrency control relies on AWS Glue's internal optimistic locking APIs.
- *Limitations:* Concurrency scale is bounded by Glue API rate limits (`UpdateTable` throttle limits), and it does not support advanced Git-like branching workflows.

#### 4. Hive Metastore (HMS)
HMS stores the metadata location in a relational database (`TABLE_PARAMS` table) and coordinates atomic updates using Hive locks or relational transactions.
- *Verdict:* Legacy option. Prone to connection pooling bottlenecks, lacks credential vending, lacks multi-table transactions, and introduces unnecessary operational overhead for cloud-native deployments.

### Catalog Evaluation Matrix

| Capability / Attribute | Project Nessie | Apache Polaris | AWS Glue Catalog | Hive Metastore (HMS) |
| :--- | :--- | :--- | :--- | :--- |
| **Protocol Standard** | Custom / Nessie REST API | Official Iceberg REST API | Proprietary AWS API | Thrift RPC Interface |
| **Concurrency Mechanism** | Commit Log (Key-Value) | Backend DB CAS / DynamoDB | Glue `UpdateTable` Optimistic Lock | Relational DB Lock (`METASTORE_DB`) |
| **Max Concurrent Writers** | Very High (> 100 concurrent/s) | Very High (> 100 concurrent/s) | Moderate (AWS API quotas apply) | Low-to-Moderate (DB connection bound) |
| **Git-for-Data Branching** | **Native** (First-class feature) | Not native (Snapshot tags only) | Unsupported | Unsupported |
| **Credential Vending** | Limited / Basic | **Native & Comprehensive** | Native (AWS IAM Integration) | Unsupported |
| **Cross-Engine Support** | High (Spark, Trino, Flink) | Maximum (Any REST-compatible client) | High (Spark, Trino, Athena, EMR) | Universal (Legacy compatibility) |
| **Operational Footprint** | Containerized Service | Containerized Service | Zero (Serverless Managed) | High (Requires DB + HMS fleet) |

---

## 5. Production SparkSession & Catalog Connection Blueprints

The following complete, copy-paste PySpark blueprints configure production runtimes for AWS Glue and Project Nessie. Both scripts use the Iceberg Spark runtime dependencies and set production-tuned memory, shuffle, and object-storage retry configurations.

### Configuration 1: PySpark with AWS Glue Catalog & Amazon S3

```python
"""
Filename: spark_iceberg_glue_catalog.py
Production-grade PySpark configuration template for AWS Glue Catalog + Amazon S3.
Requirements:
  - org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2
  - software.amazon.awssdk:bundle:2.20.18
  - software.amazon.awssdk:url-connection-client:2.20.18
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DecimalType, TimestampType

def build_glue_iceberg_session(app_name: str, warehouse_s3_uri: str) -> SparkSession:
    """
    Initializes a production-tuned SparkSession using Iceberg and AWS Glue Catalog.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        # Load necessary Iceberg and AWS JAR bundles
        .config(
            "spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,"
            "software.amazon.awssdk:bundle:2.20.18,"
            "software.amazon.awssdk:url-connection-client:2.20.18"
        )
        # Enable Iceberg SQL Extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        # Register the catalog as 'glue_catalog'
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue_catalog.warehouse", warehouse_s3_uri)
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        # AWS S3 and Glue Optimizations
        .config("spark.sql.catalog.glue_catalog.s3.sse.type", "s3")
        .config("spark.sql.catalog.glue_catalog.glue.skip-archive", "true")
        # Commit Concurrency and Retry Configurations
        .config("spark.sql.catalog.glue_catalog.client.retries", "10")
        .config("spark.sql.catalog.glue_catalog.client.retry-backoff-ms", "100")
        .config("spark.sql.catalog.glue_catalog.client.max-retry-backoff-ms", "5000")
        # Engine Performance & Adaptive Execution
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.sources.v2.bucketing.enabled", "true")
        .getOrCreate()
    )

if __name__ == "__main__":
    WAREHOUSE_URI = "s3://lakehouse-prod-warehouse-us-east-1/iceberg-data"
    spark = build_glue_iceberg_session("GlueIcebergProductionPipeline", WAREHOUSE_URI)

    # 1. Create Iceberg Database and Table
    spark.sql("""
        CREATE DATABASE IF NOT EXISTS glue_catalog.finance
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS glue_catalog.finance.gl_transactions (
            transaction_id STRING NOT NULL,
            account_id BIGINT NOT NULL,
            amount DECIMAL(18, 4) NOT NULL,
            currency STRING NOT NULL,
            event_timestamp TIMESTAMP NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(event_timestamp))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'copy-on-write',
            'write.parquet.compression-codec' = 'zstd',
            'write.parquet.compression-level' = '7',
            'commit.retry.num-retries' = '10',
            'commit.retry.min-wait-ms' = '200',
            'commit.retry.max-wait-ms' = '10000'
        )
    """)

    # 2. Insert Test Record to Verify Commit Pipeline
    spark.sql("""
        INSERT INTO glue_catalog.finance.gl_transactions VALUES
        ('TX-20231027-001', 100928, CAST(15234.5000 AS DECIMAL(18,4)), 'USD', TIMESTAMP '2023-10-27 10:30:00')
    """)

    # 3. Read Metadata Inspection Tables
    snapshots_df = spark.sql("SELECT * FROM glue_catalog.finance.gl_transactions.snapshots")
    snapshots_df.select("snapshot_id", "parent_id", "operation", "manifest_list").show(truncate=False)

    spark.stop()
```

---

### Configuration 2: PySpark with Project Nessie Catalog (REST Protocol) & S3/MinIO

```python
"""
Filename: spark_iceberg_nessie_catalog.py
Production-grade PySpark configuration template for Project Nessie Catalog with Git-like Branching.
Requirements:
  - org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2
  - org.projectnessie.nessie-integrations:nessie-spark-extensions-3.4_2.12:0.74.0
  - software.amazon.awssdk:bundle:2.20.18
"""

import sys
from pyspark.sql import SparkSession

def build_nessie_iceberg_session(
    app_name: str,
    nessie_uri: str,
    warehouse_s3_uri: str,
    nessie_ref: str = "main",
    s3_endpoint: str = "http://minio:9000"
) -> SparkSession:
    """
    Initializes a production-tuned SparkSession pointing to a Nessie REST Catalog.
    Supports MinIO or AWS S3 as the storage provider.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        # Packages: Iceberg, Nessie Extensions, AWS Bundle
        .config(
            "spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,"
            "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.4_2.12:0.74.0,"
            "software.amazon.awssdk:bundle:2.20.18"
        )
        # Load Extensions for both Iceberg and Nessie SQL Syntax
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )
        # Configure Nessie Catalog
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", nessie_uri)
        .config("spark.sql.catalog.nessie.ref", nessie_ref)
        .config("spark.sql.catalog.nessie.warehouse", warehouse_s3_uri)
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        # S3 / MinIO Storage Configuration
        .config("spark.sql.catalog.nessie.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.s3.ssl.enabled", "false")
        # Advanced Commit Settings
        .config("spark.sql.catalog.nessie.cache-enabled", "false")  # Prevent staleness in multi-branch setups
        .config("spark.sql.catalog.nessie.commit.retry.num-retries", "10")
        .getOrCreate()
    )

if __name__ == "__main__":
    NESSIE_ENDPOINT = "http://nessie-server:1912
