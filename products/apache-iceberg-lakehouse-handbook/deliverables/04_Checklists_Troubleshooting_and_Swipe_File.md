# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

---

## 1. Lakehouse Cost-Optimization Checklist

Use this checklist during architecture reviews and bi-weekly production cost audits. Every unchecked box represents recurring cloud spend inefficiency across compute engines (Spark, Trino) and cloud storage (AWS S3, Google Cloud Storage, Azure Data Lake Storage Gen2).

### 1.1 Object Storage & API Cost Mitigation

- [ ] **S3 GET/LIST Request Suppression via Manifest Caching**
  - **Audit Criterion:** Table properties must enable metadata caching and specify deterministic manifest sizes to prevent engines from enumerating object prefixes via expensive S3 `ListObjectsV2` calls.
  - **Verification Command (Spark SQL):**
    ```sql
    SHOW TBLPROPERTIES production.analytics.customer_events;
    ```
  - **Required Target State:**
    - `write.manifest.target-size-bytes` set to `8388608` (8 MB).
    - `read.split.target-size` set to `134217728` (128 MB) or `268435456` (256 MB) to minimize split requests.
  - **Remediation Action:**
    ```sql
    ALTER TABLE production.analytics.customer_events SET TBLPROPERTIES (
      'write.manifest.target-size-bytes' = '8388608',
      'history.expire.max-snapshot-age-ms' = '604800000', -- 7 days
      'history.expire.min-snapshots-to-keep' = '5'
    );
    ```

- [ ] **S3 Lifecycle Tier Transition Alignment**
  - **Audit Criterion:** Cloud storage bucket lifecycle rules must match Iceberg orphan-file cleanup and snapshot expiration windows. Bucket-level expiration of non-current versions must be disabled if object versioning is turned on, allowing Iceberg to manage state exclusively.
  - **Required Target State:**
    - Object storage non-current version expiration: **Disabled** (Iceberg manages object lifecycle).
    - Abort Incomplete Multipart Uploads: **7 days** maximum age.
    - S3 Intelligent-Tiering: Enabled for tables with `write.format.default = parquet` and retention periods $> 90$ days.

- [ ] **Cloud Storage PUT Call Optimization on Ingestion**
  - **Audit Criterion:** Ingestion micro-batches must not write micro-files ($< 8 \text{ MB}$) that trigger high `PutObject` transaction fees ($0.005 per 1,000 requests).
  - **Verification:** Run the Small-Files Metric Query in Section 2.
  - **Remediation Action:** Switch streaming ingest engines from direct append to micro-batch memory buffering:
    ```python
    spark.readStream \
      .format("kafka") \
      .load() \
      .writeStream \
      .format("iceberg") \
      .trigger(processingTime='10 minutes') \
      .option("checkpointLocation", "s3://prod-lakehouse-checkpoints/events/") \
      .toTable("production.analytics.customer_events")
    ```

### 1.2 Compute Right-Sizing: Ingestion vs. Compaction Isolation

- [ ] **Decoupled Dedicated Compaction Clusters**
  - **Audit Criterion:** Heavy data rewriting jobs (bin-packing, Z-ordering) must never execute inside latency-sensitive ingestion or interactive BI clusters.
  - **Architecture Mandate:**
    - Deploy dedicated, ephemeral, Graviton/ARM-based spot instances for offline batch compaction jobs (`c6g.4xlarge` / `r6g.2xlarge`).
    - Allocate memory-optimized instances (`r6g` family) specifically for dictionary aggregation and sort phases during Z-order compaction.

---

## 2. Iceberg Small-Files & Table Health Audit Rubric

Run this programmatic audit across all critical tables weekly. When scores breach defined limits, trigger automated remediation pipelines immediately.

### 2.1 Table Health Formulas and Threshold Matrix

$$\text{Small File Ratio (SFR)} = \frac{\text{Count of Data Files } < 32\text{ MB}}{\text{Total Data File Count}}$$

$$\text{Manifest Bloat Factor (MBF)} = \frac{\text{Count of Manifest Files}}{\left(\frac{\text{Total Active Data Size in Bytes}}{128 \times 1024 \times 1024}\right)}$$

$$\text{Delete File Overhead (DFO)} = \frac{\text{Count of Position/Equality Delete Files}}{\text{Total Data File Count}}$$

| Metric | Healthy Status (Green) | Attention Required (Amber) | Critical Incident (Red) |
| :--- | :--- | :--- | :--- |
| **Small File Ratio (SFR)** | $\le 0.10$ | $0.11 - 0.25$ | $> 0.25$ (Trigger Compaction) |
| **Manifest Bloat Factor (MBF)** | $\le 1.20$ | $1.21 - 2.50$ | $> 2.50$ (Trigger Manifest Rewrite) |
| **Delete File Overhead (DFO)** | $\le 0.05$ | $0.06 - 0.15$ | $> 0.15$ (Trigger MOR to COW Rewrite) |
| **Snapshot Accumulation** | $\le 20\text{ snapshots}$ | $21 - 100\text{ snapshots}$ | $> 100\text{ snapshots}$ (Trigger Snapshot Expire) |

### 2.2 Table Inspection SQL Recipes

Run these SQL queries through Spark SQL or Trino to pull metadata points directly from internal Iceberg metadata tables:

```sql
-- 1. Detect Small Files, Total Files, and Total Physical Footprint
SELECT 
    COUNT(CASE WHEN file_size_in_bytes < 33554432 THEN 1 END) AS small_file_count,
    COUNT(1) AS total_file_count,
    ROUND(CAST(COUNT(CASE WHEN file_size_in_bytes < 33554432 THEN 1 END) AS DOUBLE) / COUNT(1), 4) AS small_file_ratio,
    ROUND(SUM(file_size_in_bytes) / 1024 / 1024 / 1024, 2) AS total_size_gb,
    ROUND(AVG(file_size_in_bytes) / 1024 / 1024, 2) AS avg_file_size_mb
FROM production.analytics.customer_events.files
WHERE content = 0; -- 0: Data, 1: Position Deletes, 2: Equality Deletes

-- 2. Detect Delete File Bloat
SELECT 
    content,
    COUNT(1) AS total_files,
    ROUND(SUM(file_size_in_bytes) / 1024 / 1024, 2) AS total_size_mb,
    SUM(record_count) AS total_records
FROM production.analytics.customer_events.files
GROUP BY content;

-- 3. Audit Manifest File Fragmentation
SELECT 
    COUNT(1) as total_manifest_files,
    ROUND(AVG(length) / 1024, 2) as avg_manifest_size_kb,
    SUM(added_data_files_count) as total_added_files,
    SUM(deleted_data_files_count) as total_deleted_files
FROM production.analytics.customer_events.manifests;
```

### 2.3 Automated Health-Check Audit Script (PySpark)

Deploy this script as a scheduled job (AWS Step Functions, Apache Airflow) to generate automated health audits across catalogs.

```python
"""
Iceberg Table Health Auditor
Usage: spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2 health_audit.py
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def audit_iceberg_table(spark: SparkSession, full_table_name: str):
    print(f"Auditing metadata metrics for: {full_table_name}")

    # Inspect Files
    files_df = spark.read.format("iceberg").load(f"{full_table_name}.files")
    
    file_metrics = files_df.select(
        F.count(F.when(F.col("content") == 0, 1)).alias("data_file_count"),
        F.count(F.when((F.col("content") == 0) & (F.col("file_size_in_bytes") < 33554432), 1)).alias("small_file_count"),
        F.count(F.when(F.col("content") > 0, 1)).alias("delete_file_count"),
        F.sum(F.when(F.col("content") == 0, F.col("file_size_in_bytes"))).alias("total_data_bytes"),
        F.avg(F.when(F.col("content") == 0, F.col("file_size_in_bytes"))).alias("avg_file_size_bytes")
    ).collect()[0]

    data_file_count = file_metrics["data_file_count"] or 0
    small_file_count = file_metrics["small_file_count"] or 0
    delete_file_count = file_metrics["delete_file_count"] or 0
    total_data_bytes = file_metrics["total_data_bytes"] or 1
    avg_file_size_mb = (file_metrics["avg_file_size_bytes"] or 0) / (1024 * 1024)

    # Inspect Manifests
    manifests_df = spark.read.format("iceberg").load(f"{full_table_name}.manifests")
    manifest_count = manifests_df.count()

    # Inspect Snapshots
    snapshots_df = spark.read.format("iceberg").load(f"{full_table_name}.snapshots")
    snapshot_count = snapshots_df.count()

    # Ratios
    sfr = (small_file_count / data_file_count) if data_file_count > 0 else 0.0
    dfo = (delete_file_count / data_file_count) if data_file_count > 0 else 0.0
    expected_manifests = max(1, total_data_bytes / (128 * 1024 * 1024))
    mbf = manifest_count / expected_manifests

    print("\n" + "="*50)
    print(f"HEALTH AUDIT REPORT: {full_table_name}")
    print("="*50)
    print(f"Total Active Snapshots   : {snapshot_count}")
    print(f"Total Data Files         : {data_file_count}")
    print(f"Small Data Files (<32MB) : {small_file_count}")
    print(f"Delete Files (Pos/Eq)    : {delete_file_count}")
    print(f"Avg Data File Size       : {avg_file_size_mb:.2f} MB")
    print(f"Small File Ratio (SFR)   : {sfr:.4f} [Threshold <= 0.10]")
    print(f"Delete File Ratio (DFO)  : {dfo:.4f} [Threshold <= 0.05]")
    print(f"Manifest Bloat (MBF)     : {mbf:.4f} [Threshold <= 1.20]")
    print("-" * 50)

    critical_violations = []
    if sfr > 0.25:
        critical_violations.append(f"SFR Critical: {sfr:.2f} > 0.25. Data Compaction Required.")
    if dfo > 0.15:
        critical_violations.append(f"DFO Critical: {dfo:.2f} > 0.15. MOR Rewrite Required.")
    if mbf > 2.50:
        critical_violations.append(f"MBF Critical: {mbf:.2f} > 2.50. Manifest Rewrite Required.")
    if snapshot_count > 100:
        critical_violations.append(f"Snapshots Critical: {snapshot_count} > 100. Snapshot Expiration Required.")

    if critical_violations:
        print("[STATUS: CRITICAL ACTION REQUIRED]")
        for violation in critical_violations:
            print(f"  -> {violation}")
        return False
    else:
        print("[STATUS: HEALTHY OR ACCEPTABLE]")
        return True


if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("IcebergHealthAudit") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.production", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.production.type", "rest") \
        .config("spark.sql.catalog.production.uri", "http://nessie:19120/iceberg") \
        .getOrCreate()

    table_name = sys.argv[1] if len(sys.argv) > 1 else "production.analytics.customer_events"
    healthy = audit_iceberg_table(spark, table_name)
    spark.stop()
    if not healthy:
        sys.exit(1)
```

---

## 3. Production Query-Tuning Cheat Sheets (Spark & Trino)

Mismatches between engine runtime planner properties and underlying Iceberg storage geometries trigger excessive data skipping misses, executor out-of-memory (OOM) errors, and unbalanced partition splits. Use these tested configuration matrices to optimize engine performance.

### 3.1 Apache Spark 3.4+ Tuning Matrix

Apply these configuration flags inside `$SPARK_HOME/conf/spark-defaults.conf` or pass them during `spark-submit`.

| Parameter | Default | Lakehouse Recommended | Operational Impact |
| :--- | :--- | :--- | :--- |
| `spark.sql.iceberg.vectorization.enabled` | `true` | `true` | Enables vectorized Parquet reads, reducing CPU decompression overhead by $3\times$ to $5\times$. |
| `spark.sql.iceberg.vectorization.batch-size` | `5000` | `32768` | Matches the L1/L2 CPU cache boundary for high-throughput columnar scanning. |
| `spark.sql.iceberg.planning.preserve-data-grouping` | `false` | `true` | Prevents unnecessary network shuffle stages during partition-aligned queries and joins. |
| `spark.sql.files.maxPartitionBytes` | `134217728` | `268435456` (256 MB) | Consolidates smaller target read splits to maximize scan pipeline saturation. |
| `spark.sql.sources.v2.bucketing.enabled` | `false` | `true` | Allows Spark to recognize Iceberg native identity and bucket partition transforms for shuffle-less joins. |
| `spark.sql.adaptive.enabled` | `true` | `true` | Crucial: Combines small post-shuffle partitions created when reading small files. |

```bash
# Production spark-submit Invocation Pattern
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 8G \
  --executor-memory 16G \
  --executor-cores 4 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.iceberg.vectorization.enabled=true \
  --conf spark.sql.iceberg.vectorization.batch-size=32768 \
  --conf spark.sql.iceberg.planning.preserve-data-grouping=true \
  --conf spark.sql.sources.v2.bucketing.enabled=true \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=268435456 \
  etl_pipeline.py
```

### 3.2 Trino Engine Configuration Reference

Add these engine configurations to `/etc/trino/catalog/iceberg.properties` across all Coordinator and Worker nodes to maximize partition pruning, pushdown throughput, and metadata query speeds.

```properties
# /etc/trino/catalog/iceberg.properties
connector.name=iceberg

# Split Generation & File Scanning
iceberg.target-split-size=128MB
iceberg.split-manager-threads=64
iceberg.domain-compaction-threshold=100

# Metadata Caching Directives
iceberg.metadata-cache.enabled=true
iceberg.metadata-cache.max-cached-elements=500000
iceberg.metadata-cache.cache-ttl=30m
iceberg.metadata-cache.cache-missing=false

# IO Worker Performance
iceberg.max-partitions-per-writer=100
iceberg.max-split-retries=3

# Statistics-Driven Planning
iceberg.extended-statistics.enabled=true
iceberg.table-statistics-enabled=true
```

```sql
-- Runtime Trino Session Tuning (Targeted at Sub-Second Point Queries)
SET SESSION iceberg.target_split_size = '64MB';
SET SESSION iceberg.domain_compaction_threshold = 50;
SET SESSION iceberg.split_manager_threads = 128;

EXPLAIN ANALYZE
SELECT 
    user_id,
    event_name,
    COUNT(1) AS event_count
FROM production.analytics.customer_events
WHERE dt >= CURRENT_DATE - INTERVAL '3' DAY
GROUP BY user_id, event_name;
```

---

## 4. Advanced Troubleshooting Protocols

### Protocol A: Manifest Bloat & Slow Planning Times

#### 1. Symptom Diagnosis
- Spark driver stalls during the planning phase: `[STAGE 0: > (0 + 0) / 1]` hangs for $> 45\text{ seconds}$ before tasks submit.
- Worker nodes show zero CPU and Network utilization while the coordinator or driver consumes $100\%$ CPU parsing thousands of small avro manifest files.
- Trino logs emit: `Split generator is taking longer than expected for table: customer_events`.

#### 2. Root Cause Analysis
High-frequency row-level commits (e.g., Flink or Spark Streaming committing every 30 seconds) append small manifest files directly to the root metadata snapshot file tree without running tree-level maintenance.

#### 3. Execution Sequence for Remediation
Execute manifest optimization to rewrite and repack leaf-level Avro manifests without mutating underlying data files:

```sql
-- Step 1: Optimize and repack Manifest Files directly
CALL production.system.rewrite_manifests('production.analytics.customer_events');

-- Step 2: Configure automatic manifest packing boundaries on the table
ALTER TABLE production.analytics.customer_events SET TBLPROPERTIES (
  'commit.manifest.target-size-bytes' = '8388608',       -- 8 MB
  'commit.manifest.min-count-to-merge' = '5'            -- Merge automatically when 5 manifests accumulate
);
```

---

### Protocol B: Catalog Concurrency Conflicts

#### 1. Symptom Diagnosis
- PySpark execution terminates with: 
  `org.apache.iceberg.exceptions.CommitFailedException: Cannot commit: Snapshot produced by operation is out of date and cannot be committed`.
- Nessie, AWS Glue, or Hive Metastore logs log: `Entity already exists` or `Precondition Failed on Commit`.

#### 2. Root Cause Analysis
Two write paths (e.g., a concurrent Data Compaction Job and an Ingestion Appending Job) modified the table concurrently. The catalog validates whether concurrent updates modify conflicting partitions. 
- *Metadata Operation Collision:* If the ingestion job appends partition $P_1$ while compaction writes partition $P_0$, the conflict can be safely resolved automatically if catalog-level retries are properly configured.
- *Write Conflict Collisions:* Concurrent rewrites targeting the exact same data partition produce irreconcilable state divergence, requiring an explicit retry pattern.

#### 3. Conflict Resolution Architecture
```
Writer A (Compaction) --------\
                                \ Concurrent Commit Attempt
                                 v
Writer B (Streaming Ingest) ---> [ Iceberg Catalog: REST / Nessie / Glue ]
                                 |
                                 +--> Writer B: Succeeds (Snapshot 101)
                                 |
                                 +--> Writer A: Fails (Snapshot 100 Stale)
                                        |
                                        +--> Validates Partition Conflicts
                                        |      (P0 rewritten vs P1 appended)
                                        |
                                        +--> AUTO-RETRY PASS:
                                               Rebases on Snapshot 101
                                               Commit Succeeds (Snapshot 102)
```

#### 4. Remediation Configurations
Set these table properties to enable aggressive, automated concurrency conflict resolution:

```sql
ALTER TABLE production.analytics.customer_events SET TBLPROPERTIES (
  'commit.retry.num-retries' = '10',
  'commit.retry.min-wait-ms' = '200',
  'commit.retry.max-wait-ms' = '10000',
  'commit.status-check.num-retries' = '5'
);
```

#### 5. Handling Nessie Dynamic Branching Conflicts
When running concurrent pipeline runs on specific Nessie Git-like branches:

```bash
# Check if current commit branch has diverged from main
curl -X GET "http://nessie:19120/api/v2/trees/branch-compaction-worker" \
  -H "Accept: application/json"

# Rebase local branch onto latest main reference prior to rewrite commits
curl -X POST "http://nessie:19120/api/v2/trees/branch/compaction-worker/merge" \
  -H "Content-Type: application/json" \
  -d '{
    "fromRefName": "main",
    "fromHash": "latest"
  }'
```

---

### Protocol C: Delete File Explosion (Merge-On-Read vs. Copy-On-Write)

#### 1. Symptom Diagnosis
Queries against Merge-On-Read (MOR) tables display significant performance degradation over time. The query execution profile shifts from vectorized column reads to single-thread record serialization:
`Vectorized scan disabled: cannot read using vectorized reader due to position/equality deletes.`

#### 2. Root Cause Analysis
The table accumulated small position delete files (`.parquet` files with content identifier `1`). When delete files cross memory allocation thresholds, reader engines fall back to expensive row-by-row hash-join scans to evaluate deleted records.

#### 3. Remediation Script: Target Delete Consolidation
Run this explicit PySpark maintenance script to squash delete files directly back into baseline parquet files via full rewrite compaction:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-Delete-Consolidation") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.production", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.production.type", "rest") \
    .config("spark.sql.catalog.production.uri", "http://nessie:19120/iceberg") \
    .getOrCreate()

# Force compaction on any partition with active delete files
# Rewrites both Data Files and Delete Files, outputting pure data files
spark.sql("""
    CALL production.system.rewrite_data_files(
        table => 'production.analytics.customer_events',
        strategy => 'bin-pack',
        options => map(
            'delete-file-threshold', '1',
            'min-input-files', '1',
            'rewrite-all', 'true'
        )
    )
""").show(truncate=False)

# Shift default table behavior to Copy-On-Write for heavy read tables
spark.sql("""
    ALTER TABLE production.analytics.customer_events SET TBLPROPERTIES (
      'write.delete.mode' = 'copy-on-write',
      'write.update.mode' = 'copy-on-write',
      'write.merge.mode' = 'copy-on-write'
    )
""")
```

---

## 5. Production Swipe File

### 5.1 Universal PySpark Table Maintenance Pipeline

This production-grade script handles data compaction, delete consolidation, manifest repacking, snapshot expiration, and orphan-file deletion in a single atomic workflow. Run this script via a dedicated orchestrator task nightly.

```python
#!/usr/bin/env python3
"""
================================================================================
SCRIPT: iceberg_production_maintenance.py
DESCRIPTION: Automated 5-stage maintenance pipeline for Apache Iceberg tables.
             1. Rewrite & Bin-Pack Data Files (Merge Deletes)
             2. Rewrite Manifests
             3. Expire Snapshots (Retain SLAs)
             4. Clean Orphan Files
             5. Validate Final State
================================================================================
"""

import argparse
import logging
import sys
import time
from pyspark.sql import SparkSession
from py4j.protocol import Py4JJavaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("IcebergMaintenance")


def initialize_spark(catalog_name: str, catalog_uri: str) -> SparkSession:
    logger.info("Initializing SparkSession with Iceberg SQL extensions...")
    return SparkSession.builder \
        .appName("Iceberg-Production-Maintenance") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{catalog_name}.type", "rest") \
        .config(f"spark.sql.catalog.{catalog_name}.uri", catalog_uri) \
        .config("spark.sql.iceberg.planning.preserve-data-grouping", "true") \
        .getOrCreate()


def execute_maintenance(spark: SparkSession, catalog: str, database: str, table: str, retention_days: int):
    full_table_path = f"{catalog}.{database}.{table}"
    logger.info("Starting maintenance lifecycle for table: %s", full_table_path)
    start_total_time = time.time()

    try:
        # ----------------------------------------------------------------------
        # STAGE 1: COMPACT DATA FILES & MERGE DELETES
        # ----------------------------------------------------------------------
        logger.info("STAGE 1: Executing Data File & Delete Compaction...")
        stage_start = time.time()
        
        compaction_res = spark.sql(f"""
            CALL {catalog}.system.rewrite_data_files(
                table => '{full_table_path}',
                strategy => 'bin-pack',
                options => map(
                    'target-file-size-bytes', '536870912',       -- 512 MB
                    'min-file-size-bytes',    '67108864',        -- 64 MB
                    'max-file-size-bytes',    '1073741824',      -- 1024 MB
                    'delete-file-threshold',  '2',
                    'max-concurrent-file-group-rewrites', '5'
                )
            )
        """).collect()
        
        if compaction_res:
            row = compaction_res[0]
            logger.info(
                "Stage 1 Complete: Rewritten Files: %s, Added Files: %s in %.2fs", 
                row["rewritten_data_files_count"], 
                row["added_data_files_count"], 
                time.time() - stage_start
            )

        # ----------------------------------------------------------------------
        # STAGE 2: REWRITE MANIFEST FILES
        # ----------------------------------------------------------------------
        logger.info("STAGE 2: Executing Manifest Packing...")
        stage_start = time.time()
        spark.sql(f"""
            CALL {catalog}.system.rewrite_manifests('{full_table_path}')
        """)
        logger.info("Stage 2 Complete: Manifests compacted in %.2fs", time.time() - stage_start)

        # ----------------------------------------------------------------------
        # STAGE 3: EXPIRE RETENTION SNAPSHOTS
        # ----------------------------------------------------------------------
        logger.info("STAGE 3: Expiring Snapshots older than %d days...", retention_days)
        stage_start = time.time()
        
        # Calculate retention cutoff epoch ms
        older_than_ms = int((time.time() - (retention_days * 86400)) * 1000)
        
        expire_res = spark.sql(f"""
            CALL {catalog}.system.expire_snapshots(
                table => '{full_table_path}',
                older_than => TIMESTAMP '{time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(older_than_ms / 1000))}',
                retain_last => 5
            )
        """).collect()
        
        if expire_res:
            row = expire_res[0]
            logger.info(
                "Stage 3 Complete: Deleted %s data files, %s manifests, %s manifest lists in %.2fs",
                row["deleted_data_files_count"],
                row["deleted_manifest_files_count"],
                row["deleted_manifest_lists_count"],
                time.time() - stage_start
            )

        # ----------------------------------------------------------------------
        # STAGE 4: REMOVE ORPHAN FILES
        # ----------------------------------------------------------------------
        logger.info("STAGE 4: Cleaning Orphan Files...")
        stage_start = time.time()
        
        orphan_cutoff_ms = int((time.time() - 86400) * 1000) # Keep files from last 24h to avoid racing active commits
        orphan_res = spark.sql(f"""
            CALL {catalog}.system.remove_orphan_files(
                table => '{full_table_path}',
                older_than => TIMESTAMP '{time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(orphan_cutoff_ms / 1000))}'
            )
        """).collect()
        
        orphan_count = len(orphan_res)
        logger.info("Stage 4 Complete: Purged %d unreferenced physical files in %.2fs", orphan_count, time.time
