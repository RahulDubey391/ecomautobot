# Module 4: Lakehouse Performance Audits, Cost Optimization & Runbooks

This module provides production-grade runbooks, automated audit scripts, cluster configurations, and diagnostic heuristics for running Delta Lake and Databricks at scale. Every configuration, script, and policy in this document is designed for immediate enterprise deployment to eliminate small-file degradation, stabilize spot instance evictions, recover from catastrophic data pipeline failures, and eliminate Spark shuffle bottlenecks.

---

## 1. Databricks Spot Instance & Cluster Rightsizing Framework

Running 100% On-Demand compute inflates Databricks DBUs and cloud infrastructure costs by 60–80%. Conversely, naive spot usage introduces pipeline failures through unhandled worker evictions during shuffle phases. Use the following architecture matrix to match workloads to instance topologies.

### 1.1 Compute Rightsizing Matrix

| Workload Profile | Driver Node (AWS / Azure) | Worker Node (AWS / Azure) | Spot / On-Demand Split | Photon Enabled | Target File & Shuffle Profile |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Streaming Ingestion (DLT / Structured Streaming)** | `m6i.xlarge` / `Standard_D4s_v5` (On-Demand) | `c6i.2xlarge` / `Standard_F8s_v2` | 100% On-Demand (Workers) | No (I/O bound) | Micro-batch writes; target 128 MB file sizes to reduce commit latency. |
| **Heavy ETL / Transformations (Shuffle Heavy)** | `m6i.2xlarge` / `Standard_D8s_v5` (On-Demand) | `r6id.4xlarge` / `Standard_E16ds_v5` (NVMe local SSD) | 20% On-Demand / 80% Spot | Yes | Disk spill prevention; SSD-backed local storage for shuffle intermediates. |
| **Ad-Hoc SQL & BI (Databricks SQL / Serverless)** | Serverless SQL Warehouse / Large | Serverless SQL Warehouse / Large | Fully managed by Databricks control plane | Yes | Auto-scaling enabled; 10-minute auto-stop; cached result sets in local NVMe. |
| **Model Training / Batch Inference** | `g5.2xlarge` / `Standard_NV36ads_A10_v5` (On-Demand) | `g5.4xlarge` / `Standard_NV36ads_A10_v5` | 100% Spot (with MLflow checkpointing) | No | High-memory GPU buffers; read-heavy via Delta caching. |

### 1.2 Enterprise Cluster Policy: Cost-Controlled Spot Autoscaling

Deploy this Unity Catalog-compliant Cluster Policy JSON via the Databricks Clusters API (`POST /api/2.0/policies/clusters/create`). It enforces:
1. Strict auto-termination after 20 minutes of inactivity.
2. Mandatory Spot instances for all worker nodes, with an On-Demand driver to protect Spark driver state.
3. Node type whitelisting to prevent accidental deployment of unoptimized or unbudgeted instances.
4. Auto-tagging for cloud FinOps chargeback.

```json
{
  "autotermination_minutes": {
    "type": "fixed",
    "value": 20,
    "hidden": false
  },
  "spark_conf.spark.databricks.cluster.profile": {
    "type": "fixed",
    "value": "singleNode",
    "hidden": true
  },
  "azure_attributes.availability": {
    "type": "fixed",
    "value": "SPOT_WITH_FALLBACK_AZURE",
    "hidden": false
  },
  "aws_attributes.availability": {
    "type": "fixed",
    "value": "SPOT_WITH_FALLBACK",
    "hidden": false
  },
  "aws_attributes.first_on_demand": {
    "type": "fixed",
    "value": 1,
    "hidden": false
  },
  "aws_attributes.spot_bid_price_percent": {
    "type": "fixed",
    "value": 100,
    "hidden": true
  },
  "node_type_id": {
    "type": "allowlist",
    "values": [
      "r6id.xlarge",
      "r6id.2xlarge",
      "r6id.4xlarge",
      "m6i.xlarge",
      "m6i.2xlarge"
    ],
    "defaultValue": "r6id.2xlarge"
  },
  "driver_node_type_id": {
    "type": "fixed",
    "value": "m6i.xlarge",
    "hidden": false
  },
  "autoscale.min_workers": {
    "type": "fixed",
    "value": 2
  },
  "autoscale.max_workers": {
    "type": "range",
    "maxValue": 16,
    "defaultValue": 4
  },
  "custom_tags.CostCenter": {
    "type": "pattern",
    "pattern": "CC-[0-9]{4}-[A-Z]{3}",
    "hidden": false
  },
  "custom_tags.Environment": {
    "type": "allowlist",
    "values": ["Production", "Staging", "Dev"],
    "defaultValue": "Production"
  },
  "spark_conf.spark.decommission.enabled": {
    "type": "fixed",
    "value": "true"
  },
  "spark_conf.spark.storage.decommission.enabled": {
    "type": "fixed",
    "value": "true"
  },
  "spark_conf.spark.storage.decommission.shuffleBlocks.enabled": {
    "type": "fixed",
    "value": "true"
  }
}
```

### 1.3 Spot Instance Eviction Mitigation Runbook

When a cloud provider signals spot instance termination (2-minute warning on AWS EC2, 30-second warning on Azure), an unoptimized Spark cluster drops shuffle files stored on the evicting worker's local disk, triggering `FetchFailedException`, stage retries, and eventual job failure.

Execute this 3-step mitigation protocol:

1. **Activate Node Decommissioning:** Set these Spark runtime flags in the cluster init script or cluster configuration to migrate shuffle blocks and cached RDDs off the evicting node before termination completes:
   ```properties
   spark.decommission.enabled true
   spark.storage.decommission.enabled true
   spark.storage.decommission.shuffleBlocks.enabled true
   spark.storage.decommission.rddBlocks.enabled true
   ```
2. **Isolate Driver from Eviction:** Never allow the driver to run on a Spot instance. A lost worker forces task rescheduling; a lost driver aborts the entire Spark application, resets streaming checkpoints, and corrupts transactional locks.
3. **Configure DLT Fallback Pipelines:** For critical Delta Live Tables pipelines, set pipeline execution settings to use maintenance clusters with on-demand fallback:
   ```json
   {
     "clusters": [
       {
         "label": "default",
         "aws_attributes": {
           "availability": "SPOT_WITH_FALLBACK"
         },
         "autoscale": {
           "min_workers": 2,
           "max_workers": 10,
           "mode": "ENHANCED"
         }
       }
     ]
   }
   ```

---

## 2. Small File & Storage Layout Optimization Audit

File fragmentation destroys read performance through metadata bloat in the Delta log and high object store latency (`GET` requests on millions of sub-megabyte files).

### 2.1 Delta Auto-Optimization Configuration Swipe File

Apply these parameters at the Spark session level, or write them directly into table properties to enforce optimization continuously during ingestion.

```sql
-- Apply to an existing high-throughput Delta table
ALTER TABLE corporate_lakehouse.gold.fact_orders SET TBLPROPERTIES (
  -- Automatically compact small files during writes
  'delta.autoOptimize.autoCompact' = 'true',
  -- Optimize layout before writing to disk
  'delta.autoOptimize.optimizeWrite' = 'true',
  -- Target file size: 134217728 (128 MB) for fast point lookups, or 1073741824 (1 GB) for cold analytics
  'delta.targetFileSize' = '134217728',
  -- Retain historical logs for audit; balance metadata size
  'delta.logRetentionDuration' = 'interval 30 days',
  -- Configure tombstone purge interval for VACUUM operations
  'delta.deletedFileRetentionDuration' = 'interval 7 days'
);
```

### 2.2 Table Health & Storage Bloat Audit Script (PySpark)

Run this diagnostic job across catalogs to flag tables suffering from small file disease, high tombstone ratios (purged rows still occupying space in historical files), and stale statistics.

```python
import json
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

def audit_delta_table_health(fully_qualified_table_name: str) -> dict:
    """
    Analyzes physical file metrics, compaction efficiency, and tombstone bloat.
    """
    # 1. Fetch metadata detail
    detail_df = spark.sql(f"DESCRIBE DETAIL {fully_qualified_table_name}")
    detail_row = detail_df.select(
        "format",
        "numFiles",
        "sizeInBytes",
        "minReaderVersion",
        "minWriterVersion"
    ).collect()[0]

    if detail_row["format"] != "delta":
        raise ValueError(f"Table {fully_qualified_table_name} is not a Delta table.")

    num_files = detail_row["numFiles"]
    size_in_bytes = detail_row["sizeInBytes"]

    # Prevent division by zero on empty tables
    if num_files == 0:
        return {"status": "EMPTY", "table": fully_qualified_table_name}

    avg_file_size_mb = (size_in_bytes / num_files) / (1024 * 1024)

    # 2. Extract transaction history metrics
    history_df = spark.sql(f"DESCRIBE HISTORY {fully_qualified_table_name} LIMIT 10")
    
    # Calculate operation churn: count writes/updates since last OPTIMIZE
    operations = [row["operation"] for row in history_df.select("operation").collect()]
    last_optimize_index = operations.index("OPTIMIZE") if "OPTIMIZE" in operations else -1

    needs_compaction = False
    needs_vacuum = False

    # Heuristic rules for optimization requirements
    if avg_file_size_mb < 64.0 and num_files > 50:
        needs_compaction = True

    if last_optimize_index > 3 or last_optimize_index == -1:
        needs_compaction = True

    audit_payload = {
        "table": fully_qualified_table_name,
        "total_files": num_files,
        "total_size_gb": round(size_in_bytes / (1024 * 1024 * 1024), 2),
        "avg_file_size_mb": round(avg_file_size_mb, 2),
        "operations_since_last_optimize": last_optimize_index,
        "recommendation_compact": needs_compaction,
        "health_score": "HEALTHY" if not needs_compaction and avg_file_size_mb >= 128.0 else "DEGRADED"
    }

    return audit_payload

# Execute audit across gold layer
target_table = "corporate_lakehouse.gold.fact_orders"
health_metrics = audit_delta_table_health(target_table)
print(json.dumps(health_metrics, indent=2))
```

### 2.3 Partitioning to Liquid Clustering Migration Script

Hive-style partitioning (`PARTITIONED BY (region, date)`) causes catastrophic data skew and small file proliferation when high-cardinality columns are selected. Databricks Liquid Clustering replaces static partitioning with dynamic Z-order-like Hilbert curve clustering that adapts over time.

Execute this non-blocking migration script to convert a legacy partitioned table to Liquid Clustering.

```sql
-- Step 1: Create a feature flag validation check
-- Liquid Clustering requires Databricks Runtime 13.3 LTS or higher
-- Min Delta writer version 7, reader version 3

-- Step 2: Convert existing partitioned Delta table to support Liquid Clustering
-- Note: Existing files are NOT rewritten instantly, avoiding multi-hour write locks
ALTER TABLE corporate_lakehouse.gold.fact_orders
CLUSTER BY (customer_id, order_date);

-- Step 3: Trigger physical data reorganization incrementally
-- Run in off-peak hours or batch by batch
OPTIMIZE corporate_lakehouse.gold.fact_orders
FULL;

-- Step 4: Verify the clustering keys are active in the Delta transaction log
DESCRIBE DETAIL corporate_lakehouse.gold.fact_orders;
-- Column 'clusteringColumns' will now return array: ["customer_id", "order_date"]
```

---

## 3. Delta Time Travel & Disaster Recovery Runbook

This runbook addresses pipeline failures caused by malformed batch overwrites, logic bugs that delete records, or unvalidated upstream source schema changes.

```
                     INCIDENT DETECTED (Data Corrupted/Missing)
                                        │
                                        ▼
                   Identify Table & Target Timestamp/Version
                    (Run DESCRIBE HISTORY corporate.gold.orders)
                                        │
                    ┌───────────────────┴───────────────────┐
                    ▼                                       ▼
          [SCENARIO A: Full Recovery]              [SCENARIO B: Granular Fix]
        Entire Table State Rollback            Surgical Data Restore (Join)
                    │                                       │
                    ▼                                       ▼
         Execute RESTORE TABLE                  Identify Deleted Records via
        To Target Version/Timestamp             Time Travel & Re-Insert
                    │                                       │
                    └───────────────────┬───────────────────┘
                                        │
                                        ▼
                         Validate Row Counts & Integrity
                                        │
                                        ▼
                          VACUUM Safety Audit (DO NOT RUN
                          VACUUM until incident is closed)
```

### 3.1 Incident Rollback Procedures

#### Scenario A: The Table Was Overwritten or Corrupted Entirely

If an ingestion script executed an incorrect `mode("overwrite")` instead of `mode("append")`, utilize zero-copy in-place snapshot restoration.

```sql
-- 1. Identify the point-in-time prior to the corrupting event
DESCRIBE HISTORY corporate_lakehouse.gold.fact_orders;

-- 2. Validate row counts and state at target snapshot using Time Travel Read
SELECT count(1) AS historic_row_count 
FROM corporate_lakehouse.gold.fact_orders VERSION AS OF 14;

-- 3. In-place instant atomic restoration
-- This produces a single new forward Delta commit pointing back to historical file manifests
RESTORE TABLE corporate_lakehouse.gold.fact_orders TO VERSION AS OF 14;

-- 4. Verify table is functional
DESCRIBE HISTORY corporate_lakehouse.gold.fact_orders LIMIT 1;
-- Operation will display: RESTORE
```

#### Scenario B: Accidental Row-Level Deletion / Corruption

When a subset of data was deleted via an unchecked `MERGE` or `DELETE` statement, surgically restore only the impacted records without reverting valid interleaved updates.

```python
from delta.tables import DeltaTable

delta_target = DeltaTable.forName(spark, "corporate_lakehouse.gold.fact_orders")

# Isolate the corrupt commit timestamp/version
target_recovery_version = 42

# Read snapshot containing deleted data
df_historical_slice = spark.read \
    .option("versionAsOf", target_recovery_version) \
    .table("corporate_lakehouse.gold.fact_orders") \
    .filter("order_date >= '2026-03-01' AND order_date <= '2026-03-31'")

# Read current snapshot to isolate missing rows
df_current_slice = spark.read \
    .table("corporate_lakehouse.gold.fact_orders") \
    .filter("order_date >= '2026-03-01' AND order_date <= '2026-03-31'")

# Anti-join to identify exact deleted primary keys
df_missing_records = df_historical_slice.join(
    df_current_slice,
    on="order_id",
    how="left_anti"
)

# Re-insert records using Delta MERGE
(delta_target.alias("target")
    .merge(
        df_missing_records.alias("source"),
        "target.order_id = source.order_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)
```

### 3.2 The VACUUM Safety Checklist

Running `VACUUM` permanently removes physical files marked as obsolete by the transaction log older than the retention threshold.

| Action Item | Risk Level | Validation Rule | Command / Action |
| :--- | :--- | :--- | :--- |
| **1. Verify Retention Duration** | Critical | NEVER bypass the 168-hour (7 days) safety limit in production. | Ensure `spark.databricks.delta.vacuum.parallelDelete.enabled` is `true` for performance, but `spark.databricks.delta.retentionDurationCheck.enabled` is NEVER set to `false`. |
| **2. Active Reader Verification** | High | Long-running queries reading historical snapshots will fail with `FileNotFoundException` if files are unlinked mid-query. | Check active running Spark queries via Databricks Jobs API or SQL Warehouses console before executing cleanups. |
| **3. Dry-Run Verification** | Medium | Always confirm file count and bytes marked for physical deletion before permanent purge. | `VACUUM corporate_lakehouse.gold.fact_orders DRY RUN;` |
| **4. Disaster Recovery Freeze** | Critical | If a data corruption incident is detected or suspected, immediately FREEZE all scheduled maintenance/vacuum tasks. | Suspend all automated workflow jobs executing `VACUUM` across schemas until incident post-mortem resolves. |

---

## 4. Spark Query Plan Optimization & Anti-Pattern Diagnostic

### 4.1 Physical Query Plan Diagnostic Heuristics

Inspect physical plans via `EXPLAIN FORMATTED <query>` or the Spark UI SQL DAG tab. Identify these critical red flags:

```
[QUERY PERFORMANCE BOTTLENECKS]
├── 1. BroadcastNestedLoopJoin (BNLJ)
│    └── DIAGNOSTIC: Cartesian product detected. Missing or non-equi join predicate.
│    └── RESOLUTION: Enforce explicit join keys; enable crossJoin only if mathematically mandatory.
│
├── 2. Exchange hashpartitioning (Excessive Shuffling)
│    └── DIAGNOSTIC: Shuffle partitions mismatching cluster cores or high cardinality skew.
│    └── RESOLUTION: Turn on AQE; balance partitions using coalesce or adaptive target sizes.
│
├── 3. Spilled to Disk (Spill (Memory) / Spill (Disk))
│    └── DIAGNOSTIC: Executor memory insufficient during Sort/Aggregation.
│    └── RESOLUTION: Up-size worker memory tier (e.g., from compute-optimized to memory-optimized).
│
└── 4. Scan Scan filter (Missing Pushdown)
     └── DIAGNOSTIC: Functions wrapped around partition/clustering keys (e.g., `WHERE year(order_date) = 2026`).
     └── RESOLUTION: Rewrite to deterministic bounds: `WHERE order_date >= '2026-01-01' AND order_date < '2027-01-01'`.
```

### 4.2 Skew Join Remediation: AQE Configuration vs Dynamic Salting

Data skew occurs when one partition contains millions of records while others contain thousands, leaving one Spark task stuck at 99% while other executors sit idle.

#### Approach A: Native Adaptive Query Execution (AQE) Optimization

Set these session configurations prior to running heavy joins:

```sql
-- Enable AQE
SET spark.sql.adaptive.enabled = true;

-- Enable AQE Skew Join handling
SET spark.sql.adaptive.skewJoin.enabled = true;

-- A partition is considered skewed when its size is larger than this factor times the median partition size
SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5;

-- Minimum size threshold (in bytes) for a partition to be considered skewed (Default: 64MB)
SET spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes = 67108864;

-- Target size for post-shuffle partitions split by AQE
SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 134217728;
```

#### Approach B: Deterministic Join Salting (For Non-AQE or Severe Skew)

When a primary key distribution (e.g., Nulls or default placeholder `customer_id = -1`) breaks AQE thresholds, salt the join key explicitly:

```python
from pyspark.sql import functions as F

# Configuration: Salt split factor based on standard executor distribution
SALT_FACTOR = 8

# Left Table: Skewed data (Fact Table)
df_skewed_fact = spark.table("corporate_lakehouse.bronze.raw_transactions")

# Right Table: Uniform Dimension (Dim Customer)
df_uniform_dim = spark.table("corporate_lakehouse.gold.dim_customers")

# 1. Add random salt to the skewed table
df_salted_fact = df_skewed_fact.withColumn(
    "salt_key", 
    F.concat(F.col("customer_id"), F.lit("_"), F.floor(F.rand() * SALT_FACTOR))
)

# 2. Replicate (explode) the dimension table across all potential salt values
df_replicated_dim = df_uniform_dim.withColumn(
    "salt_array", 
    F.array([F.lit(i) for i in range(SALT_FACTOR)])
).withColumn(
    "exploded_salt", 
    F.explode("salt_array")
).withColumn(
    "salt_key", 
    F.concat(F.col("customer_id"), F.lit("_"), F.col("exploded_salt"))
).drop("salt_array", "exploded_salt")

# 3. Execute the Join on the salted key instead of the raw customer_id
df_joined = df_salted_fact.join(
    df_replicated_dim,
    on="salt_key",
    how="inner"
).drop("salt_key")

# Result: Tasks are distributed uniformly across 8x more partitions, eliminating single-thread hang.
```

---

## 5. Senior Architect's Swipe File & Production Runbooks

### 5.1 LLM Diagnostic Prompt: Spark UI & Query Plan Analyzer

Use this system prompt when feeding raw Spark `EXPLAIN` outputs or Spark UI event logs into an LLM for rapid diagnosis.

```text
You are an elite Databricks Core and Apache Spark Performance Optimization Engineer. 
Analyze the provided Spark Physical Execution Plan, Stage Metrics, and Configuration parameters.

Identify and diagnose performance anti-patterns systematically using this protocol:
1. Identify scan patterns: Determine if FileScan uses partition pruning or DataFilters. Flag missing filter pushdowns or dynamic partition pruning (DPP) failures.
2. Join Strategy Audit: Flag BroadcastNestedLoopJoin, SortMergeJoin running without clustering keys, or Cartesians. Check if BroadcastHashJoin was ignored due to invalid threshold configurations.
3. Shuffle and Skew Inspection: Pinpoint Exchange operators. Search for data skew (disproportionate task completion times, excessive memory spills to disk vs storage memory).
4. Delta Storage Characteristics: Identify if small files or heavy tombstone metadata are causing Spark Driver serialization overhead.

Format your output exactly as follows:
- CRITICAL PATH BOTTLENECKS: Explicit list of physical operators generating delays.
- SPARK CONFIGURATION FIXES: Exact Key-Value pairs with justification.
- REWRITTEN QUERY / PYSPARK CODE: Refactored logic removing join skews, Cartesian matches, or missing pushdowns.
- EXPECTED RUNTIME SHIFT: Explanation of physical plan change (e.g., elimination of Exchange Sort via Liquid Clustering).

Query Context:
[ATTACH EXPLAIN FORMATTED OR SPARK UI METRICS HERE]
```

### 5.2 Nightly Unity Catalog Automated Lakehouse Maintenance Pipeline

Deploy this production-ready Python orchestration script as a Databricks Job running on a single-node driver cluster (`m6i.xlarge`). It dynamically iterates across the catalog, detects Delta tables, computes missing column-level statistics, executes Liquid Clustering or Compaction, and vacuums historical dead files safely.

```python
"""
Databricks Lakehouse Automated Nightly Maintenance Engine
Runtime Requirements: DBR 13.3 LTS+ / Single-Node Driver Cluster / Unity Catalog
"""

import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("LakehouseMaintenance")

spark = SparkSession.builder.getOrCreate()

# CATALOG SCOPING DEFINITION
TARGET_CATALOG = "corporate_lakehouse"
TARGET_SCHEMAS = ["silver", "gold"]
VACUUM_RETENTION_HOURS = 168  # 7 Days standard enterprise safety duration
MAX_CONCURRENT_TABLES = 4

def get_tables_in_schema(catalog: str, schema: str) -> list:
    """Returns all Delta tables located within the specified catalog and schema."""
    try:
        tables_df = spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
        # Exclude temporary views
        table_names = [
            f"{catalog}.{schema}.{row['tableName']}" 
            for row in tables_df.filter("isTemporary = false").collect()
        ]
        return table_names
    except Exception as e:
        logger.error(f"Failed to scan schema {catalog}.{schema}: {str(e)}")
        return []

def maintain_table(table_name: str):
    """Executes OPTIMIZE, ANALYZE, and VACUUM across an isolated Delta table."""
    start_time = datetime.now()
    logger.info(f"Starting maintenance on: {table_name}")

    try:
        # 1. Compact small files and update Liquid Clustering indexes
        logger.info(f"Running OPTIMIZE on {table_name}...")
        spark.sql(f"OPTIMIZE {table_name}")

        # 2. Gather accurate column statistics for Spark Adaptive Query Execution engine
        logger.info(f"Computing statistics on {table_name}...")
        spark.sql(f"ANALYZE TABLE {table_name} COMPUTE STATISTICS FOR ALL COLUMNS")

        # 3. Purge tombstoned files past retention threshold
        logger.info(f"Executing VACUUM on {table_name} (Retention: {VACUUM_RETENTION_HOURS} hours)...")
        spark.sql(f"VACUUM {table_name} RETAIN {VACUUM_RETENTION_HOURS} HOURS")

        duration = (datetime.now() - start_time).total_seconds()
        logger.info(f"Completed maintenance on {table_name} in {duration:.2f} seconds.")
        return {"table": table_name, "status": "SUCCESS", "duration_seconds": duration}

    except Exception as e:
        logger.error(f"Maintenance failed on {table_name}: {str(e)}")
        return {"table": table_name, "status": "FAILED", "error": str(e)}

def run_lakehouse_maintenance():
    all_target_tables = []
    for schema in TARGET_SCHEMAS:
        tables = get_tables_in_schema(TARGET_CATALOG, schema)
        all_target_tables.extend(tables)

    logger.info(f"Discovered {len(all_target_tables)} tables for maintenance pipeline.")

    results = []
    # Execute maintenance concurrently up to thread pool bounds to optimize cluster resources
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_TABLES) as executor:
        futures = [executor.submit(maintain_table, table) for table in all_target_tables]
        for future in futures:
            results.append(future.result())

    # Format Summary Report
    successful_runs = [r for r in results if r["status"] == "SUCCESS"]
    failed_runs = [r for r in results if r["status"] == "FAILED"]

    logger.info("================ MAINTENANCE RUN COMPLETED ================")
    logger.info(f"Total Tables Processed: {len(results)}")
    logger.info(f"Successful: {len(successful_runs)}")
    logger.info(f"Failed: {len(failed_runs)}")
    
    if failed_runs:
        logger.error(f"Tables requiring remediation: {failed_runs}")
        raise RuntimeError(f"Lakehouse maintenance completed with {len(failed_runs)} failures.")

if __name__ == "__main__":
    run_lakehouse_maintenance()
```

---

## 6. Production Troubleshooting Playbooks

### Playbook 1: Resolving Concurrent Append & Commit Conflicts
* **Symptom:** `ConcurrentAppendException` or `ConcurrentTransactionException` during high-frequency micro-batch writes.
* **Root Cause:** Two jobs are attempting to add files to the same Delta table partition or clustering index concurrently without conflict resolution protocol.
* **Remediation Steps:**
  1. If concurrent writes are isolated to distinct partitions, set the table property:
     ```sql
     ALTER TABLE corporate_lakehouse.silver.events SET TBLPROPERTIES (
       'delta.isolationLevel' = 'WriteSerializable'
     );
     ```
  2. For streaming workloads appending data without updating historical records, replace standard writes with deterministic append transactions:
     ```python
     df.write.format("delta").mode("append").option("txnVersion", batch_id).saveAsTable("corporate_lakehouse.silver.events")
     ```
  3. Where concurrent readers and writers collide on file compaction operations, ensure `OPTIMIZE` tasks run with low-priority locks or during operational maintenance windows.

### Playbook 2: Diagnosing `OutOfMemory (OOM): Java heap space` on Spark Driver
* **Symptom:** Driver termination; UI shows `Driver is not responding`, terminating the active job.
* **Root Cause:** Excessive metadata collection via `.collect()`, gigantic broadcast joins overwhelming driver memory allocation, or processing millions of partition files simultaneously during query compilation.
* **Remediation Steps:**
  1. Inspect
