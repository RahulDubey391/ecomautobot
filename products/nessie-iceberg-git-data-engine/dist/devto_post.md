---
title: Implementing Zero-Copy Lakehouse Branching with Nessie & Apache Iceberg
published: true
tags: dataengineering, python, devops, opensource
---

Traditional data catalogs like AWS Glue or Hive Metastore bind table state directly to mutable directories and pointers. When pipelines execute multi-table transactions—like updating a general ledger while appending journal entries—any pipeline failure leaves the lakehouse in an inconsistent state. Downstream analytics engines read dirty data, and rolling back requires manual tombstone cleanups or time-travel surgery.

Testing changes against production-scale data usually means provisioning expensive clone clusters or running fragile mock suites. 

**Project Nessie** eliminates this friction by bringing Git primitives—branches, commits, tags, and merges—directly to **Apache Iceberg** metadata. Instead of mutating pointers in place, Nessie tracks catalog state as an immutable Directed Acyclic Graph (DAG). Here is how you can implement zero-copy branching and the Write-Audit-Publish (WAP) pattern in your pipelines.

---

### 🛠️ 1. Configuring Spark with the Nessie Catalog

To manage table references dynamically, configure Apache Spark to use the Nessie Iceberg catalog extension. This connects your compute layer to Nessie's version store rather than a legacy metastore.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("NessieIcebergWAP")
    .config("spark.jars.packages", 
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0," 
            "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.0")
    .config("spark.sql.extensions", 
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions," 
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions")
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    .config("spark.sql.catalog.nessie.uri", "http://nessie-server:19120/api/v2")
    .config("spark.sql.catalog.nessie.ref", "main")
    .config("spark.sql.catalog.nessie.warehouse", "s3://lakehouse-data/warehouse/")
    .getOrCreate())
```

With this configuration, any query routed to the `nessie` catalog defaults to the `main` branch unless explicitly overridden.

---

### ⚡ 2. The Write-Audit-Publish (WAP) Pattern

Instead of writing intermediate states directly to `main`, use Nessie branches to isolate batch writes until quality checks pass.

#### Step A: Branch Creation
Create an isolated branch off the current `main` reference:

```sql
-- Create an isolated staging branch for an ETL pipeline
CREATE BRANCH etl_q3_closing IN nessie FROM main;
USE REFERENCE etl_q3_closing IN nessie;
```

#### Step B: Write Data to the Branch
Perform atomic writes across multiple tables. Consumers querying `main` remain completely unaware of these changes:

```sql
-- Append updates to accounts
INSERT INTO nessie.finance.gl_entries
SELECT * FROM raw_staged_entries;

-- Update dimensions
MERGE INTO nessie.finance.chart_of_accounts target
USING new_accounts source
ON target.account_id = source.account_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

#### Step C: Audit and Merge
Run validation assertions on the branch. If checks succeed, fast-forward merge the branch into `main`. If an assertion fails, discard the branch without touching production.

```sql
-- Audit: Ensure balance integrity
SELECT count(*) AS invalid_records
FROM nessie.finance.gl_entries
WHERE credit_amount < 0 OR debit_amount < 0;
-- (Proceed only if invalid_records == 0)

-- Publish: Atomically update main with all multi-table commits
USE REFERENCE main IN nessie;
MERGE BRANCH etl_q3_closing INTO main IN nessie;

-- Clean up ephemeral branch
DROP BRANCH etl_q3_closing IN nessie;
```

---

### 📌 3. Zero-Copy Environments for Safe Local Testing

Testing schema migrations or heavy transformation logic typically requires duplicating terabytes of data. Because Nessie stores metadata pointers rather than raw files, creating a branch creates **zero storage overhead**:

```sql
-- Spin up an instantaneous dev replica of the entire warehouse
CREATE BRANCH dev_analyst_sandbox IN nessie FROM main;

-- Experiment or test schema migrations safely
ALTER TABLE nessie.finance.chart_of_accounts@dev_analyst_sandbox 
ADD COLUMN cost_center_code STRING;
```

Query engines like Trino, Spark, and DuckDB can target `@dev_analyst_sandbox` directly. You can validate query performance or test breaking changes on real production data without any risk of polluting the primary catalog.

---

### 🚀 Take Your Lakehouse Architecture Further

Moving to an immutable, commit-driven catalog transforms data reliability from a reactive monitoring task into a deterministic, version-controlled deployment process.

👉 If you want complete end-to-end production scripts, Kubernetes deployment manifests, Trino integration guides, and operational playbooks for this stack, check out the [Production Project Nessie & Iceberg Git-for-Data Engine](https://pallavipanda.gumroad.com/l/nessie-iceberg-git-data-engine).