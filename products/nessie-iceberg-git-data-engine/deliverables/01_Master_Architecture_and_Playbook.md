# Module 1: Git-for-Data Architecture & Nessie Catalog Foundations

The lakehouse pattern requires transactional consistency at exabyte scale, but traditional catalogs (such as the Hive Metastore or AWS Glue) bind state directly to a single mutable table directory. This architecture introduces schema race conditions, dirty reads during multi-table batch loads, and high infrastructure costs when attempting to clone environments for testing.

Project Nessie fundamentally changes this paradigm. It acts as a transactional, Git-like version store for Apache Iceberg metadata. Instead of mutating tables in place or relying on file-system renaming, Nessie tracks the state of the entire catalog using a Directed Acyclic Graph (DAG) of immutable commits. 

This module provides the architectural blueprint, configuration specifications, and operational playbooks required to deploy a production Nessie catalog that delivers zero-copy branching, atomic cross-table transactions, and uniform isolation across Apache Spark, Trino, and DuckDB.

---

## 1. Architectural Blueprint & Core Primitives

Nessie manages table references similarly to how Git manages source code references. In Git, a repository contains trees of files mapped by SHA-1 hashes; in Nessie, the catalog contains a tree of Iceberg table pointer references mapped by SHA-256 commit IDs.

### 1.1 The Version Store Internals

```
           [Commit C0: Catalog Initialization (Ref: main)]
                                  │
           [Commit C1: Table "finance.gl_entries" Created]
                                  │
           [Commit C2: Table "finance.chart_of_accounts" Created]
                                  ├──┐
                                  │  │ (Branch: etl_q3_closing)
                                  │  │
                                  │  [Commit C3_Branch: Append 10M rows to gl_entries]
                                  │  [Pointer -> metadata-00003-a1b2.json]
                                  │  │
                                  │  [Commit C4_Branch: Update chart_of_accounts]
                                  │  [Pointer -> metadata-00002-c3d4.json]
                                  │  │
                                  │  (WAP Audit / Validation Success)
                                  │  │
                                  │  [Fast-Forward / Merge Commit C5]
                                  ▼  ▼
           [Commit C5: main updated atomically with C3_Branch & C4_Branch]
```

Nessie’s version store decouples the catalog management plane from the data storage plane:

1. **Named References (`Branch`, `Tag`):**
   - `Branch`: A mutable pointer to a specific commit hash (for example, `main`, `dev_q3_load`, `experiment_ml_pricing`). Updating a branch is an atomic Compare-And-Swap (CAS) operation.
   - `Tag`: An immutable pointer to a specific commit hash, utilized for downstream audit boundaries, regulatory snapshots, and model training checkpoints.

2. **Content Key:**
   - The fully qualified identifier for an entity within the catalog, such as `finance.accounting.general_ledger`. In Nessie, a Content Key points to an entity type—specifically an Iceberg Table or View.

3. **Commit Hash (Commit ID):**
   - A 256-bit hash identifying a discrete catalog mutation. Every change to any table inside Nessie produces a deterministic commit containing:
     - The parent commit hash.
     - A timestamp.
     - Commit metadata (author, commit message, properties).
     - Direct delta updates containing the content key and the updated pointer.

4. **Iceberg Metadata Pointer Integration:**
   - In standard Iceberg without Nessie, a catalog mutation alters the root pointer (like an S3 path in an HDFS file or a Glue Table parameter) directly from `metadata-00001.json` to `metadata-00002.json`.
   - In Nessie, the storage layer is strictly append-only. The compute engine writes Parquet data files and generates the new Iceberg `v2.metadata.json` on object storage (such as S3, MinIO, or GCS). Instead of modifying a centralized lock, the engine submits a commit request to Nessie containing:
     - Content Key: `finance.general_ledger`
     - Metadata Location: `s3a://prod-lakehouse-warehouse/finance/general_ledger/metadata/00002-984fe7c9.metadata.json`
     - Expected Current Hash: The hash of the target branch when read.

---

## 2. Zero-Copy Isolation: The Parquet-to-Metadata Mechanics

To achieve true zero-copy isolation, the physical storage layer and the catalog layer must have strictly differentiated lifecycles.

```
OBJECT STORAGE LAYER (Immutable, Unmodified during Branching)
├── s3://lakehouse-data/warehouse/orders/
│   ├── data/
│   │   ├── 00000-0-scan_01.parquet
│   │   └── 00000-0-scan_02.parquet
│   └── metadata/
│       ├── 00001-init.metadata.json (Referenced by Commit C1 on main)
│       └── 00002-write.metadata.json (Referenced by Commit C2 on feature_branch)

CATALOG STATE LAYER (Project Nessie Version Store)
├── Reference: "main" ────────► Commit C1 ──► Points to: 00001-init.metadata.json
│
└── Reference: "etl_2025_03" ──► Commit C2 ──► Points to: 00002-write.metadata.json
```

1. **Branch Initialization:** Creating the branch `etl_2025_03` from `main` costs 0 bytes of storage I/O. Nessie creates a new named pointer pointing to the exact same Commit ID as `main`.
2. **Isolated Mutations:** Compute engine writes run against the reference `etl_2025_03`. New Parquet files and Iceberg manifest lists are written to S3. A new commit is appended to the Nessie DAG on `etl_2025_03`.
3. **Isolation Guarantees:** Readers querying `main` read `00001-init.metadata.json`. They are physically unaware of the Parquet files written by the ETL job, completely shielding production dashboards from dirty reads, half-inserted batches, or schema evolutions.
4. **Promotion/Publishing:** Merging `etl_2025_03` into `main` simply updates the `main` pointer forward (Fast-Forward Merge). No data is copied or rewritten.

---

## 3. Production Nessie Infrastructure Configuration

Production deployments require Nessie to run on top of an enterprise relational database (PostgreSQL 14+) or an embedded version store backend, deployed via container orchestration.

### 3.1 Production `application.properties` (Nessie Server / Quarkus)

Deploy this configuration via Kubernetes ConfigMap or container environment variables:

```properties
# ==============================================================================
# Nessie Production Server Configuration (Quarkus-based)
# ==============================================================================

# Server Network Configuration
quarkus.http.port=19120
quarkus.http.host=0.0.0.0
quarkus.http.access-log.enabled=true
quarkus.http.cors=true
quarkus.http.cors.origins=*

# Version Store Implementation (JDBC Backend)
nessie.version.store.type=JDBC
quarkus.datasource.db-kind=postgresql
quarkus.datasource.jdbc.driver=org.postgresql.Driver
quarkus.datasource.jdbc.url=jdbc:postgresql://postgres-ha.database.internal:5432/nessie_catalog
quarkus.datasource.username=nessie_admin
quarkus.datasource.password=SecureProductionCredentialsCatalog2025#
quarkus.datasource.jdbc.min-size=16
quarkus.datasource.jdbc.max-size=128
quarkus.datasource.jdbc.idle-removal-interval=PT5M
quarkus.datasource.jdbc.acquisition-timeout=30

# Advanced Commit Settings
nessie.version.store.persist.commit-timeout=15000
nessie.version.store.persist.retry.max-attempts=5
nessie.version.store.persist.retry.min-delay=100ms
nessie.version.store.persist.retry.max-delay=1500ms

# Server-Side Iceberg REST Catalog Emulation
nessie.server.send-stack-trace-to-client=false
nessie.catalog.service.s3.default-options.endpoint=https://s3.us-east-1.amazonaws.com
nessie.catalog.default-branch=main

# Metrics & Observability
quarkus.micrometer.enabled=true
quarkus.micrometer.export.prometheus.path=/metrics
quarkus.log.category."org.projectnessie".level=INFO
quarkus.log.category."org.projectnessie.versionstore.persist".level=WARN
```

---

## 4. Multi-Engine Unified Integration Blueprint

Each execution engine interfaces with Nessie through the Iceberg API via Nessie's catalog extension.

```
                        ┌────────────────────────────────────┐
                        │       Apache Spark (Batch/ETL)     │
                        │    iceberg-spark-runtime-3.5_2.12  │
                        └─────────────────┬──────────────────┘
                                          │
                                          │ Nessie REST v2
                                          │
┌─────────────────────────────────┐       │       ┌─────────────────────────────────┐
│     Trino (Interactive SQL)     ├───────┼───────┤        DuckDB (Embedded Ad-Hoc) │
│     trino-iceberg connector     │       │       │        DuckDB Iceberg Extension │
└─────────────────────────────────┘       │       └─────────────────────────────────┘
                                          ▼
                        ┌────────────────────────────────────┐
                        │     Project Nessie Catalog Core    │
                        │     Port: 19120 (REST API v2)      │
                        └─────────────────┬──────────────────┘
                                          │ Pointer Swaps (CAS)
                                          ▼
                        ┌────────────────────────────────────┐
                        │    PostgreSQL Version Store DB     │
                        └────────────────────────────────────┘
```

### 4.1 Apache Spark 3.5 Engine Configuration

Configure this via `$SPARK_HOME/conf/spark-defaults.conf` or pass it directly via `--conf` flags in `spark-submit`:

```properties
# Bind Iceberg catalog implementations to Nessie
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions

# Catalog: Nessie Primary Direct Catalog
spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog
spark.sql.catalog.nessie.uri=http://nessie.internal.lakehouse.net:19120/api/v2
spark.sql.catalog.nessie.ref=main
spark.sql.catalog.nessie.warehouse=s3a://prod-lakehouse-warehouse/
spark.sql.catalog.nessie.cache-enabled=false

# AWS S3 Storage Configs for Spark
spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.fast.upload=true
spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain
```

### 4.2 Trino 430+ Distributed SQL Engine Configuration

Create `/etc/trino/catalog/nessie.properties` on all coordinator and worker nodes:

```properties
connector.name=iceberg
iceberg.catalog.type=nessie
nessie.uri=http://nessie.internal.lakehouse.net:19120/api/v2
nessie.default-branch=main
iceberg.file-format=PARQUET
iceberg.compression-codec=ZSTD

# S3 Configuration
hive.s3.path-style-access=false
hive.s3.aws-credentials-provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain
iceberg.unique-table-location=true
```

### 4.3 DuckDB 1.0+ Direct Integration Script

DuckDB queries Nessie metadata either via the Iceberg extension directly using REST Catalog endpoints, or bridged via the Python client `pyiceberg`. Below is the production PyIceberg-to-DuckDB bridge implementation:

```python
"""
duckdb_nessie_bridge.py
Query Nessie-governed Iceberg tables directly from embedded DuckDB using zero-copy Arrow buffers.
"""
import duckdb
from pyiceberg.catalog import load_catalog

# 1. Initialize PyIceberg Nessie Catalog Client
catalog = load_catalog(
    "nessie",
    **{
        "type": "nessie",
        "uri": "http://nessie.internal.lakehouse.net:19120/api/v2",
        "ref": "main",
        "s3.endpoint": "https://s3.us-east-1.amazonaws.com",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
)

# 2. Inspect an isolated branch table pointer
target_table = catalog.load_table("finance.accounts_receivable")

# 3. Create a PyArrow Dataset scanner targeting a specific snapshot (Zero-Copy)
arrow_table = target_table.scan().to_arrow()

# 4. Bind Arrow Table dynamically into an embedded in-memory DuckDB connection
con = duckdb.connect(database=":memory:")
con.register("accounts_receivable_snapshot", arrow_table)

# 5. Execute high-performance vector analytical query
res = con.execute("""
    SELECT 
        customer_id, 
        SUM(outstanding_balance) as total_unpaid,
        COUNT(invoice_id) as total_invoices
    FROM accounts_receivable_snapshot
    WHERE due_date < CURRENT_DATE - INTERVAL 30 DAY
    GROUP BY customer_id
    HAVING SUM(outstanding_balance) > 50000.00
    ORDER BY total_unpaid DESC
""").df()

print(res)
```

---

## 5. End-to-End Enterprise Branching Playbook

Follow this runbook to execute an isolated batch update via an ephemeral ETL branch, validate it with Trino, and perform an atomic promotion back to production (`main`).

```
  [Engineering Step]                     [Catalog Operation]
1. Create Branch       ─────►   nessie branches create feature_etl_invoices -f main
2. Spark Transform     ─────►   USE REFERENCE feature_etl_invoices IN nessie
                                INSERT INTO finance.invoices SELECT ...
3. Trino Audit Query   ─────►   SELECT COUNT(*) FROM nessie."finance.invoices@feature_etl_invoices"
4. Atomic Merge        ─────►   nessie merge feature_etl_invoices -b main --force
```

### Step 1: Initialize the Ephemeral Branch via Nessie CLI

Execute from your deployment terminal or orchestrator node (Airflow/Prefect):

```bash
# Verify current server state
nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 content list --ref main

# Create branch at the exact current HEAD of main
nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 branches create \
  feature_monthly_closing_2025_03 -b main

# Confirm branch creation and resolve Commit ID
nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 branches \
  | grep feature_monthly_closing_2025_03
```

### Step 2: Perform Isolated Pipeline Writes using Spark SQL

Run this script through `spark-sql` or an interactive Spark Shell:

```sql
-- Point Spark context session explicitly to the target branch
USE REFERENCE `feature_monthly_closing_2025_03` IN nessie;

-- Check and assert the current reference point
SHOW CURRENT REFERENCE IN nessie;

-- Create namespace if non-existent
CREATE NAMESPACE IF NOT EXISTS nessie.finance;

-- Create target production-grade Iceberg table
CREATE TABLE IF NOT EXISTS nessie.finance.invoices (
    invoice_id STRING,
    customer_id STRING,
    amount DECIMAL(18, 4),
    status STRING,
    generated_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (status);

-- Perform heavy ETL transformation: Appending 1,000,000 records
INSERT INTO nessie.finance.invoices
SELECT 
    CAST(uuid() AS STRING) as invoice_id,
    concat('CUST-', lpad(CAST(floor(rand() * 10000) AS STRING), 5, '0')) as customer_id,
    CAST(round(rand() * 1500 + 10, 2) AS DECIMAL(18,4)) as amount,
    CASE WHEN rand() > 0.2 THEN 'SETTLED' ELSE 'OVERDUE' END as status,
    current_timestamp() as generated_at
FROM (SELECT 1) LATERAL VIEW posexplode(split(space(999999), ' ')) t AS pos, val;

-- Notice: main branch remains 100% UNTOUCHED!
-- To verify, running a query on main returns 0 rows:
USE REFERENCE `main` IN nessie;
SELECT count(*) FROM nessie.finance.invoices; 
-- Result: 0 (or TableNotFoundException if table creation was on branch)
```

### Step 3: Run Audit / Validation Queries in Trino

Without modifying `main`, the compliance or data quality validation framework (e.g., Soda, Great Expectations) can validate this branch via Trino:

```sql
-- Trino allows addressing references using the ref@syntax
SELECT 
    status,
    count(*) as total_records,
    sum(amount) as aggregate_usd
FROM nessie.finance."invoices@feature_monthly_closing_2025_03"
GROUP BY status;

-- Run WAP Data Quality Assertion
SELECT 
    CASE 
        WHEN count(*) = 1000000 THEN 'AUDIT_SUCCESS' 
        ELSE 'AUDIT_FAILURE_RECORD_COUNT_MISMATCH' 
    END as status_check
FROM nessie.finance."invoices@feature_monthly_closing_2025_03";
```

### Step 4: Atomic Merge Promotion via Nessie REST/CLI

Once the checks pass, promote the data from `feature_monthly_closing_2025_03` into `main` with an atomic pointer swap:

```bash
# Retrieve latest Hash from the branch
BRANCH_HASH=$(nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 branches \
  | grep feature_monthly_closing_2025_03 \
  | awk '{print $2}')

# Merge feature branch back into main (Fast-Forward or Merge Commit)
nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 merge \
  feature_monthly_closing_2025_03 \
  -b main \
  --condition ${BRANCH_HASH}

# Delete the ephemeral branch to prevent metadata clutter
nessie --endpoint http://nessie.internal.lakehouse.net:19120/api/v2 branches delete \
  feature_monthly_closing_2025_03 -c ${BRANCH_HASH}
```

---

## 6. Failure Modes, Edge Cases, and Concurrency Matrix

Operating Nessie in high-throughput enterprise pipelines presents specific failure domains. The following table identifies these issues, their underlying mechanics, and automated resolution paths.

| Failure Mode / Exception | Root Cause Mechanics | Detection Vector | Automated Mitigation & Remediation Strategy |
| :--- | :--- | :--- | :--- |
| `ReferenceConflictException` | Two Spark/Trino workers try to commit to the identical branch reference concurrently using outdated base hashes (CAS check failed). | Spark/Trino batch job fails with: `NessieConflictException: ... Key details: Keys has conflicts`. | Implement client-side exponential backoff retry. In Spark SQL, configure: `spark.sql.catalog.nessie.retry.max-attempts=10` and `spark.sql.catalog.nessie.retry.min-delay=200ms`. For disparate ETL pipelines, isolate them onto dedicated branches and merge down serially. |
| **Object Storage Orphan Files** | A compute job writes Parquet files to S3, but the driver fails before successfully sending the Nessie `commit()` call. The files exist in S3 but are referenced by zero Nessie commits. | Growing S3 storage footprints without a corresponding increase in Iceberg snapshot rows. | Run the Iceberg Reachable Files / Nessie Garbage Collector tool weekly: `nessie-gc-tools sweep --jdbc-url ... --keep-snapshots-hours 168`. Orphan files older than the retention period are safely unlinked. |
| **Branch Drift / Outdated Merge** | Branch `feature_A` was cut from `main` 48 hours ago. In the interim, 30 other pipelines merged into `main`. Merging `feature_A` fails due to structural divergence. | CLI/API returns `Conflict on Content Key: Target hash changed`. | Rebase the branch onto latest `main`: <br>`nessie merge main -b feature_A`<br>Resolve any structural table conflicts, validate, and retry the promotion. |
| **Detached HEAD Pointer Reads** | Downstream application references a non-existent commit hash or a deleted reference branch. | `ReferenceNotFoundException: Ref 'dev_test' does not exist.` | Ensure strict named-tag creation during pipeline runs instead of relying on ephemeral branch names: <br>`nessie tags create release_v2.1 -b feature_branch`. Downstream consumers read immutable tags. |
| **Transaction Timeout during Hash Invalidation** | Long-running queries hold an Iceberg snapshot open for >30 minutes while multiple commits append to Nessie, rendering the local catalog state stale. | `Cannot read data: Snapshot not found in Iceberg manifest`. | Set Iceberg metadata file expiration to at least 7 days (`vacuum-max-snapshot-age-ms=604800000`). Maintain table snapshot references within the persistence layer for at least 72 hours. |

---

## 7. Operational Readiness Checklist

Before transitioning a Nessie-Iceberg catalog cluster to production status, verify that all criteria in this checklist are met:

- [ ] **High Availability Version Store Backend**: The underlying PostgreSQL instance is configured in a Multi-AZ setup with automatic failover enabled and a minimum connection pool capacity of 64 connections.
- [ ] **Immutable Storage Buckets**: S3/GCS buckets have object versioning disabled (since Iceberg handles its own immutability via unique UUIDs) to prevent double-versioning storage costs.
- [ ] **Authentication Enforcement**: Nessie's REST API is secured behind Bearer Token (JWT/OIDC) authentication, with non-admin pipeline roles restricted from directly executing writes to `main`.
- [ ] **Garbage Collection Cadence**: A scheduled automation sweeps the object store weekly to prune orphan files while retaining all snapshots within the 7-day compliance and rollback window.
- [ ] **Cross-Engine Engine Alignment**: Spark, Trino, and DuckDB run with identical catalog name configurations (`nessie`) to allow cross-system query portability without query rewriting.
