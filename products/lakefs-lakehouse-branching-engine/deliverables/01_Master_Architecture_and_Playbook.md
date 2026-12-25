# Module 1: LakeFS Core Architecture & Branching Topology

This guide is the reference implementation blueprint for deploying LakeFS as an enterprise-grade data versioning control plane on top of object storage (Amazon S3 or MinIO). It covers the internal mechanics of the Graveler engine, production topology designs, multi-engine integration configs across Apache Spark, Trino, DuckDB, and Apache Iceberg, and failure-mode runbooks.

---

## 1. Architecture Deep-Dive: Metadata Internals & Zero-Copy Mechanics

LakeFS decouples object storage operations from metadata state management using its storage engine: **Graveler**. Graveler implements Git-like version control semantics (branch, commit, merge, revert) over unstructured, semi-structured, and structured data without duplicating underlying objects.

```
+-----------------------------------------------------------------------------------+
|                                 LAKEFS CONTROL PLANE                              |
|                                                                                   |
|  +-----------------------------------+     +-----------------------------------+  |
|  |     Active Branch: "feature-etl"  |     |      Stable Branch: "main"        |  |
|  |     Staging (Uncommitted Delta)   |     |      HEAD: Commit ID: c7a91f      |  |
|  +-----------------+-----------------+     +-----------------+-----------------+  |
|                    |                                         |                    |
|                    v                                         v                    |
|  +-----------------------------------------------------------------------------+  |
|  |                      GRAVELER STORAGE ENGINE (PostgreSQL/KV)                |  |
|  |                                                                             |  |
|  |  Meta-Range: MR_99124                       Meta-Range: MR_11082            |  |
|  |  +-----------------------------+            +-----------------------------+ |  |
|  |  | Range R1: [a/ -> customer/] |            | Range R1: [a/ -> customer/] | |  |
|  |  | Range R2_mod: [cust -> dev] |            | Range R2: [cust -> dev]     | |  |
|  |  | Range R3: [dev/ -> zzz/]    |            | Range R3: [dev/ -> zzz/]    | |  |
|  |  +-----------------------------+            +-----------------------------+ |  |
|  +-----------------------------------------------------------------------------+  |
+------------------------------------------+----------------------------------------+
                                           |
                                           v
+-----------------------------------------------------------------------------------+
|                        PHYSICAL OBJECT STORAGE (S3 / MinIO)                       |
|                                                                                   |
|  s3://production-lakehouse-data/                                                  |
|  ├── _lakefs/                                                                     |
|  │   ├── metadata/ (SSTables: R1, R2, R2_mod, R3, MR_99124, MR_11082)            |
|  ├── data/                                                                        |
|  │   ├── 8f14a4b2-da64-4e31-89d8-8ec07e5f9921.parquet (Referenced by R2)         |
|  │   ├── 4c32b1a0-7119-4b62-95cd-7bfa001e3309.parquet (Referenced by R2_mod)     |
|  │   └── 119a4e03-8821-4f11-9a72-6ce9384912aa.parquet (Referenced by R1, R3)     |
+-----------------------------------------------------------------------------------+
```

### 1.1 The Graveler 2-Tier Architecture: Ranges and Meta-Ranges

Graveler models commits as an immutable, hierarchical structure of sorted string tables (SSTables) stored directly in your target object store, backed by an operational transactional key-value store (typically PostgreSQL):

1. **Ranges (Leaf SSTables):** A Range is an immutable SSTable file containing an ordered sequence of record keys, addresses, and physical metadata (content length, checksum/ETag, physical address `s3://...`, and user-defined metadata). Ranges cover contiguous, non-overlapping key namespaces (e.g., `Range R1` covers `a/000` to `customer/part-999.parquet`).
2. **Meta-Ranges (Root SSTables):** A Meta-Range represents the full snapshot of an entire commit. It is an SSTable of Ranges, indexing the boundary keys of each Range. Because Meta-Ranges and Ranges are immutable, two distinct commits sharing identical data subsets point to the identical Range SSTables on disk.
3. **Staging Token & Uncommitted Writes:** Uncommitted changes are not written directly to Graveler Ranges. Instead, writes to an uncommitted branch write physical files directly into storage, logging the metadata into a high-performance staging area within PostgreSQL. When a commit is triggered, LakeFS compacts the staged keys into new Ranges, combines them with the unchanged Ranges of the parent commit, and outputs a new Meta-Range in an $O(\Delta)$ operation where $\Delta$ is proportional only to the changed data.

### 1.2 Zero-Copy Branching Mechanics

When a user executes `lakefs branch create feature-2026-q1 --source main`:
1. LakeFS does **not** copy, modify, or rewrite any object in storage.
2. It creates a single pointer in PostgreSQL mapping the branch identity `feature-2026-q1` to the exact `commit_id` currently bound to `main`.
3. This is an $O(1)$ operations requiring sub-50 milliseconds. Both branches now resolve identical Meta-Ranges and underlying object keys.
4. If a write occurs on `feature-2026-q1`:
   - The file is written to physical storage under an ephemeral prefix.
   - The key is added to the uncommitted staging layer of `feature-2026-q1`.
   - `main` remains unchanged; readers on `main` traverse the original Meta-Range and do not see the staged record.

---

## 2. Production LakeFS Server Configuration & Infrastructure

### 2.1 Complete Production `lakefs.yaml`
Deploy this configuration inside LakeFS nodes. It is hard-tuned for high throughput, strict cryptographic auditing, and S3-compatible backend storage.

```yaml
# /etc/lakefs/lakefs.yaml
logging:
  format: "json"
  level: "INFO"
  audit_log:
    enabled: true

database:
  type: "postgres"
  postgres:
    connection_string: "postgres://lakefs_admin:Secr3tP@ssw0rd!@pg-bouncer.lakehouse-infra.internal:6432/lakefs_metadata?sslmode=verify-full&sslrootcert=/etc/ssl/certs/pg-ca.crt"
    max_open_connections: 150
    min_idle_connections: 30
    connection_max_lifetime: "15m"

blockstore:
  type: "s3"
  s3:
    region: "us-east-1"
    force_path_style: false
    discover_bucket_region: false
    credentials:
      access_key_id: "${LAKEFS_S3_ACCESS_KEY_ID}"
      secret_access_key: "${LAKEFS_S3_SECRET_ACCESS_KEY}"
    endpoint: "https://s3.us-east-1.amazonaws.com"
    max_retries: 5
    client:
      timeout: "30s"
      max_idle_conns: 1000
      max_idle_conns_per_host: 500

auth:
  cache:
    enabled: true
    size: 20000
    ttl: "10m"
    jitter: "1m"
  encrypt:
    secret_key: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" # 32-byte hex key
  cookie_auth_verification:
    persistence_context:
      validation_cache_ttl: "15m"

graveler:
  commit_cache:
    size: 50000
  staging_token_expiry: "24h"

stats:
  enabled: false # Strictly disable telemetry in enterprise/air-gapped networks

gateways:
  s3:
    domain_name: "s3.lakefs.internal"
    keep_alive: "60s"
```

### 2.2 Docker Compose Production Sandbox
This stack spins up a local MinIO deployment, a dedicated PostgreSQL database, and the configured LakeFS control plane.

```yaml
# docker-compose.yml
version: "3.9"

services:
  lakefs-db:
    image: postgres:15-alpine
    container_name: lakefs-db
    environment:
      POSTGRES_USER: lakefs_admin
      POSTGRES_PASSWORD: LocalDevSecretPassword123!
      POSTGRES_DB: lakefs_metadata
    volumes:
      - pgdata:/var/lib/postgresql/data
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U lakefs_admin -d lakefs_metadata"]
      interval: 5s
      timeout: 5s
      retries: 5

  minio:
    image: minio/minio:RELEASE.2024-01-18T22-51-28Z
    container_name: minio
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadminpassword
    volumes:
      - miniodata:/data
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 5s
      timeout: 5s
      retries: 5

  lakefs-init:
    image: treeverse/lakefs:1.15.0
    container_name: lakefs-init
    depends_on:
      lakefs-db:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        lakefs --config /etc/lakefs/lakefs-init.yaml superuser --user-name admin --access-key-id AKIAIOSFODNN7EXAMPLE --secret-access-key wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY || true
    volumes:
      - ./lakefs-local.yaml:/etc/lakefs/lakefs-init.yaml

  lakefs:
    image: treeverse/lakefs:1.15.0
    container_name: lakefs
    depends_on:
      lakefs-db:
        condition: service_healthy
      minio:
        condition: service_healthy
    ports:
      - "8000:8000"
    environment:
      LAKEFS_DATABASE_TYPE: "postgres"
      LAKEFS_DATABASE_POSTGRES_CONNECTION_STRING: "postgres://lakefs_admin:LocalDevSecretPassword123!@lakefs-db:5432/lakefs_metadata?sslmode=disable"
      LAKEFS_BLOCKSTORE_TYPE: "s3"
      LAKEFS_BLOCKSTORE_S3_FORCE_PATH_STYLE: "true"
      LAKEFS_BLOCKSTORE_S3_ENDPOINT: "http://minio:9000"
      LAKEFS_BLOCKSTORE_S3_CREDENTIALS_ACCESS_KEY_ID: "minioadmin"
      LAKEFS_BLOCKSTORE_S3_CREDENTIALS_SECRET_ACCESS_KEY: "minioadminpassword"
      LAKEFS_AUTH_ENCRYPT_SECRET_KEY: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      LAKEFS_GATEWAYS_S3_DOMAIN_NAME: "s3.lakefs.local"
      LAKEFS_STATS_ENABLED: "false"
    volumes:
      - ./lakefs-local.yaml:/etc/lakefs/lakefs.yaml
    restart: unless-stopped

volumes:
  pgdata:
  miniodata:
```

---

## 3. Multi-Engine Integration Blueprints

LakeFS interacts with client engines via two mechanisms:
1. **The S3 Gateway (`s3://...` / `http(s)://lakefs-host:8000/s3/...`):** Emulates an S3 endpoint where the path schema `s3://<repository-name>/<branch-name>/<path>` translates requests to LakeFS commits/branches.
2. **The LakeFS Native Filesystem / Catalogs (`lakefs://...`):** Translates read/write requests natively at the client layer using custom Hadoop FS or catalog implementations.

```
+-----------------------------------------------------------------------------------+
|                                COMPUTATION ENGINES                                |
|                                                                                   |
|  +----------------+  +------------------+  +-----------------+  +--------------+  |
|  |  Apache Spark  |  |   Trino Cluster  |  |     DuckDB      |  |Apache Iceberg|  |
|  | (Hadoop/S3A FS)|  | (Iceberg Plugin) |  |   (HTTPFS API)  |  | REST Catalog |  |
|  +-------+--------+  +--------+---------+  +--------+--------+  +-------+------+  |
|          |                    |                     |                   |         |
|          | s3a://repo/branch/ | lakefs:// / HTTP    | s3:// / HTTP      | REST    |
|          v                    v                     v                   v         |
+-----------------------------------------------------------------------------------+
|                        LAKEFS ENDPOINT (http://lakefs:8000)                       |
|                   Virtual S3 Gateway / REST APIs / Iceberg Catalog                |
+-----------------------------------------------------------------------------------+
```

### 3.1 Apache Spark Configuration
Add these exact configurations into `$SPARK_HOME/conf/spark-defaults.conf` or pass them explicitly during `SparkSession` instantiation to route data reads and writes safely through LakeFS.

```properties
# Apache Spark LakeFS & S3A Configuration
spark.hadoop.fs.s3a.access.key=AKIAIOSFODNN7EXAMPLE
spark.hadoop.fs.s3a.secret.key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
spark.hadoop.fs.s3a.endpoint=http://lakefs.lakehouse-infra.internal:8000
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false
spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem

# Disable aggressive directory markers optimization (LakeFS manages this in Graveler)
spark.hadoop.fs.s3a.directory.marker.retention=keep
spark.hadoop.fs.s3a.fast.upload=true
spark.hadoop.fs.s3a.fast.upload.buffer=bytebuffer

# Magic Committer must NOT be used directly with standard S3 configurations; use directory committer
spark.hadoop.spark.sql.sources.commitProtocolClass=org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol
spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a=org.apache.hadoop.fs.s3a.commit.DirectPathOutputCommitterFactory
```

#### Complete Spark Execution Script
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

spark = SparkSession.builder \
    .appName("LakeFS-Isolated-ETL-Job") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://lakefs:8000") \
    .config("spark.hadoop.fs.s3a.access.key", "AKIAIOSFODNN7EXAMPLE") \
    .config("spark.hadoop.fs.s3a.secret.key", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Target an isolated job branch: lakefs://<repo-name>/<branch-name>/<path>
BRANCH_URI = "s3a://analytics-repo/etl-run-48281"

df_source = spark.read.parquet(f"{BRANCH_URI}/landing/events/")
df_curated = df_source.filter(col("event_type").isNotNull()) \
                      .withColumn("ingested_at", current_timestamp())

# Write out to the curated layer on the branch
df_curated.write \
    .mode("overwrite") \
    .parquet(f"{BRANCH_URI}/curated/events/")

spark.stop()
```

### 3.2 Trino Configuration
To federate queries across branches without cluster restarts, configure Trino using the Hive or Iceberg connector.

Create `/etc/trino/catalog/lakefs.properties`:
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://lakefs.lakehouse-infra.internal:8000/api/v1/iceberg
iceberg.rest-catalog.warehouse=lakefs://analytics-repo
iceberg.rest-catalog.vended-credentials-enabled=false

# FileSystem S3 Gateway settings
hive.s3.endpoint=http://lakefs.lakehouse-infra.internal:8000
hive.s3.aws-access-key=AKIAIOSFODNN7EXAMPLE
hive.s3.aws-secret-key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
hive.s3.path-style-access=true
hive.s3.ssl.enabled=false
```

Querying specific versions via SQL:
```sql
-- Query data on the main branch
SELECT COUNT(*) FROM lakefs."main"."curated_events";

-- Query data on an isolated feature branch
SELECT COUNT(*) FROM lakefs."etl-run-48281"."curated_events";
```

### 3.3 DuckDB Direct Querying
DuckDB accesses LakeFS via the `httpfs` extension using path-based S3 gateway emulation:

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")

con.execute("""
    SET s3_endpoint = 'lakefs.lakehouse-infra.internal:8000';
    SET s3_access_key_id = 'AKIAIOSFODNN7EXAMPLE';
    SET s3_secret_access_key = 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY';
    SET s3_use_ssl = false;
    SET s3_url_style = 'path';
""")

# Query uncommitted staging data on a branch
uncommitted_results = con.execute("""
    SELECT 
        customer_id, 
        sum(transaction_amount) as total_spend
    FROM read_parquet('s3://analytics-repo/etl-run-48281/curated/transactions/*.parquet')
    GROUP BY customer_id
    HAVING total_spend > 10000.0;
""").fetchdf()

print(uncommitted_results.head(10))
```

### 3.4 Apache Iceberg REST Catalog Architecture
When using Apache Iceberg, LakeFS serves as an **Iceberg REST Catalog**. This pattern resolves a critical lakehouse challenge: keeping the Iceberg metadata pointer (`metadata.json`) synchronized with the object store's commit status.

1. **Iceberg Catalog Registration**: The LakeFS REST endpoint tracks changes to Iceberg snapshots dynamically per-branch.
2. **Metadata Tree Updates**:
   When writing to `lakefs://analytics-repo/staging-branch/iceberg_table`, LakeFS registers the latest `metadata.json` exclusively into the staging area of that specific branch.
3. **No Phantom Snapshots**: If you drop or revert the LakeFS branch, all uncommitted Iceberg snapshots instantly vanish from that catalog context—preventing metadata corruption and orphaned table heads.

```properties
# Spark configuration for LakeFS Iceberg REST Catalog
spark.sql.catalog.lakefs = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lakefs.type = rest
spark.sql.catalog.lakefs.uri = http://lakefs.lakehouse-infra.internal:8000/api/v1/iceberg
spark.sql.catalog.lakefs.warehouse = lakefs://analytics-repo
spark.sql.catalog.lakefs.s3.endpoint = http://lakefs.lakehouse-infra.internal:8000
spark.sql.catalog.lakefs.s3.path-style-access = true
spark.sql.catalog.lakefs.s3.access-key-id = AKIAIOSFODNN7EXAMPLE
spark.sql.catalog.lakefs.s3.secret-access-key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
```

---

## 4. Enterprise Branching Topology Strategy

A resilient Git-for-data branching strategy balances absolute write isolation against minimal branch maintenance overhead.

```
       [main] ──────────────────────────────────────────● (Production Readers)
         │                                             ▲
         │ (Zero-Copy Branch)                         │ Merge (Atomic Fast-Forward)
         ▼                                             │
      [staging] ──────────────●────────────────────────┤
         │                    ▲                        │
         │ (Branch per Run)   │ Merge                  │
         ▼                    │                        │
  [etl-pipeline-job42] ───────● (Automated Tests Pass) │
                              │                        │
                              x (Reverted on failure)  │
```

### 4.1 Topology Specifications

| Branch Tier | Purpose | Mutation Rules | Retention / Lifespan | S3 URI Format |
| :--- | :--- | :--- | :--- | :--- |
| `main` | Production Ground Truth. Consumed by production BI, downstream ML models, and ad-hoc analytics. | **Strictly Read-Only**. No direct pipeline writes allowed. Updates are applied strictly via atomic merge from `staging` or `hotfix-*`. | Infinite. Full history tracked in commit log. | `s3://<repo>/main/` |
| `staging` | Integration and pre-production validation sandbox. Aggregates concurrent writes and executes cross-table referential integrity tests. | Service account writes allowed via pre-merge verification scripts. Direct user updates prohibited. | Rolling lifespan. Auto-rebased or merged into `main` hourly or daily. | `s3://<repo>/staging/` |
| `etl-run-*` | Isolated execution environment per batch run or streaming micro-batch. | Fully isolated write target. Exactly one pipeline task owns this branch. | Ephemeral. Lifespan: Minutes to hours. Deleted immediately after merging to `staging`. | `s3://<repo>/etl-run-<uuid>/` |
| `experiment-*` | Ad-hoc analytics exploration and ML parameter training. | Developer write/read sandbox. | Ephemeral. Auto-deleted after 14 days of inactivity. | `s3://<repo>/experiment-<name>/` |

### 4.2 Automated Branch-per-Pipeline Workflow

The end-to-end execution path for a robust batch job follows this deterministic sequence:

```bash
#!/usr/bin/env bash
set -euo pipefail

REPO="analytics-repo"
BASE_BRANCH="main"
PIPELINE_ID="etl-dim-users-$(date +%s)"
LAKECTL="lakectl"

export LAKECTL_SERVER_ENDPOINT_URL="http://lakefs.lakehouse-infra.internal:8000"
export LAKECTL_CREDENTIALS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
export LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

echo "==> Step 1: Branch Creation (Zero-Copy)"
$LAKECTL branch create "lakefs://${REPO}/${PIPELINE_ID}" --source "lakefs://${REPO}/${BASE_BRANCH}"

echo "==> Step 2: Run Production ETL Workload"
# The workload writes explicitly to lakefs://${REPO}/${PIPELINE_ID}/
python3 /opt/pipelines/process_dim_users.py \
    --output-path "s3a://${REPO}/${PIPELINE_ID}/dimensions/users/"

echo "==> Step 3: Commit Uncommitted Writes"
$LAKECTL commit "lakefs://${REPO}/${PIPELINE_ID}" \
    --message "ETL ingestion: dim_users batch run ${PIPELINE_ID}"

echo "==> Step 4: Quality Gate Executions"
# Execute assertions against the branch
pytest /opt/pipelines/tests/validate_dim_users.py \
    --target-branch "${PIPELINE_ID}"

echo "==> Step 5: Atomic Merge to Production"
$LAKECTL merge "lakefs://${REPO}/${PIPELINE_ID}" "lakefs://${REPO}/${BASE_BRANCH}"

echo "==> Step 6: Cleanup Ephemeral Branch"
$LAKECTL branch delete "lakefs://${REPO}/${PIPELINE_ID}" --yes

echo "==> Pipeline Succeeded."
```

### 4.3 Merge Strategies & Conflict Resolution

When merging branches (e.g., `feature` to `main`), Graveler supports two primary resolution workflows:

1. **Fast-Forward Merge:** If `main` has remained unmodified since the creation of `feature`, the `main` pointer is updated directly to the Meta-Range of `feature`. This takes sub-seconds and requires no compute.
2. **Three-Way Merge:** If both `main` and `feature` advanced concurrently, Graveler resolves conflicts at the object key level:
   - If Path A was modified in `feature` and Path B in `main`, both are combined without conflict into a new Meta-Range.
   - **Hard Conflict:** If Path A was modified in both `feature` and `main`, Graveler aborts the merge with a `MergeConflictException`. No partial writes are applied.
   - **Resolution Policy:** The user or pipeline must branch off the current `main`, resolve the conflict (e.g., by picking either file state or writing an updated combined object), commit, and retry the merge.

### 4.4 Retention, Tombstoning, and Garbage Collection

LakeFS distinguishes between metadata commits and physical S3 storage:

1. **Soft Delete / Branch Deletion:** Running `lakectl branch delete` removes the pointer in PostgreSQL. It does **not** erase the S3 objects.
2. **Tombstones:** When a file is overwritten or deleted on a branch and committed, the new Range stores a tombstone marker for that specific key. Prior commits preserve the original pointer.
3. **Garbage Collection (GC) Jobs:** The physical reclamation of S3/MinIO bytes occurs strictly via the LakeFS GC Spark driver. The job operates as follows:
   - Examines all historical commit trees according to the defined retention rules (e.g., retain all commits on `main` for 30 days, retain ephemeral branches for 24 hours).
   - Identifies physical objects in storage that are not referenced by any commit within the retention window.
   - Invokes bulk object delete operations (`s3:DeleteObjects`) on the target object store.

---

## 5. Production Deployment Checklist & Troubleshooting Runbook

### 5.1 Pre-Flight Deployment Checklist

- [ ] **Infrastructure & Network**
  - [ ] LakeFS has sub-10ms latency connectivity to the PostgreSQL cluster.
  - [ ] Connection poolers (e.g., PgBouncer) utilize transaction pooling with adequate limits.
  - [ ] Network MTU matches jumbo frame support (9001 bytes) if hosting across cloud VPCs to prevent packet fragmentation during large S3 file multipart streaming.
- [ ] **Storage & Permissions**
  - [ ] IAM policy allows LakeFS to execute `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, and `s3:GetBucketLocation` on the physical storage bucket.
  - [ ] S3 bucket versioning is **disabled**; versioning is delegated completely to the Graveler engine to prevent double-storage billing.
- [ ] **High Availability & Durability**
  - [ ] LakeFS server nodes are configured behind an Application Load Balancer with round-robin or least-connections distribution.
  - [ ] Health check probe configured against: `GET /_health`.
  - [ ] `LAKEFS_AUTH_ENCRYPT_SECRET_KEY` is shared identically across all deployed LakeFS containers.

---

### 5.2 Troubleshooting & Failure Modes Runbook

| Symptom / Error Code | Root Cause Diagnosis | Immediate Remediation Sequence |
| :--- | :--- | :--- |
| **HTTP 503 / `SlowDown` on S3** | Prefix bottlenecking on physical storage. Large writes to `s3://<repo>/<branch>/` are overloading a single storage partition. | 1. Enable path hashing in LakeFS configuration:<br>`blockstore.s3.discover_bucket_region: false`<br>2. Migrate the storage namespace to leverage Graveler's hash prefix generator, ensuring physical paths balance across randomized hash prefixes. |
| **`MergeConflictException`** | Concurrent jobs wrote or updated the same object key on both the source and destination branches. | 1. Identify conflicting keys:<br>`lakectl merge lakefs://repo/source lakefs://repo/target --dry-run`<br>2. Rebase or pull updates from target into source.<br>3. Commit resolution and execute final merge. |
| **`CommitFailedException: Branch modified
