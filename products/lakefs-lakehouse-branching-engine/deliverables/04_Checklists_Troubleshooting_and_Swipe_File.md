# Module 4: Lakehouse Git-Ops Audit Rubric & Troubleshooting Playbook

This playbook provides enterprise infrastructure standards, diagnostic trees, garbage collection (GC) policies, and operational commands for running LakeFS with Apache Iceberg and Delta Lake on AWS S3.

---

## 1. Production Readiness & Git-Ops Audit Rubric

Every LakeFS repository backing production pipelines must pass this audit before deploying pipelines that commit, merge, or expose data to downstream consumers.

### 1.1 Architecture & Storage Tier

| Category | Check Item | Production Standard | Verification Command / Metric | Severity |
| :--- | :--- | :--- | :--- | :--- |
| **Storage** | S3 Bucket Separation | LakeFS metadata KV store, storage namespace, and import locations reside in dedicated buckets with versioning disabled at the S3 bucket level. | `aws s3api get-bucket-versioning --bucket company-lakehouse-prod-us-east-1` (Expected: Status empty or `Suspended`) | **CRITICAL** |
| **Storage** | S3 Lifecycle Collision | Zero S3 lifecycle rules configured on storage namespace buckets that delete or transition active objects; all retention managed by LakeFS GC. | `aws s3api get-bucket-lifecycle-configuration --bucket company-lakehouse-prod-us-east-1` (Expected: `NoSuchLifecycleConfiguration`) | **BLOCKER** |
| **Storage** | S3 Server-Side Encryption | Default KMS key (SSE-KMS) enforced with bucket keys enabled to reduce KMS API costs during high-throughput merges. | `aws s3api get-bucket-encryption --bucket company-lakehouse-prod-us-east-1` | **HIGH** |
| **Backend** | KV Store Engine | PostgreSQL 14+ on Aurora Serverless v2 (min 2 ACUs, max 32 ACUs) or Multi-AZ RDS PostgreSQL with connection pooling. Pebble is used only for local dev. | `lakectl health-check --endpoint https://lakefs.lakehouse.internal` | **BLOCKER** |
| **Backend** | Connection Pooling | PgBouncer configured in transaction mode between LakeFS server instances and PostgreSQL to handle up to 5,000 concurrent branch checks. | LakeFS pool metrics: `lakefs_db_connections_in_use / lakefs_db_connections_max < 0.70` | **HIGH** |
| **Network** | Network Topology | LakeFS nodes deployed in private subnets across 3 Availability Zones behind an internal Network Load Balancer (NLB) with AWS PrivateLink endpoints enabled. | `dig +short lakefs.lakehouse.internal` (Resolves strictly to RFC 1918 private IPs) | **HIGH** |

### 1.2 Identity, RBAC, and Authentication

| Category | Check Item | Production Standard | Verification Command / Metric | Severity |
| :--- | :--- | :--- | :--- | :--- |
| **Auth** | LakeFS Superuser | Built-in `admin` user disabled or API keys rotated out after infrastructure-as-code bootstrap. IdP integration enabled via OIDC/SAML. | `lakectl auth users list` (Ensure `admin` access key is revoked/absent) | **CRITICAL** |
| **RBAC** | Branch Protection | `main` and `production` branches explicitly protected with `fs:CreateCommit`, `fs:CreateBranch`, and `fs:DeleteBranch` denied to standard IAM roles. | `lakectl branch-protect list lakefs://lakehouse-gold` (Rules defined for `main` and `release-*`) | **BLOCKER** |
| **RBAC** | STS Credential Assumption | Spark, Trino, and Airflow workloads use LakeFS Presigned URLs or STS assume-role client authentication; long-lived static secrets prohibited. | LakeFS server configuration check: `lakefs.auth.ui_config.login_url` and IAM STS trust policies | **HIGH** |

### 1.3 Quality Gates & Hooks

| Category | Check Item | Production Standard | Verification Command / Metric | Severity |
| :--- | :--- | :--- | :--- | :--- |
| **Git-Ops** | Pre-Merge Hooks | Automated validation hooks configured on target branches: schema evolution checks, Great Expectations suites, and orphaned manifest sweeps. | Verify `_lakefs_actions/` exists in repository root containing valid Action YAML files. | **BLOCKER** |
| **Git-Ops** | Hook Failures | Merge actions enforce strict failure modes (`fail: true`); failing hooks instantly cancel the merge transaction without data promotion. | Inspect hook definitions: `on_failure: fail` explicitly configured. | **CRITICAL** |
| **Git-Ops** | Hook Run Timeouts | Pre-merge webhooks and external actions have explicit timeouts ($\le 600$ seconds) to prevent holding transaction locks indefinitely. | Action configuration key: `timeout: 10m` | **MEDIUM** |

### 1.4 Production Audit Scoring Framework

Calculate readiness using this weighted scoring matrix:

$$\text{Readiness Score} = \sum (\text{Passed Items} \times \text{Weight}) - \sum (\text{Failed Blockers} \times 100)$$

*   **Blocker Failure:** Automated Deployment Failed. Pipeline promotion barred.
*   **Critical Failure:** Deduct 25 points. Requires documented architectural waiver.
*   **High Failure:** Deduct 10 points. 7-day remediation sprint required.
*   **Medium Failure:** Deduct 5 points. Backlog item logged.
*   **Threshold:** A minimum score of **90/100** with **0 Blockers** and **0 Criticals** is required to promote a repository to production status.

---

## 2. Garbage Collection (GC) & Retention Tuning Matrix

LakeFS retains historical versions by writing immutable objects to the underlying object store. Without proactive garbage collection, uncommitted writes, staging leftovers, and deleted branch artifacts accumulate, causing storage bloat.

### 2.1 LakeFS Garbage Collection Architecture

LakeFS GC operates over two distinct lifecycle tracks:
1.  **Committed Data:** Managed by LakeFS GC Rules based on branch-specific retention periods (e.g., retain commits on `main` for 30 days, retain development branches for 3 days).
2.  **Uncommitted Data:** Data written via S3 Gateway or direct S3 client staging paths that was never committed to any branch. Must be handled via uncommitted GC configurations and client-side cleanup.

```
+--------------------------------------------------------------------------------------------------+
|                                    LAKEFS STORAGE CLEANUP LIFECYCLE                               |
+--------------------------------------------------------------------------------------------------+

   [Client / Pipeline]
          |
          +---> Direct Upload / S3 Gateway
                   |
                   v
     [Object Created in S3 Namespace]
                   |
         +---------+---------+
         |                   |
         v (Committed)       v (Never Committed)
   +--------------+    +----------------------------------+
   | LakeFS Branch|    |   Uncommitted / Staged Objects   |
   +--------------+    +----------------------------------+
         |                            |
         | (Retention Period Expired)  | (Exceeds Uncommitted Grace Period: e.g., 24h)
         v                            v
   +------------------------------------------------------+
   |        LakeFS Garbage Collection Job (Spark)         |
   |                                                      |
   |  Step 1: Scan committed commits (preserves history)  |
   |  Step 2: Generate addresses of unreferenced objects  |
   |  Step 3: Issue bulk S3:DeleteObjects API calls       |
   +------------------------------------------------------+
                              |
                              v
                [Hard Deletion from S3 Bucket]
```

### 2.2 Retention Tuning Configuration: `gc-rules.json`

Save and apply this configuration to establish production-grade retention across branches.

```json
{
  "default_retention_days": 14,
  "branches": [
    {
      "branch_id": "main",
      "retention_days": 30
    },
    {
      "branch_id": "production",
      "retention_days": 90
    },
    {
      "branch_id": "staging",
      "retention_days": 7
    },
    {
      "branch_id": "dev-*",
      "retention_days": 2
    },
    {
      "branch_id": "feature-*",
      "retention_days": 3
    },
    {
      "branch_id": "scratch-*",
      "retention_days": 1
    }
  ]
}
```

Apply the policy using `lakectl`:

```bash
lakectl gc set-rules lakefs://lakehouse-gold --policy-file gc-rules.json
```

Verify applied rules:

```bash
lakectl gc get-rules lakefs://lakehouse-gold
```

### 2.3 GC Performance Tuning & S3 Threshold Matrix

Use this matrix to size the Spark job executing LakeFS GC based on the total number of objects in the storage namespace:

| Metric / Parameter | Tier 1: Small (< 5M Objects) | Tier 2: Medium (5M - 50M Objects) | Tier 3: Large (50M - 500M Objects) | Tier 4: Hyperscale (> 500M Objects) |
| :--- | :--- | :--- | :--- | :--- |
| **Driver Cores / Memory** | 2 cores, 8 GB | 4 cores, 16 GB | 8 cores, 32 GB | 16 cores, 64 GB |
| **Executor Instances** | 4 | 16 | 64 | 128+ |
| **Executor Cores / RAM**| 4 cores, 16 GB | 4 cores, 16 GB | 8 cores, 32 GB | 8 cores, 32 GB |
| **`spark.sql.shuffle.partitions`** | 200 | 800 | 3,200 | 10,000 |
| **S3 Batch Delete Size** | 1,000 (S3 Max) | 1,000 | 1,000 | 1,000 |
| **Max Concurrent S3 Delete Requests**| 50 | 250 | 1,000 | 2,500 |
| **Grace Period (Hours)**| 24 hours | 24 hours | 48 hours | 72 hours |
| **Execution Frequency** | Daily | Daily | Bi-weekly | Weekly |

### 2.4 Production Garbage Collection Spark Submit Script

This script runs the LakeFS GC job on AWS EMR, Databricks, or a standalone Spark cluster. It writes deletion marks and issues bulk physical deletions against S3.

```bash
#!/usr/bin/env bash
set -euo pipefail

# Infrastructure Coordinates
LAKEFS_ENDPOINT="https://lakefs.lakehouse.internal"
LAKEFS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
LAKEFS_SECRET_ACCESS_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
REPO_NAME="lakehouse-gold"
OUTPUT_REPORT_DIR="s3://company-lakehouse-prod-us-east-1/admin/gc-reports/${REPO_NAME}/$(date +%Y%m%d_%H%M%S)"
SPARK_APP_JAR="s3://company-lakehouse-prod-us-east-1/bin/lakefs-spark-client-assembly_2.12-1.3.0.jar"

spark-submit \
  --name "lakefs-gc-${REPO_NAME}" \
  --master yarn \
  --deploy-mode cluster \
  --driver-memory 16G \
  --driver-cores 4 \
  --executor-memory 32G \
  --executor-cores 8 \
  --num-executors 32 \
  --conf spark.sql.shuffle.partitions=1600 \
  --conf spark.default.parallelism=1600 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.kryoserializer.buffer.max=1024m \
  --conf spark.hadoop.fs.s3a.fast.upload=true \
  --conf spark.hadoop.fs.s3a.connection.maximum=2000 \
  --conf spark.hadoop.fs.s3a.threads.max=256 \
  --conf spark.hadoop.lakefs.api.url="${LAKEFS_ENDPOINT}/api/v1" \
  --conf spark.hadoop.lakefs.api.access_key="${LAKEFS_ACCESS_KEY_ID}" \
  --conf spark.hadoop.lakefs.api.secret_key="${LAKEFS_SECRET_ACCESS_KEY}" \
  --class io.lakefs.garbagecollector.GarbageCollector \
  "${SPARK_APP_JAR}" \
  "${REPO_NAME}" \
  "${OUTPUT_REPORT_DIR}"
```

---

## 3. Metadata Compaction & Catalog Benchmarks

When combining LakeFS branching with formats like Apache Iceberg or Delta Lake, file compaction and catalog synchronization must be carefully managed. Failure to coordinate compaction causes commit conflicts and manifest bloat.

### 3.1 Apache Iceberg Compaction Lifecycle within Branches

Never run table compaction directly on `main`. Follow this isolation model:

```
[Branch: main] -----------------------------------------------> [Merged Compaction]
      |                                                                 ^
      +---> [Branch: maintenance/compact-orders]                        |
                   |                                                    |
                   +-- Run Spark: rewrite_data_files()                  |
                   +-- Validate row counts & file metrics               |
                   +-- Execute lakectl merge ---------------------------+
```

Compaction Spark script (`compact_branch_iceberg.py`):

```python
import sys
from pyspark.sql import SparkSession

def compact_iceberg_table(branch: str, table_name: str, target_file_size_mb: int = 512):
    spark = SparkSession.builder \
        .appName(f"IcebergCompaction-{branch}-{table_name}") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.lakefs", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.lakefs.catalog-impl", "org.apache.iceberg.lakefs.LakeCatalog") \
        .config("spark.sql.catalog.lakefs.warehouse", f"lakefs://lakehouse-gold/{branch}") \
        .getOrCreate()

    target_bytes = target_file_size_mb * 1024 * 1024

    print(f"Executing rewrite_data_files on {table_name} at branch {branch} (Target: {target_file_size_mb} MB)...")
    
    result = spark.sql(f"""
        CALL lakefs.system.rewrite_data_files(
            table => 'lakefs.default.{table_name}',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '{target_bytes}',
                'min-file-size-bytes', '{int(target_bytes * 0.75)}',
                'max-file-size-bytes', '{int(target_bytes * 1.80)}'
            )
        )
    """).collect()
    
    for row in result:
        print(f"Rewritten Data Files: {row['rewritten_data_files_count']}, "
              f"Added Data Files: {row['added_data_files_count']}")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: compact_branch_iceberg.py <branch_name> <table_name> [target_file_size_mb]")
        sys.exit(1)
    
    target_mb = int(sys.argv[3]) if len(sys.argv) > 3 else 512
    compact_iceberg_table(branch=sys.argv[1], table_name=sys.argv[2], target_file_size_mb=target_mb)
```

### 3.2 Performance and SLA Compaction Benchmarks

The following baseline metrics reflect a LakeFS storage footprint containing 1,000 Iceberg tables with 150 Million underlying Parquet objects:

| Operation | Baseline Metric (Raw) | Target SLA Post-Compaction | Performance Degradation Threshold | Optimization Lever |
| :--- | :--- | :--- | :--- | :--- |
| **Commit Creation Time** | 120 ms | $\le 200\text{ ms}$ | $> 1,200\text{ ms}$ | Scale PostgreSQL Aurora ACUs; index KV commits table |
| **Zero-Copy Branch Creation**| 45 ms | $\le 80\text{ ms}$ | $> 500\text{ ms}$ | Clean up stale feature branches ($> 5,000$ active branches degrades resolution) |
| **lakectl merge (No Conflicts)** | 850 ms | $\le 2.5\text{ s}$ | $> 15\text{ s}$ | Compact commit history via periodic squashing |
| **lakectl diff (1M Objects Changed)**| 1.8 s | $\le 4\text{ s}$ | $> 30\text{ s}$ | Increase LakeFS node memory to prevent GC paging |
| **Catalog Export (Hive Sync)**| 42 s | $\le 60\text{ s}$ | $> 300\text{ s}$ | Enable incremental metadata export mode in lakeFS |
| **Trino Query Plan Time** | 650 ms | $\le 800\text{ ms}$ | $> 4,000\text{ ms}$ | Run Iceberg `rewrite_manifests()` on the branch prior to merge |

---

## 4. Incident Response & Troubleshooting Playbook

### 4.1 Playbook: Divergent Branch Merge Conflicts

#### Symptoms
Pipeline fails during `lakectl merge` with the following error:
```text
HTTP 409 Conflict: merge conflict detected between commits [commit-id-alpha] and [commit-id-beta] on keys:
  gold/orders/data/part-00120-4a8b.parquet
  gold/orders/metadata/manifest-list.avro
```

#### Diagnostic Flowchart
```
                [Merge Conflict Detected (HTTP 409)]
                                |
                 Identify Contested Paths via CLI
                                |
        +-----------------------+-----------------------+
        |                                               |
  [Data File Path]                           [Catalog / Manifest Path]
  (e.g., part-*.parquet)                     (e.g., Iceberg/Delta metadata)
        |                                               |
  Investigate Concurrent Writers              Check Engine Auto-Compaction
  to the same partition path                  writing to identical commit pointers
        |                                               |
        v                                               v
  Action: Rebase feature branch               Action: Abort branch metadata,
  or resolve via chosen merge strategy        re-run catalog sync from main
```

#### Remediation Steps

1. **Map the Contested Keys:**
   ```bash
   lakectl merge lakefs://lakehouse-gold/feature-pipeline-run lakefs://lakehouse-gold/main --json > conflict_manifest.json
   jq '.conflicts' conflict_manifest.json
   ```

2. **Select Conflict Resolution Strategy:**
   * **Source Wins (`theirs`):** Overwrite destination changes with the feature branch.
   * **Destination Wins (`ours`):** Preserve destination data over feature branch.
   * **Abort & Clean Rebase:** Recreate feature branch from head of `main` and rerun transformation.

3. **Execute Non-Destructive Resolution:**
   ```bash
   # Create a resolution branch off main
   lakectl branch create lakefs://lakehouse-gold/resolve-conflict-$(date +%s) --source lakefs://lakehouse-gold/main
   
   # Cherry-pick non-conflicting commits or replay ETL pipeline writing strictly to the isolated resolution branch
   # Once confirmed clean, execute the merge:
   lakectl merge lakefs://lakehouse-gold/resolve-conflict-<timestamp> lakefs://lakehouse-gold/main \
     --strategy "dest-wins" \
     -m "Merge resolution branch: automated conflict resolution (dest-wins)"
   ```

---

### 4.2 Playbook: Stalled Garbage Collection or Storage Leak

#### Symptoms
Underlying S3 bucket storage charges increase monotonically despite deletion commits and aggressive GC rules.

#### Diagnostic Checks
1. Check the date of the oldest uncommitted physical files on S3:
   ```bash
   aws s3api list-objects-v2 \
     --bucket company-lakehouse-prod-us-east-1 \
     --prefix "data/" \
     --query 'Contents[?LastModified<=`'$(date -u -v-7d +%Y-%m-%d)'`].[Key,LastModified]' \
     --max-items 20
   ```

2. Check if LakeFS GC marks commits as consumed:
   ```bash
   lakectl gc dump-rules lakefs://lakehouse-gold
   ```

3. Inspect Spark GC Driver Logs for S3 SlowDown errors:
   ```text
   com.amazonaws.services.s3.model.AmazonS3Exception: Slow Down (Service: Amazon S3; Status Code: 503; Error Code: SlowDown)
   ```

#### Remediation Steps

1. **Fix S3 Throttling on Mass Deletions:**
   S3 buckets scale based on prefix partitions. If your GC job targets single prefixes with thousands of deletes per second, S3 will return `503 SlowDown`. Update your storage namespace in `lakefs.yaml` to leverage partition hashing:
   ```yaml
   blockstore:
     type: s3
     s3:
       discover_bucket_region: true
     default_namespace_prefix_length: 3 # Inserts 3 hex characters prefix: data/a1b/obj-...
   ```

2. **Execute Emergency Sweep of Uncommitted Staged Objects:**
   Run the following Python maintenance script to delete uncommitted uploads older than 72 hours from the direct storage namespace:

   ```python
   #!/usr/bin/env python3
   import boto3
   from datetime import datetime, timezone, timedelta

   s3 = boto3.client('s3')
   BUCKET = "company-lakehouse-prod-us-east-1"
   PREFIX = "staging/"
   EXPIRY_DATE = datetime.now(timezone.utc) - timedelta(hours=72)

   paginator = s3.get_paginator('list_objects_v2')
   delete_batch = []

   print(f"Sweeping uncommitted objects in s3://{BUCKET}/{PREFIX} older than {EXPIRY_DATE}...")

   for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
       for obj in page.get('Contents', []):
           if obj['LastModified'] < EXPIRY_DATE:
               delete_batch.append({'Key': obj['Key']})
               
           if len(delete_batch) == 1000:
               print(f"Deleting 1000 expired uncommitted objects...")
               s3.delete_objects(Bucket=BUCKET, Delete={'Objects': delete_batch})
               delete_batch = []

   if delete_batch:
       print(f"Deleting final {len(delete_batch)} expired uncommitted objects...")
       s3.delete_objects(Bucket=BUCKET, Delete={'Objects': delete_batch})

   print("Uncommitted staging sweep complete.")
   ```

---

### 4.3 Playbook: Failed Pre-Merge Quality Hooks Blocking Promotion

#### Symptoms
Data engineer receives this error during release automation:
```text
lakectl merge failed: pre-merge hook 'run_great_expectations' returned status code 1.
Hook Execution ID: hook_exec_9c8b321a4f
```

#### Diagnostic Checks
1. Fetch the execution trace of the failing hook via `lakectl`:
   ```bash
   lakectl actions runs describe lakefs://lakehouse-gold hook_exec_9c8b321a4f
   ```

2. Retrieve the remote execution logs from the target webhook or Docker action container:
   ```bash
   lakectl actions runs get-log lakefs://lakehouse-gold hook_exec_9c8b321a4f
   ```

#### Remediation Steps

```
[Failed Pre-Merge Hook Alert]
              |
              v
[Fetch Run Logs: lakectl actions runs get-log]
              |
       +------+---------------------------------+
       |                                        |
[Data Quality Failure]                  [System/Timeout Failure]
(e.g., Nulls detected in non-null col)   (e.g., Endpoint 504 / DNS drop)
       |                                        |
       v                                        v
1. Fix pipeline logic in feature branch 1. Check health of Webhook server
2. Re-run pipeline to produce commit    2. Override emergency bypass IF
3. Retry lakectl merge                     authorized via Break-Glass procedure
```

1. **Data Quality Failure Remediation:**
   * Do **not** bypass the hook.
   * Direct the pipeline runner to fix the records in the feature branch:
     ```bash
     lakectl log lakefs://lakehouse-gold/feature-branch -n 5
     ```
   * Write correction batch, commit to `feature-branch`, and trigger merge again.

2. **System Failure (Webhook Unreachable) Remediation:**
   * If the quality runner cluster is offline and production data delivery is impacted, invoke the authorized break-glass procedure.
   * Bypass standard merge protection by running the merge with the explicit bypass parameter (requires admin role):
     ```bash
     # Break-glass emergency merge authorization
     lakectl merge lakefs://lakehouse-gold/feature-branch lakefs://lakehouse-gold/main \
       -m "CRITICAL-HOTFIX-BYPASS: Hook webhook cluster offline (Incident INC-8491)" \
       --strategy "dest-wins"
     ```

---

### 4.4 Playbook: Iceberg Catalog Pointer Divergence

#### Symptoms
Query engines (Trino, Athena, Spark) return stale data after a successful LakeFS merge. Querying `s3://company-lakehouse-prod-us-east-1/orders` reads an outdated Iceberg manifest pointer.

#### Root Cause
LakeFS atomic merge completed on storage, but the external catalog synchronization hook (e.g., Hive Metastore / AWS Glue sync webhook) failed to update the metadata location pointer (`metadata_location`).

#### Diagnostic Commands
```bash
# 1. Read current commit metadata pointer on LakeFS main branch
lakectl fs stat lakefs://lakehouse-gold/main/orders/metadata/ | grep "metadata.json"

# 2. Query AWS Glue to see where its catalog points
aws glue get-table \
  --database-name lakehouse_gold \
  --name orders \
  --query 'Table.Parameters.metadata_location'
```

If the paths point to different commit hashes, the catalog has drifted out of sync with the underlying LakeFS commit.

#### Remediation Steps

Run this reconciliation script inside Spark to reset the catalog metadata pointer to match the LakeFS commit pointer:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RepairCatalogPointer") \
    .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
    .getOrCreate()

# Path directly derived from the verified lakectl fs stat
CURRENT_LAKEFS_METADATA_PATH = "lakefs://lakehouse-gold/main/orders/metadata/00042-4f9e1234-abcd-5678-ef01-123456789abc.metadata.json"

# Register existing table pointer in the Glue Catalog
spark.sql(f"""
    CALL glue.system.register_table(
        table => 'glue.lakehouse_gold.orders',
        metadata_file => '{CURRENT_LAKEFS_METADATA_PATH}'
    )
""")

print("Successfully reconciled Glue Catalog pointer with LakeFS main branch.")
```

---

## 5. The Production `lakectl` Swipe File & CLI Cheat Sheet

This reference includes shell commands ready for use in terminal environments, CI/CD scripts, and production maintenance pipelines.

### 5.1 Repository Setup & Admin Operations

```bash
# Initialize a production-grade repository with direct S3 namespace
lakectl repo create \
  lakefs://lakehouse-gold \
  s3://company-lakehouse-prod-us-east-1/lakehouse-gold \
  --default-branch main

# List all repositories with json parsing
lakectl repo list --json | jq -r '.[].id'

# Set branch protection rule preventing direct commits and deletes to main
lakectl branch-protect add lakefs://lakehouse-gold "main"

# View storage configuration and health status of backing infrastructure
lakectl health-check
```

### 5.2 Branching & Zero-Copy Clones

```bash
# Create feature branch isolated from main HEAD (Zero-copy instant clone)
lakectl branch create lakefs://lakehouse-gold/etl-orders-20241026 --source lakefs://lakehouse-gold/main

# List all open branches showing last commit metadata
lakectl branch list lakefs://lakehouse-gold

# Show commit log ancestry with full metadata for a branch
lakectl log lakefs://lakehouse-gold/etl-orders-20241026 -n 10

# Revert specific branch state to parent commit instantaneously (Rollback)
lakectl branch revert lakefs://lakehouse-gold/etl-orders-20241026 <commit-id> --yes

# Delete stale/merged feature branch
lakectl branch delete lakefs://lakehouse-gold/etl-orders-20241026 --yes
```

### 5.3 Staging, Diffing, and Committing

```bash
# Scan unstaged changes on a branch compared to last commit
lakectl status lakefs://lakehouse-gold/etl-orders-20241026

# Commit with rich production metadata
lakectl commit lakefs://lakehouse-gold/etl-orders-20241026 \
  -m "Load batch ETL-20241026-01: Appended 4.2M records to orders" \
  --meta "pipeline_id=airflow_orders_daily" \
  --meta "git_sha=e827fd199" \
  --meta "author=etl-runner@company.internal"

# Diff against destination branch prior to merging (Verify exactly what changed)
lakectl diff lakefs://lakehouse-gold/main lakefs://lakehouse-gold/etl-orders-20241026

# Output machine-readable diff of modified parquet files only
