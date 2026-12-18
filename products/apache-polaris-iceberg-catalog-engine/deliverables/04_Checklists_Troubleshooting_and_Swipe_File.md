# Module 4: Enterprise Audit Checklists, Benchmarks & Swipe File

This module is the operational anchor of the **Production Apache Polaris & Iceberg Catalog Implementation Engine**. It provides production-validated checklists, error handling matrices, compaction automation scripts, and deployment templates. Every asset in this file is designed for immediate execution in production environments spanning Trino, Apache Spark, DuckDB, and Snowflake.

---

## 1. Production Readiness Audit Rubric (Go/No-Go Gate)

Use this rubric before promoting any Apache Polaris catalog instance and attached storage layer to production. Each check requires an explicit verification command and an auditable exit criteria.

| ID | Domain | Production Checkpoint | Pass Criteria | Hard Fail Conditions | Verification Command | Remediation Step if Failed |
|---|---|---|---|---|---|---|
| **SEC-01** | Security / Auth | OAuth2 Token Exchange & Expiry | Access tokens expire within $\le 3600$s; refresh tokens restricted; mTLS active on edge. | Tokens valid $> 86400$s; plain HTTP enabled; client secrets in plaintext in logs. | `curl -s -i -X POST https://polaris.lakehouse.internal/api/catalog/v1/oauth/tokens -d "grant_type=client_credentials&client_id=$ID&client_secret=$SECRET" \| grep -i "expires_in"` | Rotate secret immediately; update Polaris deployment configuration `polaris.authentication.token-timeout=3600`. |
| **SEC-02** | Security / IAM | Storage Subsystem Principal Delegation | Polaris issues scoped, down-scoped Vended Credentials (AWS STS AssumeRole, GCP Impersonation, Azure SAS) per catalog/table session. | Direct S3 access keys or static IAM user credentials configured in compute engines. | `curl -s -X POST https://polaris.lakehouse.internal/api/catalog/v1/polaris_prod/namespaces/finance/tables/transactions/access-delegation` | Enable storage delegation in Polaris config: `polaris.features.storage-credential-vending=true`. Revoke direct cloud IAM privileges from compute nodes. |
| **STO-01** | Storage | Iceberg Storage Location Hardening | Storage locations strictly rooted under dedicated bucket prefixes with Object Lock or lifecycle guardrails; public access fully blocked. | Wildcard `s3:*` permissions; buckets without `ignore-public-acls` or without SSE-KMS. | `aws s3api get-public-access-block --bucket polaris-prod-lakehouse-data` | Apply AWS Public Access Block, enforce SSE-KMS via S3 Bucket Policy, and constrain Polaris catalog `default-base-location` to `s3://polaris-prod-lakehouse-data/warehouse/`. |
| **CAT-01** | Catalog DB | Metadata Persistence & Replication | Catalog relational backend (PostgreSQL / CockroachDB) runs multi-AZ with automated point-in-time recovery (PITR) and read replicas. | Single-node PostgreSQL without automated backups or run on ephemeral container storage. | `aws rds describe-db-instances --db-instance-identifier polaris-pg-prod --query "DBInstances[0].[MultiAZ,BackupRetentionPeriod]"` | Migrate Polaris persistence to Amazon RDS Multi-AZ or Aurora PostgreSQL with PITR retention $\ge 30$ days. |
| **CAT-02** | Catalog OCC | Optimistic Concurrency Control (OCC) | Commit retry loops handle concurrent writer collisions gracefully using randomized exponential backoff. | Writers abort instantly without retries on commit conflict ($HTTP\ 409$). | Run concurrent writes test: `20` parallel Spark micro-batches writing to a single table simultaneously. | Configure compute engine retry bounds: Trino `iceberg.commit-retry-backoff-max-time=60s` and Spark `spark.sql.iceberg.commit.retry.num-retries=10`. |
| **OBS-01** | Observability | Prometheus Metric Scrapes & Alerting | Micrometer metrics scraped every 15s; alert rules configured for commit latency ($p99 > 2.5s$) and HTTP 5xx rates ($> 0.1\%$). | Missing catalog metrics; unmonitored HTTP connection pool exhaustion. | `curl -s https://polaris.lakehouse.internal/metrics \| grep -E "(polaris_commits_total\|polaris_commit_latency)"` | Attach Prometheus scrape annotations to Polaris pods; deploy alerting rules matching Grafana dashboard ID 1860. |
| **ENG-01** | Interoperability | Multi-Engine Cross-Write Parity | Spark, Trino, and DuckDB can read/write the same Iceberg table without schema corruption or lock deadlocks. | Engine A writes table metadata format v2 that Engine B rejects due to unsupported PUSH_METRICS or missing types. | Run automated interop pipeline: Spark CTAS -> Trino INSERT -> DuckDB SELECT -> Snowflake ALTER. | Standardize all tables on Iceberg Format Version 2 (`format-version=2`); set write distribution mode to `hash` or `none` depending on table sort orders. |

---

## 2. High-Throughput Concurrency & Commit Conflict Mitigation SOP

High-throughput lakehouses experience commit collisions when multiple distributed engines (e.g., streaming Flink pipelines, batch Spark jobs, and Trino interactive writes) modify table metadata simultaneously. Apache Polaris enforces optimistic concurrency control (OCC) by validating that the base snapshot ID of an incoming commit matches the current table snapshot ID.

```
Compute Writer 1                     Polaris Catalog                     Compute Writer 2
       │                                    │                                   │
       ├──── Read Snapshot ID: 100 ────────>│                                   │
       │                                    │<──── Read Snapshot ID: 100 ───────┤
       │                                    │                                   │
[Executes Write]                     [Validates Base]                    [Executes Write]
       │                                    │                                   │
       ├──── Commit Request (Base 100) ────>│                                   │
       │     (Metadata Swap Succeeded)      │                                   │
       │<─── 200 OK (New Snapshot: 101) ───┤                                   │
       │                                    │                                   │
       │                                    │<──── Commit Request (Base 100) ───┤
       │                                    │     [Conflict: Current is 101]   │
       │                                    ├─── 409 Conflict ─────────────────>│
       │                                    │                                   │
       │                                    │                             [Backoff Retry]
       │                                    │                             Read Snapshot 101
       │                                    │                             Re-evaluate conflict
       │                                    │<──── Commit Request (Base 101) ───┤
       │                                    │     (Metadata Swap Succeeded)     │
       │                                    ├─── 200 OK (New Snapshot: 102) ───>│
```

### Standard Operating Procedure: Concurrency Conflict Resolution

#### Step 1: Detect Commit Contention Rates
Continuously track the ratio of successful commits to rejected commits via Prometheus:
```promql
sum(rate(polaris_commits_failed_total{reason="CommitFailedException"}[5m]))
/
sum(rate(polaris_commits_total[5m])) * 100
```
- **Normal Operating Range:** $< 2\%$
- **Elevated Contention (Warning):** $2\% - 8\%$
- **Critical Contention (Intervention Required):** $> 8\%$

#### Step 2: Configure Client-Side Exponential Backoff & Jitter
To prevent thundering-herd retry storms against the Polaris REST API, inject randomized exponential backoff parameters into the compute engines.

##### Spark Session Configuration
```properties
# Maximum number of commit retries before terminal failure
spark.sql.iceberg.commit.retry.num-retries=15

# Initial wait time before the first retry (milliseconds)
spark.sql.iceberg.commit.retry.min-wait-ms=200

# Maximum upper bound for exponential backoff (milliseconds)
spark.sql.iceberg.commit.retry.max-wait-ms=30000

# Factor by which wait duration multiplies per iteration
spark.sql.iceberg.commit.retry.total-timeout-ms=300000
```

##### Trino Session Configuration (Catalog Properties)
```properties
iceberg.commit-retry-backoff-max-time=60s
iceberg.commit-retry-backoff-min-time=500ms
iceberg.commit-retry-backoff-scale-factor=2.0
iceberg.commit-retry-max-attempts=12
```

#### Step 3: Implement Partition-Level Conflict Avoidance
If separate jobs write to the same table but touch different partitions, configure Iceberg to allow concurrent commits without failing on non-overlapping file modifications.

Execute on the target Iceberg table:
```sql
ALTER TABLE polaris_prod.finance.ledger SET TBLPROPERTIES (
    'commit.retry.num-retries' = '20',
    'write.object-storage.enabled' = 'true',
    'history.expire.max-snapshot-age-ms' = '86400000',
    'write.spark.fanout.enabled' = 'true'
);
```

For streaming jobs appending to distinct partitions, isolate ingestion targets using micro-batched write queues or stream-merge buffers to enforce a single-writer pattern per table partition.

---

## 3. Metadata Compaction & Maintenance Runbooks

Unmaintained Iceberg tables accumulate millions of small data files, dead snapshots, and unreferenced manifest files, which degrade catalog commit performance and inflate read planning times.

### Table Maintenance Schedule
* **Snapshot Expiry:** Execute daily. Retain 7 days of historical versions.
* **Orphan File Removal:** Execute weekly. Delete untracked physical files older than 5 days.
* **Manifest Compaction:** Execute every 48 hours or after large append bursts.
* **Data File Compaction:** Execute dynamically based on average file size ($\text{File Count} > 1,000$ and $\text{Avg Size} < 64\text{MB}$).

### Production Compaction & Cleanup Script (`iceberg_maintenance.py`)

Save and submit this job via `spark-submit` on a scheduled orchestration tool (e.g., Apache Airflow, Prefect, or Temporal).

```python
#!/usr/bin/env python3
"""
Production Iceberg Table Maintenance Automation.
Performs: Data File Rewriting, Manifest Compaction, Snapshot Expiry, and Orphan Cleanup.
Compatible with Apache Polaris (REST Catalog).
"""

import sys
import argparse
import logging
from datetime import datetime, timezone, timedelta
from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("PolarisTableMaintenance")

def build_spark_session(polaris_uri: str, catalog_name: str, client_id: str, client_secret: str, warehouse: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(f"Iceberg-Maintenance-{catalog_name}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog_name}.type", "rest")
        .config(f"spark.sql.catalog.{catalog_name}.uri", polaris_uri)
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse)
        .config(f"spark.sql.catalog.{catalog_name}.credential", f"{client_id}:{client_secret}")
        .config(f"spark.sql.catalog.{catalog_name}.scope", "PRINCIPAL_ROLE:ALL")
        .config(f"spark.sql.catalog.{catalog_name}.header.X-Iceberg-Access-Delegation", "vended-credentials")
        .config("spark.sql.defaultCatalog", catalog_name)
        .getOrCreate()
    )

def run_maintenance(spark: SparkSession, catalog_name: str, namespace: str, table_name: str, target_file_size_mb: int = 512):
    full_table_ident = f"{catalog_name}.{namespace}.{table_name}"
    target_file_size_bytes = target_file_size_mb * 1024 * 1024
    
    logger.info("Starting maintenance on table: %s", full_table_ident)
    
    # 1. Rewrite Data Files (Compaction)
    logger.info("Phase 1: Compacting data files to target size %d MB...", target_file_size_mb)
    compaction_res = spark.sql(f"""
        CALL {catalog_name}.system.rewrite_data_files(
            table => '{full_table_ident}',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '{target_file_size_bytes}',
                'min-file-size-bytes', '{int(target_file_size_bytes * 0.75)}',
                'max-file-size-bytes', '{int(target_file_size_bytes * 1.80)}',
                'min-input-files', '5'
            )
        )
    """).collect()
    logger.info("Compaction results for %s: %s", full_table_ident, str(compaction_res))

    # 2. Rewrite Manifests (Manifest Optimization)
    logger.info("Phase 2: Compacting metadata manifests...")
    manifest_res = spark.sql(f"""
        CALL {catalog_name}.system.rewrite_manifests(
            table => '{full_table_ident}',
            use_caching => true
        )
    """).collect()
    logger.info("Manifest optimization results: %s", str(manifest_res))

    # 3. Expire Snapshots (Older than 7 days)
    older_than_ts = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp() * 1000)
    logger.info("Phase 3: Expiring snapshots older than timestamp %d...", older_than_ts)
    expire_res = spark.sql(f"""
        CALL {catalog_name}.system.expire_snapshots(
            table => '{full_table_ident}',
            older_than => TIMESTAMP '{datetime.fromtimestamp(older_than_ts / 1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}',
            retain_last => 5
        )
    """).collect()
    logger.info("Snapshot expiration results: %s", str(expire_res))

    # 4. Remove Orphan Files (Older than 5 days)
    orphan_cutoff_ts = (datetime.now(timezone.utc) - timedelta(days=5)).strftime('%Y-%m-%d %H:%M:%S')
    logger.info("Phase 4: Purging unreferenced orphan files older than %s...", orphan_cutoff_ts)
    orphan_res = spark.sql(f"""
        CALL {catalog_name}.system.remove_orphan_files(
            table => '{full_table_ident}',
            older_than => TIMESTAMP '{orphan_cutoff_ts}'
        )
    """).collect()
    logger.info("Orphan file removal results: %s", str(orphan_res))
    
    logger.info("Maintenance successfully completed for %s", full_table_ident)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Apache Polaris Iceberg Maintenance Pipeline")
    parser.add_argument("--polaris-uri", required=True, help="Polaris REST catalog URL")
    parser.add_argument("--catalog-name", default="polaris_prod", help="Catalog identifier")
    parser.add_argument("--client-id", required=True, help="OAuth Client ID")
    parser.add_argument("--client-secret", required=True, help="OAuth Client Secret")
    parser.add_argument("--warehouse", required=True, help="Warehouse base directory/name")
    parser.add_argument("--namespace", required=True, help="Namespace / Database")
    parser.add_argument("--table", required=True, help="Target table name")
    parser.add_argument("--target-size-mb", type=int, default=512, help="Compacted file size target in MB")

    args = parser.parse_args()

    spark_session = build_spark_session(
        polaris_uri=args.polaris_uri,
        catalog_name=args.catalog_name,
        client_id=args.client_id,
        client_secret=args.client_secret,
        warehouse=args.warehouse
    )

    try:
        run_maintenance(
            spark=spark_session,
            catalog_name=args.catalog_name,
            namespace=args.namespace,
            table=args.table,
            target_file_size_mb=args.target_size_mb
        )
    except Exception as exc:
        logger.error("Maintenance failed on table %s.%s: %s", args.namespace, args.table, str(exc), exc_info=True)
        sys.exit(1)
    finally:
        spark_session.stop()
```

---

## 4. Enterprise Error Code Troubleshooting Matrix

This matrix covers runtime errors encountered across Polaris catalog operations, HTTP protocol layers, and downstream query engines.

| HTTP Status | Polaris Internal Code / Exception | Root Cause Breakdown | Engine Failure Manifestation | Immediate Remediation / Fix Protocol |
|---|---|---|---|---|
| **401 Unauthorized** | `OAuthTokenExpiredException` | Access token lifetime elapsed during a long-running plan/write cycle. | `Trino: Access Denied: Invalid credentials` or Spark `RESTException: 401 Unauthorized`. | Re-authenticate client; configure compute engines with client-id/secret directly so the SDK handles transparent automatic token refreshes instead of passing static, short-lived bearer tokens. |
| **403 Forbidden** | `ForbiddenException` / `AccessDeniedException` | The calling Principal Role lacks the required catalog privilege (e.g., `TABLE_WRITE_DATA`, `NAMESPACE_CREATE`) on the target resource. | `Polaris: Principal lacks privilege 'TABLE_WRITE_DATA' on resource 'polaris_prod.finance.ledger'`. | Grant privileges via Polaris CLI: `polaris privileges grant --catalog polaris_prod --role data_engineer --namespace finance --table ledger --privilege TABLE_WRITE_DATA`. |
| **403 Forbidden** | `StorageCredentialVendingException` | Polaris failed to generate STS tokens via AWS STS / GCP IAM / Azure because the Polaris Server IAM role lacks `sts:AssumeRole` on the target storage ARN. | `RESTException: Direct access denied. Failed to generate storage credentials for s3://bucket/path`. | Audit Polaris AWS IAM Role trust policy. Verify `sts:AssumeRole` is granted on `arn:aws:iam::<account>:role/polaris-storage-access-role` and that the bucket policy permits this role. |
| **404 Not Found** | `NoSuchNamespaceException` | The target database/namespace does not exist or the engine's query path omitted a multi-level namespace layer. | Trino: `Schema 'finance' does not exist` or Spark: `Namespace 'finance' not found`. | Verify casing (Polaris namespaces are case-sensitive by default). Confirm namespace creation: `CREATE NAMESPACE IF NOT EXISTS polaris_prod.finance;`. |
| **404 Not Found** | `NoSuchTableException` | Table metadata points to an invalid metadata JSON file path or the table was dropped concurrently. | `NoSuchTableException: Table polaris_prod.finance.orders does not exist in catalog`. | Query Polaris database/catalog API directly: `GET /api/catalog/v1/{catalog}/namespaces/{ns}/tables/{tbl}`. Verify whether metadata pointer in catalog relational persistence matches existing physical storage. |
| **409 Conflict** | `CommitFailedException` | OCC conflict: The base snapshot ID has progressed since this writer constructed its commit. | Spark: `CommitFailedException: Requirement failed: table has been updated since read: base snapshot 50 != current snapshot 52`. | Increase retry boundaries in compute clients (`spark.sql.iceberg.commit.retry.num-retries=20`). Consolidate concurrent small appends into batch merges. Check for out-of-sync multi-engine updates. |
| **412 Precondition Failed** | `PreconditionFailedException` | Table requirements failed during an atomic metadata commit (e.g., branch or tag validation failed, or schema assert validation mismatched). | Spark: `CommitStateUnknownException: Validation failure on target branch 'main'`. | Ensure the client engine is not caching stale table metadata across query sessions. Force metadata reload: `REFRESH TABLE polaris_prod.finance.ledger` (Spark/Trino). |
| **500 Internal Error** | `PersistenceFailureException` | Polaris cannot read/write from/to its backing relational database (PostgreSQL / CockroachDB / DynamoDB). | Compute engines throw `RESTException: 500 Internal Server Error: Storage engine connection timed out`. | Verify Polaris pods' connectivity to backing database. Audit relational database connection pool utilization (`max_connections` on RDS). Inspect DB CPU/IOPS metrics. |
| **503 Service Unavailable** | `ConnectionPoolExhaustedException` | Polaris server has saturated all available worker threads or relational connection pools. | Clients encounter `HTTP 503 Service Unavailable` or TCP connection timeouts. | Scale Polaris horizontal pod autoscaler (HPA) replicas. In `polaris-server.yml`, adjust: `server.maxThreads: 2048` and DB pool: `database.connectionPool.maxSize: 100`. |

---

## 5. Catalog Swipe File: Ready-to-Use Artifacts

### Artifact 1: Production Polaris Helm `values.yaml` Overrides
Deploying Polaris to enterprise Kubernetes requires pinning memory limits, setting up connection pooling, enabling Prometheus metrics, and configuring storage credential vending.

```yaml
# polaris-values-production.yaml
replicaCount: 3

image:
  repository: apache/polaris
  tag: "1.0.0"
  pullPolicy: IfNotPresent

resources:
  requests:
    cpu: "2000m"
    memory: "4Gi"
  limits:
    cpu: "4000m"
    memory: "8Gi"

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 10
  targetCPUUtilizationPercentage: 70
  targetMemoryUtilizationPercentage: 80

env:
  - name: POLARIS_ENV
    value: "production"
  - name: JAVA_OPTS
    value: "-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=45 -XX:G1ReservePercent=15 -XX:MaxGCPauseMillis=20 -Xms4g -Xmx4g"

config:
  server:
    type: simple
    applicationContextPath: /api/catalog
    adminContextPath: /admin
    connector:
      type: http
      port: 8181
      acceptQueueSize: 1024
      maxThreads: 2048
      minThreads: 128
      idleTimeout: 30s

  persistence:
    type: postgresql
    host: "polaris-pg-prod.prod-internal.net"
    port: 5432
    database: "polaris_metadata"
    user: "polaris_app"
    passwordSecretRef:
      name: "polaris-db-credentials"
      key: "password"
    connectionPool:
      minSize: 32
      maxSize: 128
      connectionTimeout: 5000ms
      idleTimeout: 300000ms

  features:
    storage-credential-vending: true
    cross-origin-filter: true
    rate-limiting: true

metrics:
  enabled: true
  serviceMonitor:
    enabled: true
    interval: 15s
    path: /admin/metrics
    port: 8182

affinity:
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          labelSelector:
            matchExpressions:
              - key: app.kubernetes.io/name
                operator: In
                values:
                  - polaris
          topologyKey: "topology.kubernetes.io/zone"
```

---

### Artifact 2: Enterprise RBAC Provisioning Script (`bootstrap_polaris_rbac.sh`)
This bash script bootstraps a production-ready organizational structure: Catalog, Principal Roles, Catalog Roles, and assigned RBAC privileges using the Polaris REST API.

```bash
#!/usr/bin/env bash
# ==============================================================================
# Production Polaris Catalog RBAC Bootstrapper
# ==============================================================================
set -euo pipefail

POLARIS_ENDPOINT="https://polaris.lakehouse.internal"
BOOTSTRAP_CLIENT_ID="${POLARIS_ROOT_CLIENT_ID}"
BOOTSTRAP_CLIENT_SECRET="${POLARIS_ROOT_CLIENT_SECRET}"

CATALOG_NAME="polaris_prod"
WAREHOUSE_LOCATION="s3://polaris-prod-lakehouse-data/warehouse/"
STORAGE_ROLE_ARN="arn:aws:iam::123456789012:role/polaris-s3-access-role"

echo "=== 1. Acquiring Root OAuth Token ==="
TOKEN_RESPONSE=$(curl -s -f -X POST "${POLARIS_ENDPOINT}/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=${BOOTSTRAP_CLIENT_ID}&client_secret=${BOOTSTRAP_CLIENT_SECRET}")

ACCESS_TOKEN=$(echo "${TOKEN_RESPONSE}" | jq -r '.access_token')

if [ -z "${ACCESS_TOKEN}" ] || [ "${ACCESS_TOKEN}" == "null" ]; then
    echo "ERROR: Failed to retrieve OAuth token from Polaris."
    exit 1
fi
echo "Successfully authenticated."

AUTH_HEADER="Authorization: Bearer ${ACCESS_TOKEN}"

echo "=== 2. Creating Production Catalog: ${CATALOG_NAME} ==="
curl -s -f -X POST "${POLARIS_ENDPOINT}/api/management/v1/catalogs" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "'"${CATALOG_NAME}"'",
      "type": "INTERNAL",
      "properties": {
        "default-base-location": "'"${WAREHOUSE_LOCATION}"'"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "allowedLocations": ["'"${WAREHOUSE_LOCATION}"'"],
        "roleArn": "'"${STORAGE_ROLE_ARN}"'"
      }
    }
  }' || echo "Catalog already exists or creation acknowledged."

echo "=== 3. Creating Catalog Roles ==="
for ROLE in "data_engineer" "data_analyst" "data_scientist"; do
  echo "Creating Catalog Role: ${ROLE}"
  curl -s -f -X POST "${POLARIS_ENDPOINT}/api/management/v1/catalogs/${CATALOG_NAME}/catalog-roles" \
    -H "${AUTH_HEADER}" \
    -H "Content-Type: application/json" \
    -d '{
      "catalogRole": {
        "name": "'"${ROLE}"'"
      }
    }' || echo "Role ${ROLE} exists."
done

echo "=== 4. Creating Principal Roles (Identity Mappings) ==="
for PRINCIPAL_ROLE in "finance_engineers" "bi_analysts"; do
  echo "Creating Principal Role: ${PRINCIPAL_ROLE}"
  curl -s -f -X POST "${POLARIS_ENDPOINT}/api/management/v1/principal-roles" \
    -H "${AUTH_HEADER}" \
    -H "Content-Type: application/json" \
    -d '{
      "principalRole": {
        "name": "'"${PRINCIPAL_ROLE}"'"
      }
    }' || echo "Principal Role ${PRINCIPAL_ROLE} exists."
done

echo "=== 5. Binding Catalog Roles to Principal Roles ==="
curl -s -f -X PUT "${POLARIS_ENDPOINT}/api/management/v1/principal-roles/finance_engineers/catalog-roles/${CATALOG_NAME}" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalogRole": {
      "name": "data_engineer"
    }
  }'

curl -s -f -X PUT "${POLARIS_ENDPOINT}/api/management/v1/principal-roles/bi_analysts/catalog-roles/${CATALOG_NAME}" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalogRole": {
      "name": "data_analyst"
    }
  }'

echo "=== 6. Granting Concrete Privileges to Catalog Roles ==="
# Data Engineers get Full Catalog Admin on polaris_prod
curl -s -f -X PUT "${POLARIS_ENDPOINT}/api/management/v1/catalogs/${CATALOG_NAME}/catalog-roles/data_engineer/grants" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{
    "grant": {
      "type": "catalog",
      "privilege": "CATALOG_MANAGE_CONTENT"
    }
  }'

# Analysts get Read privileges (TABLE_READ_DATA, NAMESPACE_READ_PROPERTIES)
curl -s -f -X PUT "${POLARIS_ENDPOINT}/api/management/v1/catalogs/${CATALOG_NAME}/catalog-roles/data_analyst/grants" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{
    "grant": {
      "type": "catalog",
      "privilege": "CATALOG_READ_PROPERTIES"
    }
  }'

echo "=== Polaris RBAC Successfully Bootstrapped ==="
```

---

### Artifact 3: Multi-Engine Connection Configuration Snippets

####
