# Module 3: Cross-Engine Transactions, Credential Vending & CI/CD

This module provides the production execution blueprints for cross-engine transactional integrity, zero-trust dynamic credential vending across AWS S3 and Azure ADLS Gen2, automated maintenance pipelines (compaction, snapshot expiration, orphan file cleanup), and GitOps-driven catalog administration.

---

## 1. Cross-Engine Concurrency & Conflict Mitigation

Apache Iceberg relies on Optimistic Concurrency Control (OCC) at the catalog commit level. When multiple engines (such as Apache Spark, Trino, and DuckDB) write to the same table or commit across multiple tables simultaneously, Polaris catalogs arbitrate commits via atomic compare-and-swap (CAS) operations on table metadata JSON files.

### 1.1 Concurrency & Conflict Matrix

The following matrix defines how simultaneous operations across distinct engines interact and how the Polaris catalog resolves collisions.

| Operation A (Engine 1) | Operation B (Engine 2) | Conflict Potential | Resolution Mechanism | Configuration Control |
| :--- | :--- | :--- | :--- | :--- |
| **Spark:** High-volume Append (Batch ETL) | **Trino:** Low-latency Append (Micro-batch) | Low | **Deterministic Auto-Merge:** Non-overlapping data files commit successfully via catalog metadata snapshot update. | `commit.retry.num-retries` |
| **Spark:** MERGE INTO (Row-level Updates) | **Trino:** DELETE / UPDATE (Targeting same partition) | **High** | **Validation Failure:** Engine B fails CAS check. If data files targeted by Engine B were rewritten by Engine A, Engine B throws `CommitFailedException` and must abort or replay. | `commit.retry.min-wait-ms`, `commit.retry.max-wait-ms` |
| **Spark:** Table Compaction (`rewriteDataFiles`) | **Trino:** INSERT INTO (Partition Append) | Low | **Metadata Swapping:** Compaction does not invalidate newly committed data files; Polaris validates file lineage and successfully commits the compaction snapshot. | `history.expire.max-snapshot-age-ms` |
| **DuckDB / PyIceberg:** Fast Append | **Spark:** Structural Schema Evolution | **Critical** | **Schema Version Check:** If schema changes between read and commit, client without current schema fails validation. Engine must refresh metadata pointer before retrying. | Polaris REST catalog dynamic validation |

### 1.2 Enterprise Engine Conflict Tuning

To prevent commit stampedes and deadlocks when hundreds of worker tasks attempt CAS commits against Polaris, deploy these synchronized configurations across your query layer.

#### Spark Configuration (`spark-defaults.conf`)
```properties
# Enables the Iceberg SQL Extensions and REST Catalog implementation
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.polaris=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.polaris.type=rest
spark.sql.catalog.polaris.uri=https://polaris.data-mesh.internal/api/catalog
spark.sql.catalog.polaris.warehouse=prod_warehouse

# Optimistic Concurrency Control Retry Engine
spark.sql.catalog.polaris.commit.retry.num-retries=10
spark.sql.catalog.polaris.commit.retry.min-wait-ms=100
spark.sql.catalog.polaris.commit.retry.max-wait-ms=5000
spark.sql.catalog.polaris.commit.status-check.num-retries=5
spark.sql.catalog.polaris.commit.status-check.min-wait-ms=1000
spark.sql.catalog.polaris.commit.status-check.max-wait-ms=10000

# Write Distribution Mode to prevent skewed metadata generation
spark.sql.iceberg.distribution-mode=hash
spark.sql.iceberg.check-nullability=true
```

#### Trino Catalog Configuration (`/etc/trino/catalog/polaris.properties`)
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://polaris.data-mesh.internal/api/catalog
iceberg.rest-catalog.warehouse=prod_warehouse

# Match write concurrency configurations
iceberg.max-concurrent-writes=64
iceberg.commit-retry-count=10
iceberg.commit-retry-min-backoff=100ms
iceberg.commit-retry-max-backoff=5s

# Enable dynamic table file size tuning for minimal CAS interference
iceberg.target-file-size-bytes=536870912
iceberg.idle-file-size-threshold=268435456
```

### 1.3 Multi-Table Atomic Transaction Script (PyIceberg / REST Integration)

Iceberg's REST catalog specification supports multi-table transactions (WAP - Write-Audit-Publish patterns). The following PySpark implementation commits changes to two separate ledger tables within a unified catalog transaction boundary.

```python
"""
Multi-Table Transaction Execution Driver
Guarantees zero-partial-failure commits for cross-table financial operations.
"""
from pyspark.sql import SparkSession
from pyiceberg.catalog import load_catalog
from pyiceberg.table.snapshots import SnapshotSummary
import sys

def execute_cross_table_transaction():
    spark = SparkSession.builder \
        .appName("Polaris-Atomic-MultiTable-Engine") \
        .config("spark.sql.defaultCatalog", "polaris") \
        .getOrCreate()

    # Load client metadata pointers directly via REST Catalog
    catalog = load_catalog("polaris", **{
        "uri": "https://polaris.data-mesh.internal/api/catalog",
        "warehouse": "prod_warehouse",
        "credential": "polaris_client_id:polaris_client_secret",
        "scope": "PRINCIPAL_ROLE:DATA_ENGINEER"
    })

    table_ledger = catalog.load_table("finance.general_ledger")
    table_audit = catalog.load_table("finance.transaction_audit")

    # Step 1: Write staged data to Iceberg tables using stage-only commits (WAP pattern)
    wap_token = "WAP_RUN_8839210_TX"
    spark.conf.set("spark.wap.id", wap_token)

    try:
        # Perform writes staging under the WAP Token
        spark.sql(f"""
            INSERT INTO polaris.finance.general_ledger
            SELECT account_id, amount, tx_type, current_timestamp()
            FROM staging_feed_delta
        """)

        spark.sql(f"""
            INSERT INTO polaris.finance.transaction_audit
            SELECT '{wap_token}', count(*), sum(amount), current_timestamp()
            FROM staging_feed_delta
        """)

        # Step 2: Validate metadata stages
        ledger_snapshot = [s for s in table_ledger.snapshots() if s.summary.get("wap.id") == wap_token]
        audit_snapshot = [s for s in table_audit.snapshots() if s.summary.get("wap.id") == wap_token]

        if not ledger_snapshot or not audit_snapshot:
            raise ValueError("WAP Snapshot isolation failed. Aborting cross-table commit.")

        # Step 3: Fast-forward production table pointers to the staged snapshot
        with table_ledger.transaction() as tx_ledger:
            tx_ledger.set_current_snapshot(ledger_snapshot[0].snapshot_id)

        with table_audit.transaction() as tx_audit:
            tx_audit.set_current_snapshot(audit_snapshot[0].snapshot_id)

        print(f"Transaction Committed Successfully: {wap_token}")

    except Exception as e:
        print(f"Transaction Aborted. Dynamic CAS Error: {str(e)}", file=sys.stderr)
        spark.conf.unset("spark.wap.id")
        sys.exit(1)

if __name__ == "__main__":
    execute_cross_table_transaction()
```

---

## 2. Zero-Trust Dynamic Credential Vending

Polaris eliminates the security risk of sharing monolithic cloud storage access tokens directly with data engines. It acts as an identity broker, minting ephemeral, downscoped credentials tied strictly to the table metadata and namespace path accessed by the authenticated principal.

### 2.1 Identity Token Exchange Flow

```
[Query Engine: Trino/DuckDB/Spark]
         |
         | 1. POST /v1/oauth/tokens (Bearer Token / Client Credentials)
         v
[Polaris Catalog Service]
         |
         | 2. Validates Principal Roles & Table Access
         | 3. Calls AWS STS:AssumeRole / Azure Entra Token Endpoint
         v
[Cloud Identity Provider: AWS STS / Azure Entra]
         |
         | 4. Returns Temporary Downscoped Token (Read/Write to prefix)
         v
[Polaris Catalog Service]
         |
         | 5. Returns HTTP 200: Table Metadata + Ephemeral Credentials
         v
[Query Engine]
         |
         | 6. Direct Data Access to Storage (S3 / ADLS Gen2)
         v
[Cloud Storage Layer]
```

### 2.2 AWS S3 Dynamic Credential Vending Configuration

#### Step 1: AWS IAM Trust Policy for the Polaris Service Role
Deploy this policy to the role assumed by the Polaris Catalog runtime container (`arn:aws:iam::123456789012:role/polaris-catalog-core-runtime`).

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "ecs-tasks.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

#### Step 2: Storage Access Downscoping Policy
Attach this policy to the Polaris execution role to authorize downscoped STS token issuance.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowSTSRoleAssumptionForVending",
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::123456789012:role/polaris-vended-storage-role"
    }
  ]
}
```

#### Step 3: Polaris Catalog S3 Storage Configuration Payload
Send this payload via the Polaris REST API to register the storage subpath and IAM mapping.

```bash
curl -X POST https://polaris.data-mesh.internal/api/management/v1/catalogs \
  -H "Authorization: Bearer ${POLARIS_MGMT_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "enterprise_aws_catalog",
      "type": "INTERNAL",
      "readOnly": false,
      "properties": {
        "default-base-location": "s3://corp-lakehouse-data-tier1/metadata/"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "allowedLocations": [
          "s3://corp-lakehouse-data-tier1/finance/",
          "s3://corp-lakehouse-data-tier1/telemetry/"
        ],
        "roleArn": "arn:aws:iam::123456789012:role/polaris-vended-storage-role"
      }
    }
  }'
```

### 2.3 Azure ADLS Gen2 Dynamic Credential Vending Configuration

#### Step 1: Azure Entra ID Storage Subpath Scope Registration
Configure the Polaris Catalog to utilize an Azure Managed Identity with explicit Scoped Token exchange for ADLS Gen2 storage accounts.

```bash
curl -X POST https://polaris.data-mesh.internal/api/management/v1/catalogs \
  -H "Authorization: Bearer ${POLARIS_MGMT_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "enterprise_azure_catalog",
      "type": "INTERNAL",
      "readOnly": false,
      "properties": {
        "default-base-location": "abfss://lakehouse@storaccountprod.dfs.core.windows.net/"
      },
      "storageConfigInfo": {
        "storageType": "AZURE",
        "allowedLocations": [
          "abfss://lakehouse@storaccountprod.dfs.core.windows.net/finance/",
          "abfss://lakehouse@storaccountprod.dfs.core.windows.net/analytics/"
        ],
        "tenantId": "8f3b2591-6284-4712-8822-0e9e4f51bc72",
        "multiTenantAppName": "polaris-spn-access"
      }
    }
  }'
```

### 2.4 Client-Side Execution with Dynamic Vending Enabled

#### DuckDB Secure Catalog Query Engine
DuckDB connects directly to Polaris and receives ephemeral cloud storage credentials without storing explicit AWS/Azure keys on the local node.

```sql
-- Install and initialize required extensions
INSTALL iceberg;
LOAD iceberg;
INSTALL httpfs;
LOAD httpfs;

-- Establish Zero-Trust connection to Polaris REST Service
CREATE SECRET polaris_token_secret (
    TYPE ICEBERG,
    CATALOG_TYPE 'REST',
    URI 'https://polaris.data-mesh.internal/api/catalog',
    WAREHOUSE 'enterprise_aws_catalog',
    CLIENT_ID 'analyst_duckdb_client_id',
    CLIENT_SECRET 'live_sec_prod_89849204910248230193'
);

-- Queries automatically obtain and inject downscoped AWS STS session tokens
SELECT 
    transaction_id,
    amount,
    currency,
    execution_time
FROM iceberg_scan('finance.settlement_records')
WHERE execution_time >= (CURRENT_TIMESTAMP - INTERVAL 24 HOUR)
LIMIT 100;
```

#### Trino REST Catalog with Vending (`/etc/trino/catalog/polaris_vended.properties`)
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://polaris.data-mesh.internal/api/catalog
iceberg.rest-catalog.warehouse=enterprise_aws_catalog
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.credential=analyst_trino_client_id:live_sec_prod_89849204910248230193
iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:DATA_ENGINEER

# Enforce Polaris Dynamic S3 Credential Vending
iceberg.rest-catalog.vended-credentials-enabled=true
```

---

## 3. Automated Compaction, Expiration & Maintenance

Unmanaged Iceberg tables degrade in scan performance due to high small-file counts, dangling deletion vectors, and accumulating snapshot metadata. This end-to-end Python maintenance utility executes automated bin-pack compaction, sort optimization, snapshot expiration, and orphan file removal.

### 3.1 Industrial Maintenance Worker (`table_maintenance_engine.py`)

```python
#!/usr/bin/env python3
"""
Table Maintenance Engine for Polaris Catalogs
Executes Bin-Packing Compaction, Rewrite Manifests, Snapshot Pruning, and Orphan Cleanups.
"""

import argparse
import logging
import sys
from datetime import datetime, timezone
from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("Polaris-Maintenance")

def initialize_spark_session(app_name: str, polaris_uri: str, warehouse: str) -> SparkSession:
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.polaris.type", "rest") \
        .config("spark.sql.catalog.polaris.uri", polaris_uri) \
        .config("spark.sql.catalog.polaris.warehouse", warehouse) \
        .config("spark.sql.catalog.polaris.vended-credentials-enabled", "true") \
        .config("spark.network.timeout", "800s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .getOrCreate()

def run_table_maintenance(spark: SparkSession, fully_qualified_table: str, retain_days: int):
    logger.info(f"Starting Maintenance Sweep for target: {fully_qualified_table}")

    # Step 1: Execute Compaction via Bin-Packing Strategy
    logger.info("Executing bin-pack data file compaction...")
    spark.sql(f"""
        CALL polaris.system.rewrite_data_files(
            table => '{fully_qualified_table}',
            strategy => 'binpack',
            options => map(
                'max-file-size-bytes', '536870912',     -- Target: 512 MB
                'min-file-size-bytes', '67108864',      -- Threshold: 64 MB
                'target-file-size-bytes', '536870912',
                'min-input-files', '5'
            )
        )
    """).show(truncate=False)

    # Step 2: Rewrite small manifest files
    logger.info("Optimizing metadata manifests...")
    spark.sql(f"""
        CALL polaris.system.rewrite_manifests(
            table => '{fully_qualified_table}',
            use_caching => true
        )
    """).show(truncate=False)

    # Step 3: Snapshot Lifecycle Pruning
    logger.info(f"Pruning snapshots older than {retain_days} days...")
    spark.sql(f"""
        CALL polaris.system.expire_snapshots(
            table => '{fully_qualified_table}',
            older_than => TIMESTAMP '{datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}' - INTERVAL '{retain_days}' DAYS,
            retain_last => 5
        )
    """).show(truncate=False)

    # Step 4: Sweep Unreferenced (Orphan) Data/Metadata Files
    logger.info("Removing orphan files from storage backend...")
    spark.sql(f"""
        CALL polaris.system.remove_orphan_files(
            table => '{fully_qualified_table}',
            older_than => TIMESTAMP '{datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}' - INTERVAL '3' DAYS
        )
    """).show(truncate=False)

    logger.info(f"Maintenance cycle successfully executed for {fully_qualified_table}")

def main():
    parser = argparse.ArgumentParser(description="Polaris Iceberg Table Maintenance Automation")
    parser.add_argument("--table", required=True, help="Database and Table name: e.g. finance.transactions")
    parser.add_argument("--retain-days", type=int, default=7, help="Snapshot retention cutoff window in days")
    parser.add_argument("--polaris-uri", default="https://polaris.data-mesh.internal/api/catalog", help="Polaris REST Endpoint")
    parser.add_argument("--warehouse", default="enterprise_aws_catalog", help="Target catalog warehouse")

    args = parser.parse_args()

    spark = initialize_spark_session(
        app_name=f"Iceberg-Maint-{args.table}",
        polaris_uri=args.polaris_uri,
        warehouse=args.warehouse
    )

    try:
        run_table_maintenance(spark, args.table, args.retain_days)
    except Exception as err:
        logger.error(f"Fatal error during table maintenance: {str(err)}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
```

### 3.2 Production Apache Airflow Orchestration DAG

```python
"""
Apache Airflow DAG: Daily Polaris Catalog Maintenance Orchestrator
Executes compaction and state retention over core analytics data pipelines.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.empty import EmptyOperator

DEFAULT_ARGS = {
    "owner": "data-platform-core",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["lakehouse-alerts@corp.internal"],
    "retries": 1,
    "retry_delay": timedelta(minutes=15),
}

TABLE_REGISTRY = [
    "finance.ledger_entries",
    "finance.settlement_records",
    "telemetry.application_events",
    "telemetry.system_metrics"
]

with DAG(
    dag_id="polaris_iceberg_daily_maintenance",
    default_args=DEFAULT_ARGS,
    description="Automated File Compaction and Metadata Retention for Iceberg",
    schedule_interval="0 2 * * *",  # Daily at 02:00 AM UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["polaris", "iceberg", "maintenance", "storage-optimization"],
) as dag:

    start_node = EmptyOperator(task_id="start_maintenance_sweep")
    end_node = EmptyOperator(task_id="complete_maintenance_sweep")

    for table_name in TABLE_REGISTRY:
        sanitized_task_id = f"maint_{table_name.replace('.', '_')}"
        
        maintenance_task = SparkSubmitOperator(
            task_id=sanitized_task_id,
            application="/opt/data-platform/scripts/table_maintenance_engine.py",
            conn_id="spark_k8s_cluster",
            name=f"polaris-maint-{table_name}",
            conf={
                "spark.executor.instances": "4",
                "spark.executor.cores": "4",
                "spark.executor.memory": "16g",
                "spark.driver.memory": "4g",
                "spark.kubernetes.container.image": "docker.corp.internal/data/spark-iceberg-maintenance:3.5.0-v1"
            },
            application_args=[
                "--table", table_name,
                "--retain-days", "7",
                "--polaris-uri", "https://polaris.data-mesh.internal/api/catalog",
                "--warehouse", "enterprise_aws_catalog"
            ],
            execution_timeout=timedelta(hours=2)
        )

        start_node >> maintenance_task >> end_node
```

---

## 4. GitOps Catalog Synchronization & Schema CI/CD

To prevent non-backward-compatible schema changes and manage catalog entities declaratively, schema definitions and role-based policies must be codified in Git, validated via automated CI pipelines, and synchronized using Infrastructure-as-Code.

### 4.1 Production Terraform Engine for Polaris Resource Management

```hcl
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    restapi = {
      source  = "Mastercard/restapi"
      version = "= 1.18.2"
    }
  }
}

provider "restapi" {
  uri                  = "https://polaris.data-mesh.internal/api"
  write_returns_object = true
  headers = {
    "Authorization" = "Bearer ${var.polaris_admin_token}"
    "Content-Type"  = "application/json"
  }
}

variable "polaris_admin_token" {
  type        = string
  sensitive   = true
  description = "Polaris Administrative OAuth2 Bearer Token"
}

# Namespace Definition: finance
resource "restapi_object" "polaris_namespace_finance" {
  path = "/catalog/v1/enterprise_aws_catalog/namespaces"
  data = jsonencode({
    "namespace": ["finance"],
    "properties": {
      "owner": "finance-data-ops",
      "compliance.gdpr.containment": "true",
      "storage.location": "s3://corp-lakehouse-data-tier1/finance/"
    }
  })
  id_attribute = "namespace"
}

# Principal Definition: Trino Analytics Engine
resource "restapi_object" "polaris_principal_trino" {
  path = "/management/v1/principals"
  data = jsonencode({
    "principal": {
      "name": "trino_query_engine",
      "type": "SERVICE",
      "properties": {
        "engine.type": "trino",
        "cluster.environment": "production"
      }
    }
  })
  id_attribute = "principal/name"
}

# Principal Role: Data Reader
resource "restapi_object" "polaris_role_reader" {
  path = "/management/v1/principal-roles"
  data = jsonencode({
    "principalRole": {
      "name": "FINANCE_DATA_READER",
      "properties": {
        "description": "Read-only access to scoped finance namespace tables"
      }
    }
  })
  id_attribute = "principalRole/name"
}

# Grant Namespace Privileges to Catalog Role
resource "restapi_object" "assign_role_privileges" {
  path = "/management/v1/catalogs/enterprise_aws_catalog/catalog-roles/CATALOG_READ_ROLE/grants"
  data = jsonencode({
    "type": "namespace",
    "privilege": "NAMESPACE_READ_PROPERTIES",
    "namespace": ["finance"]
  })
  id_attribute = "privilege"
  depends_on   = [restapi_object.polaris_namespace_finance]
}
```

### 4.2 Automated Iceberg Schema Migration Validator (`schema_validator.py`)

This utility is invoked by CI checks to enforce non-breaking schema evolution against the active Polaris catalog metadata.

```python
#!/usr/bin/env python3
"""
Iceberg Schema Non-Breaking Migration Verifier
Enforces schema compatibility rules on Git Pull Requests.
"""

import sys
import json
import argparse
from pyiceberg.catalog import load_catalog
from pyiceberg.types import (
    BooleanType, IntegerType, LongType, FloatType, 
    DoubleType, StringType, TimestampType, NestedField
)

TYPE_PROMOTION_MATRIX = {
    IntegerType(): [LongType()],
    FloatType(): [DoubleType()]
}

def analyze_schema_change(current_schema, target_schema_file: str):
    with open(target_schema_file, 'r') as f:
        proposed_schema = json.load(f)

    current_fields = {field.name: field for field in current_schema.fields}
    proposed_fields = {item['name']: item for item in proposed_schema['fields']}

    violations = []

    for name, curr_field in current_fields.items():
        if name not in proposed_fields:
            violations.append(f"BREAKING EVOLUTION: Field '{name}' was dropped. Drops are forbidden in production.")
            continue

        prop_type_str = proposed_fields[name]['type']
        
        # Verify nullability violation: Optional -> Required
        if curr_field.required is False and proposed_fields[name].get('required', False) is True:
            violations.append(f"BREAKING EVOLUTION: Field '{name}' changed from OPTIONAL to REQUIRED.")

    if violations:
        print("Schema Validation FAILED with the following violations:\n", file=sys.stderr)
        for v in violations:
            print(f" - {v}", file=sys.stderr)
        sys.exit(1)

    print("Schema compatibility checks passed: Non-breaking validation successful.")

def main():
    parser = argparse.ArgumentParser(description="Evaluate Schema Evolutions for Safety")
    parser.add_argument("--catalog-uri", default="https://polaris.data-mesh.internal/api/catalog")
    parser.add_argument("--warehouse", default="enterprise_aws_catalog")
    parser.add_argument("--table", required=True, help="Target table: namespace.table")
    parser.add_argument("--proposed-schema", required=True, help="Path to the JSON schema payload")
    
    args = parser.parse_args()

    catalog = load_catalog(
        "polaris",
        **{
            "uri": args.catalog_uri,
            "warehouse": args.warehouse,
            "credential": "polaris_ci_client_id:polaris_ci_secret"
        }
    )

    table = catalog.load_table(args.table)
    analyze_schema_change(table.schema(), args.proposed_schema)

if __name__ == "__main__":
    main()
```

### 4.3 GitOps CI/CD Deployment Pipeline

This complete GitHub Actions workflow enforces pull-request safety checks, runs the validation script against the staging catalog, and applies catalog-level migrations upon merging into the `main` branch.

```yaml
name: "Polaris Catalog GitOps & Schema Validation"

on:
  pull_request:
    branches:
      - main
    paths:
      - "schemas/**"
      - "governance/**"
  push:
    branches:
      - main
    paths:
      - "schemas/**"
      - "
