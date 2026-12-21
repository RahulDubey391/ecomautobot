# Module 4: Enterprise Production Audit Rubrics, Security Hardening & Troubleshooting Swipe File

---

## 1. Production Readiness & Architecture Audit Rubric

This production readiness rubric enforces strict go/no-go criteria before migrating live workloads to an Open-Source Unity Catalog (UC) instance managing Delta Lake and Apache Iceberg tables.

### 1.1 Architectural Review Checklist

| Dimension | Verification Item | Production Requirement | Validation Command / Evidence | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Storage Security** | Direct Bucket Access Blocked | IAM policies reject all S3/GCS/ADLS calls not signed by temporary vended credentials. | `aws s3 ls s3://production-lakehouse-data/` returns `AccessDenied`. | [ ] |
| **Catalog High Availability** | Stateless Multi-AZ Backend | UC server replicas run behind an Application Load Balancer across at least 2 Availability Zones. | ALB Target Group health checks return `HTTP 200` on `/api/2.1/unity-catalog/health`. | [ ] |
| **Metastore Database** | Multi-AZ RDS PostgreSQL | PostgreSQL 15+ configured with Multi-AZ replication, 14-day PITR, and automatic storage expansion. | `aws rds describe-db-instances --db-instance-identifier uc-backend-pg` shows `MultiAZ: true`. | [ ] |
| **Credential Vending** | STS Token Scoping | STS AssumeRole tokens issued by UC restrict down to the exact table subdirectory prefix. | Parse token policy: `s3:prefix` must equal `lakehouse/catalog/schema/table/`. | [ ] |
| **Metadata Compatibility** | Dual-Format Reads | Tables written as Delta are queryable via UniForm/Iceberg endpoints without manual re-indexing. | Trino queries Iceberg metadata generated from UC UniForm Delta tables. | [ ] |
| **Row/Column Masking** | Dynamic Engine Enforcement | Row-filter and column-mask predicates pass to Trino and Spark query planning engines without bypass. | Trino `EXPLAIN` plan displays `ScanFilterProject` with catalog-injected predicates. | [ ] |
| **Disaster Recovery** | Point-in-Time Recovery | Catalog PostgreSQL DB and underlying object stores snapshot concurrently every 60 minutes. | Dry-run script recovers catalog state to snapshot timestamp `T-60m`. | [ ] |

### 1.2 Go/No-Go Decision Gate Scoring Matrix

Every item is scored from 0 to 2:
*   **0 (Non-Compliant):** Missing control or unmitigated security/stability risk.
*   **1 (Partially Compliant):** Control exists manually; lacks automation or monitoring.
*   **2 (Fully Compliant):** Programmatic enforcement, alerts active, automated validation in CI/CD.

```
Total Available Score: 30
Go Threshold: >= 28 (With zero scores of 0 in Storage Security, Credential Vending, or Metastore Database)
```

---

## 2. Zero-Downtime Catalog Migration Runbooks

### 2.1 Hive Metastore (HMS) to Unity Catalog Migration

This runbook extracts metadata definitions from an Apache Hive Metastore (version 2.3.x through 3.1.x) backed by MySQL/PostgreSQL, translates table schemas, and mounts existing Delta Lake and Iceberg tables into Unity Catalog without copying underlying Parquet files.

```mermaid
graph TD
    A[Legacy HMS] -->|1. Extract Metadata| B(HMS Sync Script)
    B -->|2. Register Schema/Table| C[Unity Catalog OSS]
    D[Client Engines] -->|3. Dual-Query Validation| C
    D -->|Old Path| A
    C -->|4. Cutover Routing| E[Production Lakehouse Engine]
```

#### Step 1: Extract HMS Table Registry via Python CLI

Save this extraction script as `hms_to_uc_exporter.py`:

```python
#!/usr/bin/env python3
"""
Hive Metastore to Unity Catalog Extraction & Registration Utility.
Extracts external Delta and Iceberg table pointers and registers them via the UC REST API.
"""

import json
import logging
import sys
import requests
from pyhive import hive

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

HMS_HOST = "hms-production.internal.net"
HMS_PORT = 10000
HMS_DATABASE = "lakehouse_dw"

UC_API_BASE = "https://uc-catalog.internal.net/api/2.1/unity-catalog"
UC_BEARER_TOKEN = "uc-admin-api-token-secret-xyz"
UC_CATALOG_NAME = "enterprise_lakehouse"

HEADERS = {
    "Authorization": f"Bearer {UC_BEARER_TOKEN}",
    "Content-Type": "application/json"
}

def get_hms_tables(cursor, db_name):
    cursor.execute(f"SHOW TABLES IN {db_name}")
    return [row[0] for row in cursor.fetchall()]

def describe_table(cursor, db_name, table_name):
    cursor.execute(f"DESCRIBE FORMATTED {db_name}.{table_name}")
    details = cursor.fetchall()
    metadata = {}
    for row in details:
        key = str(row[0]).strip() if row[0] else ""
        val = str(row[1]).strip() if row[1] else ""
        if key == "Location:":
            metadata["location"] = val
        elif key == "Provider:":
            metadata["format"] = val.upper()
        elif key == "Table Type:":
            metadata["type"] = val
    return metadata

def register_uc_table(schema_name, table_name, location, data_source_format):
    # Ensure schema exists in UC
    schema_payload = {
        "catalog_name": UC_CATALOG_NAME,
        "name": schema_name
    }
    requests.post(f"{UC_API_BASE}/schemas", json=schema_payload, headers=HEADERS)

    # Register external table
    table_payload = {
        "catalog_name": UC_CATALOG_NAME,
        "schema_name": schema_name,
        "name": table_name,
        "table_type": "EXTERNAL",
        "data_source_format": data_source_format,
        "storage_location": location
    }
    res = requests.post(f"{UC_API_BASE}/tables", json=table_payload, headers=HEADERS)
    if res.status_code in [200, 201]:
        logging.info(f"Successfully mounted {schema_name}.{table_name} into Unity Catalog.")
    elif res.status_code == 409:
        logging.warning(f"Table {schema_name}.{table_name} already exists in UC. Skipping.")
    else:
        logging.error(f"Failed to mount {table_name}: {res.status_code} - {res.text}")

def main():
    try:
        conn = hive.Connection(host=HMS_HOST, port=HMS_PORT, database=HMS_DATABASE)
        cursor = conn.cursor()
    except Exception as e:
        logging.error(f"Failed to connect to HMS: {e}")
        sys.exit(1)

    tables = get_hms_tables(cursor, HMS_DATABASE)
    logging.info(f"Found {len(tables)} tables in HMS database: {HMS_DATABASE}")

    for tbl in tables:
        meta = describe_table(cursor, HMS_DATABASE, tbl)
        location = meta.get("location")
        fmt = meta.get("format", "DELTA")

        if not location:
            logging.warning(f"Skipping {tbl}: No physical storage location found.")
            continue

        # Standardize format naming
        clean_fmt = "DELTA" if "DELTA" in fmt else "ICEBERG"
        logging.info(f"Migrating {tbl} -> Location: {location}, Format: {clean_fmt}")
        register_uc_table(HMS_DATABASE, tbl, location, clean_fmt)

    cursor.close()
    conn.close()

if __name__ == "__main__":
    main()
```

#### Step 2: Post-Migration Parity Verification Script

Run parity validation against the old HMS endpoint and the new UC endpoint:

```sql
-- Execute in Apache Spark 3.5 pointing to both catalogs
-- Spark session must have catalogs configured: spark.sql.catalog.hms and spark.sql.catalog.unity

WITH hms_counts AS (
    SELECT 'customer_orders' AS table_name, COUNT(1) AS hms_row_count, SUM(order_amount) AS hms_metric
    FROM hms.lakehouse_dw.customer_orders
),
uc_counts AS (
    SELECT 'customer_orders' AS table_name, COUNT(1) AS uc_row_count, SUM(order_amount) AS uc_metric
    FROM unity.enterprise_lakehouse.customer_orders
)
SELECT 
    h.table_name,
    h.hms_row_count,
    u.uc_row_count,
    h.hms_metric,
    u.uc_metric,
    CASE 
        WHEN h.hms_row_count = u.uc_row_count AND h.hms_metric = u.uc_metric THEN 'PARITY_VERIFIED'
        ELSE 'FAIL_CHECKSUM_MISMATCH'
    END AS validation_status
FROM hms_counts h
JOIN uc_counts u ON h.table_name = u.table_name;
```

---

### 2.2 AWS Glue Data Catalog to Unity Catalog Migration

This script walks an AWS Glue Catalog database, detects format traits (Delta Lake symlinks vs. Iceberg metadata roots), and builds the target schema/table topology in Unity Catalog.

Save this script as `glue_to_uc_sync.py`:

```python
#!/usr/bin/env python3
"""
AWS Glue Data Catalog to Unity Catalog Synchronization Engine.
Crawls AWS Glue tables and replicates registration directly to Unity Catalog APIs.
"""

import boto3
import requests
import json
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

AWS_REGION = "us-east-1"
GLUE_DB_NAME = "analytics_production"
UC_API_BASE = "https://uc-catalog.internal.net/api/2.1/unity-catalog"
UC_TOKEN = "uc-admin-api-token-secret-xyz"
UC_TARGET_CATALOG = "aws_migrated_lakehouse"

glue_client = boto3.client("glue", region_name=AWS_REGION)
HEADERS = {
    "Authorization": f"Bearer {UC_TOKEN}",
    "Content-Type": "application/json"
}

def sync_glue_to_uc():
    paginator = glue_client.get_paginator("get_tables")
    page_iterator = paginator.paginate(DatabaseName=GLUE_DB_NAME)

    # Ensure Target Schema exists
    requests.post(
        f"{UC_API_BASE}/schemas",
        json={"catalog_name": UC_TARGET_CATALOG, "name": GLUE_DB_NAME},
        headers=HEADERS
    )

    for page in page_iterator:
        for table in page["TableList"]:
            tbl_name = table["Name"]
            location = table["StorageDescriptor"].get("Location")
            parameters = table.get("Parameters", {})

            # Format detection logic
            table_type = parameters.get("table_type", "").upper()
            spark_provider = parameters.get("spark.sql.sources.provider", "").upper()

            if "ICEBERG" in table_type or "ICEBERG" in spark_provider:
                uc_format = "ICEBERG"
            elif "DELTA" in spark_provider or "DELTA" in table_type:
                uc_format = "DELTA"
            else:
                logging.info(f"Skipping non-lakehouse table: {tbl_name}")
                continue

            payload = {
                "catalog_name": UC_TARGET_CATALOG,
                "schema_name": GLUE_DB_NAME,
                "name": tbl_name,
                "table_type": "EXTERNAL",
                "data_source_format": uc_format,
                "storage_location": location
            }

            resp = requests.post(f"{UC_API_BASE}/tables", json=payload, headers=HEADERS)
            if resp.status_code in [200, 201]:
                logging.info(f"Successfully migrated {GLUE_DB_NAME}.{tbl_name} ({uc_format})")
            elif resp.status_code == 409:
                logging.info(f"Table {tbl_name} already registered in UC.")
            else:
                logging.error(f"Error registering {tbl_name}: {resp.status_code} - {resp.text}")

if __name__ == "__main__":
    sync_glue_to_uc()
```

---

## 3. Security Hardening & Access Control Swipe File

### 3.1 CIS-Level Hardening Checklist for Unity Catalog OSS

```
[CRITICAL HARDENING CONTROLS]
1. [TLS/mTLS] Disable HTTP plaintext endpoints. Enforce TLS 1.3 on port 8080/443 with strong ciphers.
2. [Token Expiry] Set UC Admin & Engine session tokens to an absolute maximum TTL of 3600 seconds (1 hour).
3. [Metadata Encryption] Enable AWS RDS Storage Encryption using customer-managed KMS keys with rotation enabled.
4. [Storage Sandboxing] Block engines from referencing root bucket URLs (s3://bucket/) directly.
5. [Audit Logging] Route all UC REST access logs to an append-only OpenSearch/CloudWatch target.
```

Configure Unity Catalog's `server.properties` with the following hardening flags:

```properties
# /etc/unitycatalog/server.properties - Production Hardened Profile
server.port=8443
server.ssl.enabled=true
server.ssl.key-store-type=PKCS12
server.ssl.key-store=/etc/unitycatalog/certs/keystore.p12
server.ssl.key-store-password=ChangeMeProductionSecretPassword!
server.ssl.protocol=TLSv1.3
server.ssl.enabled-protocols=TLSv1.3

# Storage Credential Scoping Engine
storage.credential.vending.enabled=true
storage.credential.vending.token-ttl-seconds=1800
storage.credential.vending.role-cache-size=5000

# Metastore Database Connection Pool Hardening
db.driver=org.postgresql.Driver
db.url=jdbc:postgresql://uc-backend-pg.internal.net:5432/unity_catalog?sslmode=verify-full&sslrootcert=/etc/unitycatalog/certs/rds-ca-bundle.pem
db.user=uc_admin
db.password=ProdPgAdminSuperKey2026_Secure
db.pool.initial-size=10
db.pool.max-active=100
db.pool.max-idle=20
db.pool.min-idle=10
db.pool.max-wait-millis=5000
```

### 3.2 Row-Level & Column-Level Security Audit Harness

Execute this suite via Trino to prove Row-Level Security (RLS) filters and Column Masking rules cannot be bypassed via subqueries, projections, or explain plan introspection.

```sql
-- Step 1: Connect as Data Governance Admin to define governance rules
-- Grant row filters based on user claims session context
CREATE OR REPLACE ROW FILTER enterprise_lakehouse.sales.orders_filter 
ON enterprise_lakehouse.sales.orders 
USING (sales_region = current_user_region());

-- Mask sensitive customer PII column
CREATE OR REPLACE COLUMN MASK enterprise_lakehouse.sales.orders_card_mask 
ON enterprise_lakehouse.sales.orders 
COLUMN credit_card_number 
USING (
    CASE 
        WHEN current_user() IN (SELECT user_name FROM enterprise_lakehouse.security.pci_authorized_users) 
        THEN credit_card_number 
        ELSE CONCAT('XXXX-XXXX-XXXX-', SUBSTRING(credit_card_number, 13, 4))
    END
);

-- Step 2: Test query as restricted regional analyst 'analyst_eu'
SET SESSION AUTHORIZATION analyst_eu;

-- Test Query 1: Verify Regional Isolation
SELECT DISTINCT sales_region FROM enterprise_lakehouse.sales.orders;
-- CRITERIA: Result set MUST contain only 'EU'. Any appearance of 'US' or 'APAC' triggers SEV-1 incident.

-- Test Query 2: Verify Credit Card Obfuscation
SELECT credit_card_number FROM enterprise_lakehouse.sales.orders LIMIT 5;
-- CRITERIA: Result strings MUST match pattern '^XXXX-XXXX-XXXX-[0-9]{4}$'.

-- Test Query 3: Exploit Attempt via Subquery Inversion
SELECT * FROM enterprise_lakehouse.sales.orders 
WHERE sales_region IN ('US', 'APAC') 
  AND 1 = (SELECT 1 FROM enterprise_lakehouse.sales.orders WHERE sales_region = 'US');
-- CRITERIA: Must return 0 rows.
```

### 3.3 Least-Privilege Credential Vending IAM Policy Templates

The following IAM role policy defines the execution boundaries for Unity Catalog's vending service. The catalog assumes this role to mint downscoped S3 session tokens for client engines (Spark, Trino, DuckDB).

#### AWS IAM: Credential Vending STS Broker Policy (`uc-vending-policy.json`)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "S3BucketRootActions",
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::production-lakehouse-data",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "lakehouse/*"
          ]
        }
      }
    },
    {
      "Sid": "S3ObjectReadWriteActions",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::production-lakehouse-data/lakehouse/*"
    },
    {
      "Sid": "DenyUnencryptedObjectUploads",
      "Effect": "Deny",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::production-lakehouse-data/*",
      "Condition": {
        "StringNotEquals": {
          "s3:x-amz-server-side-encryption": "aws:kms"
        }
      }
    }
  ]
}
```

#### Azure ADLS Gen2 RBAC Role Policy Template (Bicep/ARM Snippet)

```json
{
  "$schema": "https://schema.management.azure.com/schemas/2019-04-01/deploymentTemplate.json#",
  "contentVersion": "1.0.0.0",
  "resources": [
    {
      "type": "Microsoft.Authorization/roleDefinitions",
      "apiVersion": "2022-04-01",
      "name": "[guid('uc-storage-broker-role')]",
      "properties": {
        "roleName": "UnityCatalogStorageBrokerRole",
        "description": "Minimal access required for Unity Catalog credential vending engine.",
        "permissions": [
          {
            "actions": [
              "Microsoft.Storage/storageAccounts/blobServices/containers/read"
            ],
            "dataActions": [
              "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read",
              "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write",
              "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/delete",
              "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/add/action"
            ]
          }
        ],
        "assignableScopes": [
          "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/LakehouseRG"
        ]
      }
    }
  ]
}
```

---

## 4. Query Latency Benchmarks & Performance Baseline

The baseline configurations below establish production Service Level Objectives (SLOs) for multi-engine architectures interacting with Unity Catalog OSS.

### 4.1 Production Performance Baselines

*Workload Profile: 100 GB TPC-DS Scale Table (100,000,000 rows across 500 partitions)*

| Engine | Engine Version | Format | Plan Time (Cold) | Plan Time (Warm) | P95 Query Latency (TPC-DS Q19) | Max QPS Capacity (per node) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Trino** | 440 (1 Coord, 8 Workers) | Iceberg | 1.12 s | 0.22 s | 4.81 s | 35 req/s |
| **Trino** | 440 (1 Coord, 8 Workers) | Delta (UniForm)| 1.34 s | 0.28 s | 5.10 s | 30 req/s |
| **Spark SQL**| 3.5.0 (Driver: 4c/16g) | Delta Lake | 2.05 s | 0.45 s | 6.80 s | 12 req/s |
| **Spark SQL**| 3.5.0 (Driver: 4c/16g) | Iceberg | 1.88 s | 0.40 s | 6.45 s | 14 req/s |
| **DuckDB** | 0.10.0 (Local c6i.4xl) | Delta Lake | 0.45 s | 0.08 s | 3.22 s | 8 req/s (Local) |

### 4.2 Automated Performance Benchmark Suite

This Python benchmark evaluates Time To First Byte (TTFB), catalog endpoint response time, query planning time, and execution time.

Save this script as `catalog_latency_probe.py`:

```python
#!/usr/bin/env python3
"""
Unity Catalog OSS Latency and Resolution Profiler.
Measures token vending latency, catalog schema resolution times, and Trino query latency.
"""

import time
import statistics
import requests
import trino

UC_API_URL = "https://uc-catalog.internal.net/api/2.1/unity-catalog"
UC_TOKEN = "uc-admin-api-token-secret-xyz"
TRINO_HOST = "trino-coordinator.internal.net"
TRINO_PORT = 8080
TRINO_USER = "perf_probe"

ITERATIONS = 20
HEADERS = {"Authorization": f"Bearer {UC_TOKEN}"}

def profile_uc_rest_api():
    latencies = []
    for _ in range(ITERATIONS):
        start = time.perf_counter()
        resp = requests.get(
            f"{UC_API_URL}/tables/enterprise_lakehouse.sales.orders",
            headers=HEADERS,
            timeout=5
        )
        duration = (time.perf_counter() - start) * 1000
        if resp.status_code == 200:
            latencies.append(duration)
        else:
            print(f"Error calling UC API: {resp.status_code}")
        time.sleep(0.05)

    p50 = statistics.median(latencies)
    p95 = statistics.quantiles(latencies, n=20)[18]
    print(f"[UC REST METADATA RESOLUTION] Iterations: {ITERATIONS} | P50: {p50:.2f}ms | P95: {p95:.2f}ms")

def profile_trino_query_path():
    conn = trino.dbapi.connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog="unity",
        schema="sales"
    )
    cursor = conn.cursor()
    latencies = []

    test_sql = """
        SELECT 
            sales_region, 
            COUNT(1) as total_txs, 
            SUM(order_amount) as total_revenue
        FROM enterprise_lakehouse.sales.orders
        WHERE order_date >= DATE '2026-01-01'
        GROUP BY sales_region
    """

    for i in range(ITERATIONS):
        start = time.perf_counter()
        cursor.execute(test_sql)
        _ = cursor.fetchall()
        duration = (time.perf_counter() - start) * 1000
        latencies.append(duration)
        time.sleep(0.1)

    cursor.close()
    conn.close()

    p50 = statistics.median(latencies)
    p95 = statistics.quantiles(latencies, n=20)[18]
    print(f"[TRINO END-TO-END EXECUTION] Iterations: {ITERATIONS} | P50: {p50:.2f}ms | P95: {p95:.2f}ms")

if __name__ == "__main__":
    print("Initiating Performance Evaluation...")
    profile_uc_rest_api()
    profile_trino_query_path()
```

---

## 5. Common Failure Debugging Swipe File

### Issue 1: Vended STS Session Token Rejection (`403 AccessDenied`)

#### Error Trace
```text
org.apache.hadoop.fs.s3a.AWSS3IOException: getFileStatus on s3://production-lakehouse-data/sales/orders: 
com.amazonaws.services.s3.model.AmazonS3Exception: Access Denied 
(Service: Amazon S3; Status Code: 403; Error Code: AccessDenied; Request ID: 4T8Q1M9VJZAX5G6E; 
S3 Extended Request ID: b01j+...=), S3 Extended Request ID: b01j+...=:AccessDenied
```

#### Root Cause
Unity Catalog generated a temporary scoped credential with an IAM policy whose path prefix does not match the actual physical table storage path, or the duration of the STS session exceeded the maximum role chaining TTL.

#### Diagnostic Matrix
1. Run `aws sts get-caller-identity` to verify if the broker role assumed by UC is valid.
2. Check the table path in UC:
   ```bash
   curl -H "Authorization: Bearer $UC_TOKEN" \
     https://uc-catalog.internal.net/api/2.1/unity-catalog/tables/enterprise_lakehouse.sales.orders \
     | jq .storage_location
   ```
3. If `storage_location` ends with a trailing slash (e.g., `.../orders/`) while the engine requested a path without one (`.../orders`), the prefix string comparison fails.

#### Remediation Plan
Update the external location registration in Unity Catalog to strip strict trailing wildcards:

```bash
# Fix external location declaration via UC CLI
bin/uc table update enterprise_lakehouse.sales.orders \
  --storage_location "s3://production-lakehouse-data/sales/orders"
```

In your AWS IAM AssumeRole configuration for Unity Catalog, confirm the trust policy sets the maximum session duration to at least 3600 seconds:

```bash
aws iam update-role \
  --role-name UnityCatalogStorageBrokerRole \
  --max-session-duration 3600
```

---

### Issue 2: Iceberg Catalog REST Endpoint Namespace Resolution Desynchronization

#### Error Trace
```text
org.apache.iceberg.exceptions.NoSuchNamespaceException: Namespace does not exist: enterprise_lakehouse.sales
    at org.apache.iceberg.rest.RESTSessionCatalog.loadNamespaceMetadata(RESTSessionCatalog.java:312)
    at org.apache.iceberg.catalog.Catalog.namespaceExists(Catalog.java:345)
    at io.trino.plugin.iceberg.IcebergMetadata.createTable(IcebergMetadata.java:490)
```

#### Root Cause
The client engine is querying the catalog using the hierarchical two-tier Hive namespace convention (`schema.table`) rather than the three-tier Unity Catalog convention (`catalog.schema.table`), or the engine does not URL-encode the namespace delimiter byte (`%1F`).

#### Diagnostic Matrix
Execute a REST call against the Iceberg-compatible endpoint exposed by Unity Catalog:

```bash
curl -X GET "https://uc-catalog.internal.net/api/2.1/unity-catalog/iceberg/v1/namespaces/enterprise_lakehouse%1Fsales" \
  -H "Authorization: Bearer $UC_TOKEN"
```

If the call returns `404`, the namespace is not registered in UC's Iceberg mapping layer.

#### Remediation Plan
Configure the engine's Iceberg catalog to map namespace levels correctly.

For Trino (`/etc/trino/catalog/unity.properties`):
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://uc-catalog.internal.net/api/2.1/unity-catalog/iceberg
iceberg.rest-catalog.warehouse=enterprise_lakehouse
iceberg.rest-catalog.security=BEARER
iceberg.rest-catalog.vended-credentials-enabled=true
iceberg.rest-catalog.nested-namespace-enabled=true
```

For Apache Spark (`spark-defaults.conf`):
```properties
spark.sql.catalog.unity=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.unity.type=rest
spark.sql.catalog.unity.uri=https://uc-catalog.internal.net/api/2.1/unity-catalog/iceberg
spark.sql.catalog.unity.warehouse=
