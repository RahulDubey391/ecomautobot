# Module 1: OSS Unity Catalog Architecture & Multi-Engine Federation Playbook

## 1. System Architecture Blueprint

Open-Source Unity Catalog (UC) provides a unified, zero-trust governance layer across diverse compute engines operating on Delta Lake and Apache Iceberg open formats. By decoupling metadata management, access control enforcement, and physical storage credential issuance from compute runtimes, UC eliminates engine-specific governance silos.

```
+-----------------------------------------------------------------------------------+
|                                  Compute Engines                                  |
|                                                                                   |
|  +--------------------+   +-----------------------+   +------------------------+  |
|  |    Apache Spark    |   |         Trino         |   |         DuckDB         |  |
|  | (Delta/Iceberg UC) |   |  (Iceberg UC Catalog) |   | (Delta Extension/REST) |  |
|  +---------+----------+   +-----------+-----------+   +-----------+------------+  |
+------------|--------------------------|---------------------------|---------------+
             |                          |                           |
             | REST API / Auth Bearer   | REST API / Auth Bearer    | REST API / Auth Bearer
             v                          v                           v
+-----------------------------------------------------------------------------------+
|                        Unity Catalog OSS Control Plane                            |
|                                                                                   |
|  +-----------------------------------------------------------------------------+  |
|  |                       REST API Routing Layer (JAX-RS)                       |  |
|  +---------------------------------------+-------------------------------------+  |
|                                          |                                        |
|  +---------------------------------------v-------------------------------------+  |
|  |                    Authorizer & RBAC Evaluation Engine                      |  |
|  +---------------------------------------+-------------------------------------+  |
|                                          |                                        |
|  +---------------------------------------v-------------------------------------+  |
|  |                   Credential Vending & Security Token Service               |  |
|  |       (AWS STS AssumeRole / Azure User-Assigned MSI / GCP Workload Id)      |  |
|  +---------------------------------------+-------------------------------------+  |
|                                          |                                        |
|  +---------------------------------------v-------------------------------------+  |
|  |              Backend Metadata Store (Relational Database / RDBMS)           |  |
|  |                PostgreSQL 14+ via Hibernate ORM / Flyway Schema             |  |
|  +-----------------------------------------------------------------------------+  |
+------------------------------------------+----------------------------------------+
                                           |
                                           | Temporary Scoped Credentials
                                           | (Read/Write Tokens, Short-Lived)
                                           v
+-----------------------------------------------------------------------------------+
|                               Physical Object Storage                             |
|                                                                                   |
|        +-------------------+  +--------------------+  +--------------------+      |
|        |    Amazon S3      |  | Azure Data Lake G2 |  | MinIO Enterprise   |      |
|        |   (s3://bucket)   |  |   (abfss://fs@sa)  |  |   (s3://minio)     |      |
|        +-------------------+  +--------------------+  +--------------------+      |
+-----------------------------------------------------------------------------------+
```

### Component Breakdown & Security Perimeter

1. **Control Plane (`unitycatalog-server`)**: A lightweight Java-based microservice that exposes OpenAPI-compliant REST endpoints. It manages catalogs, schemas, tables, volumes, registered models, and shares.
2. **Persistence Store (PostgreSQL)**: Holds the structural metadata, namespace hierarchies, role-based access control (RBAC) grants, and storage location mappings. It **never** receives direct queries from downstream query engines; all state mutations pass through the UC server.
3. **Credential Vending Module**: The core zero-trust element. Compute engines request access to a resource (`catalog.schema.table`). UC validates engine identity against identity tokens, checks RBAC tables, and queries the underlying Cloud STS (AWS STS, Azure Managed Identity, or MinIO Admin STS) to vend short-lived (15–60 minute) pre-signed credentials or read/write tokens restricted down to the specific object prefix of the targeted table.
4. **Data Plane Compute**: Compute engines (Spark, Trino, DuckDB) execute queries locally. They do not hold root cloud storage credentials. They negotiate metadata and credential tokens over TLS from UC, then read Parquet files directly from object storage via native connectors.

---

## 2. Infrastructure Deployment Topology: High-Availability & Production Grade

The deployment uses a production-hardened `docker-compose.yml` topology running Unity Catalog with an external PostgreSQL backend, an Nginx reverse proxy managing mTLS/TLS termination, and an S3-compatible MinIO object store for local/on-prem validation.

### Production `docker-compose.yml`

```yaml
version: '3.8'

services:
  uc-postgres:
    image: postgres:16-alpine
    container_name: uc-postgres
    restart: always
    environment:
      POSTGRES_DB: unity_catalog
      POSTGRES_USER: uc_admin
      POSTGRES_PASSWORD: EncryptedSecretPassword123!
    volumes:
      - postgres_data:/var/lib/postgresql/data
    networks:
      - uc-network
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U uc_admin -d unity_catalog"]
      interval: 5s
      timeout: 5s
      retries: 5

  unity-catalog:
    image: unitycatalog/unitycatalog:0.2.0
    container_name: unity-catalog
    restart: always
    depends_on:
      uc-postgres:
        condition: service_healthy
    environment:
      SERVER_PORT: 8080
      SPRING_DATASOURCE_URL: jdbc:postgresql://uc-postgres:5432/unity_catalog
      SPRING_DATASOURCE_USERNAME: uc_admin
      SPRING_DATASOURCE_PASSWORD: EncryptedSecretPassword123!
      SPRING_DATASOURCE_DRIVER_CLASS_NAME: org.postgresql.Driver
    volumes:
      - ./etc/server.properties:/etc/unitycatalog/server.properties:ro
      - ./etc/hibernate.properties:/etc/unitycatalog/hibernate.properties:ro
    networks:
      - uc-network
    expose:
      - "8080"
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8080/api/2.1/unity-catalog/catalogs || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 5

  nginx-proxy:
    image: nginx:1.25-alpine
    container_name: uc-proxy
    restart: always
    depends_on:
      - unity-catalog
    ports:
      - "443:443"
    volumes:
      - ./nginx/nginx.conf:/etc/nginx/nginx.conf:ro
      - ./certs:/etc/nginx/certs:ro
    networks:
      - uc-network

  minio-storage:
    image: minio/minio:RELEASE.2024-05-10T01-41-38Z
    container_name: uc-minio
    restart: always
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minio_root_access_key
      MINIO_ROOT_PASSWORD: minio_root_secret_key
    volumes:
      - minio_data:/data
    ports:
      - "9000:9000"
      - "9001:9001"
    networks:
      - uc-network

networks:
  uc-network:
    driver: bridge

volumes:
  postgres_data:
  minio_data:
```

### Server Configuration File: `etc/server.properties`

```properties
###############################################################################
# Unity Catalog Core Configuration
###############################################################################
server.env=prod
server.version=0.2.0

# Base Storage Root
storage.root=s3://lakehouse-data-bucket/unity-catalog-root

# Authorizer Implementation
# Native Authorizer enables internal SQL-standard grant enforcement
unitycatalog.authorizer.class=io.unitycatalog.server.security.AuthorizerImpl

# Storage Credentials Provider (Native / AWS / Azure / GCP)
# Handles STS token exchange when client invokes /credentials
unitycatalog.storage.credential.provider=io.unitycatalog.server.security.vending.AwsStsCredentialVendor

# Security & Secret Config
# Base64-encoded 256-bit AES key for database-at-rest token encryption
security.encryption.key=dGhpcy1pcy1hLXNlY3VyZS0zMmJ5dGUtcGFzc3dvcmQtMTI=

# S3 Client Endpoints (If running against pure AWS, omit s3.endpoint)
aws.s3.endpoint=http://minio-storage:9000
aws.s3.region=us-east-1
aws.s3.pathStyleAccess=true

# Token Lifespan in seconds (credential vending)
security.vended.token.ttl.seconds=3600
```

### PostgreSQL Engine Connection Configuration: `etc/hibernate.properties`

```properties
hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
hibernate.connection.driver_class=org.postgresql.Driver
hibernate.connection.url=jdbc:postgresql://uc-postgres:5432/unity_catalog
hibernate.connection.username=uc_admin
hibernate.connection.password=EncryptedSecretPassword123!

# Connection Pool Management (HikariCP)
hibernate.hikari.minimumIdle=10
hibernate.hikari.maximumPoolSize=50
hibernate.hikari.idleTimeout=30000
hibernate.hikari.maxLifetime=1800000
hibernate.hikari.connectionTimeout=20000

# Automated Schema Evolution
hibernate.hbm2ddl.auto=update
hibernate.show_sql=false
hibernate.format_sql=false
```

---

## 3. Storage Credential Vending & Zero-Trust Protocol

The primary attack vector in standard lakehouses is identity leakage: compute instances are granted full cloud IAM read/write privileges over an entire object storage bucket. UC solves this with downscoped credential vending.

### Sequence Diagram: Credential Vending Lifecycle

```
Client (Spark/Trino)         UC Catalog Proxy          Cloud IAM / STS          Object Storage (S3/ADLS)
      |                             |                         |                           |
      | 1. Query: Table Metadata    |                         |                           |
      |---------------------------->|                         |                           |
      |    (Catalog, Schema, Table) |                         |                           |
      |                             | 2. Auth Check: Validate |                           |
      |                             |    Caller Bearer Token  |                           |
      |                             |    against UC RBAC      |                           |
      |                             |-----------------------+ |                           |
      |                             |                       | |                           |
      |                             |<----------------------+ |                           |
      |                             |                         |                           |
      |                             | 3. Request Scoped Token |                           |
      |                             |    (Role + Subpath)     |                           |
      |                             |------------------------>|                           |
      |                             |                         |                           |
      |                             | 4. Return Session Token |                           |
      |                             |    (1-hour TTL)         |                           |
      |                             |<------------------------|                           |
      |                             |                                                     |
      | 5. Return Metadata +        |                                                     |
      |    Downscoped IAM Token     |                                                     |
      |<----------------------------|                                                     |
      |                                                                                   |
      | 6. Read / Write Data Direct to Prefixes using Scoped Token                        |
      |---------------------------------------------------------------------------------->|
      |                                                                                   |
```

### AWS IAM Policy for Unity Catalog STS Assumed Role

Unity Catalog requires an execution IAM Role (`UnityCatalogServiceRole`) capable of generating dynamic STS tokens. This role must have an inline policy allowing restricted `sts:AssumeRole` permissions.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowBucketPrefixInspection",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::lakehouse-data-bucket"
    },
    {
      "Sid": "ScopedDataAccess",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": "arn:aws:s3:::lakehouse-data-bucket/*"
    },
    {
      "Sid": "AllowSelfAssumeToScopeDown",
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::123456789012:role/UnityCatalogVendableDataRole"
    }
  ]
}
```

The `UnityCatalogVendableDataRole` contains a Trust Policy allowing the `UnityCatalogServiceRole` to assume it, dynamically applying this downscoped session policy at request time:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::lakehouse-data-bucket/finance_catalog/accounting/invoices/*"
    }
  ]
}
```

### Production Bootstrap Script: Storage Credentials & External Locations

Run this script to configure credentials, root locations, catalogs, schemas, and grant structures via the UC REST API:

```bash
#!/usr/bin/env bash
set -euo pipefail

UC_ENDPOINT="https://uc-internal.enterprise.org"
AUTH_TOKEN="Bearer dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ="

echo "=== 1. Creating Storage Credential ==="
curl -s -X POST "${UC_ENDPOINT}/api/2.1/unity-catalog/storage-credentials" \
  -H "Authorization: ${AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "aws_production_cred",
    "aws_iam_role": {
      "role_arn": "arn:aws:iam::123456789012:role/UnityCatalogVendableDataRole"
    },
    "comment": "Core STS vendor credential for AWS production lakehouse."
  }' | jq .

echo "=== 2. Creating External Location ==="
curl -s -X POST "${UC_ENDPOINT}/api/2.1/unity-catalog/external-locations" \
  -H "Authorization: ${AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "finance_data_lake",
    "url": "s3://lakehouse-data-bucket/finance_catalog",
    "credential_name": "aws_production_cred",
    "comment": "Root S3 external location for financial data lake assets."
  }' | jq .

echo "=== 3. Creating Finance Catalog ==="
curl -s -X POST "${UC_ENDPOINT}/api/2.1/unity-catalog/catalogs" \
  -H "Authorization: ${AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "finance_catalog",
    "comment": "Production ledger and analytics catalog."
  }' | jq .

echo "=== 4. Creating Schema Under Finance Catalog ==="
curl -s -X POST "${UC_ENDPOINT}/api/2.1/unity-catalog/schemas" \
  -H "Authorization: ${AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "accounting",
    "catalog_name": "finance_catalog",
    "comment": "Internal accounting and accounts payable transactional data."
  }' | jq .

echo "=== 5. Granting Permissions to Data Engineering Group ==="
curl -s -X PATCH "${UC_ENDPOINT}/api/2.1/unity-catalog/permissions/catalog/finance_catalog" \
  -H "Authorization: ${AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "changes": [
      {
        "principal": "engineering_team@enterprise.org",
        "add": ["USE_CATALOG", "USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY"]
      },
      {
        "principal": "bi_analysts@enterprise.org",
        "add": ["USE_CATALOG", "USE_SCHEMA", "SELECT"]
      }
    ]
  }' | jq .

echo "Bootstrap executed successfully."
```

---

## 4. Multi-Engine Query Federation Configuration

```
                  +-----------------------------------+
                  |   Universal Namespace Identity    |
                  | finance_catalog.accounting.orders |
                  +-----------------+-----------------+
                                    |
          +-------------------------+-------------------------+
          |                                                   |
          v                                                   v
+-----------------------+                           +-------------------+
|     Apache Spark      |                           |       Trino       |
| Direct Delta Protocol |                           | Universal Iceberg |
|  Metadata Exchange    |                           | Metadata Exchange |
+-----------+-----------+                           +---------+---------+
            |                                                 |
            +-----------------------+-------------------------+
                                    |
                                    v
                  +-----------------------------------+
                  |  OSS Unity Catalog Control Plane  |
                  +-----------------------------------+
```

### Engine 1: Apache Spark 3.5.x Integration

Apache Spark natively talks to the OSS Unity Catalog via the official Delta Spark and Unity Catalog connectors.

#### Spark Configuration Template: `spark-defaults.conf`

```properties
# Add required jars for Delta, Unity Catalog, and AWS S3 SDK
spark.jars.packages                 io.delta:delta-spark_2.12:3.2.0,io.unitycatalog:unitycatalog-spark:0.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262

# Register Delta SQL Extensions & Catalog Plugins
spark.sql.extensions                io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.finance_catalog   io.unitycatalog.spark.UCSingleCatalog
spark.sql.catalog.finance_catalog.uri https://uc-internal.enterprise.org
spark.sql.catalog.finance_catalog.token dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ=

# Storage Interop & Credentials Configuration
spark.hadoop.fs.s3a.impl            org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.path.style.access true
spark.hadoop.fs.s3a.aws.credentials.provider io.unitycatalog.spark.auth.UCS3AValueProvider
```

#### Verification Session Script: `pyspark_verification.py`

```python
from pyspark.sql import SparkSession
import os

spark = SparkSession.builder \
    .appName("UnityCatalogProductionValidation") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.finance_catalog", "io.unitycatalog.spark.UCSingleCatalog") \
    .config("spark.sql.catalog.finance_catalog.uri", "https://uc-internal.enterprise.org") \
    .config("spark.sql.catalog.finance_catalog.token", "dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ=") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Create managed Delta table inside Unity Catalog
spark.sql("""
CREATE TABLE IF NOT EXISTS finance_catalog.accounting.invoices (
    invoice_id STRING,
    vendor_id STRING,
    amount_usd DECIMAL(18, 2),
    transaction_date DATE
) USING DELTA
""")

# Insert deterministic validation records
spark.sql("""
INSERT INTO finance_catalog.accounting.invoices VALUES 
('INV-2024-001', 'VEND-8991', 14500.50, DATE '2024-01-15'),
('INV-2024-002', 'VEND-4421', 8920.00, DATE '2024-01-16')
""")

# Read back and collect
df = spark.sql("SELECT * FROM finance_catalog.accounting.invoices")
df.show()

spark.stop()
```

---

### Engine 2: Trino (440+) Federation Setup

Trino interfaces with Unity Catalog primarily by treating UC as an Iceberg REST Catalog, or via Delta Lake connector extensions that communicate with the UC endpoint.

#### Trino Catalog Configuration: `/etc/trino/catalog/finance.properties`

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://uc-internal.enterprise.org/api/2.1/unity-catalog/iceberg
iceberg.rest-catalog.security=BEARER
iceberg.rest-catalog.auth.bearer-token=dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ=

# Credential Vending enablement
iceberg.rest-catalog.vended-credentials-enabled=true

# Object Store Access configuration
hive.s3.path-style-access=true
hive.s3.ssl.enabled=true
```

#### Production Verification Validation Queries: `trino_queries.sql`

```sql
-- Enumerate available schemas exposed by Unity Catalog
SHOW SCHEMAS FROM finance;

-- Validate table metadata extraction
DESCRIBE finance.accounting.invoices;

-- Query Delta/Iceberg tables directly via federated catalog
SELECT 
    vendor_id, 
    SUM(amount_usd) AS total_spend_usd
FROM 
    finance.accounting.invoices
WHERE 
    transaction_date >= DATE '2024-01-01'
GROUP BY 
    vendor_id
ORDER BY 
    total_spend_usd DESC;
```

---

### Engine 3: DuckDB Zero-Trust Pipeline Setup

DuckDB connects via its internal HTTP/HTTPS, AWS, and Delta extensions. The target is zero long-lived credentials in the local shell.

#### DuckDB Automation Script: `duckdb_federated_access.py`

```python
import duckdb
import requests

UC_ENDPOINT = "https://uc-internal.enterprise.org"
AUTH_TOKEN = "dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ="
TABLE_IDENTIFIER = "finance_catalog.accounting.invoices"

headers = {
    "Authorization": f"Bearer {AUTH_TOKEN}",
    "Content-Type": "application/json"
}

# 1. Retrieve Table Metadata & Storage Location from Unity Catalog
table_meta_resp = requests.get(
    f"{UC_ENDPOINT}/api/2.1/unity-catalog/tables/{TABLE_IDENTIFIER}", 
    headers=headers
)
table_meta_resp.raise_for_status()
table_data = table_meta_resp.json()
storage_location = table_data["storage_location"]

# 2. Retrieve Vended Temporary Storage Credentials from Unity Catalog
cred_resp = requests.post(
    f"{UC_ENDPOINT}/api/2.1/unity-catalog/credentials/generate-temporary",
    headers=headers,
    json={"table_name": TABLE_IDENTIFIER, "operation": "READ"}
)
cred_resp.raise_for_status()
vended_token = cred_resp.json()

# Extract scoped AWS temporary credentials
aws_access_key = vended_token["aws_temp_credentials"]["access_key_id"]
aws_secret_key = vended_token["aws_temp_credentials"]["secret_access_key"]
aws_session_token = vended_token["aws_temp_credentials"]["session_token"]

# 3. Instantiate DuckDB, inject extensions, mount scoped access, execute query
con = duckdb.connect(database=":memory:")
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("INSTALL delta; LOAD delta;")

con.execute(f"SET s3_access_key_id='{aws_access_key}';")
con.execute(f"SET s3_secret_access_key='{aws_secret_key}';")
con.execute(f"SET s3_session_token='{aws_session_token}';")
con.execute("SET s3_region='us-east-1';")
con.execute("SET s3_url_style='path';")

# Read natively from Delta Lake without broad S3 authorization
query = f"""
SELECT 
    vendor_id, 
    CAST(amount_usd AS DOUBLE) as amount 
FROM delta_scan('{storage_location}')
WHERE amount_usd > 10000.00;
"""

cursor = con.execute(query)
results = cursor.fetchall()

print(f"Results retrieved from [{storage_location}]:")
for row in results:
    print(f"Vendor: {row[0]}, High-Value Invoice: ${row[1]:,.2f}")
```

---

## 5. Security & Multi-Engine Compatibility Matrix

The following matrix documents cross-engine governance parity, supported underlying transactional table layouts, credential mechanisms, and zero-trust limitations.

| Operational Feature | Apache Spark (Delta UC) | Trino (Iceberg REST / Delta) | DuckDB (HTTPFS / Delta Plugin) |
| :--- | :--- | :--- | :--- |
| **Catalog Interface** | Native Spark Plugin (`UCSingleCatalog`) | Iceberg REST Catalog Provider | REST API Discovery + HTTPFS Injection |
| **Format Support** | Delta Lake (Native), Iceberg (via UniForm) | Delta Lake, Iceberg (Full Read/Write) | Delta Lake (Read), Parquet (Read/Write) |
| **Credential Vending Flow** | Automatic via Token Provider | Supported natively on REST connector | Application-level STS dynamic injection |
| **Row/Column Masking** | Evaluated at compilation/runtime | In development (engine dependent) | Engine-agnostic via upstream View definitions |
| **ACID Writes Support** | Full Multi-Cluster Concurrent ACID | Complete via Iceberg REST Commit | Append-only / External driver restricted |
| **Identity Propagation** | OAuth2 / Bearer Token passthrough | LDAP / Trino Principal -> Bearer Token | Client Machine Environment Context |
| **Transport Encryption** | TLS 1.3 End-to-End enforced | TLS 1.3 End-to-End enforced | HTTPS Engine Calls to REST + S3 |

---

## 6. Enterprise Health Check & Troubleshooting Playbook

### Diagnostic Triage Procedures

```
                       Failure Detected
                              |
              +---------------+---------------+
              |                               |
       HTTP 401 / 403                  HTTP 500 / 502
              |                               |
              v                               v
    Check RBAC & STS Paths          Check Network & Storage
              |                               |
    +---------+---------+           +---------+---------+
    |                   |           |                   |
Expired Token?     Missing S3?   Postgres Dead?     mTLS Broken?
Run Step 1         Run Step 2    Run Step 3         Run Step 4
```

#### Step 1: Authentication & Grant Invalidation (HTTP 401 / 403)
*   **Symptom**: Engine query halts with `io.unitycatalog.client.ApiException: Forbidden` or `UnauthorizedAccessException`.
*   **Resolution**: 
    1. Validate that the token has not expired:
       ```bash
       curl -i -H "Authorization: Bearer <TOKEN>" https://uc-internal.enterprise.org/api/2.1/unity-catalog/catalogs
       ```
    2. Verify user effective privileges on target entities:
       ```bash
       curl -X GET "https://uc-internal.enterprise.org/api/2.1/unity-catalog/permissions/table/finance_catalog.accounting.invoices" \
            -H "Authorization: Bearer <ADMIN_TOKEN>"
       ```
    3. Ensure both `USE_CATALOG` and `USE_SCHEMA` are granted along with `SELECT` privileges.

#### Step 2: Credential Vending & STS AssumeRole Execution Failures
*   **Symptom**: REST table metadata loads, but engine throws `AmazonS3Exception: Access Denied (Service: Amazon S3; Status Code: 403)`.
*   **Root Cause**: The client cannot read the underlying Parquet binaries. This occurs when the Unity Catalog execution role cannot assume `UnityCatalogVendableDataRole`, or the vended policy subpath does not match table location.
*   **Resolution**: Run an STS AssumeRole trace directly inside the UC container to verify AssumeRole capabilities:
    ```bash
    docker exec -it unity-catalog aws sts assume-role \
      --role-arn "arn:aws:iam::123456789012:role/UnityCatalogVendableDataRole" \
      --role-session-name "DebugValidationSession" \
      --duration-seconds 900
    ```
    If this call fails, inspect the AWS IAM Trust Policy of the target vendable role.

#### Step 3: Upstream Database Exhaustion & Flyway Lock
*   **Symptom**: UC container is stuck in `Restarting (1)` or logs report `org.postgresql.util.PSQLException: FATAL: remaining connection slots are reserved for non-replication superuser connections`.
*   **Resolution**: Modify PostgreSQL connection limits and verify active pooled connections from the catalog:
    ```sql
    -- Connect to postgres backend
    SELECT count(*), client_addr FROM pg_stat_activity GROUP BY client_addr;
    -- Alter pool threshold inside PostgreSQL
    ALTER SYSTEM SET max_connections = 300;
    -- Reload configuration
    SELECT pg_reload_conf();
    ```

#### Step 4: Network Isolation & Certificate Verification Failure
*   **Symptom**: `javax.net.ssl.SSLHandshakeException: PKIX path building failed`.
*   **Resolution**: Ensure internal corporate root CAs are imported directly into the engine's Java TrustStore:
    ```bash
    keytool -importcert -trustcacerts -alias InternalEnterpriseRootCA \
      -file /etc/nginx/certs/internal_root_ca.crt \
      -keystore $JAVA_HOME/lib/security/cacerts \
      -storepass changeit -noprompt
    ```

---

## 7. Production Operations Runbook: Day-2 Automation

Save this script as `uc_ops_monitor.sh` to monitor catalog health, token lifecycle, and end-to-end multi-engine query status:

```bash
#!/usr/bin/env bash
# ==============================================================================
# UC OPS MONITOR: Automated Health Check & Synthetic Transaction Monitoring
# ==============================================================================
set -euo pipefail

UC_HOST="https://uc-internal.enterprise.org"
ADMIN_TOKEN="Bearer dW5pdHktY2F0YWxvZy1wcm9kdWN0aW9uLWFkbWluLXRva2VuLTIwMjQ="
TARGET_CATALOG="finance_catalog"

LOG_DIR="/var/log/uc_monitor"
mkdir -p "${LOG_DIR}"
TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

log_message() {
    echo "[${TIMESTAMP}] $1" | tee -a "${LOG_DIR}/uc_monitor.log"
}

# 1. Heartbeat check on control plane
HTTP_STATUS=$(curl -k -s -o /dev/null -w "%{http_code}" -H "Authorization: ${ADMIN_TOKEN}" "${UC_HOST}/api/2.1/unity-catalog/catalogs")
if [ "${HTTP_STATUS}" -ne 200 ]; then
    log_message "CRITICAL: Control plane health check failed with HTTP status ${HTTP_STATUS}"
    exit 2
fi
log_message "OK: Control plane responsive. HTTP status 200."

# 2. Schema resolution verification
CATALOG_METADATA=$(curl -k -s -H "Authorization: ${ADMIN_TOKEN}" "${UC_HOST}/api/2.1/unity-catalog/catalogs/${TARGET_CATALOG}")
CATALOG_NAME=$(echo "${CATALOG_METADATA}" | jq -r '.name // empty')

if [ "${CATALOG_NAME}" != "${TARGET_CATALOG}" ]; then
    log_message "CRITICAL: Unable to resolve catalog ${TARGET_CATALOG}."
    exit 2
fi
log_message "OK: Namespace resolution verified for ${TARGET_CATALOG}."

# 3. Synthetic Credential Vending Execution
VEND_TEST_PAYLOAD=$(cat <<EOF
{
  "table_name": "${TARGET_CATALOG}.accounting.invoices",
  "operation": "READ"
}
EOF
)

CRED_HTTP_STATUS=$(curl -k -s -o /tmp/vend_resp.json -w "%{http_code}" \
    -X POST "${UC_HOST}/api/2.1/unity-catalog/credentials/generate-temporary" \
    -H "Authorization: ${ADMIN_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "${VEND_TEST_PAYLOAD}")

if [ "${CRED_HTTP_STATUS}" -ne 200 ]; then
    log_message "WARNING: Credential vending endpoint failed with status ${CRED_HTTP_STATUS}. Response: $(cat /tmp/vend_resp.json)"
    exit 1
fi

TOKEN_EXTRACT=$(jq -r '.aws_temp_credentials.access_key_id // empty' /tmp/vend_resp.json)
if [ -z "${TOKEN_EXTRACT}" ]; then
    log_message "CRITICAL: Dynamic credential vending payload missing valid token parameters."
    exit 2
fi

log_message "SUCCESS: Production control plane, metadata routing, and credential vending operational."
rm -f /tmp/vend_resp.json
exit 0
```

---

## 8. Master Architectural Implementation Checklist

Use this operational checklist before promoting open-source Unity Catalog environments to mission-critical production status.

- [ ] **Infrastructure & Control Plane**
  - [ ]
