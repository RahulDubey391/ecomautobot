# Module 1: Polaris REST Catalog Architecture & Storage Model

This module delivers the architectural foundation, internals, and operational configurations required to run Apache Polaris in high-throughput enterprise lakehouses. Polaris implements the Apache Iceberg REST Catalog Open API specification, operating as a strictly stateless control plane that decouples data governance, identity lifecycle, and dynamic credential delegation from underlying object stores.

---

## 1. Architectural Blueprint & Protocol Internals

### 1.1 Stateless Service Topology

Polaris runs as an horizontally scalable, stateless microservice packaged as a containerized Java application (built on Quarkus). It acts exclusively as a metadata validation and credential minting engine. Polaris does not route data scans or writes; it manages catalog entity graphs, executes role-based access control (RBAC) decisions, updates metadata pointers via atomic commits, and vends downscoped cloud storage credentials to querying engines.

```
+-----------------------------------------------------------------------------------+
|                                Query Engines                                      |
|       [Trino]            [Apache Spark]         [DuckDB]          [Snowflake]     |
+---------+----------------------+--------------------+------------------+----------+
          |                      |                    |                  |
          | Iceberg REST Protocol (Bearer Token: Principal Client Credentials)   |
          v                      v                    v                  v
+-----------------------------------------------------------------------------------+
|                        Load Balancer / Ingress Controller                         |
|                     (TLS Termination, Port 8181, Path Routing)                    |
+-----------------------------------------------------------------------------------+
                                         |
                                         v
+-----------------------------------------------------------------------------------+
|                         Polaris REST Catalog Service Instances                    |
|  +--------------------+  +----------------------+  +----------------------------+ |
|  |  Quarkus HTTP Core |  |  OAuth2 / OIDC Auth  |  |  RBAC Validation Engine    | |
|  +--------------------+  +----------------------+  +----------------------------+ |
|  | Metadata Broker    |  | Credential Broker    |  | Persistence Bridge (JPA)   | |
|  +--------------------+  +----------------------+  +----------------------------+ |
+-----------------------+-------------------------+---------------------------------+
           |                                                      |
           | STS AssumeRole / SAS Minting                         | JDBC Connection Pool
           v                                                      v
+-----------------------+                         +---------------------------------+
|   Cloud IAM Identity  |                         |    Transactional State Store    |
|   (AWS STS / GCP /    |                         |  PostgreSQL 15+ / Aurora PG     |
|   Azure Managed ID)   |                         |  (Catalogs, Namespaces, Grants) |
+-----------------------+                         +---------------------------------+
           |
           | Downscoped Ephemeral Token (vended to Engine)
           v
+-----------------------------------------------------------------------------------+
|                        Physical Data Storage Layer (Object Store)                 |
|       s3://lakehouse-data-useast1-01/warehouse/catalog_sales/sales_fact/          |
|                 [metadata.json]  <----->  [Parquet Data Files]                   |
+-----------------------------------------------------------------------------------+
```

### 1.2 Multi-Tenant Object Hierarchy

Polaris enforces a five-tier hierarchy isolating administrative privileges, logical data schemas, and access boundaries:

```
[ Realm ]
    │
    ├── [ Catalog: `prod_raw_gold` ] (Type: INTERNAL, Storage: S3)
    │       │
    │       ├── [ Namespace: `finance` ]
    │       │       │
    │       │       ├── [ Table: `general_ledger` ]
    │       │       └── [ View: `quarterly_tax_view` ]
    │       │
    │       └── [ Namespace: `analytics` ]
    │               └── [ Namespace: `ml_features` ]  <-- Nested Namespace
    │                       └── [ Table: `churn_features_v1` ]
    │
    └── [ Catalog: `analytics_sandbox` ] (Type: EXTERNAL, Storage: Azure ADLS Gen2)
```

| Entity | Functional Scope | Mutability & State | Storage Binding |
| :--- | :--- | :--- | :--- |
| **Realm** | Root isolation boundary (Multi-tenant partition). | Immutable identifier per deployment or isolated tenant. | None. Contains its own metadata schema isolation inside persistence. |
| **Catalog** | Top-level logical warehouse boundary. Modeled as `INTERNAL` (Polaris manages storage lifecycle) or `EXTERNAL` (Polaris reads existing metadata pointers). | Mutable metadata, distinct default base storage location. | Binds to base URI (e.g., `s3://prod-lakehouse-data-useast1-01/wh/`). |
| **Namespace** | Logical schema groups. Supports multi-level hierarchical nesting (e.g., `finance.tax.emea`). | Dynamic creation, modification of custom properties. | Inherits catalog storage base or overrides to a dedicated child prefix. |
| **Table** | Apache Iceberg table definition tracking file manifests, schemas, partition specs, and snapshots. | Mutated via atomic optimistic concurrency control (OCC) commit cycles. | Fixed storage location under namespace directory path. |
| **View** | Apache Iceberg logical SQL view definition across dialect representations (Spark SQL, Trino SQL). | Versioned SQL representations with snapshot tracking. | Base directory tracking view metadata files. |

### 1.3 State Store Entity-Relationship Architecture

Polaris stores catalog structural metadata, roles, and commit locks inside a backing relational database via EclipseLink/JPA. Data manifests and snapshot descriptors remain on object storage; only reference pointers and authorization topologies exist inside PostgreSQL.

```
       ┌────────────────────────┐                   ┌────────────────────────┐
       │     POLARIS_ENTITIES   │                   │     POLARIS_GRANTS     │
       ├────────────────────────┤                   ├────────────────────────┤
       │ entity_id (PK, BIGINT) │1                 *│ grant_id (PK, BIGINT)  │
       │ realm_id (VARCHAR)     ├───────────────────┤ grantee_id (FK)        │
       │ parent_id (BIGINT)     │                   │ securable_id (FK)      │
       │ name (VARCHAR)         │                   │ privilege (VARCHAR)    │
       │ type (VARCHAR)         │                   │ grant_time (TIMESTAMP) │
       │ properties (TEXT/JSONB)│                   └────────────────────────┘
       │ internal_version (INT) │
       └───────────┬────────────┘
                   │
                   │ 1
                   │
                   ▼ *
       ┌────────────────────────┐
       │ POLARIS_SEQUENCE_IDS   │
       ├────────────────────────┤
       │ entity_id (FK, BIGINT) │
       │ sequence_type (VARCHAR)│
       │ next_val (BIGINT)      │
       └────────────────────────┘
```

The metadata engine relies on `internal_version` to handle transactional optimistic locking. When a query engine initiates an Iceberg commit (`POST /v1/{prefix}/namespaces/{ns}/tables/{table}`):
1. Polaris acquires the table row by `entity_id` and checks that the `previous-metadata-location` matches the persistence store's registered active pointer.
2. If another engine updated the table simultaneously, the `internal_version` comparator fails with a `409 Conflict`, prompting the caller engine to refresh its metadata head and re-execute resolution logic.

---

## 2. Credential Vending Mechanics

### 2.1 The Native Credential Lifecycle Problem

Traditional lakehouse architectures require distributing long-lived object storage read/write keys (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) to distributed worker nodes running Trino, Spark, or DuckDB. This pattern causes catastrophic security exposures:
- Workers have broad bucket-wide read/write permissions.
- Revocation invalidates all clusters simultaneously.
- Rogue actors inside a compute cluster can bypass catalog authorizations and download entire raw partitions directly through the AWS S3 API.

### 2.2 Dynamic Credential Vending Flow

Polaris solves this problem using **Credential Vending**. The engine never receives permanent storage credentials. When querying a table, the engine asks Polaris for both the table metadata and an ephemeral, strictly scoped storage credential using the `X-Iceberg-Access-Delegation: vended-credentials` header.

```
Engine (Spark/Trino)             Polaris Server                     AWS STS
     │                                 │                               │
     │ 1. POST /oauth/tokens           │                               │
     │    (Principal ID + Secret)      │                               │
     ├────────────────────────────────>│                               │
     │ 2. JWT Bearer Token (Polaris)   │                               │
     │<────────────────────────────────┤                               │
     │                                 │                               │
     │ 3. GET /v1/{prefix}/tables/{t}  │                               │
     │    Headers: [Access-Delegation] │                               │
     │    Bearer: JWT                  │                               │
     ├────────────────────────────────>│                               │
     │                                 │ 4. Authorize RBAC             │
     │                                 │    Evaluate Grants & Policies │
     │                                 │                               │
     │                                 │ 5. AssumeRole(polaris-runtime)│
     │                                 │    Policy: Downscoped Path    │
     │                                 │    Prefix: s3://bucket/wh/t/  │
     │                                 ├──────────────────────────────>│
     │                                 │ 6. Temporary Credentials      │
     │                                 │    (Key, Secret, SessionToken)│
     │                                 │<──────────────────────────────┤
     │ 7. Return LoadTableResponse     │                               │
     │    - Metadata JSON URI          │                               │
     │    - config:                    │                               │
     │        s3.access-key-id         │                               │
     │        s3.secret-access-key     │                               │
     │        s3.session-token         │                               │
     │<────────────────────────────────┤                               │
     │                                                                 │
     │ 8. S3 GET/PUT Requests using downscoped Session Token           │
     ├─────────────────────────────────────────────────────────────────┼─────────> AWS S3
```

### 2.3 Token Scope Restriction Engine

Polaris calculates downscoped storage credentials by evaluating the catalog's base URI down to the exact table base location.

For AWS S3, Polaris calls the AWS Security Token Service (`sts:AssumeRole`) with an inline IAM session policy dynamically constructed at request time. This session policy enforces path prefix restrictions, preventing the token from reading or writing outside the exact path defined by the Iceberg table metadata.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "PolarisTableReadWriteDownscope",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::prod-lakehouse-data-useast1-01/warehouse/finance/general_ledger/*"
      ]
    },
    {
      "Sid": "PolarisTablePrefixListDownscope",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::prod-lakehouse-data-useast1-01"
      ],
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "warehouse/finance/general_ledger/*",
            "warehouse/finance/general_ledger"
          ]
        }
      }
    }
  ]
}
```

#### Credential Delegation Matrix Across Supported Cloud Backends

| Dimension | AWS S3 | Google Cloud Storage (GCS) | Azure Data Lake Storage Gen2 (ADLS) |
| :--- | :--- | :--- | :--- |
| **Credential Primitive** | Ephemeral STS Session Token (`AssumeRole`) | Downscoped Federated Access Token | Shared Access Signature (SAS) Token |
| **Identity Mechanism** | IAM Role trust relationship with Polaris principal | Workload Identity Federation / SA impersonation | User-Assigned Managed Identity / Service Principal |
| **TTL Default / Max** | 3600 seconds / 43200 seconds | 3600 seconds / 3600 seconds | 3600 seconds / 86400 seconds |
| **Scope Enforcer** | Inline IAM Session Policy JSON | Downscoping Credential Access Boundary JSON | Resource URI scoped user-delegation SAS URL |
| **Subpath Precision** | Object Prefix (`s3:prefix`) | Object Name Condition Rules | Container / Directory Virtual Path |

---

## 3. Production Configuration & Topology Engine

### 3.1 Persistence Database Schema (PostgreSQL 15+)

Deploy PostgreSQL 15 or higher with performance and write characteristics tuned for catalog lock concurrency.

```sql
-- Database Initialization & Schema Optimization Script
CREATE DATABASE polaris_catalog
    WITH OWNER = postgres
    ENCODING = 'UTF8'
    LC_COLLATE = 'C'
    LC_CTYPE = 'C'
    TABLESPACE = pg_default
    CONNECTION LIMIT = -1;

\connect polaris_catalog;

-- Enable UUID and Cryptographic extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Table to handle dynamic distributed entity locking during snapshot updates
CREATE TABLE IF NOT EXISTS polaris_entity_locks (
    lock_key VARCHAR(256) PRIMARY KEY,
    owner_id VARCHAR(128) NOT NULL,
    acquired_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_entity_locks_expiry 
    ON polaris_entity_locks (expires_at);

-- Performance indices for EclipseLink/JPA operations
-- These match the entity structures generated by Polaris persistence layer
CREATE INDEX IF NOT EXISTS idx_polaris_entities_parent 
    ON polaris_entities (parent_id, type);

CREATE INDEX IF NOT EXISTS idx_polaris_grants_grantee 
    ON polaris_grants (grantee_id, privilege);
```

### 3.2 Production Application Configuration: `polaris-server.yml`

This production configuration implements high-throughput pool sizing, credential vending, STS delegation, and strict OAuth token lifecycle.

```yaml
polaris:
  realm: default-realm
  storage:
    type: s3
    aws:
      region: us-east-1
      sts-role-arn: arn:aws:iam::123456789012:role/polaris-catalog-storage-broker
      external-id: "92bbdf44-59cb-4c57-8ffb-871d3744654b"
      session-duration-seconds: 3600

server:
  type: simple
  applicationContextPath: /
  adminContextPath: /admin
  connector:
    type: http
    port: 8181
    bindHost: 0.0.0.0
    acceptQueueSize: 2048
    maxThreads: 512
    minThreads: 64

persistence:
  type: relational
  relational:
    driver: org.postgresql.Driver
    url: jdbc:postgresql://postgres-polaris-ha.internal:5432/polaris_catalog
    user: polaris_app_user
    password: "${DB_PASSWORD}"
    maximumPoolSize: 64
    minimumIdle: 16
    idleTimeoutMs: 300000
    connectionTimeoutMs: 20000
    leakDetectionThreshold: 5000

authenticator:
  type: local
  local:
    realm: default-realm
    tokenBroker:
      type: symmetric-key
      secret: "${POLARIS_JWT_SYMMETRIC_SECRET}"
      maxTokenValiditySeconds: 86400

authorization:
  type: rbac
  cache:
    maximumSize: 100000
    expireAfterWriteMs: 300000

cors:
  enabled: true
  allowedOrigins:
    - "*"
  allowedHeaders:
    - Authorization
    - Content-Type
    - X-Iceberg-Access-Delegation
  allowedMethods:
    - GET
    - POST
    - PUT
    - DELETE
    - HEAD
    - OPTIONS
```

### 3.3 Kubernetes Deployment Engine: Zero-Lockin Topology

Deploy this manifest to spin up an auto-scaling, production-grade Polaris cluster.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: polaris-config
  namespace: data-governance
data:
  POLARIS_CONFIG_PATH: /opt/polaris/config/polaris-server.yml
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: polaris-catalog-service
  namespace: data-governance
  labels:
    app.kubernetes.io/name: polaris-catalog
    app.kubernetes.io/tier: control-plane
spec:
  replicas: 4
  revisionHistoryLimit: 5
  selector:
    matchLabels:
      app.kubernetes.io/name: polaris-catalog
  template:
    metadata:
      labels:
        app.kubernetes.io/name: polaris-catalog
    spec:
      containers:
        - name: polaris-server
          image: apache/polaris:latest
          imagePullPolicy: IfNotPresent
          ports:
            - name: http-service
              containerPort: 8181
              protocol: TCP
            - name: http-admin
              containerPort: 8182
              protocol: TCP
          env:
            - name: DB_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: polaris-db-credentials
                  key: postgres-password
            - name: POLARIS_JWT_SYMMETRIC_SECRET
              valueFrom:
                secretKeyRef:
                  name: polaris-app-secrets
                  key: jwt-secret
          volumeMounts:
            - name: polaris-config-volume
              mountPath: /opt/polaris/config/
              readOnly: true
          resources:
            requests:
              cpu: "2000m"
              memory: "4Gi"
            limits:
              cpu: "4000m"
              memory: "8Gi"
          readinessProbe:
            httpGet:
              path: /admin/ready
              port: http-admin
            initialDelaySeconds: 15
            periodSeconds: 10
            timeoutSeconds: 3
            failureThreshold: 3
          livenessProbe:
            httpGet:
              path: /admin/healthcheck
              port: http-admin
            initialDelaySeconds: 30
            periodSeconds: 15
            timeoutSeconds: 5
            failureThreshold: 5
      volumes:
        - name: polaris-config-volume
          configMap:
            name: polaris-config
---
apiVersion: v1
kind: Service
metadata:
  name: polaris-catalog-lb
  namespace: data-governance
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-type: "nlb"
    service.beta.kubernetes.io/aws-load-balancer-internal: "true"
spec:
  type: LoadBalancer
  ports:
    - name: http-service
      port: 8181
      targetPort: 8181
      protocol: TCP
  selector:
    app.kubernetes.io/name: polaris-catalog
```

---

## 4. Enterprise Identity, Realm, and Catalog Provisioning Playbook

Follow this execution guide to bootstrap the Polaris metadata service, create root realms, bind S3 storage buckets, and establish role mappings.

### 4.1 Step 1: Bootstrap the Root Polaris Administrator Principal

Polaris ships with an administrative command-line interface to bootstrap identity when the database persistence engine is clean. Execute the bootstrap container command:

```bash
kubectl exec -it deployment/polaris-catalog-service -n data-governance -- \
    java -jar /opt/polaris/bin/polaris-admin.jar bootstrap \
    --realm default-realm \
    --client-id root-platform-admin \
    --client-secret "C3f9A814df2a4C8085B289e60e0a5B2C"
```

Output:
```json
{
  "operation": "BOOTSTRAP_REALM",
  "realm": "default-realm",
  "principal": "root-platform-admin",
  "status": "SUCCESS"
}
```

### 4.2 Step 2: Acquire Bearer Token via OAuth2 Client Credentials Flow

Export the base URL and authenticate:

```bash
export POLARIS_ENDPOINT="http://polaris-catalog-lb.data-governance.svc.cluster.local:8181"

# Request Bearer Token
OAUTH_RESPONSE=$(curl -s -X POST "${POLARIS_ENDPOINT}/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials" \
  -d "client_id=root-platform-admin" \
  -d "client_secret=C3f9A814df2a4C8085B289e60e0a5B2C" \
  -d "scope=PRINCIPAL_ROLE:ALL")

export BEARER_TOKEN=$(echo $OAUTH_RESPONSE | jq -r .access_token)
echo "Retrieved Token: ${BEARER_TOKEN:0:15}..."
```

### 4.3 Step 3: Create Internal Catalog with Dedicated AWS STS Storage Model

Provision a secure production catalog tied to an Amazon S3 warehouse location:

```bash
curl -i -s -X POST "${POLARIS_ENDPOINT}/api/management/v1/catalogs" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "prod_lakehouse_catalog",
      "type": "INTERNAL",
      "readOnly": false,
      "properties": {
        "default-base-location": "s3://prod-lakehouse-data-useast1-01/warehouse/"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "roleArn": "arn:aws:iam::123456789012:role/polaris-catalog-storage-broker",
        "externalId": "92bbdf44-59cb-4c57-8ffb-871d3744654b",
        "allowedLocations": [
          "s3://prod-lakehouse-data-useast1-01/warehouse/"
        ]
      }
    }
  }'
```

Response:
```json
HTTP/1.1 201 Created
Location: /api/management/v1/catalogs/prod_lakehouse_catalog
```

### 4.4 Step 4: Configure Nested Namespaces and Access Roles

Create a multi-tiered hierarchy with namespace paths, and grant specific read/write permissions to distinct consumers:

```bash
# 1. Create Top-Level Namespace: 'finance'
curl -s -X POST "${POLARIS_ENDPOINT}/api/catalog/v1/prod_lakehouse_catalog/namespaces" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "namespace": ["finance"],
    "properties": {
      "owner": "finance-data-ops@company.internal",
      "retention.days": "2555"
    }
  }'

# 2. Create Child Namespace: 'finance.apac'
curl -s -X POST "${POLARIS_ENDPOINT}/api/catalog/v1/prod_lakehouse_catalog/namespaces" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "namespace": ["finance", "apac"],
    "properties": {
      "cost-center": "APAC-6011"
    }
  }'

# 3. Create a Catalog Role for Read/Write Operators
curl -s -X POST "${POLARIS_ENDPOINT}/api/management/v1/catalogs/prod_lakehouse_catalog/catalog-roles" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalogRole": {
      "name": "finance_apac_readwrite_role"
    }
  }'

# 4. Grant TABLE_WRITE_DATA Privileges on finance.apac to this Catalog Role
curl -s -X PUT "${POLARIS_ENDPOINT}/api/management/v1/catalogs/prod_lakehouse_catalog/catalog-roles/finance_apac_readwrite_role/grants" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "grant": {
      "type": "namespace",
      "securable": ["finance", "apac"],
      "privilege": "NAMESPACE_FULL_METADATA_WRITE"
    }
  }'
```

### 4.5 Step 5: Provision Workload Principal and Bind Catalog Roles

Generate credentials for an external engine (such as Trino or Spark worker pipelines):

```bash
# 1. Create the Principal for Trino
TRINO_CREDS=$(curl -s -X POST "${POLARIS_ENDPOINT}/api/management/v1/principals" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "principal": {
      "name": "trino_etl_cluster_principal"
    }
  }')

TRINO_CLIENT_ID=$(echo $TRINO_CREDS | jq -r .principal.clientId)
TRINO_CLIENT_SECRET=$(echo $TRINO_CREDS | jq -r .principal.clientSecret)

# 2. Create a Principal Role
curl -s -X POST "${POLARIS_ENDPOINT}/api/management/v1/principal-roles" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "principalRole": {
      "name": "trino_pipeline_role"
    }
  }'

# 3. Assign Principal Role to the Principal
curl -s -X PUT "${POLARIS_ENDPOINT}/api/management/v1/principals/trino_etl_cluster_principal/principal-roles" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{
    \"principalRole\": {
      \"name\": \"trino_pipeline_role\"
    }
  }"

# 4. Bind the Catalog Role to the Principal Role
curl -s -X PUT "${POLARIS_ENDPOINT}/api/management/v1/principal-roles/trino_pipeline_role/catalog-roles/prod_lakehouse_catalog" \
  -H "Authorization: Bearer ${BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalogRole": {
      "name": "finance_apac_readwrite_role"
    }
  }'
```

---

## 5. Multi-Engine Integration Verification Matrices

Use these production-tested configuration blocks to mount the Polaris Catalog directly across your query and processing engines.

### 5.1 Trino Integration Configuration

Mount Polaris inside your Trino cluster by creating `/etc/trino/catalog/polaris.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://polaris-catalog-lb.data-governance.svc.cluster.local:8181/api/catalog
iceberg.rest-catalog.warehouse=prod_lakehouse_catalog
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.credential=trino_etl_cluster_principal:a58c3db083474dca9b50e334ab5dc18d
iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:ALL
iceberg.rest-catalog.vended-credentials-enabled=true

# Dynamic S3 FileSystem optimizations via downscoped tokens
fs.native-s3.enabled=true
```

### 5.2 Apache Spark Setup (Session Template)

Pass these parameters to your `spark-submit` jobs or configure them in your global `spark-defaults.conf`:

```properties
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.polaris=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.polaris.type=rest
spark.sql.catalog.polaris.uri=http://polaris-catalog-lb.data-governance.svc.cluster.local:8181/api/catalog
spark.sql.catalog.polaris.warehouse=prod_lakehouse_catalog
spark.sql.catalog.polaris.credential=trino_etl_cluster_principal:a58c3db083474dca9b50e334ab5dc18d
spark.sql.catalog.polaris.scope=PRINCIPAL_ROLE:ALL
spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation=vended-credentials
spark.sql.defaultCatalog=polaris
```

### 5.3 DuckDB Client Execution Script

Execute this Python script to query the Polaris Catalog directly via DuckDB using OAuth authentication and credential vending:

```python
import duckdb
import requests

# 1. Acquire Token from Polaris Endpoint
POLARIS_BASE = "http://localhost:8181"
AUTH_URL = f"{POLARIS_BASE}/api/catalog/v1/oauth/tokens"

token_resp = requests.post(
    AUTH_URL,
    data={
        "grant_type": "client_credentials",
        "client_id": "trino_etl_cluster_principal",
        "client_secret": "a58c3db083474dca9b50e334ab5dc18d",
        "scope": "PRINCIPAL_ROLE:ALL"
    },
    headers={"Content-Type": "application/x-www-form-urlencoded"}
)
token_resp.raise_for_status()
access_token = token_resp.json()["access_token"]

# 2. Initialize DuckDB with Iceberg extension
con = duckdb.connect()
con.execute("INSTALL iceberg;")
con.execute("LOAD iceberg;")
con.execute("INSTALL httpfs;")
con.execute("LOAD httpfs;")

#
