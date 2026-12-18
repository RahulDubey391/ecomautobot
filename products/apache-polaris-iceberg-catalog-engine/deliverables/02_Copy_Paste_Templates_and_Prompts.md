# Module 2: Multi-Engine Connection Templates & Terraform Configs

Deploying Apache Polaris (Incubating) as a unified catalog across disparate query engines requires rock-solid infrastructure orchestration, credential vending architecture, and standardized engine client configurations. This module delivers production-ready templates for local development, enterprise AWS deployments via Terraform, Kubernetes Helm charts, and exact connection configurations for Trino, PySpark, DuckDB, and Snowflake.

---

## 1. Local Multi-Service Development Stack (Docker Compose)

The following `docker-compose.yml` provisions a self-contained lakehouse environment:
- **Polaris Catalog**: Quarkus-based Apache Polaris REST catalog running on port `8181`.
- **MinIO**: S3-compatible object storage on port `9000` (API) and `9001` (Console).
- **PostgreSQL**: Production-grade relational backing store for Polaris persistence on port `5432`.
- **Trino**: Distributed SQL query engine on port `8080` pre-configured to query Polaris.
- **MinIO Provisioner**: Automatically provisions buckets and access policies on startup.

### `docker-compose.yml`

```yaml
version: '3.8'

services:
  postgres:
    image: postgres:16-alpine
    container_name: polaris-postgres
    environment:
      POSTGRES_USER: polaris_admin
      POSTGRES_PASSWORD: polaris_secure_password_2025
      POSTGRES_DB: polaris_metadata
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U polaris_admin -d polaris_metadata"]
      interval: 5s
      timeout: 5s
      retries: 5

  minio:
    image: minio/minio:RELEASE.2024-05-10T01-41-38Z
    container_name: polaris-minio
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password12345
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio_data:/data
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 5s
      timeout: 5s
      retries: 5

  minio-init:
    image: minio/mc:RELEASE.2024-05-09T17-04-24Z
    container_name: polaris-minio-init
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://minio:9000 admin password12345;
      /usr/bin/mc mb --ignore-existing local/lakehouse;
      /usr/bin/mc anonymous set public local/lakehouse;
      exit 0;
      "

  polaris:
    image: apache/polaris:latest
    container_name: polaris-catalog
    depends_on:
      postgres:
        condition: service_healthy
      minio-init:
        condition: service_completed_successfully
    ports:
      - "8181:8181"
    environment:
      quarkus.datasource.db-kind: postgresql
      quarkus.datasource.jdbc.url: jdbc:postgresql://postgres:5432/polaris_metadata
      quarkus.datasource.username: polaris_admin
      quarkus.datasource.password: polaris_secure_password_2025
      polaris.features.defaults."org.apache.polaris.features.OFFLINE_TOKEN_SERVICE": "true"
      polaris.features.defaults."org.apache.polaris.features.AUTHENTICATOR": "org.apache.polaris.service.auth.OAuthTokenManager"
      polaris.storage.s3.endpoint: http://minio:9000
      polaris.storage.s3.region: us-east-1
      polaris.storage.s3.path-style-access: "true"
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password12345
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8181/health/ready || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 5

  trino:
    image: trinodb/trino:445
    container_name: polaris-trino
    depends_on:
      polaris:
        condition: service_healthy
    ports:
      - "8080:8080"
    volumes:
      - ./trino-etc/catalog:/etc/trino/catalog
      - ./trino-etc/config.properties:/etc/trino/config.properties
      - ./trino-etc/jvm.config:/etc/trino/jvm.config

volumes:
  postgres_data:
  minio_data:
```

### Supporting Trino Files for Local Stack

Create a local directory structure:
```text
├── docker-compose.yml
└── trino-etc/
    ├── config.properties
    ├── jvm.config
    └── catalog/
        └── lakehouse.properties
```

#### `trino-etc/config.properties`
```properties
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
query.max-memory=4GB
query.max-memory-per-node=1GB
query.max-total-memory-per-node=2GB
discovery.uri=http://localhost:8080
```

#### `trino-etc/jvm.config`
```text
-server
-Xmx2G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
```

#### `trino-etc/catalog/lakehouse.properties`
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://polaris:8181/api/catalog
iceberg.rest-catalog.warehouse=lakehouse_prod
iceberg.rest-catalog.oauth2.credential=root:secret
iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:ALL
fs.native-s3.enabled=true
s3.endpoint=http://minio:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=admin
s3.aws-secret-key=password12345
```

---

## 2. Terraform AWS Production Infrastructure & IAM Role Chaining

In production, Polaris serves as a control plane issuing short-lived, down-scoped AWS STS tokens using AWS IAM Role Chaining. Polaris assumes a base storage integration role and generates session credentials specifically bounded to table-level sub-paths.

```
+------------------------------------+
|  Query Engine (Trino, Spark, etc)  |
+-----------------+------------------+
                  | 1. Request Table Metadata & Creds
                  v
+-----------------+------------------+
|      Polaris REST Catalog          | (Runs on EKS w/ polaris-catalog-sa IRSA)
+-----------------+------------------+
                  | 2. AssumeRole w/ Scoped Down Policy
                  v
+-----------------+------------------+
|           AWS STS                  |
+-----------------+------------------+
                  | 3. Returns Session Credentials
                  v
+-----------------+------------------+
|    Direct S3 Object Storage        | (Read/Write iceberg-data-production-bucket)
+------------------------------------+
```

### `main.tf`

```hcl
terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.50.0"
    }
  }
}

variable "environment" {
  type    = string
  default = "production"
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "eks_oidc_provider_arn" {
  type        = string
  description = "The ARN of the EKS Cluster OIDC Provider for IRSA"
  default     = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/EXAMPLEEKSCLUSTER12345"
}

variable "eks_service_account_namespace" {
  type    = string
  default = "polaris-system"
}

variable "eks_service_account_name" {
  type    = string
  default = "polaris-catalog-sa"
}

# KMS Key for S3 Server-Side Encryption
resource "aws_kms_key" "lakehouse_kms_key" {
  description             = "Polaris Iceberg Data Lakehouse Encryption Key"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  tags = {
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
}

# S3 Bucket for Iceberg Tables
resource "aws_s3_bucket" "lakehouse_bucket" {
  bucket        = "iceberg-lakehouse-data-${var.aws_region}-${var.environment}"
  force_destroy = false

  tags = {
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse_encryption" {
  bucket = aws_s3_bucket.lakehouse_bucket.id

  rule {
    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.lakehouse_kms_key.arn
      sse_algorithm     = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse_block_public" {
  bucket = aws_s3_bucket.lakehouse_bucket.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# IAM Role assumed by the EKS Pod via IRSA
resource "aws_iam_role" "polaris_pod_role" {
  name = "polaris-catalog-pod-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Federated = var.eks_oidc_provider_arn
        }
        Action = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "${replace(var.eks_oidc_provider_arn, "/^(.*provider/)/", "")}:sub" = "system:serviceaccount:${var.eks_service_account_namespace}:${var.eks_service_account_name}"
            "${replace(var.eks_oidc_provider_arn, "/^(.*provider/)/", "")}:aud" = "sts.amazonaws.com"
          }
        }
      }
    ]
  })
}

# Base IAM Storage Integration Role (Polaris Pod assumes this to vend credentials)
resource "aws_iam_role" "polaris_storage_broker_role" {
  name = "polaris-storage-broker-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          AWS = aws_iam_role.polaris_pod_role.arn
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

# Data lake S3 access policy attached to Storage Broker Role
resource "aws_iam_policy" "polaris_storage_access_policy" {
  name        = "polaris-storage-access-policy-${var.environment}"
  description = "Allows storage broker to manage paths on lakehouse S3 bucket"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.lakehouse_bucket.arn
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = [
          "${aws_s3_bucket.lakehouse_bucket.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey"
        ]
        Resource = [
          aws_kms_key.lakehouse_kms_key.arn
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "broker_attach_storage" {
  role       = aws_iam_role.polaris_storage_broker_role.name
  policy_arn = aws_iam_policy.polaris_storage_access_policy.arn
}

# Pod policy allowing it to assume the Broker Role
resource "aws_iam_policy" "polaris_pod_assume_policy" {
  name        = "polaris-pod-assume-policy-${var.environment}"
  description = "Enables Polaris EKS pod to assume broker role for credential vending"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = "sts:AssumeRole"
        Resource = aws_iam_role.polaris_storage_broker_role.arn
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "pod_attach_assume" {
  role       = aws_iam_role.polaris_pod_role.name
  policy_arn = aws_iam_policy.polaris_pod_assume_policy.arn
}

output "polaris_pod_role_arn" {
  value = aws_iam_role.polaris_pod_role.arn
}

output "polaris_storage_broker_role_arn" {
  value = aws_iam_role.polaris_storage_broker_role.arn
}

output "s3_bucket_name" {
  value = aws_s3_bucket.lakehouse_bucket.id
}
```

---

## 3. Production Kubernetes Helm Custom Values (`values.yaml`)

Use these production overrides with the official Polaris Helm chart on EKS or GKE. This configuration hooks Polaris directly into AWS RDS PostgreSQL, binds Kubernetes Service Accounts to AWS IRSA, and configures secure OAuth token issuance.

```yaml
replicaCount: 3

image:
  repository: apache/polaris
  pullPolicy: IfNotPresent
  tag: "0.1.0"

serviceAccount:
  create: true
  name: "polaris-catalog-sa"
  annotations:
    eks.amazonaws.com/role-arn: "arn:aws:iam::123456789012:role/polaris-catalog-pod-role-production"

podAnnotations:
  prometheus.io/scrape: "true"
  prometheus.io/path: "/q/metrics"
  prometheus.io/port: "8181"

podSecurityContext:
  runAsNonRoot: true
  runAsUser: 10001
  fsGroup: 10001
  seccompProfile:
    type: RuntimeDefault

securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop:
      - ALL

resources:
  limits:
    cpu: "4"
    memory: 8Gi
  requests:
    cpu: "2"
    memory: 4Gi

env:
  - name: QUARKUS_DATASOURCE_DB_KIND
    value: "postgresql"
  - name: QUARKUS_DATASOURCE_JDBC_URL
    value: "jdbc:postgresql://polaris-rds-prod.internal.domain:5432/polaris_catalog"
  - name: QUARKUS_DATASOURCE_USERNAME
    valueFrom:
      secretKeyRef:
        name: polaris-db-credentials
        key: username
  - name: QUARKUS_DATASOURCE_PASSWORD
    valueFrom:
      secretKeyRef:
        name: polaris-db-credentials
        key: password
  - name: POLARIS_FEATURES_DEFAULTS_ORG_APACHE_POLARIS_FEATURES_OFFLINE_TOKEN_SERVICE
    value: "true"
  - name: POLARIS_FEATURES_DEFAULTS_ORG_APACHE_POLARIS_FEATURES_AUTHENTICATOR
    value: "org.apache.polaris.service.auth.OAuthTokenManager"
  - name: AWS_REGION
    value: "us-east-1"
  - name: AWS_STS_REGIONAL_ENDPOINTS
    value: "regional"

service:
  type: ClusterIP
  port: 8181
  targetPort: 8181

ingress:
  enabled: true
  className: "alb"
  annotations:
    alb.ingress.kubernetes.io/scheme: internal
    alb.ingress.kubernetes.io/target-type: ip
    alb.ingress.kubernetes.io/listen-ports: '[{"HTTPS":443}]'
    alb.ingress.kubernetes.io/certificate-arn: "arn:aws:acm:us-east-1:123456789012:certificate/abc-123"
  hosts:
    - host: polaris.internal.domain
      paths:
        - path: /
          pathType: Prefix

livenessProbe:
  httpGet:
    path: /health/live
    port: 8181
  initialDelaySeconds: 15
  periodSeconds: 10
  timeoutSeconds: 5
  failureThreshold: 3

readinessProbe:
  httpGet:
    path: /health/ready
    port: 8181
  initialDelaySeconds: 20
  periodSeconds: 10
  timeoutSeconds: 5
  failureThreshold: 3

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

## 4. Bootstrapping Polaris Catalog & RBAC via REST API

Execute this administrative bash bootstrap script to initialize the Polaris catalog, register the storage credential role mapping, create a namespace, and generate an OAuth2 client credential pair for downstream query engines.

### `bootstrap-polaris.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail

POLARIS_HOST="http://localhost:8181"
ADMIN_CLIENT_ID="root"
ADMIN_CLIENT_SECRET="secret"
STORAGE_ROLE_ARN="arn:aws:iam::123456789012:role/polaris-storage-broker-role-production"
S3_BUCKET="iceberg-lakehouse-data-us-east-1-production"

echo "==> 1. Fetching Admin Bearer Token..."
TOKEN_RESPONSE=$(curl -s -X POST "${POLARIS_HOST}/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=${ADMIN_CLIENT_ID}&client_secret=${ADMIN_CLIENT_SECRET}&scope=PRINCIPAL_ROLE:ALL")

ACCESS_TOKEN=$(echo "${TOKEN_RESPONSE}" | grep -o '"access_token":"[^"]*' | cut -d'"' -f4)

if [ -z "${ACCESS_TOKEN}" ]; then
  echo "ERROR: Failed to authenticate to Polaris."
  exit 1
fi
echo "SUCCESS: Admin Token generated."

echo "==> 2. Creating Catalog: lakehouse_prod..."
curl -s -X POST "${POLARIS_HOST}/api/management/v1/catalogs" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "catalog": {
      "name": "lakehouse_prod",
      "type": "INTERNAL",
      "readOnly": false,
      "properties": {
        "default-base-location": "s3://'"${S3_BUCKET}"'/lakehouse_prod/"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "roleArn": "'"${STORAGE_ROLE_ARN}"'",
        "allowedLocations": [
          "s3://'"${S3_BUCKET}"'/lakehouse_prod/"
        ]
      }
    }
  }' | tr -d '\n'
echo ""

echo "==> 3. Creating Namespace: analytics..."
curl -s -X POST "${POLARIS_HOST}/api/catalog/v1/lakehouse_prod/namespaces" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "namespace": ["analytics"],
    "properties": {
      "owner": "analytics_data_engineering"
    }
  }' | tr -d '\n'
echo ""

echo "==> 4. Creating Dedicated Engine Principal (trino_spark_client)..."
PRINCIPAL_RESP=$(curl -s -X POST "${POLARIS_HOST}/api/management/v1/principals" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "principal": {
      "name": "trino_spark_client"
    }
  }')
echo "${PRINCIPAL_RESP}"

CLIENT_ID=$(echo "${PRINCIPAL_RESP}" | grep -o '"clientId":"[^"]*' | cut -d'"' -f4)
CLIENT_SECRET=$(echo "${PRINCIPAL_RESP}" | grep -o '"clientSecret":"[^"]*' | cut -d'"' -f4)

echo "==> 5. Creating Principal Role & Assigning Privileges..."
curl -s -X POST "${POLARIS_HOST}/api/management/v1/principal-roles" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "principalRole": {
      "name": "data_engineer_role"
    }
  }'

curl -s -X PUT "${POLARIS_HOST}/api/management/v1/principals/trino_spark_client/principal-roles" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "principalRole": {
      "name": "data_engineer_role"
    }
  }'

# Assign CATALOG_MANAGE_CONTENT to the role on lakehouse_prod
curl -s -X PUT "${POLARIS_HOST}/api/management/v1/catalogs/lakehouse_prod/catalog-roles/catalog_admin/grants" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "type": "principalRole",
    "name": "data_engineer_role"
  }'

echo "=========================================================================="
echo "POLARIS BOOTSTRAP COMPLETE"
echo "Client ID:     ${CLIENT_ID}"
echo "Client Secret: ${CLIENT_SECRET}"
echo "Catalog Name:  lakehouse_prod"
echo "Base Location: s3://${S3_BUCKET}/lakehouse_prod/"
echo "=========================================================================="
```

---

## 5. Multi-Engine Connection Blueprints

The following templates allow various engines to connect to Polaris with OAuth2 credentials and credential vending enabled. Polaris automatically handles table metadata access control and dispenses temporal S3 tokens, eliminating the need for hardcoded AWS keys on individual engines.

```
+---------------------------------------------------------------------------------------+
|                                    Apache Polaris                                     |
+---------------------------------------------------------------------------------------+
          ^                                 ^                         ^               ^
          | OAuth2                          | OAuth2                  | OAuth2        | OAuth2
          v                                 v                         v               v
+------------------+             +--------------------+            +-------+    +-----------+
|      Trino       |             |   PySpark / EMR    |            |DuckDB |    | Snowflake |
| lakehouse.prop   |             | spark-defaults.conf|            | Python|    | Ext Vol   |
+------------------+             +--------------------+            +-------+    +-----------+
```

### Engine 1: Trino Connection Blueprint

File location: `/etc/trino/catalog/lakehouse.properties`

```properties
# Connector Identification
connector.name=iceberg
iceberg.catalog.type=rest

# Polaris REST Endpoint and Catalog Targeting
iceberg.rest-catalog.uri=https://polaris.internal.domain/api/catalog
iceberg.rest-catalog.warehouse=lakehouse_prod

# OAuth2 Authentication Flow
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.credential=client-id-here:client-secret-here
iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:data_engineer_role

# Polaris Credential Vending Configuration
# Enables Trino to use temporary AWS credentials provided by Polaris per REST payload
iceberg.rest-catalog.vended-credentials-enabled=true

# Optimization Policies for Production
iceberg.max-partitions-per-writer=100
iceberg.target-max-file-size=512MB
iceberg.writer-sort-buffer-size=64MB
hive.metastore.authentication.type=NONE
```

---

### Engine 2: PySpark & Spark SQL Blueprint

#### `spark-defaults.conf`

```properties
# Packaging and Extensions
spark.jars.packages                                  org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,software.amazon.awssdk:bundle:2.25.31,software.amazon.awssdk:url-connection-client:2.25.31
spark.sql.extensions                                 org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions

# Catalog Definitions
spark.sql.defaultCatalog                             lakehouse_prod
spark.sql.catalog.lakehouse_prod                     org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lakehouse_prod.type                rest
spark.sql.catalog.lakehouse_prod.uri                 https://polaris.internal.domain/api/catalog
spark.sql.catalog.lakehouse_prod.warehouse           lakehouse_prod

# Authentication (OAuth2)
spark.sql.catalog.lakehouse_prod.credential          client-id-here:client-secret-here
spark.sql.catalog.lakehouse_prod.scope               PRINCIPAL_ROLE:data_engineer_role
spark.sql.catalog.lakehouse_prod.oauth2-server-uri   https://polaris.internal.domain/api/catalog/v1/oauth/tokens

# IO and Storage Configuration (Using Polaris Vended Tokens)
spark.sql.catalog.lakehouse_prod.header.X-Iceberg-Access-Delegation  vended-credentials
spark.sql.catalog.lakehouse_prod.io-impl                             org.apache.iceberg.aws.s3.S3FileIO
```

#### Executable PySpark Script: `pyspark_polaris_pipeline.py`

```python
#!/usr/bin/env python3
import sys
from pyspark.sql import SparkSession

def build_polaris_spark_session(client_id: str, client_secret: str, polaris_url: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName("Polaris-Iceberg-ETL-Pipeline")
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,software.amazon.awssdk:bundle:2.25.31,software.amazon.awssdk:url-connection-client:2.25.31")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse_prod", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse_prod.type", "rest")
        .config("spark.sql.catalog.lakehouse_prod.uri", f"{polaris_url}/api/catalog")
        .config("spark.sql.catalog.lakehouse_prod.warehouse", "lakehouse_prod")
        .config("spark.sql.catalog.lakehouse_prod.credential", f"{client_id}:{client_secret}")
        .config("spark.sql.catalog.lakehouse_prod.scope", "PRINCIPAL_ROLE:data_engineer_role")
        .config("spark.sql.catalog.lakehouse_prod.oauth2-server-uri", f"{polaris_url}/api/catalog/v1/oauth/tokens")
        .config("spark.sql.catalog.lakehouse_prod.header.X-Iceberg-Access-Delegation", "vended-credentials")
        .config("spark.sql.catalog.lakehouse_prod.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .getOrCreate()
    )

def main():
    CLIENT_ID = "client-id-here
