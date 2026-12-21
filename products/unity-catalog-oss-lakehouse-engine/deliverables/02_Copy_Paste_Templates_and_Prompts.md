# Module 2: Docker, Helm, SQL RBAC DDL & REST API Configuration Blueprints

This module provides fully implemented, production-hardened configurations, deployment manifests, security policies, SQL DDL, and automation scripts required to run Open-Source Unity Catalog (UC OSS) across local, hybrid, and enterprise cloud Kubernetes environments.

---

## Part 1: Production-Grade Docker Compose Stack

This multi-container stack deploys Unity Catalog OSS backed by PostgreSQL for catalog metadata, MinIO for S3-compatible lakehouse storage, and an Apache Spark 3.5.1 engine configured with Delta Lake and Apache Iceberg support.

### 1.1 Complete `docker-compose.yml`

```yaml
version: '3.8'

services:
  catalog-postgres:
    image: postgres:16.2-alpine
    container_name: uc-postgres
    restart: unless-stopped
    environment:
      POSTGRES_DB: unity_catalog
      POSTGRES_USER: uc_admin
      POSTGRES_PASSWORD: AdminSuperSecretPassword2024!
      PGDATA: /var/lib/postgresql/data/pgdata
    volumes:
      - postgres_data:/var/lib/postgresql/data
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U uc_admin -d unity_catalog"]
      interval: 5s
      timeout: 5s
      retries: 5
    networks:
      - uc-network

  lakehouse-storage:
    image: minio/minio:RELEASE.2024-05-10T01-41-38Z
    container_name: uc-minio
    restart: unless-stopped
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadminpassword99
    volumes:
      - minio_data:/data
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 5s
      timeout: 5s
      retries: 5
    networks:
      - uc-network

  storage-provisioner:
    image: minio/mc:RELEASE.2024-05-09T17-04-24Z
    container_name: uc-minio-provisioner
    depends_on:
      lakehouse-storage:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://lakehouse-storage:9000 minioadmin minioadminpassword99;
      /usr/bin/mc mb --ignore-existing local/lakehouse-data;
      /usr/bin/mc anonymous set download local/lakehouse-data;
      exit 0;
      "
    networks:
      - uc-network

  unity-catalog:
    image: unitycatalog/unitycatalog:0.1.0
    container_name: uc-server
    restart: unless-stopped
    depends_on:
      catalog-postgres:
        condition: service_healthy
      storage-provisioner:
        condition: service_completed_successfully
    ports:
      - "8080:8080"
    volumes:
      - ./etc/hibernate.properties:/home/unitycatalog/etc/hibernate.properties:ro
      - ./etc/server.properties:/home/unitycatalog/etc/server.properties:ro
    environment:
      JAVA_OPTS: "-Xms1024m -Xmx4096m -XX:+UseG1GC"
    healthcheck:
      test: ["CMD-SHELL", "curl -f -H 'Authorization: Bearer not-used' http://localhost:8080/api/2.1/unity-catalog/catalogs || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 10
    networks:
      - uc-network

  spark-engine:
    image: apache/spark:3.5.1
    container_name: uc-spark-engine
    user: root
    depends_on:
      unity-catalog:
        condition: service_healthy
    environment:
      SPARK_MODE: master
      AWS_ACCESS_KEY_ID: minioadmin
      AWS_SECRET_ACCESS_KEY: minioadminpassword99
    ports:
      - "4040:4040"
      - "10000:10000"
    volumes:
      - ./spark-conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro
      - ./scripts/spark-init.py:/opt/spark/work-dir/spark-init.py:ro
    command: >
      /opt/spark/bin/spark-submit
      --packages io.unitycatalog:unitycatalog-spark_2.12:0.1.0,io.delta:delta-spark_2.12:3.2.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262
      /opt/spark/work-dir/spark-init.py
    networks:
      - uc-network

networks:
  uc-network:
    driver: bridge

volumes:
  postgres_data:
  minio_data:
```

### 1.2 Unity Catalog Configuration Files

Create an `etc/` folder adjacent to `docker-compose.yml`.

#### `etc/hibernate.properties`
```properties
hibernate.connection.driver_class=org.postgresql.Driver
hibernate.connection.url=jdbc:postgresql://catalog-postgres:5432/unity_catalog
hibernate.connection.username=uc_admin
hibernate.connection.password=AdminSuperSecretPassword2024!
hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
hibernate.hbm2ddl.auto=update
hibernate.show_sql=false
hibernate.format_sql=false
hibernate.c3p0.min_size=5
hibernate.c3p0.max_size=30
hibernate.c3p0.timeout=1800
hibernate.c3p0.max_statements=50
```

#### `etc/server.properties`
```properties
server.env=prod
server.port=8080
server.authorization=disabled
s3.endpoint=http://lakehouse-storage:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key-id=minioadmin
s3.aws-secret-access-key=minioadminpassword99
```

### 1.3 Spark Engine Configuration

Create a `spark-conf/spark-defaults.conf` file:

```properties
spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,io.unitycatalog.spark.UCSingleCatalogExtension
spark.sql.catalog.unity=io.unitycatalog.spark.UCSingleCatalog
spark.sql.catalog.unity.uri=http://unity-catalog:8080
spark.sql.catalog.unity.token=not-used
spark.sql.catalog.unity.warehouse=s3a://lakehouse-data/warehouse
spark.sql.defaultCatalog=unity

spark.hadoop.fs.s3a.endpoint=http://lakehouse-storage:9000
spark.hadoop.fs.s3a.access.key=minioadmin
spark.hadoop.fs.s3a.secret.key=minioadminpassword99
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.connection.ssl.enabled=false
```

---

## Part 2: Kubernetes Helm & Manifest Blueprint

This configuration targets enterprise Kubernetes clusters (EKS, GKE, AKS) with persistent state handling, network isolation, and Pod Autoscaling.

### 2.1 Complete Kubernetes Deployment Manifest (`uc-k8s-bundle.yaml`)

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: unity-catalog-system
---
apiVersion: v1
kind: Secret
metadata:
  name: uc-db-secret
  namespace: unity-catalog-system
type: Opaque
stringData:
  DB_USER: "uc_root"
  DB_PASS: "HardenedEnterprisePostgresPass77!"
  AWS_ACCESS_KEY_ID: "AKIAEXAMPLETOKEN123"
  AWS_SECRET_ACCESS_KEY: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: uc-server-config
  namespace: unity-catalog-system
data:
  hibernate.properties: |
    hibernate.connection.driver_class=org.postgresql.Driver
    hibernate.connection.url=jdbc:postgresql://postgres-ha.unity-catalog-system.svc.cluster.local:5432/unity_catalog
    hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
    hibernate.hbm2ddl.auto=update
    hibernate.c3p0.min_size=10
    hibernate.c3p0.max_size=100
    hibernate.c3p0.timeout=300
  server.properties: |
    server.env=prod
    server.port=8080
    server.authorization=enabled
    s3.region=us-west-2
    s3.path-style-access=false
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: unity-catalog-server
  namespace: unity-catalog-system
  labels:
    app.kubernetes.io/name: unity-catalog-server
    app.kubernetes.io/part-of: lakehouse-governance
spec:
  replicas: 3
  selector:
    matchLabels:
      app.kubernetes.io/name: unity-catalog-server
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  template:
    metadata:
      labels:
        app.kubernetes.io/name: unity-catalog-server
    spec:
      containers:
        - name: uc-server
          image: unitycatalog/unitycatalog:0.1.0
          imagePullPolicy: IfNotPresent
          ports:
            - name: http-api
              containerPort: 8080
              protocol: TCP
          env:
            - name: JAVA_OPTS
              value: "-Xms2048m -Xmx4096m -XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=45"
            - name: UC_DB_USERNAME
              valueFrom:
                secretKeyRef:
                  name: uc-db-secret
                  key: DB_USER
            - name: UC_DB_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: uc-db-secret
                  key: DB_PASS
            - name: AWS_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef:
                  name: uc-db-secret
                  key: AWS_ACCESS_KEY_ID
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: uc-db-secret
                  key: AWS_SECRET_ACCESS_KEY
          resources:
            requests:
              cpu: "1000m"
              memory: "2048Mi"
            limits:
              cpu: "4000m"
              memory: "8192Mi"
          readinessProbe:
            httpGet:
              path: /api/2.1/unity-catalog/catalogs
              port: 8080
              httpHeaders:
                - name: Authorization
                  value: Bearer token-probe-ping
            initialDelaySeconds: 15
            periodSeconds: 10
            timeoutSeconds: 5
            failureThreshold: 3
          livenessProbe:
            httpGet:
              path: /api/2.1/unity-catalog/catalogs
              port: 8080
              httpHeaders:
                - name: Authorization
                  value: Bearer token-probe-ping
            initialDelaySeconds: 30
            periodSeconds: 20
            timeoutSeconds: 5
            failureThreshold: 5
          volumeMounts:
            - name: config-volume
              mountPath: /home/unitycatalog/etc/hibernate.properties
              subPath: hibernate.properties
              readOnly: true
            - name: config-volume
              mountPath: /home/unitycatalog/etc/server.properties
              subPath: server.properties
              readOnly: true
      volumes:
        - name: config-volume
          configMap:
            name: uc-server-config
---
apiVersion: v1
kind: Service
metadata:
  name: unity-catalog-service
  namespace: unity-catalog-system
  labels:
    app.kubernetes.io/name: unity-catalog-server
spec:
  type: ClusterIP
  ports:
    - name: http
      port: 8080
      targetPort: 8080
      protocol: TCP
  selector:
    app.kubernetes.io/name: unity-catalog-server
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: unity-catalog-ingress
  namespace: unity-catalog-system
  annotations:
    kubernetes.io/ingress.class: "nginx"
    cert-manager.io/cluster-issuer: "letsencrypt-production"
    nginx.ingress.kubernetes.io/backend-protocol: "HTTP"
    nginx.ingress.kubernetes.io/proxy-body-size: "64m"
spec:
  tls:
    - hosts:
        - uc.lakehouse.enterprise.internal
      secretName: uc-tls-certificate
  rules:
    - host: uc.lakehouse.enterprise.internal
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: unity-catalog-service
                port:
                  number: 8080
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: unity-catalog-hpa
  namespace: unity-catalog-system
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: unity-catalog-server
  minReplicas: 3
  maxReplicas: 10
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
```

---

## Part 3: Cloud IAM & Credential Vending Configurations

### 3.1 AWS Security Token Service (STS) Role-Vending Architecture

#### Bucket Policy: Lakehouse Root Path Protection (`s3-bucket-policy.json`)
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "EnforceTLSRequestsOnly",
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": [
        "arn:aws:s3:::prod-lakehouse-gold-data",
        "arn:aws:s3:::prod-lakehouse-gold-data/*"
      ],
      "Condition": {
        "Bool": {
          "aws:SecureTransport": "false"
        }
      }
    },
    {
      "Sid": "DelegateToUnityCatalogVendingRole",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::123456789012:role/UnityCatalogServerVendingRole"
      },
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": [
        "arn:aws:s3:::prod-lakehouse-gold-data",
        "arn:aws:s3:::prod-lakehouse-gold-data/*"
      ]
    }
  ]
}
```

#### Trust Policy for Unity Catalog Server Role (`trust-policy.json`)
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-west-2.amazonaws.com/id/EXAMPLEEKSCLUSTER001"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "oidc.eks.us-west-2.amazonaws.com/id/EXAMPLEEKSCLUSTER001:sub": "system:serviceaccount:unity-catalog-system:uc-server-sa",
          "oidc.eks.us-west-2.amazonaws.com/id/EXAMPLEEKSCLUSTER001:aud": "sts.amazonaws.com"
        }
      }
    }
  ]
}
```

#### Dynamic Downscoping Policy (STS AssumeRole Scope Template)
When vending credentials to engines (such as Trino or Spark), Unity Catalog generates dynamic session policies:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ScopedPathExecutionOnly",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": "arn:aws:s3:::prod-lakehouse-gold-data/finance/receivables/*"
    },
    {
      "Sid": "ScopedBucketListingConditions",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::prod-lakehouse-gold-data",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "finance/receivables/*",
            "finance/receivables"
          ]
        }
      }
    }
  ]
}
```

### 3.2 Azure AD Managed Identity (RBAC Model)

```bash
# 1. Assign Storage Blob Data Reader to Managed Identity with Scoped Directory Access
az role assignment create \
  --role "Storage Blob Data Contributor" \
  --assignee-object-id "00000000-0000-0000-0000-000000000000" \
  --assignee-principal-type "ServicePrincipal" \
  --scope "/subscriptions/sub-1234/resourceGroups/rg-lakehouse-prod/providers/Microsoft.Storage/storageAccounts/stlakehouseprod/blobServices/default/containers/gold-layer"
```

---

## Part 4: Production SQL DDL Blueprints (Access Control, RLS, CLS)

The open-source Unity Catalog executes declarative DDL through integrated engines (e.g., Databricks runtime, Spark SQL with UC plugins, and native Trino UC connectors). The following templates define governance parameters, storage credentials, schemas, and security boundaries.

### 4.1 Storage Credentials and External Locations

```sql
-- 1. Create Cloud Storage Credential mapped to AWS IAM Role
CREATE STORAGE CREDENTIAL IF NOT EXISTS aws_gold_storage_cred
  ENVIRONMENT (
    aws_iam_role = 'arn:aws:iam::123456789012:role/LakehouseStorageDelegationRole'
  )
  COMMENT = 'Root storage authorization credential for financial warehouse layers';

-- 2. Define External Location on S3 Target
CREATE EXTERNAL LOCATION IF NOT EXISTS el_finance_root
  URL 's3://prod-lakehouse-gold-data/finance/'
  WITH STORAGE CREDENTIAL aws_gold_storage_cred
  COMMENT = 'Restricted storage path dedicated to Corporate Finance assets';
```

### 4.2 Functional RBAC Hierarchy Initializer

```sql
-- Create Domain Specific Catalogs
CREATE CATALOG IF NOT EXISTS enterprise_gold
  COMMENT = 'Curated, ACID-compliant business domain models';

CREATE CATALOG IF NOT EXISTS enterprise_quarantine
  COMMENT = 'Rejected ingestion records violating audit validation checks';

-- Initialize Schemas
CREATE SCHEMA IF NOT EXISTS enterprise_gold.finance
  MANAGED LOCATION 's3://prod-lakehouse-gold-data/finance/schemas/managed/'
  COMMENT = 'Audited finance production ledger tables';

CREATE SCHEMA IF NOT EXISTS enterprise_gold.hr
  MANAGED LOCATION 's3://prod-lakehouse-gold-data/hr/schemas/managed/'
  COMMENT = 'Protected Employee Information';

-- Construct User Group Principals
-- (Assumes groups are synchronized via SCIM or defined at catalog root)
CREATE TABLE IF NOT EXISTS enterprise_gold.finance.revenue_ledger (
  transaction_id STRING,
  customer_id STRING,
  region_code STRING,
  revenue_amount DECIMAL(18, 4),
  tax_amount DECIMAL(18, 4),
  ssn_tin STRING,
  transaction_timestamp TIMESTAMP
)
USING DELTA
LOCATION 's3://prod-lakehouse-gold-data/finance/revenue_ledger';
```

### 4.3 Fine-Grained Row-Level Security (RLS) Filter Implementation

Row-level filters enforce access boundaries at the catalog level. Engines evaluate filter predicates automatically during query execution.

```sql
-- Define Deterministic Row-Filter User-Defined Function (UDF)
CREATE OR REPLACE FUNCTION enterprise_gold.finance.regional_access_filter(region_code STRING)
RETURN IF(
  IS_ACCOUNT_GROUP_MEMBER('global_data_admins'), 
  true,
  region_code = (
    CASE 
      WHEN IS_ACCOUNT_GROUP_MEMBER('na_analysts') THEN 'NA'
      WHEN IS_ACCOUNT_GROUP_MEMBER('emea_analysts') THEN 'EMEA'
      WHEN IS_ACCOUNT_GROUP_MEMBER('apac_analysts') THEN 'APAC'
      ELSE 'DENY'
    END
  )
);

-- Apply Row Filter onto Revenue Ledger
ALTER TABLE enterprise_gold.finance.revenue_ledger
  SET ROW FILTER enterprise_gold.finance.regional_access_filter ON (region_code);
```

### 4.4 Dynamic Column-Level Masking (CLS)

Column-masking expressions protect sensitive PII, allowing targeted roles to view raw data while redacting or tokenizing values for all other users.

```sql
-- Define Column Masking UDF for Social Security / Tax Identifiers
CREATE OR REPLACE FUNCTION enterprise_gold.finance.tax_id_mask(val STRING)
RETURN IF(
  IS_ACCOUNT_GROUP_MEMBER('finance_compliance_officers'), 
  val, 
  CONCAT('***-**-', RIGHT(val, 4))
);

-- Define Column Masking UDF for Financial Metric Redaction
CREATE OR REPLACE FUNCTION enterprise_gold.finance.revenue_mask(amt DECIMAL(18, 4))
RETURN IF(
  IS_ACCOUNT_GROUP_MEMBER('executive_board') OR IS_ACCOUNT_GROUP_MEMBER('finance_directors'),
  amt,
  CAST(NULL AS DECIMAL(18, 4))
);

-- Bind Masks to Target Columns
ALTER TABLE enterprise_gold.finance.revenue_ledger 
  ALTER COLUMN ssn_tin SET MASK enterprise_gold.finance.tax_id_mask;

ALTER TABLE enterprise_gold.finance.revenue_ledger 
  ALTER COLUMN revenue_amount SET MASK enterprise_gold.finance.revenue_mask;
```

### 4.5 Production Grant and Revoke Matrices

```sql
-- Revoke Public Default Access
REVOKE ALL PRIVILEGES ON CATALOG enterprise_gold FROM `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA enterprise_gold.finance FROM `account users`;
REVOKE ALL PRIVILEGES ON TABLE enterprise_gold.finance.revenue_ledger FROM `account users`;

-- Role: Operations & Infrastructure Admin
GRANT USAGE, CREATE ON CATALOG enterprise_gold TO `lakehouse_engineers`;
GRANT USAGE, CREATE, MODIFY ON SCHEMA enterprise_gold.finance TO `lakehouse_engineers`;
GRANT ALL PRIVILEGES ON TABLE enterprise_gold.finance.revenue_ledger TO `lakehouse_engineers`;

-- Role: Business Line Analysts
GRANT USAGE ON CATALOG enterprise_gold TO `na_analysts`;
GRANT USAGE ON SCHEMA enterprise_gold.finance TO `na_analysts`;
GRANT SELECT ON TABLE enterprise_gold.finance.revenue_ledger TO `na_analysts`;

-- Role: Compliance Auditor (Requires Read & Raw Visibility)
GRANT USAGE ON CATALOG enterprise_gold TO `finance_compliance_officers`;
GRANT USAGE ON SCHEMA enterprise_gold.finance TO `finance_compliance_officers`;
GRANT SELECT ON TABLE enterprise_gold.finance.revenue_ledger TO `finance_compliance_officers`;
```

---

## Part 5: Complete REST API Automation Engine

This script automates catalog provisioning, schema creation, table registration, and permission synchronization against the Unity Catalog OSS REST API specification.

Save this script as `uc_bootstrap_orchestrator.py`.

```python
#!/usr/bin/env python3
"""
Unity Catalog OSS REST API Enterprise Automation Engine.
Executes declarative deployment against UC Server Endpoints.
Compatible with Python 3.9+
"""

import os
import sys
import json
import logging
from typing import Dict, Any, List, Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("unity-catalog-provisioner")


class UnityCatalogClient:
    def __init__(self, base_url: str, bearer_token: Optional[str] = None):
        self.base_url = base_url.rstrip("/")
        self.endpoint_prefix = f"{self.base_url}/api/2.1/unity-catalog"
        self.session = requests.Session()
        
        # Configure enterprise-grade retry policy
        retries = Retry(
            total=5,
            backoff_factor=1.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "PUT", "DELETE", "OPTIONS", "POST"]
        )
        self.session.mount("http://", HTTPAdapter(max_retries=retries))
        self.session.mount("https://", HTTPAdapter(max_retries=retries))
        
        token = bearer_token or os.getenv("UC_TOKEN", "default-insecure-token")
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "Production-UC-Provisioner/1.0"
        })

    def _execute(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.endpoint_prefix}{path}"
        try:
            response = self.session.request(method=method, url=url, json=payload, timeout=30)
            if response.status_code == 409:
                logger.warning(f"Resource collision: Object at {url} already exists (HTTP 409).")
                return {"status": "exists", "payload": response.json() if response.text else {}}
            
            response.raise_for_status()
            return response.json() if response.text else {"status": "success"}
        except requests.exceptions.HTTPError as http_err:
            logger.error(f"HTTP Failure [{response.status_code}] for {method} {url}: {response.text}")
            raise http_err
        except requests.exceptions.RequestException as req_err:
            logger.error(f"Transport Failure on {method} {url}: {str(req_err)}")
            raise req_err

    # ----------------- Catalogs API -----------------
    def create_catalog(self, name: str, comment: str, properties: Dict[str, str] = {}) -> Dict[str, Any]:
        logger.info(f"Synchronizing Catalog: {name}")
        payload = {
            "name": name,
            "comment": comment,
            "properties": properties
        }
        return self._execute("POST", "/catalogs", payload)

    def list_catalogs(self) -> List[Dict[str, Any]]:
        result = self._execute("GET", "/catalogs")
        return result.get("catalogs", [])

    # ----------------- Schemas API -----------------
    def create_schema(self, catalog_name: str, schema_name: str, comment: str) -> Dict[str, Any]:
        logger.info(f"Synchronizing Schema: {catalog_name}.{schema_name}")
        payload = {
            "name": schema_name,
            "catalog_name": catalog_name,
            "comment": comment
        }
        return self._execute("POST", "/schemas", payload)

    # ----------------- Tables API -----------------
    def create_table(
        self,
        catalog_name: str,
        schema_name: str,
        table_name: str,
        columns: List[Dict[str, Any]],
        storage_location: str,
        table_format: str = "DELTA",
        table_type: str = "EXTERNAL"
    ) -> Dict[str, Any]:
        logger.info(f"Provisioning Table: {catalog_name}.{schema_name}.{table_name}")
        payload = {
            "name": table_name,
            "catalog_name": catalog_name,
            "schema_name": schema_name,
            "table_type": table_type,
            "data_source_format": table_format,
            "columns": columns,
            "storage_location": storage_location
        }
        return self._execute("POST", "/tables", payload)

    # ----------------- Permissions API -----------------
    def update_permissions(
        self,
        securable_type: str,
        full_name: str,
        changes: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        changes structure:
        [
            {
                "principal": "analysts_group",
                "add": ["SELECT", "MODIFY"],
                "remove": []
            }
        ]
        """
        logger.info(f"Updating Permissions for {securable_type}: {full_name}")
        payload = {"changes": changes}
        return self._execute("PATCH", f"/permissions/{securable_type}/{full_name}", payload)


# Declarative Infrastructure Configuration Definition
DESIRED_STATE = {
    "catalogs": [
        {
            "name": "corporate_analytics",
            "comment": "Master Enterprise Analytics Data Assets",
            "
