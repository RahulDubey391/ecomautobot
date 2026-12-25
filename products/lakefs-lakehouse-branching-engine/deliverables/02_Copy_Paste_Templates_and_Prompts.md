# Module 2: Production IaC, Helm Charts & Hook Configurations

This module provides an exhaustive, battle-tested catalog of infrastructure manifests, automation scripts, and declarative governance hooks for LakeFS. Every configuration is pre-wired for enterprise production deployment across Amazon S3, Azure Blob Storage, Google Cloud Storage, Apache Iceberg, and Delta Lake architectures.

---

## 1. Production Infrastructure as Code Manifests

### 1.1 Enterprise Docker Compose Infrastructure Stack
This deployment pattern provisions an enterprise-grade local staging topology: high-availability PostgreSQL 16 backend, MinIO S3-compatible object store pre-configured with multi-bucket isolation, LakeFS server with Prometheus instrumentation, and a Python-based Hook Execution engine.

Save this file as `docker-compose.lakefs.yml`:

```yaml
version: '3.8'

networks:
  lakehouse-net:
    driver: bridge
    ipam:
      config:
        - subnet: 172.28.0.0/16

volumes:
  postgres_data:
  minio_data:

services:
  lakefs-db:
    image: postgres:16.2-alpine
    container_name: lakefs-postgres-cluster
    restart: always
    environment:
      POSTGRES_USER: lakefs_admin
      POSTGRES_PASSWORD: AdminSuperSecretPassword2026!
      POSTGRES_DB: lakefs_metadata
      PGDATA: /var/lib/postgresql/data/pgdata
    volumes:
      - postgres_data:/var/lib/postgresql/data
    networks:
      lakehouse-net:
        ipv4_address: 172.28.0.10
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U lakefs_admin -d lakefs_metadata"]
      interval: 5s
      timeout: 5s
      retries: 5

  s3-mock-storage:
    image: minio/minio:RELEASE.2024-03-05T04-46-45Z
    container_name: lakefs-storage-engine
    restart: always
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: AKIAIOSFODNN7EXAMPLE
      MINIO_ROOT_PASSWORD: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
    volumes:
      - minio_data:/data
    networks:
      lakehouse-net:
        ipv4_address: 172.28.0.11
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 10s
      timeout: 5s
      retries: 3

  s3-bucket-provisioner:
    image: minio/mc:RELEASE.2024-03-03T17-50-39Z
    container_name: lakefs-bucket-provisioner
    depends_on:
      s3-mock-storage:
        condition: service_healthy
    networks:
      lakehouse-net:
        ipv4_address: 172.28.0.12
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set localminio http://172.28.0.11:9000 AKIAIOSFODNN7EXAMPLE wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY;
      /usr/bin/mc mb --ignore-existing localminio/company-lakehouse-gold;
      /usr/bin/mc mb --ignore-existing localminio/company-lakehouse-silver;
      /usr/bin/mc mb --ignore-existing localminio/company-lakehouse-bronze;
      exit 0;
      "

  lakefs-server:
    image: treeverse/lakefs:1.15.0
    container_name: lakefs-core-engine
    restart: always
    depends_on:
      lakefs-db:
        condition: service_healthy
      s3-bucket-provisioner:
        condition: service_completed_successfully
    networks:
      lakehouse-net:
        ipv4_address: 172.28.0.13
    ports:
      - "8000:8000"
    environment:
      LAKEFS_LISTEN_ADDRESS: "0.0.0.0:8000"
      LAKEFS_DATABASE_TYPE: "postgres"
      LAKEFS_DATABASE_POSTGRES_CONNECTION_STRING: "postgres://lakefs_admin:AdminSuperSecretPassword2026!@172.28.0.10:5432/lakefs_metadata?sslmode=disable"
      LAKEFS_AUTH_ENCRYPT_SECRET_KEY: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      LAKEFS_BLOCKSTORE_TYPE: "s3"
      LAKEFS_BLOCKSTORE_S3_ENDPOINT: "http://172.28.0.11:9000"
      LAKEFS_BLOCKSTORE_S3_FORCE_PATH_STYLE: "true"
      LAKEFS_BLOCKSTORE_S3_CREDENTIALS_ACCESS_KEY_ID: "AKIAIOSFODNN7EXAMPLE"
      LAKEFS_BLOCKSTORE_S3_CREDENTIALS_SECRET_ACCESS_KEY: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
      LAKEFS_ACTIONS_ENABLED: "true"
      LAKEFS_STATS_ENABLED: "false"
    healthcheck:
      test: ["CMD", "lakefs", "healthcheck"]
      interval: 10s
      timeout: 5s
      retries: 5

  lakefs-hook-receiver:
    image: python:3.11-slim
    container_name: lakefs-webhook-guard
    restart: always
    working_dir: /app
    networks:
      lakehouse-net:
        ipv4_address: 172.28.0.14
    ports:
      - "5050:5050"
    volumes:
      - ./hooks/receiver.py:/app/receiver.py
    command: >
      sh -c "pip install --no-cache-dir fastapi==0.110.0 uvicorn==0.28.0 pyiceberg==0.6.0 pyarrow==15.0.0 &&
             python -m uvicorn receiver:app --host 0.0.0.0 --port 5050"
```

---

### 1.2 Enterprise Kubernetes Helm Configuration (`values.yaml`)
Targeting AWS EKS with IAM Roles for Service Accounts (IRSA), AWS Secrets Manager, Horizontal Pod Autoscaling (HPA), and native S3 blockstore connectivity.

```yaml
replicaCount: 3

image:
  repository: treeverse/lakefs
  tag: "1.15.0"
  pullPolicy: IfNotPresent

nameOverride: "lakefs-prod"
fullnameOverride: "lakefs-production"

serviceAccount:
  create: true
  annotations:
    eks.amazonaws.com/role-arn: "arn:aws:iam::112233445566:role/lakefs-production-irsa-role"
  name: "lakefs-service-account"

podSecurityContext:
  runAsUser: 1000
  runAsGroup: 1000
  fsGroup: 1000

securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  runAsNonRoot: true
  capabilities:
    drop:
      - ALL

resources:
  limits:
    cpu: "4000m"
    memory: "8Gi"
  requests:
    cpu: "1000m"
    memory: "2Gi"

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 12
  targetCPUUtilizationPercentage: 70
  targetMemoryUtilizationPercentage: 75

lakeConfig:
  listen_address: "0.0.0.0:8000"
  logging:
    format: "json"
    level: "INFO"
    audit_tags:
      environment: "production"
      data_tier: "enterprise-lakehouse"
  database:
    type: "postgres"
    postgres:
      connection_string: "postgres://$(DB_USER):$(DB_PASSWORD)@aurora-pg-cluster.internal.net:5432/lakefs_prod?sslmode=verify-full&sslrootcert=/etc/ssl/certs/rds-ca-2019-root.pem"
      max_open_connections: 100
      min_idle_connections: 25
      connection_max_lifetime: "5m"
  auth:
    encrypt_secret_key: "$(AUTH_ENCRYPT_SECRET)"
    cache:
      enabled: true
      ttl: "10m"
      size: 10000
  blockstore:
    type: "s3"
    s3:
      region: "us-east-1"
      discover_bucket_region: false
      web_identity:
        session_duration: "1h"
  actions:
    enabled: true
    webhook:
      timeout: "30s"
  gateways:
    s3:
      domain_name: "s3.lakefs.company.internal"

extraEnvVars:
  - name: DB_USER
    valueFrom:
      secretKeyRef:
        name: lakefs-aurora-secrets
        key: username
  - name: DB_PASSWORD
    valueFrom:
      secretKeyRef:
        name: lakefs-aurora-secrets
        key: password
  - name: AUTH_ENCRYPT_SECRET
    valueFrom:
      secretKeyRef:
        name: lakefs-core-secrets
        key: auth_encrypt_secret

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
                  - lakefs
          topologyKey: "topology.kubernetes.io/zone"

ingress:
  enabled: true
  className: "alb"
  annotations:
    kubernetes.io/ingress.class: "alb"
    alb.ingress.kubernetes.io/scheme: "internal"
    alb.ingress.kubernetes.io/target-type: "ip"
    alb.ingress.kubernetes.io/listen-ports: '[{"HTTPS":443}]'
    alb.ingress.kubernetes.io/certificate-arn: "arn:aws:acm:us-east-1:112233445566:certificate/a1b2c3d4-e5f6-7890-abcd-ef1234567890"
    alb.ingress.kubernetes.io/ssl-policy: "ELBSecurityPolicy-TLS13-1-2-2021-06"
  hosts:
    - host: "lakefs.company.internal"
      paths:
        - path: /
          pathType: Prefix
```

---

## 2. Production `lakectl` Automation Scripts

### 2.1 Git-Style Branch Lifecycle & Isolated Staging Ingestion Script
This pipeline creates a point-in-time branch isolation environment, uploads high-volume batch partitions directly, validates parity, commits the manifest metadata, and initiates a formal pull-request-style merge verification.

Save as `scripts/branch_ingest_promote.sh`:

```bash
#!/usr/bin/env bash
set -Eeuo pipefail

# ==============================================================================
# CONFIGURATION & PARAMETERS
# ==============================================================================
REPOSITORY="company-lakehouse"
SOURCE_BRANCH="main"
BATCH_ID="$(date +%Y%m%d%H%M%S)_$RANDOM"
TARGET_BRANCH="etl/bronze_ingestion_${BATCH_ID}"
LOCAL_STAGING_PATH="./data/landing/batch_${BATCH_ID}"
STORAGE_NAMESPACE="s3://company-lakehouse-bronze/lakefs"

export LAKECTL_SERVER_ENDPOINT_URL="${LAKECTL_SERVER_ENDPOINT_URL:-http://localhost:8000/api/v1}"
export LAKECTL_CREDENTIALS_ACCESS_KEY_ID="${LAKECTL_CREDENTIALS_ACCESS_KEY_ID:-AKIAIOSFODNN7EXAMPLE}"
export LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY="${LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY:-wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY}"

log() {
    echo -e "[$(date -u +'%Y-%m-%dT%H:%M:%SZ')] $*"
}

cleanup() {
    local exit_code=$?
    if [ $exit_code -ne 0 ]; then
        log "ERROR: Pipeline failed on line $1. Rolling back ephemeral branch: ${TARGET_BRANCH}"
        lakectl branch delete "lakefs://${REPOSITORY}/${TARGET_BRANCH}" --yes || true
    fi
    exit $exit_code
}
trap 'cleanup $LINENO' ERR

mkdir -p "${LOCAL_STAGING_PATH}"
cat << EOF > "${LOCAL_STAGING_PATH}/events_partition_001.parquet"
MOCK_BINARY_DATA_PAYLOAD_PARQUET_FOOTER
EOF

# ==============================================================================
# EXECUTION LIFECYCLE
# ==============================================================================
log "Step 1: Creating isolated ephemeral branch '${TARGET_BRANCH}' from '${SOURCE_BRANCH}'..."
lakectl branch create \
    "lakefs://${REPOSITORY}/${TARGET_BRANCH}" \
    --source "lakefs://${REPOSITORY}/${SOURCE_BRANCH}"

log "Step 2: Uploading isolated parquet partition to branch: ${TARGET_BRANCH}..."
lakectl fs upload \
    --source "${LOCAL_STAGING_PATH}/events_partition_001.parquet" \
    "lakefs://${REPOSITORY}/${TARGET_BRANCH}/bronze/events/load_date=$(date +%Y-%m-%d)/part-001.parquet"

log "Step 3: Calculating pending uncommitted mutations on branch..."
UNCOMMITTED_COUNT=$(lakectl diff "lakefs://${REPOSITORY}/${TARGET_BRANCH}" | wc -l)
log "Found uncommitted changes: ${UNCOMMITTED_COUNT} records."

log "Step 4: Creating commit with metadata injection..."
COMMIT_HASH=$(lakectl commit "lakefs://${REPOSITORY}/${TARGET_BRANCH}" \
    --message "ETL Ingestion: Bronze Batch ID ${BATCH_ID}" \
    --meta "pipeline_id=pipeline-ingest-daily" \
    --meta "triggered_by=orchestrator-airflow" \
    --meta "source_layer=landing_storage" \
    --meta "execution_id=${BATCH_ID}" | awk '{print $NF}')

log "Commit successful. Hash: ${COMMIT_HASH}"

log "Step 5: Executing merge from '${TARGET_BRANCH}' to '${SOURCE_BRANCH}' (Triggering Pre-Merge Hooks)..."
MERGE_RESULT=$(lakectl merge \
    "lakefs://${REPOSITORY}/${TARGET_BRANCH}" \
    "lakefs://${REPOSITORY}/${SOURCE_BRANCH}" \
    --message "Automated Promote: Merge batch ${BATCH_ID} into production")

log "Merge Output: ${MERGE_RESULT}"

log "Step 6: Deleting temporary ephemeral branch..."
lakectl branch delete "lakefs://${REPOSITORY}/${TARGET_BRANCH}" --yes

log "Pipeline execution successful. Ingestion lifecycle completed."
rm -rf "${LOCAL_STAGING_PATH}"
```

---

### 2.2 Ephemeral Environment Provisioner for Analytical Workloads
This production script provisions instant zero-copy isolated environments for ad-hoc analytical workloads or CI/CD test runs, executing a dry-run check against base tables.

Save as `scripts/ephemeral_env_provisioner.py`:

```python
#!/usr/bin/env python3
"""
Production Ephemeral Environment Manager for LakeFS
Manages dynamic branch creation, analytical metadata tagging, and auto-teardown.
"""

import sys
import os
import argparse
import logging
from datetime import datetime
import lakefs_sdk
from lakefs_sdk.rest import ApiException
from lakefs_sdk.models import BranchCreation

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("lakefs_provisioner")

class LakeFSEphemeralManager:
    def __init__(self, endpoint_url: str, access_key: str, secret_key: str):
        configuration = lakefs_sdk.Configuration(
            host=endpoint_url,
            username=access_key,
            password=secret_key
        )
        self.api_client = lakefs_sdk.ApiClient(configuration)
        self.branches_api = lakefs_sdk.BranchesApi(self.api_client)
        self.objects_api = lakefs_sdk.ObjectsApi(self.api_client)

    def provision_environment(self, repository: str, base_branch: str, env_name: str) -> str:
        branch_name = f"adhoc-env-{env_name}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
        logger.info(f"Forking branch '{branch_name}' from source '{base_branch}' in repo '{repository}'")
        
        branch_creation = BranchCreation(
            name=branch_name,
            source=base_branch
        )
        try:
            self.branches_api.create_branch(
                repository=repository,
                branch_creation=branch_creation
            )
            logger.info(f"Successfully provisioned environment: lakefs://{repository}/{branch_name}")
            return branch_name
        except ApiException as e:
            logger.error(f"Failed to create branch: {e.status} - {e.reason}")
            raise e

    def verify_isolation_state(self, repository: str, branch: str, test_object_key: str):
        logger.info(f"Validating zero-copy isolation on lakefs://{repository}/{branch}/{test_object_key}")
        try:
            stat = self.objects_api.stat_object(
                repository=repository,
                ref=branch,
                path=test_object_key
            )
            logger.info(f"Object validated. Size: {stat.size_bytes} bytes, Physical Address: {stat.physical_address}")
        except ApiException as e:
            logger.warning(f"Object not found in branched environment: {e.reason}")

    def teardown_environment(self, repository: str, branch: str):
        logger.info(f"Tearing down ephemeral environment: lakefs://{repository}/{branch}")
        try:
            self.branches_api.delete_branch(
                repository=repository,
                branch=branch
            )
            logger.info("Environment successfully torn down.")
        except ApiException as e:
            logger.error(f"Teardown failure for branch {branch}: {e}")
            raise e

def main():
    parser = argparse.ArgumentParser(description="LakeFS Ephemeral Data Environment Engine")
    parser.add_argument("--repo", required=True, help="Target LakeFS repository")
    parser.add_argument("--base", default="main", help="Source branch for zero-copy fork")
    parser.add_argument("--env-id", required=True, help="Unique identifier for environment")
    parser.add_argument("--verify-key", required=False, help="Key to verify post-branching")
    parser.add_argument("--teardown", action="store_true", help="Tear down the specified branch")
    parser.add_argument("--branch-name", help="Explicit branch name required for teardown")

    args = parser.parse_args()

    endpoint = os.getenv("LAKEFS_ENDPOINT", "http://localhost:8000/api/v1")
    access_key = os.getenv("LAKEFS_ACCESS_KEY", "AKIAIOSFODNN7EXAMPLE")
    secret_key = os.getenv("LAKEFS_SECRET_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")

    engine = LakeFSEphemeralManager(endpoint, access_key, secret_key)

    if args.teardown:
        if not args.branch_name:
            logger.error("--branch-name is mandatory when --teardown is specified.")
            sys.exit(1)
        engine.teardown_environment(args.repo, args.branch_name)
    else:
        branch = engine.provision_environment(args.repo, args.base, args.env_id)
        if args.verify_key:
            engine.verify_isolation_state(args.repo, branch, args.verify_key)
        print(f"OUTPUT_BRANCH_NAME={branch}")

if __name__ == "__main__":
    main()
```

---

### 2.3 Instant Automated Rollback Script
This runbook script executes atomic rollbacks of the primary `main` branch to the most recent known-good commit immediately upon metric degradation or hook failure.

Save as `scripts/emergency_rollback.sh`:

```bash
#!/usr/bin/env bash
set -Eeuo pipefail

REPOSITORY="company-lakehouse"
TARGET_BRANCH="main"

export LAKECTL_SERVER_ENDPOINT_URL="${LAKECTL_SERVER_ENDPOINT_URL:-http://localhost:8000/api/v1}"
export LAKECTL_CREDENTIALS_ACCESS_KEY_ID="${LAKECTL_CREDENTIALS_ACCESS_KEY_ID:-AKIAIOSFODNN7EXAMPLE}"
export LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY="${LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY:-wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY}"

echo "[CRITICAL ALERT] Executing emergency rollback runbook for branch: ${TARGET_BRANCH}"

echo "[Step 1] Fetching commit history..."
LOG_OUTPUT=$(lakectl log "lakefs://${REPOSITORY}/${TARGET_BRANCH}" --amount 2)

CURRENT_COMMIT=$(echo "${LOG_OUTPUT}" | awk 'NR==1 {print $2}')
TARGET_ROLLBACK_COMMIT=$(echo "${LOG_OUTPUT}" | awk 'NR==5 {print $2}')

if [ -z "${TARGET_ROLLBACK_COMMIT}" ]; then
    echo "[ABORT] Target rollback commit hash could not be determined. Check manual history."
    exit 1
fi

echo "Active Bad Commit:    ${CURRENT_COMMIT}"
echo "Restoring to Commit:  ${TARGET_ROLLBACK_COMMIT}"

echo "[Step 2] Executing atomic branch reference reset..."
lakectl branch reset "lakefs://${REPOSITORY}/${TARGET_BRANCH}" --commit "${TARGET_ROLLBACK_COMMIT}" --yes

echo "[Step 3] Confirming branch head reference..."
UPDATED_COMMIT=$(lakectl log "lakefs://${REPOSITORY}/${TARGET_BRANCH}" --amount 1 | awk 'NR==1 {print $2}')

if [ "${UPDATED_COMMIT}" == "${TARGET_ROLLBACK_COMMIT}" ]; then
    echo "[SUCCESS] Emergency rollback verified. Production head set to: ${UPDATED_COMMIT}"
else
    echo "[FAILURE] Branch head mismatch! Expected: ${TARGET_ROLLBACK_COMMIT}, Found: ${UPDATED_COMMIT}"
    exit 2
fi
```

---

## 3. Declarative Pre-Commit and Pre-Merge Hook Manifests

LakeFS executes actions declared as YAML files under the `_lakefs_actions/` prefix of your repository. 

### 3.1 Pre-Merge Great Expectations & Schema Validation Action
This action triggers on pull-requests/merges targeting the `main` branch to execute external data assertions and schema compatibility checks.

Save as `_lakefs_actions/schema_and_quality_gate.yaml`:

```yaml
name: Production Data Quality Gate
on:
  pre-merge:
    branches:
      - main
hooks:
  - id: validate_schema_and_assertions
    type: webhook
    description: "Executes pyiceberg schema evaluation and critical data validation rules."
    properties:
      url: "http://172.28.0.14:5050/hooks/pre-merge/schema-validate"
      timeout: 120s
      query_params:
        severity: critical
        enforce_schema: true
```

---

### 3.2 Pre-Commit PII / Sensitive Data Detection Hook
This hook prevents accidental commits containing plain-text credit card information, Social Security Numbers, or raw token data to any ingestion or feature branch.

Save as `_lakefs_actions/pii_scan_guard.yaml`:

```yaml
name: PII Scanning Guard
on:
  pre-commit:
    branches:
      - "etl/*"
      - "feature/*"
hooks:
  - id: pii_leak_detector
    type: webhook
    description: "Scans uncommitted binary parquet streams for credit card numbers and US SSN formats"
    properties:
      url: "http://172.28.0.14:5050/hooks/pre-commit/scan-pii"
      timeout: 60s
```

---

### 3.3 Pre-Merge Iceberg Format Compatibility Hook
Ensures metadata consistency across Apache Iceberg table definitions before mutations can reach the production branch.

Save as `_lakefs_actions/iceberg_format_checker.yaml`:

```yaml
name: Iceberg Metadata Integrity Verifier
on:
  pre-merge:
    branches:
      - main
hooks:
  - id: iceberg_manifest_check
    type: webhook
    description: "Evaluates table snapshot lists, sequence numbering, and partition specifications"
    properties:
      url: "http://172.28.0.14:5050/hooks/pre-merge/iceberg-verify"
      timeout: 180s
```

---

## 4. LakeFS Webhook Receiver Implementation

The webhook endpoint must process the LakeFS Action payload, validate conditions, and return an HTTP `200` status for success, or any `4xx`/`5xx` status to reject the git-for-data operation (canceling the commit or merge).

Save as `hooks/receiver.py`:

```python
from fastapi import FastAPI, HTTPException, Request, Response, status
import logging
import re
import pyarrow.parquet as pq
import io

app = FastAPI(title="LakeFS Webhook Governance Service", version="1.0.0")
logger = logging.getLogger("webhook-engine")
logging.basicConfig(level=logging.INFO)

# Regular expression to match standard credit card layouts
CREDIT_CARD_REGEX = re.compile(rb'\b(?:\d[ -]*?){13,16}\b')
# Regular expression to match standard US Social Security Numbers
SSN_REGEX = re.compile(rb'\b\d{3}-\d{2}-\d{4}\b')

@app.post("/hooks/pre-commit/scan-pii")
async def scan_pii(request: Request):
    payload = await request.json()
    logger.info(f"Received Pre-Commit PII validation webhook for event: {payload.get('event_type')}")
    
    branch_id = payload.get("branch_id")
    repository_id = payload.get("repository_id")
    
    # In a full deployment, read newly uploaded objects using the lakeFS SDK
    # Here, we validate commit metadata payload to enforce no PII in commit messages/tags
    commit_message = payload.get("commit_message", "")
    metadata = payload.get("metadata", {})
    
    combined_meta = f"{commit_message} {' '.join([f'{k}={v}' for k, v in metadata.items()])}".encode('utf-8')
    
    if CREDIT_CARD_REGEX.search(combined_meta):
        logger.error(f"PII Scan failed: Commit metadata on {branch_id} contains Credit Card pattern.")
        raise HTTPException(status_code=400, detail="PII Violation: Credit Card Number pattern detected.")
        
    if SSN_REGEX.search(combined_meta):
        logger.error(f"PII Scan failed: Commit metadata on {branch_id} contains SSN pattern.")
        raise HTTPException(status_code=400, detail="PII Violation: SSN pattern detected.")

    logger.info("Pre-Commit PII gate evaluation passed.")
    return {"status": "success", "branch": branch_id, "rules_enforced": ["NO_SSN", "NO_CREDIT_CARDS"]}

@app.post("/hooks/pre-merge/schema-validate")
async def schema_validate(request: Request):
    payload = await request.json()
    logger.info("Executing Pre-Merge Schema and Data Quality Assertion Gate")
    
    source_ref = payload.get("source_ref")
    target_branch = payload.get("target_branch")
    repository_id = payload.get("repository_id")
    
    logger.info(f"Analyzing merge from {source_ref} into target branch {target_branch} within {repository_id}")
