# Module 3: Enterprise Write-Audit-Publish (WAP) & CI/CD Pipelines

## 1. Executive Architectural Blueprint

The Write-Audit-Publish (WAP) pattern guarantees that data consumers never query unverified, malformed, or partially committed data. By decoupling the physical data ingestion process from the production catalog state, organizations eliminate the window of vulnerability inherent in traditional table-level locking or append-then-fix paradigms.

Integrating Project Nessie with Apache Iceberg unlocks catalog-level WAP. Unlike table-level WAP implementations—which rely on Iceberg snapshot tagging, branch staging tables, or custom table properties—catalog-level WAP isolates multi-table transactions across an entire namespace or data product. This architecture provides total isolation: downstream consumers on the `main` branch observe only audited commits, while pipelines write to dedicated ephemeral feature branches.

```
                      INCOMING BATCH / STREAMING DATA
                                     │
                                     ▼
                      ┌──────────────────────────────┐
                      │    Trigger CI/CD Pipeline    │
                      │   (Airflow / GitHub Actions) │
                      └──────────────┬───────────────┘
                                     │
                     Create Ephemeral Branch from `main`
                       (e.g., `etl/orders_20250330`)
                                     │
                                     ▼
         ┌────────────────────────────────────────────────────────┐
         │ WRITE PHASE: Isolated Branch Execution                 │
         │ - Spark / Flink writes Iceberg data files to S3/GCS/ABS│
         │ - Nessie isolates metadata commits to the branch       │
         │ - Production (`main`) is untouched and unblocked       │
         └───────────────────────────┬────────────────────────────┘
                                     │
                                     ▼
         ┌────────────────────────────────────────────────────────┐
         │ AUDIT PHASE: Verification Engine Execution             │
         │ - Point Great Expectations / Soda directly to branch   │
         │ - Schema evolution checks, volume drift, nullability   │
         │ - Semantic business rule and referential integrity     │
         └───────────────────────────┬────────────────────────────┘
                                     │
                      ┌──────────────┴──────────────┐
                 Audit Passed?                 Audit Failed?
                      │                             │
                     YES                            NO
                      │                             │
                      ▼                             ▼
       ┌──────────────────────────────┐ ┌──────────────────────────────┐
       │ PUBLISH PHASE                │ │ ROLLBACK / QUARANTINE        │
       │ - Atomic Fast-Forward Merge  │ │ - Post Failure Telemetry     │
       │ - Zero-Copy Metadata Pointer │ │ - Drop Ephemeral Branch      │
       │ - Downstream SLA preserved   │ │ - Trigger Alert via PagerDuty│
       │ - Drop Ephemeral Branch      │ │ - Production Zero-Impact     │
       └──────────────────────────────┘ └──────────────────────────────┘
```

### The Nessie Catalog-Level Advantage vs. Table-Level Tagging

| Capability | Iceberg Native Table-Level Branching | Nessie Catalog-Level Git-for-Data |
| :--- | :--- | :--- |
| **Multi-Table Consistency** | Impossible. Audits must pass and commit independently per table, exposing cross-table referential integrity gaps. | Native. A single branch can span hundreds of tables. The publish step is an atomic merge of all modified tables at once. |
| **Engine Decoupling** | Engines must natively support Iceberg WAP configurations (`spark.wap.branch`). | Any engine compatible with Iceberg REST/Nessie catalogs can write to an isolated branch with standard SQL. |
| **Rollback Complexity** | Requires manual snapshot rollbacks on individual tables (`CALL system.rollback_to_snapshot(...)`). | Atomic git-like command: re-point branch reference or revert the specific merge hash. Zero compute/storage overhead. |
| **Blast Radius** | Medium to High. Schema collisions or partial pipeline failures require multi-step manual remediation. | Zero. Failed writes are fully contained within an ephemeral branch; dropping the branch eliminates all downstream impact. |

---

## 2. Infrastructure Setup: Nessie, Iceberg, and Spark Engine

The following Spark configuration establishes a production-grade connection to Project Nessie using the REST catalog standard. This configuration enforces branch-aware isolation, optimal I/O throughput on S3-compatible storage, and strict commit-conflict policies.

### Production Spark Configuration Template (`spark-defaults.conf`)

```properties
# Spark SQL Extensions for Apache Iceberg and Nessie
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions

# Catalog Configuration: Primary Nessie REST Catalog
spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog
spark.sql.catalog.nessie.uri=http://nessie.internal.net:19120/api/v2
spark.sql.catalog.nessie.ref=main
spark.sql.catalog.nessie.warehouse=s3a://production-lakehouse-warehouse/iceberg/
spark.sql.catalog.nessie.auth.type=BEARER
spark.sql.catalog.nessie.auth.token=prod-secure-token-87f98d79a2b6e14c

# Object Storage Configuration (AWS S3 via S3A)
spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.hadoop.fs.s3a.endpoint=s3.us-east-1.amazonaws.com
spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain
spark.hadoop.fs.s3a.fast.upload=true
spark.hadoop.fs.s3a.fast.upload.buffer=bytebuffer
spark.hadoop.fs.s3a.connection.maximum=200

# Write Safety and Performance Defaults
spark.sql.catalog.nessie.cache-enabled=false
spark.sql.defaultCatalog=nessie
spark.sql.iceberg.check-nullability=true
spark.sql.iceberg.planning.preserve-data-grouping=true
spark.sql.sources.commitProtocolClass=org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol
```

---

## 3. The WRITE Phase: Automated Ephemeral Ingestion

The Write phase dynamically provisions an ephemeral Git branch using the Nessie REST API, directs write traffic exclusively to that branch, and leaves `main` untouched.

```python
"""
module_3_write_runner.py
Production-grade orchestration script managing the isolated WRITE phase of WAP.
"""

import sys
import uuid
from datetime import datetime
import requests
from pynessie import init
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, sha2, concat_ws

NESSIE_URI = "http://nessie.internal.net:19120/api/v2"
NESSIE_TOKEN = "prod-secure-token-87f98d79a2b6e14c"
BASE_BRANCH = "main"
RUN_ID = datetime.utcnow().strftime("%Y%m%d_%H%M%S") + "_" + str(uuid.uuid4())[:8]
FEATURE_BRANCH = f"etl_orders_wap_{RUN_ID}"

def get_nessie_client():
    headers = {
        "Authorization": f"Bearer {NESSIE_TOKEN}",
        "Content-Type": "application/json"
    }
    return requests.Session(), headers

def create_ephemeral_branch(branch_name: str, base_ref: str) -> str:
    """Creates a Nessie branch pointing to the current HEAD of base_ref."""
    client, headers = get_nessie_client()
    
    # 1. Fetch current commit hash of the base branch
    res = client.get(f"{NESSIE_URI}/trees/{base_ref}", headers=headers)
    if res.status_code != 200:
        raise RuntimeError(f"Failed to resolve base reference {base_ref}: {res.text}")
    
    base_hash = res.json()["reference"]["hash"]
    
    # 2. Create the ephemeral branch
    payload = {
        "name": branch_name,
        "type": "BRANCH",
        "hash": base_hash
    }
    create_res = client.post(f"{NESSIE_URI}/trees", json=payload, headers=headers)
    if create_res.status_code not in (200, 201):
        raise RuntimeError(f"Branch creation failed: {create_res.text}")
        
    print(f"[NESSIE] Created branch '{branch_name}' off '{base_ref}' at hash {base_hash}")
    return base_hash

def execute_spark_write(target_branch: str):
    """Executes the Spark ingestion directly against the isolated branch."""
    spark = SparkSession.builder \
        .appName(f"WAP_Write_{target_branch}") \
        .config(f"spark.sql.catalog.nessie.ref", target_branch) \
        .getOrCreate()
    
    try:
        # Define isolated target path via the session catalog
        print(f"[SPARK] Executing writes targeting branch: {target_branch}")
        
        # Raw staging DataFrame generation (Simulating real-world batch landing)
        raw_source_df = spark.read.json("s3a://production-lakehouse-landing/raw/orders/")
        
        # Transform, clean, enrich
        processed_df = raw_source_df \
            .filter(col("order_id").isNotNull()) \
            .withColumn("order_status", col("order_status").cast("string")) \
            .withColumn("total_amount", col("total_amount").cast("double")) \
            .withColumn("ingestion_timestamp", current_timestamp()) \
            .withColumn("row_hash", sha2(concat_ws("||", col("order_id"), col("customer_id")), 256))
        
        # Merge/Insert directly into the isolated table reference
        # Note: 'nessie.finance.orders' resolves to target_branch via spark.sql.catalog.nessie.ref
        processed_df.writeTo("nessie.finance.orders") \
            .append()
            
        print("[SPARK] Ingestion into isolated feature branch completed successfully.")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    try:
        branch_head = create_ephemeral_branch(FEATURE_BRANCH, BASE_BRANCH)
        execute_spark_write(FEATURE_BRANCH)
        # Pass the created branch name to stdout/downstream CI/CD stages
        with open("/tmp/wap_branch_context.txt", "w") as f:
            f.write(f"WAP_ACTIVE_BRANCH={FEATURE_BRANCH}\nWAP_BASE_HASH={branch_head}\n")
    except Exception as e:
        print(f"[FATAL WRITE PHASE ERROR] Pipeline failed: {str(e)}", file=sys.stderr)
        sys.exit(1)
```

---

## 4. The AUDIT Phase: Automated Branch Quality Gates

Auditing data in an isolated branch provides deterministic guarantees before end-users or downstream dashboards are impacted. We integrate Great Expectations directly against the Nessie branch using dynamic PySpark context binding.

```
       ┌────────────────────────────────────────────────────────┐
       │                AUDIT VERIFICATION GATES                │
       └───────────────────────────┬────────────────────────────┘
                                   │
      ┌────────────────────────────┼───────────────────────────┐
      │                            │                           │
      ▼                            ▼                           ▼
┌──────────────┐             ┌──────────────┐            ┌──────────────┐
│ Schema Drift │             │ Nullability  │            │ Referential  │
│  Validation  │             │  & Ranges    │            │  Integrity   │
└──────────────┘             └──────────────┘            └──────────────┘
      │                            │                           │
      └────────────────────────────┼───────────────────────────┘
                                   │
                                   ▼
                      ┌───────────────────────────┐
                      │ PASS: Proceed to Publish  │
                      │ FAIL: Terminate & Rollback│
                      └───────────────────────────┘
```

### Complete Audit Runner Implementation (`module_3_audit_runner.py`)

```python
"""
module_3_audit_runner.py
Audit Gate using Great Expectations on top of isolated Nessie branches.
"""

import sys
import os
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.checkpoint import SimpleCheckpoint
from pyspark.sql import SparkSession

def run_branch_audit(target_branch: str) -> bool:
    print(f"[AUDIT] Starting quality gates on Nessie branch: {target_branch}")
    
    # Initialize Spark pointing to the target branch explicitly
    spark = SparkSession.builder \
        .appName(f"WAP_Audit_{target_branch}") \
        .config("spark.sql.catalog.nessie.ref", target_branch) \
        .getOrCreate()
        
    try:
        # Extract target data directly from the branch
        df = spark.table("nessie.finance.orders")
        
        # Construct Great Expectations Execution Context
        context = gx.get_context()
        
        datasource_config = {
            "name": "nessie_branch_datasource",
            "class_name": "Datasource",
            "execution_engine": {
                "class_name": "SparkDFExecutionEngine",
            },
            "data_connectors": {
                "runtime_connector": {
                    "class_name": "RuntimeDataConnector",
                    "batch_identifiers": ["run_id", "branch_name"],
                }
            },
        }
        
        context.add_datasource(**datasource_config)
        
        # Define Strict Production Expectation Suite
        suite_name = "finance_orders_wap_suite"
        context.create_expectation_suite(suite_name, overwrite_existing=True)
        
        batch_request = RuntimeBatchRequest(
            datasource_name="nessie_branch_datasource",
            data_connector_name="runtime_connector",
            data_asset_name="finance_orders",
            runtime_parameters={"batch_data": df},
            batch_identifiers={"run_id": os.getenv("RUN_ID", "default_run"), "branch_name": target_branch},
        )
        
        validator = context.get_validator(
            batch_request=batch_request,
            expectation_suite_name=suite_name,
        )
        
        # 1. Structural & Schema Integrity
        validator.expect_table_columns_to_match_ordered_list(
            ordered_list=["order_id", "customer_id", "order_status", "total_amount", "ingestion_timestamp", "row_hash"]
        )
        
        # 2. Completeness / Missing Values
        validator.expect_column_values_to_not_be_null(column="order_id")
        validator.expect_column_values_to_not_be_null(column="customer_id")
        validator.expect_column_values_to_not_be_null(column="total_amount")
        
        # 3. Uniqueness
        validator.expect_column_values_to_be_unique(column="order_id")
        
        # 4. Range Validation & Anomaly Checks
        validator.expect_column_values_to_be_between(
            column="total_amount",
            min_value=0.01,
            max_value=1000000.00,
            allow_cross_type_comparisons=False
        )
        
        # 5. Set Membership
        validator.expect_column_values_to_be_in_set(
            column="order_status",
            value_set=["PENDING", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]
        )
        
        validator.save_expectation_suite(discard_failed_expectations=False)
        
        # Execute Checkpoint Execution
        checkpoint = SimpleCheckpoint(
            name="wap_branch_checkpoint",
            data_context=context,
            validator=validator
        )
        
        checkpoint_result = checkpoint.run()
        success = checkpoint_result.is_success
        
        print(f"[AUDIT] Validation result for branch {target_branch}: Success = {success}")
        return success
        
    finally:
        spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python module_3_audit_runner.py <target_branch>")
        sys.exit(1)
        
    target_branch_param = sys.argv[1]
    is_valid = run_branch_audit(target_branch_param)
    
    if not is_valid:
        print(f"[AUDIT GATE FAILED] Data quality audit failed on branch {target_branch_param}. Aborting publish.")
        sys.exit(2)
        
    print("[AUDIT GATE PASSED] Proceeding to PUBLISH phase.")
    sys.exit(0)
```

---

## 5. The PUBLISH Phase: Atomic Fast-Forward Merges

When the audit passes, the ephemeral branch must be integrated into `main`. The publish operation is performed as a fast-forward merge at the metadata level within Nessie. This is a zero-copy metadata update that completes in milliseconds, regardless of whether 100 megabytes or 100 terabytes of data were written during the ingestion stage.

```python
"""
module_3_publish_manager.py
Zero-downtime, zero-copy metadata publisher using Nessie REST API.
"""

import sys
import requests

NESSIE_URI = "http://nessie.internal.net:19120/api/v2"
NESSIE_TOKEN = "prod-secure-token-87f98d79a2b6e14c"

def get_headers():
    return {
        "Authorization": f"Bearer {NESSIE_TOKEN}",
        "Content-Type": "application/json"
    }

def publish_branch(branch_name: str, target_branch: str = "main"):
    headers = get_headers()
    
    # 1. Fetch source branch reference details
    src_res = requests.get(f"{NESSIE_URI}/trees/{branch_name}", headers=headers)
    if src_res.status_code != 200:
        raise RuntimeError(f"Source branch {branch_name} not found: {src_res.text}")
    source_hash = src_res.json()["reference"]["hash"]
    
    # 2. Fetch target branch reference details
    target_res = requests.get(f"{NESSIE_URI}/trees/{target_branch}", headers=headers)
    if target_res.status_code != 200:
        raise RuntimeError(f"Target branch {target_branch} not found: {target_res.text}")
    target_hash = target_res.json()["reference"]["hash"]
    
    # 3. Perform the merge operation
    print(f"[NESSIE] Merging {branch_name} ({source_hash}) into {target_branch} ({target_hash})...")
    merge_payload = {
        "fromRefName": branch_name,
        "fromHash": source_hash
    }
    
    # The Nessie v2 API merge executes an atomic fast-forward operation
    merge_res = requests.post(
        f"{NESSIE_URI}/trees/{target_branch}/history/merge?expectedHash={target_hash}",
        json=merge_payload,
        headers=headers
    )
    
    if merge_res.status_code == 409:
        raise RuntimeError(f"[CONCURRENCY ERROR] Fast-forward merge conflict on '{target_branch}'. Upstream commits intervened.")
    elif merge_res.status_code not in (200, 204):
        raise RuntimeError(f"[MERGE FAILED] Status {merge_res.status_code}: {merge_res.text}")
        
    print(f"[NESSIE] Successfully published data from '{branch_name}' to '{target_branch}'.")
    
    # 4. Cleanup the ephemeral branch
    cleanup_branch(branch_name, source_hash)

def cleanup_branch(branch_name: str, branch_hash: str):
    headers = get_headers()
    del_res = requests.delete(
        f"{NESSIE_URI}/trees/{branch_name}?expectedHash={branch_hash}",
        headers=headers
    )
    if del_res.status_code in (200, 204):
        print(f"[NESSIE] Successfully dropped ephemeral branch '{branch_name}'.")
    else:
        print(f"[WARNING] Failed to drop ephemeral branch '{branch_name}': {del_res.text}")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python module_3_publish_manager.py <source_branch>")
        sys.exit(1)
        
    active_branch = sys.argv[1]
    try:
        publish_branch(active_branch)
    except Exception as e:
        print(f"[PUBLISH CRITICAL FAILURE] {str(e)}", file=sys.stderr)
        sys.exit(1)
```

---

## 6. Instant Rollback & Blast Radius Mitigation

Even with rigorous audit gates, bad data (such as upstream logic errors or corrupt dimensional feeds) can make it to `main`. Nessie allows for instantaneous rollbacks by adjusting the branch pointer directly back to the known good commit hash preceding the merge.

```
       TIME-BASED LINEAGE:
       
       C1 (Good) ───────► C2 (Good) ───────► C3 (Bad Merge)
                           ▲
                           │
       INSTANT ROLLBACK:   │
       Pointer reassigned  │
       to C2 via REST ─────┘
```

### Complete Incident Rollback Runbook

#### Rollback Execution Script (`rollback_incident.py`)

```python
"""
rollback_incident.py
Reverts the target production branch to a known-safe commit hash instantly.
"""

import sys
import requests

NESSIE_URI = "http://nessie.internal.net:19120/api/v2"
NESSIE_TOKEN = "prod-secure-token-87f98d79a2b6e14c"

def execute_rollback(target_branch: str, target_safe_hash: str):
    headers = {
        "Authorization": f"Bearer {NESSIE_TOKEN}",
        "Content-Type": "application/json"
    }
    
    # Fetch current state to satisfy conditional assignment
    res = requests.get(f"{NESSIE_URI}/trees/{target_branch}", headers=headers)
    if res.status_code != 200:
        raise RuntimeError(f"Branch resolution error: {res.text}")
        
    current_hash = res.json()["reference"]["hash"]
    print(f"[ALERT] Current HEAD of {target_branch}: {current_hash}")
    print(f"[ALERT] Target Rollback Safe Point: {target_safe_hash}")
    
    # Force assign the branch back to target_safe_hash
    assign_payload = {
        "name": target_branch,
        "type": "BRANCH",
        "hash": target_safe_hash
    }
    
    assign_res = requests.put(
        f"{NESSIE_URI}/trees/{target_branch}?expectedHash={current_hash}",
        json=assign_payload,
        headers=headers
    )
    
    if assign_res.status_code not in (200, 204):
        raise RuntimeError(f"Rollback execution failed: {assign_res.text}")
        
    print(f"[SUCCESS] Branch '{target_branch}' successfully rolled back to {target_safe_hash}. Zero downtime incurred.")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python rollback_incident.py <branch_name> <safe_commit_hash>")
        sys.exit(1)
        
    branch = sys.argv[1]
    safe_hash = sys.argv[2]
    execute_rollback(branch, safe_hash)
```

#### Garbage Collection Safety After Rollback
Reverting a Nessie branch reference preserves the unreferenced snapshots in underlying object storage until manual or scheduled cleanup runs. Do **not** execute aggressive Iceberg orphan file removal or `expire_snapshots` immediately following a rollback incident. 

Wait until a post-mortem is complete, which allows internal teams to reconstruct the branch at the problematic hash for isolated root-cause forensics:

```bash
# Debug the incident branch without risking production
curl -X POST "http://nessie.internal.net:19120/api/v2/trees" \
  -H "Authorization: Bearer prod-secure-token-87f98d79a2b6e14c" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "forensics_debug_incident_hash",
    "type": "BRANCH",
    "hash": "C3_PROBLEMATIC_HASH_HERE"
  }'
```

---

## 7. Production Orchestration Pipelines

### GitHub Actions CI/CD Lakehouse Pipeline

Save this workflow to `.github/workflows/lakehouse_wap.yml`:

```yaml
name: Lakehouse WAP Production Gate

on:
  workflow_dispatch:
  schedule:
    - cron: '0 2 * * *' # Daily at 02:00 UTC

env:
  NESSIE_URI: "http://nessie.internal.net:19120/api/v2"
  NESSIE_TOKEN: ${{ secrets.NESSIE_PROD_TOKEN }}
  BASE_BRANCH: "main"

jobs:
  run-wap-pipeline:
    runs-on: [self-hosted, linux, compute-optimized]
    steps:
      - name: Check out repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.10'
          cache: 'pip'

      - name: Install Dependencies
        run: |
          pip install --upgrade pip
          pip install pyspark==3.5.0 great-expectations==0.18.8 requests==2.31.0

      - name: Write Phase (Isolated Branch)
        id: write_phase
        run: |
          python module_3_write_runner.py
          cat /tmp/wap_branch_context.txt >> $GITHUB_ENV

      - name: Audit Phase (Quality Gate)
        id: audit_phase
        run: |
          echo "Auditing isolated branch: ${{ env.WAP_ACTIVE_BRANCH }}"
          python module_3_audit_runner.py ${{ env.WAP_ACTIVE_BRANCH }}

      - name: Publish Phase (Atomic Fast-Forward Merge)
        id: publish_phase
        if: success()
        run: |
          echo "Audit Passed. Publishing branch ${{ env.WAP_ACTIVE_BRANCH }} to ${{ env.BASE_BRANCH }}"
          python module_3_publish_manager.py ${{ env.WAP_ACTIVE_BRANCH }}

      - name: Quarantine & Rollback on Failure
        if: failure()
        run: |
          echo "Pipeline Failed! Initiating quarantine on branch: ${{ env.WAP_ACTIVE_BRANCH }}"
          # Call branch cleanup to quarantine or drop the failed execution state
          curl -s -X DELETE "${{ env.NESSIE_URI }}/trees/${{ env.WAP_ACTIVE_BRANCH }}" \
            -H "Authorization: Bearer ${{ env.NESSIE_TOKEN }}" || true
          echo "Blast radius contained. Production ('main') remains intact."
```

### Enterprise Apache Airflow DAG (`lakehouse_wap_dag.py`)

```python
"""
lakehouse_wap_dag.py
End-to-end Airflow implementation of WAP pipeline isolating writes on Nessie.
"""

from datetime import datetime, timedelta
import uuid
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

NESSIE_URI = "http://nessie.internal.net:19120/api/v2"
NESSIE_TOKEN = "prod-secure-token-87f98d79a2b6e14c"
BASE_BRANCH = "main"

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["data-ops@company.net"],
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def create_branch_callable(**context):
    run_id = f"airflow_wap_{context['ds_nodash']}_{str(uuid.uuid4())[:6]}"
    headers = {"Authorization": f"Bearer {NESSIE_TOKEN}", "Content-Type": "application/json"}
    
    # Get main branch hash
    res = requests.get(f"{NESSIE_URI}/trees/{BASE_BRANCH}", headers=headers)
    res.raise_for_status()
    base_hash = res.json()["reference"]["hash"]
    
    # Create Ephemeral Branch
    create_payload = {"name": run_id, "type": "BRANCH", "hash": base_hash}
    create_res = requests.post(f"{NESSIE_URI}/trees", json=create_payload, headers=headers)
    create_res.raise_for_status()
    
    context["ti"].xcom_push(key="ephemeral_branch", value=run_id)
    context["ti"].xcom_push(key="base_hash", value=base_hash)

def execute_spark_write_callable(**context):
    branch = context["ti"].xcom_pull(key="ephemeral_branch", task_ids="create_ephemeral_branch")
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName(f"Airflow_WAP_Write_{branch}") \
        .config("spark.sql.catalog.nessie.ref", branch) \
        .getOrCreate()
        
    df = spark.table("nessie.staging.inbound_records")
    df.writeTo("nessie.finance.orders").append()
    spark.stop()

def run_audits_callable(**context):
    branch = context["ti"].xcom_pull(key="ephemeral_branch", task_ids="create_ephemeral_branch")
    import great_expectations as gx
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName(f"Airflow_WAP_Audit_{branch}") \
        .config("spark.sql.catalog.nessie.ref", branch) \
        .getOrCreate()
        
    df = spark.table("nessie.finance.orders")
    cnt = df.count()
    spark.stop()
    
    if cnt == 0:
        raise ValueError("Audit check failed: Table row count is 0 on branch")

def merge_publish_callable(**context):
    branch = context["ti"].xcom_pull(key="ephemeral_branch", task_ids="create_ephemeral_branch")
    headers = {"Authorization": f"Bearer {NESSIE_TOKEN}", "Content-Type": "application/json"}
    
    src_res = requests.get(f"{NESSIE_URI}/trees/{branch}", headers=headers).json()
    src_hash = src_res["reference"]["hash"]
    
    target_res = requests.get(f"{NESSIE_URI}/trees/{BASE_BRANCH}", headers=headers).json()
    target_hash = target_res["reference"]["hash"]
    
    merge_payload = {"fromRefName": branch, "fromHash": src_hash}
    merge_res = requests.post(
        f"{NESSIE_URI}/trees/{BASE_BRANCH}/history/merge?expectedHash={target_hash}",
        json=merge_payload,
        headers=headers
    )
    merge_res.raise_for_status()

def cleanup_branch_callable(**context):
    branch = context["ti"].xcom_pull(key="ephemeral_branch", task_ids="create_ephemeral_branch")
    headers = {"Authorization": f"Bearer {NESSIE_TOKEN}"}
    requests.delete(f"{NESSIE_URI}/trees/{branch}", headers=headers)

with DAG(
    dag_id="lakehouse_enterprise_wap_pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1
) as dag:

    start = EmptyOperator(task_id="start")
    
    create_branch = PythonOperator(
        task_id="create_ephemeral_branch",
        python_callable=create_branch_callable,
        provide_context=True
    )
    
    write_data = PythonOperator(
        task_id="write_to_branch",
        python_callable=execute_spark_write_callable,
        provide_context=True
    )
    
    audit_data = PythonOperator(
        task_id="audit_isolated_branch",
        python_callable=run_audits_callable,
        provide_context=True
    )
    
    publish_data = PythonOperator(
        task_id="publish_fast_forward_merge",
        python_callable=merge_publish_callable,
        provide_context=True
    )
    
    cleanup_branch = PythonOperator(
        task_id="cleanup_ephemeral_branch",
        python_callable=cleanup_branch_callable,
        provide_context=True,
        trigger_rule="all_done"
    )
    
    end = EmptyOperator(task_id="end")

    start >> create_branch >> write_data >> audit_data >> publish_data >> cleanup_branch >> end
```

---

## 8. Failure Modes, Troubleshooting, and Recovery

The following matrix enumerates failure profiles encountered when running enterprise WAP at scale, alongside programmatic resolutions:

| Error Symptom / Log Output | Root Cause | Remediation Procedure |
| :--- | :--- | :--- |
| `NessieConflictException: Conflicting commits on target reference` | An external pipeline or transaction committed to `main` while the audit phase was executing, invalidating the fast-forward operation. | **Do not blind overwrite.** Rebase the ephemeral branch onto the new `main` HEAD: `POST /trees/{branch}/rebase`, re-trigger the automated audit test suite, and re-attempt the publish operation. |
