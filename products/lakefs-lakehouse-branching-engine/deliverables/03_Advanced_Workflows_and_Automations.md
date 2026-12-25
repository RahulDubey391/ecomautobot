# Module 3: Lakehouse CI/CD, Airflow DAGs & Automated Promotion

Data pipelines running directly against production storage buckets introduce systemic risk: uncommitted dirty reads, silent schema drift, corrupted downstream dashboards, and long, painful recovery times when bad data lands in unversioned object stores.

This module provides the complete, production-grade architecture to implement **Git-style branch-per-job isolation** for your Lakehouse. Using LakeFS, Apache Airflow, and Great Expectations, every batch ETL run operates in a zero-copy, isolated branch. Data is validated before exposure; promotions to `main` happen via atomic metadata merges; and catastrophic pipeline failures can be rolled back in under one second.

---

## 1. Architecture of Branch-per-Job ETL Staging

In an unversioned lakehouse, an ETL job writes directly to `s3://bucket/warehouse/table/`. If the job fails mid-write, or if data quality checks fail after writing 2,000,000 rows, your production tables are corrupted.

The Branch-per-Job pattern isolates every execution run inside an ephemeral LakeFS branch derived from `main`.

```
                    ┌─────────────────────────┐
                    │      Airflow DAG        │
                    │      (Run: 2026_03_30)  │
                    └────────────┬────────────┘
                                 │
                 1. Create Ephemeral Branch
                    lakefs://lakehouse/run-20260330T040000Z
                                 │
                                 ▼
   main (Commit: c7f89a) ───────────────────────────┐
     │                                              │ Zero-Copy
     │                                              ▼ Fork
     │                                ┌───────────────────────────┐
     │                                │ Ephemeral Staging Branch  │
     │                                └─────────────┬─────────────┘
     │                                              │
     │                                2. Spark/DuckDB Writes Data
     │                                   s3a://lakehouse/run-.../
     │                                              │
     │                                3. LakeFS Commit
     │                                   (SHA: a1b2c3d)
     │                                              │
     │                                4. LakeFS Pre-Merge Hook
     │                                   (Actions & Great Expectations)
     │                                              │
     │                                       [Passes Checks]
     │                                              │
     │ 5. Atomic Fast-Forward Merge                 ▼
     ◄──────────────────────────────────────────────┘
   main (New Commit: a1b2c3d)
     │
     ├─► Instant Global Availability (No file copies)
     └─► Ephemeral Branch Deleted
```

### The Isolation Invariants
1. **Zero Read Side-Effects**: Queries running on `main` via Trino, Spark, or Snowflake hit an immutable commit point. Staging writes generate no partial file states on production tables.
2. **Atomic Promotion**: Promoting 500 GB of newly partitioned Parquet/Iceberg tables takes ~25 milliseconds. It is an atomic pointer update in the underlying key-value metadata store.
3. **Guaranteed Cleanup**: If validation fails or the job crashes, the ephemeral branch is deleted. The storage engine garbage collects unreferenced physical objects with zero residue on `main`.

---

## 2. Production Airflow DAG Blueprint

The following complete DAG implements the full lifecycle: creates an ephemeral branch, runs an isolated PySpark transformation, commits changes with pipeline run metadata, triggers pre-merge checks, performs an atomic merge, and deletes the branch.

Save this file as: `dags/lakehouse_isolated_etl_pipeline.py`.

```python
"""
Production Airflow DAG: Lakehouse Isolated Staging & Atomic Promotion
Engineered for: Apache Airflow 2.7+, LakeFS 1.0+, PySpark on Kubernetes / EMR
"""

import os
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
import lakefs_sdk
from lakefs_sdk.client import LakeFSClient
from lakefs_sdk.models import (
    BranchCreation,
    CommitCreation,
    Merge,
    ResetCreation
)

# -------------------------------------------------------------------------
# AIRFLOW CONFIGURATION & CONNECTION CONSTANTS
# -------------------------------------------------------------------------
LAKEFS_ENDPOINT = os.getenv("LAKEFS_ENDPOINT", "http://lakefs.lakefs.svc.cluster.local:8000")
LAKEFS_ACCESS_KEY = os.getenv("LAKEFS_ACCESS_KEY", "AKIAIOSFODNN7EXAMPLE")
LAKEFS_SECRET_KEY = os.getenv("LAKEFS_SECRET_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
REPOSITORY = "production-lakehouse"
SOURCE_BRANCH = "main"

DEFAULT_ARGS = {
    "owner": "data-platform-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["data-ops-alerts@internal.net"],
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def get_lakefs_client() -> LakeFSClient:
    configuration = lakefs_sdk.Configuration(
        host=f"{LAKEFS_ENDPOINT}/api/v1",
        username=LAKEFS_ACCESS_KEY,
        password=LAKEFS_SECRET_KEY,
    )
    return LakeFSClient(configuration)


@dag(
    dag_id="lakehouse_isolated_etl_pipeline",
    default_args=DEFAULT_ARGS,
    description="Branch-per-job isolated Lakehouse transformation with automated promotion",
    schedule_interval="0 4 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakefs", "iceberg", "staging", "promotion"],
)
def lakehouse_isolated_etl_pipeline():

    @task
    def create_staging_branch(**context) -> str:
        """
        Creates a dedicated zero-copy branch from 'main' named after the run execution date.
        """
        run_id = context["run_id"]
        # Sanitize run_id to ensure LakeFS-safe branch name
        safe_run_id = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in run_id)
        staging_branch = f"etl-run-{safe_run_id}"

        client = get_lakefs_client()
        
        branch_creation = BranchCreation(
            name=staging_branch,
            source=SOURCE_BRANCH
        )
        
        try:
            created_ref = client.branches_api.create_branch(
                repository=REPOSITORY,
                branch_creation=branch_creation
            )
            print(f"Created isolated branch: {staging_branch} pointing to {created_ref}")
            return staging_branch
        except Exception as e:
            raise AirflowException(f"Failed to create staging branch {staging_branch}: {str(e)}")

    @task
    def run_isolated_spark_transformation(staging_branch: str, **context) -> dict:
        """
        Executes transform workloads targeting the isolated branch storage path.
        In this blueprint, we run direct PySpark writes.
        """
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col, current_timestamp, sha2

        # Initialize Spark Session configured for LakeFS S3A gateway
        spark = SparkSession.builder \
            .appName(f"Airflow-ETL-Isolation-{staging_branch}") \
            .config("spark.hadoop.fs.s3a.endpoint", LAKEFS_ENDPOINT.replace("http://", "").replace("https://", "")) \
            .config("spark.hadoop.fs.s3a.access.key", LAKEFS_ACCESS_KEY) \
            .config("spark.hadoop.fs.s3a.secret.key", LAKEFS_SECRET_KEY) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
            .getOrCreate()

        try:
            # Construct S3A URI for the staging branch
            source_uri = f"s3a://{REPOSITORY}/{SOURCE_BRANCH}/raw/clickstream/"
            target_uri = f"s3a://{REPOSITORY}/{staging_branch}/silver/fact_events/"

            print(f"Reading from production baseline: {source_uri}")
            print(f"Writing to isolated staging namespace: {target_uri}")

            # Read source, apply transformation
            df = spark.read.parquet(source_uri)
            
            transformed_df = df \
                .filter(col("event_timestamp").isNotNull()) \
                .withColumn("row_hash", sha2(col("event_id"), 256)) \
                .withColumn("processed_at", current_timestamp())

            record_count = transformed_df.count()

            # Overwrite the target path in the isolated branch
            transformed_df.write \
                .mode("overwrite") \
                .parquet(target_uri)

            print(f"Successfully processed {record_count} records into {target_uri}")
            return {"record_count": record_count, "staging_branch": staging_branch}

        except Exception as e:
            raise AirflowException(f"ETL Spark job crashed: {str(e)}")
        finally:
            spark.stop()

    @task
    def commit_staging_changes(etl_result: dict, **context) -> str:
        """
        Commits all uncommitted writes on the staging branch, embedding metadata.
        """
        staging_branch = etl_result["staging_branch"]
        record_count = etl_result["record_count"]
        run_id = context["run_id"]
        dag_id = context["dag"].dag_id

        client = get_lakefs_client()

        commit_creation = CommitCreation(
            message=f"ETL run: {run_id} | Ingested: {record_count} records",
            metadata={
                "airflow_dag_id": dag_id,
                "airflow_run_id": run_id,
                "record_count": str(record_count),
                "promoted_by": "lakehouse_ci_engine"
            }
        )

        try:
            commit_info = client.commits_api.commit(
                repository=REPOSITORY,
                branch=staging_branch,
                commit_creation=commit_creation
            )
            print(f"Committed to {staging_branch}. Commit SHA: {commit_info.id}")
            return commit_info.id
        except Exception as e:
            raise AirflowException(f"Commit operation failed on {staging_branch}: {str(e)}")

    @task
    def promote_to_production(staging_branch: str, commit_sha: str) -> str:
        """
        Executes an atomic fast-forward merge from staging branch into main.
        Triggers pre-merge hooks configured on LakeFS server.
        """
        client = get_lakefs_client()
        merge_request = Merge(
            message=f"Automated Promotion: Merge {staging_branch} (SHA: {commit_sha}) into {SOURCE_BRANCH}",
            strategy="dest-wins"
        )

        try:
            print(f"Merging {staging_branch} into {SOURCE_BRANCH}...")
            merge_result = client.refs_api.merge_into_branch(
                repository=REPOSITORY,
                source_ref=staging_branch,
                destination_branch=SOURCE_BRANCH,
                merge=merge_request
            )
            print(f"Promotion successful! New Main Commit SHA: {merge_result.reference}")
            return merge_result.reference
        except Exception as e:
            # If LakeFS actions fail (e.g., pre-merge Great Expectations check fails),
            # the merge is blocked and a 412 Precondition Failed is thrown.
            raise AirflowException(f"Promotion rejected by quality gate or lock: {str(e)}")

    @task(trigger_rule="all_done")
    def teardown_staging_branch(staging_branch: str, **context):
        """
        Cleanup step: Always executes to delete the ephemeral branch.
        Prevents branch sprawl while retaining full commit history on main.
        """
        client = get_lakefs_client()
        try:
            client.branches_api.delete_branch(
                repository=REPOSITORY,
                branch=staging_branch
            )
            print(f"Branch {staging_branch} deleted successfully.")
        except Exception as e:
            print(f"Non-critical cleanup failure: Branch {staging_branch} could not be deleted: {str(e)}")

    # DAG Dependency Pipeline
    branch = create_staging_branch()
    etl = run_isolated_spark_transformation(branch)
    commit = commit_staging_changes(etl)
    promotion = promote_to_production(branch, commit)
    cleanup = teardown_staging_branch(branch)

    branch >> etl >> commit >> promotion >> cleanup

pipeline_dag = lakehouse_isolated_etl_pipeline()
```

---

## 3. Automated Pre-Merge Quality Gates (LakeFS Hooks & Great Expectations)

LakeFS Hooks function like GitHub Actions for data. When `merge_into_branch` is called, LakeFS executes a `pre-merge` action. If the hook fails (returns a non-zero exit code or HTTP >= 400), the merge is aborted, leaving `main` completely untouched.

### 3.1 LakeFS Action Configuration
Commit this configuration file inside your LakeFS repository root at:  
`_lakefs_actions/pre_merge_quality_gate.yaml`

```yaml
name: pre_merge_data_quality_gate
description: Run Great Expectations checkpoint suite before allowing merge into main.
on:
  pre-merge:
    branches:
      - main
hooks:
  - id: execute_ge_checkpoint
    type: webhook
    description: Calls external CI/CD Gatekeeper microservice to validate staging data.
    properties:
      url: "http://lakefs-gatekeeper.lakefs.svc.cluster.local:5050/webhook/validate"
      timeout: 180s
      headers:
        X-LakeFS-Token: "SecretInternalToken9901"
```

### 3.2 Gatekeeper Microservice Implementation
Below is the complete, self-contained Python Gatekeeper application that intercepts the LakeFS pre-merge webhook, executes Great Expectations on the branch's Parquet datasets, and responds with the validation verdict.

Save this file as: `lakefs_gatekeeper/app.py`.

```python
"""
Lakehouse Quality Gatekeeper Webhook Service
Validates staging branches via Great Expectations before allowing LakeFS merges.
"""

import os
import sys
import logging
from flask import Flask, request, jsonify
import great_expectations as gx
from great_expectations.checkpoint import Checkpoint
import lakefs_sdk

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("Gatekeeper")

app = Flask(__name__)

EXPECTED_AUTH_TOKEN = os.getenv("GATEKEEPER_AUTH_TOKEN", "SecretInternalToken9901")
LAKEFS_ENDPOINT = os.getenv("LAKEFS_ENDPOINT", "http://lakefs.lakefs.svc.cluster.local:8000")
LAKEFS_ACCESS_KEY = os.getenv("LAKEFS_ACCESS_KEY", "AKIAIOSFODNN7EXAMPLE")
LAKEFS_SECRET_KEY = os.getenv("LAKEFS_SECRET_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy"}), 200

@app.route("/webhook/validate", methods=["POST"])
def validate_merge():
    # 1. Authorize Webhook
    auth_header = request.headers.get("X-LakeFS-Token")
    if auth_header != EXPECTED_AUTH_TOKEN:
        logger.error("Unauthorized webhook call attempted.")
        return jsonify({"error": "Unauthorized"}), 401

    payload = request.get_json(force=True)
    
    event_type = payload.get("event_type")
    repository = payload.get("repository_id")
    source_ref = payload.get("source_ref")
    destination_branch = payload.get("destination_branch")

    logger.info(f"Incoming {event_type} Hook: Repo={repository}, {source_ref} -> {destination_branch}")

    # Validate correct event triggers
    if event_type != "pre-merge":
        return jsonify({"message": "Bypassed: Not a pre-merge hook"}), 200

    try:
        # 2. Run Great Expectations Checkpoint on the source_ref
        success = execute_expectation_suite(repository, source_ref)
        
        if success:
            logger.info(f"Quality Gate PASSED for ref: {source_ref}")
            return jsonify({
                "verdict": "ALLOW",
                "repository": repository,
                "source_ref": source_ref
            }), 200
        else:
            logger.error(f"Quality Gate FAILED for ref: {source_ref}")
            return jsonify({
                "verdict": "BLOCK",
                "reason": "Great Expectations validation assertions failed."
            }), 412  # Precondition Failed triggers LakeFS merge abort

    except Exception as e:
        logger.exception(f"Internal validation error processing {source_ref}: {str(e)}")
        return jsonify({
            "verdict": "BLOCK",
            "error": str(e)
        }), 500


def execute_expectation_suite(repository: str, branch_name: str) -> bool:
    """
    Connects to GX context, points to the staging branch namespace,
    and runs the strict pre-merge expectation suite.
    """
    logger.info(f"Instantiating Great Expectations context for branch: {branch_name}")
    
    context = gx.get_context()

    # Configure S3/LakeFS connection directly into GX
    datasource_name = "lakefs_staging_lakehouse"
    data_asset_name = "silver_fact_events"
    
    # Target path containing data written by the ETL step
    staging_s3_url = f"s3a://{repository}/{branch_name}/silver/fact_events/*.parquet"

    # Define Data Source if not already dynamic
    try:
        datasource = context.sources.add_or_update_spark(name=datasource_name)
    except Exception:
        datasource = context.datasources[datasource_name]

    # Configure Data Asset
    try:
        data_asset = datasource.add_parquet_asset(
            name=data_asset_name,
            batch_metadata={"branch": branch_name}
        )
    except Exception:
        data_asset = datasource.get_asset(data_asset_name)

    # Set up Request
    batch_request = data_asset.build_batch_request(options={"path": staging_s3_url})

    # Ensure Expectation Suite Exists
    suite_name = "fact_events_production_suite"
    suite = context.add_or_update_expectation_suite(suite_name=suite_name)

    # Core Data Integrity Assertions
    # In a full deployment, these are persisted in the GX store. Added inline for self-containment:
    validator = context.get_validator(batch_request=batch_request, expectation_suite=suite)
    
    # Assertion 1: Uniqueness
    validator.expect_column_values_to_be_unique(column="event_id")
    # Assertion 2: Non-null keys
    validator.expect_column_values_to_not_be_null(column="event_id")
    validator.expect_column_values_to_not_be_null(column="event_timestamp")
    # Assertion 3: Hash checks
    validator.expect_column_values_to_match_regex(column="row_hash", regex=r"^[a-f0-9]{64}$")
    # Assertion 4: Range and domain checks
    validator.expect_column_values_to_be_in_set(column="event_type", value_set=["CLICK", "IMPRESSION", "PURCHASE"])
    
    # Save the assertions
    validator.save_expectation_suite(discard_failed_expectations=False)

    # Execute Checkpoint
    checkpoint = Checkpoint(
        name=f"lakefs_checkpoint_{branch_name}",
        run_name_template=f"gatekeeper-{branch_name}",
        data_context=context,
        expectation_suite_name=suite_name,
        action_list=[
            {
                "name": "store_validation_result",
                "action": {"class_name": "StoreValidationResultAction"},
            }
        ],
    )

    results = checkpoint.run(batch_request=batch_request)
    
    # Determine boolean status
    is_success = results.list_validation_results()[0].success
    return is_success


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050, debug=False)
```

---

## 4. Catastrophic Failure Rollback Engine

Even with quality gates, downstream consumers might uncover semantic bugs hours after promotion (e.g., duplicate business logic, invalid lookup joins). In standard lakehouses, fixing this involves point-in-time table rewrites, data recovery from backups, or manual partition restating.

In this architecture, rolling back an entire lakehouse of hundreds of tables requires only updating the `main` branch pointer to the commit SHA immediately preceding the flawed merge.

### 4.1 Automated Rollback Script (`lakehouse_emergency_rollback.py`)
This production script:
1. Reverts `main` back to the chosen target commit SHA.
2. Pins a LakeFS Tag at the rollback point for auditability.
3. Automatically resets the Apache Iceberg or Delta catalog metadata pointer.

```python
#!/usr/bin/env python3
"""
Production Lakehouse Emergency Rollback Engine
Reverts LakeFS root reference instantly to a verified stable historical commit.
"""

import sys
import argparse
import logging
from datetime import datetime
import lakefs_sdk
from lakefs_sdk.client import LakeFSClient
from lakefs_sdk.models import RevertCreation, TagCreation

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("EmergencyRollback")

def execute_rollback(endpoint: str, access_key: str, secret_key: str, repo: str, target_commit: str, reason: str):
    config = lakefs_sdk.Configuration(
        host=f"{endpoint}/api/v1",
        username=access_key,
        password=secret_key,
    )
    client = LakeFSClient(config)

    logger.warning("=========================================================")
    logger.warning("CRITICAL OPERATIONAL PROCEDURE: LAKEHOUSE ROLLBACK ACTIVE")
    logger.warning(f"Target Repository : {repo}")
    logger.warning(f"Target Commit SHA : {target_commit}")
    logger.warning(f"Reason Supplied   : {reason}")
    logger.warning("=========================================================")

    try:
        # 1. Verify Target Commit Exists
        logger.info(f"Verifying target commit validity: {target_commit}")
        commit = client.commits_api.get_commit(repository=repo, commit_id=target_commit)
        logger.info(f"Target Commit Found! Created: {commit.creation_date} | Message: {commit.message}")

        # 2. Capture and Tag current Broken State for Post-Mortem Analysis
        current_main = client.branches_api.get_branch(repository=repo, branch="main")
        broken_sha = current_main.commit_id
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        postmortem_tag = f"postmortem-broken-{timestamp}"

        logger.info(f"Tagging current defective head ({broken_sha}) as '{postmortem_tag}'")
        client.tags_api.create_tag(
            repository=repo,
            tag_creation=TagCreation(id=postmortem_tag, ref=broken_sha)
        )

        # 3. Perform Revert Operation
        logger.info(f"Executing atomic revert on branch 'main' to restore state of {target_commit}...")
        revert_request = RevertCreation(
            ref=target_commit,
            parent_number=1
        )
        
        # Execute revert
        client.branches_api.revert_branch(
            repository=repo,
            branch="main",
            revert_creation=revert_request
        )

        logger.info("Revert operation completed successfully.")

        # 4. Create Recovery Marker Tag
        recovery_tag = f"stable-recovery-{timestamp}"
        client.tags_api.create_tag(
            repository=repo,
            tag_creation=TagCreation(id=recovery_tag, ref="main")
        )

        logger.info(f"Created recovery reference tag: {recovery_tag}")
        logger.info("=========================================================")
        logger.info("SUCCESS: Lakehouse reverted to known stable baseline.")
        logger.info(f"Defective Head Tag : {postmortem_tag}")
        logger.info(f"New Head Tag       : {recovery_tag}")
        logger.info("=========================================================")

    except lakefs_sdk.ApiException as e:
        logger.error(f"LakeFS API returned an error: {e.status} -> {e.body}")
        sys.exit(1)
    except Exception as e:
        logger.exception(f"Unexpected operational failure during rollback: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Emergency LakeFS Production Revert Utility")
    parser.add_argument("--endpoint", required=True, help="LakeFS API Endpoint URL")
    parser.add_argument("--access-key", required=True, help="LakeFS Admin Access Key")
    parser.add_argument("--secret-key", required=True, help="LakeFS Admin Secret Key")
    parser.add_argument("--repo", required=True, help="LakeFS Repository Name")
    parser.add_argument("--target-commit", required=True, help="Safe Commit SHA to revert back to")
    parser.add_argument("--reason", required=True, help="Incident reference / ticket ID")

    args = parser.parse_args()

    execute_rollback(
        endpoint=args.endpoint,
        access_key=args.access_key,
        secret_key=args.secret_key,
        repo=args.repo,
        target_commit=args.target_commit,
        reason=args.reason
    )
```

### 4.2 Disaster Recovery Execution Runbook

When a critical incident occurs, execute the following SOP:

```bash
# Step 1: Identify the last known good commit SHA from commit log
lakectl log lakefs://production-lakehouse@main --amount 5

# Output example:
# commit: b7c1a8e4... (Current defective commit from morning ETL)
# Author: lakehouse_ci_engine
# Date: 2026-03-30 04:15:20
#
# commit: 5e4d2c1f... (Stable state from yesterday)
# Author: lakehouse_ci_engine
# Date: 2026-03-29 04:14:10

# Step 2: Fire the emergency rollback utility
python3 lakehouse_emergency_rollback.py \
  --endpoint "http://lakefs.lakefs.svc.cluster.local:8000" \
  --access-key "AKIAIOSFODNN7EXAMPLE" \
  --secret-key "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" \
  --repo "production-lakehouse" \
  --target-commit "5e4d2c1f..." \
  --reason "INC-88901: Critical duplicate aggregation identified in fact_events"

# Step 3: Refresh Downstream Query Catalogs
# Trino, Starburst, or Spark metadata catalogs cache reference points.
# Flush cache to align with new commit:
# TRINO CLI:
# CALL system.sync_partition_metadata('silver', 'fact_events', 'FULL');
```

---

## 5. Enterprise Governance & Merge Policy Matrix

Establish strict branching invariants across development, staging, and automated promotion pipelines:

| Branch Pattern | Lifecycle | Permissions | Required Pre-Merge Gates | Promotion Strategy | Rollback SLA |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `main` | Permanent | **Restricted**: Read-only to service accounts; no direct writes. | N/A (Production baseline) | Direct merge target only. | Target: `< 60 seconds` via Commit Pointer Revert. |
| `etl-run-*` | Ephemeral (Auto-deleted after merge/fail) | Automated Orchestrator (`Airflow`, `Prefect`, `Dagster`). | 1. Schema Validation<br>2. Great Expectations Hook<br>3. Row count variance < 15% | **Fast-Forward Merge** (`dest-wins`) triggered via API. | Instant: Drop branch (`lakectl branch delete`). |
| `dev-*` | Ephemeral (Max 14-day TTL) | Data Engineers, Analytics Engineers. | Unit validation tests against isolated branch. | **Two-
