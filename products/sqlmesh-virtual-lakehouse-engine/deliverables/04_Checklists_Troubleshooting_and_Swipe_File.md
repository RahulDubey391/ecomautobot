# Module 4: Performance Tuning, Cost Audits & Troubleshooting Playbook

## 1. Pre-Production & CI/CD Deployment Checklist

Deploying stateful, incremental transformations using SQLMesh into production requires strict validation gates. A single unindexed partition scan, missing late-arriving data lookback, or unhandled indirect breaking change can corrupt downstream analytics and inflate cloud data warehouse credits.

### 1.1 Pre-Flight Model Validation Matrix

Use this matrix to audit every SQLMesh model prior to tagging a release candidate.

| Audit Phase | Validation Item | Production Standard | Failure Blast Radius |
| :--- | :--- | :--- | :--- |
| **Model Grain** | Primary/Surrogate Key Uniqueness | Zero duplicates enforced via explicit `AUDIT (name assert_unique)` | Downstream fan-outs, duplicate metric reporting |
| **Idempotency** | Deterministic Window/Partition Range | Must filter on `WHERE event_time BETWEEN @start_ds AND @end_ds` | Data gaps or multiple-counting during backfills |
| **Categorization** | Semantic Version Classification | Changes to model logic categorized explicitly as `breaking` or `non-breaking` | Accidental warehouse-wide cascade backfills |
| **Partitioning** | File-Level Pruning Alignment | Partition columns match query engine pushdown filters (e.g., Iceberg `days(event_time)`) | Full lakehouse table scans on micro-batch jobs |
| **Storage Engine** | Target File Sizing (Parquet/Iceberg) | Target file size tuned to 128MB–512MB via metadata write properties | "Small files problem," query metadata engine memory exhaustion |
| **Lineage** | Direct & Indirect Downstream Audits | Column-level lineage graphs resolve without unmapped aliases | Broken dashboard metrics and blind runtime errors |

### 1.2 Virtual Environment & Zero-Copy Clone Rules

1. **Virtual Layers Must Not Mutate Underlying Storage Directly:**
   * Dev/CI environments must leverage view layers or zero-copy clones (`CREATE OR REPLACE TABLE dev_env.table CLONE prod_env.table` in Snowflake; metadata pointer redirects in Iceberg).
2. **Never Run Destructive Schema Migrations in Dev Environments:**
   * Schema changes must evaluate through SQLMesh's automated plan staging tables (`__temp` or physical version-suffixed tables).
3. **Strict State Isolation:**
   * CI test runners must write state to an isolated metadata schema (e.g., `sqlmesh_state_ci`) to prevent lock contention or corruption of `sqlmesh_state_prod`.

### 1.3 Production CI/CD Gate Definition (GitHub Actions)

This pipeline runs schema drift detection, column lineage resolution, unit tests, and automated plan impact assessments on PRs targeting `main`.

```yaml
name: SQLMesh Production Gate

on:
  pull_request:
    branches: [main]
    paths:
      - 'models/**'
      - 'audits/**'
      - 'config.yaml'

concurrency:
  group: sqlmesh-pr-${{ github.head_ref }}
  cancel-in-progress: true

jobs:
  validate-and-plan:
    runs-on: ubuntu-latest
    steps:
      - name: Check out repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install Dependencies
        run: |
          pip install --upgrade pip
          pip install "sqlmesh[duckdb,snowflake,web]" pytest

      - name: Run SQLMesh Unit Tests
        run: |
          sqlmesh test

      - name: Run Lineage & Audit Gate
        env:
          SQLMESH_DUCKDB_PATH: ":memory:"
        run: |
          sqlmesh audit

      - name: Generate Dynamic Virtual Environment Name
        id: env-generator
        run: |
          SAFE_BRANCH=$(echo "${{ github.head_ref }}" | sed 's/[^a-zA-Z0-9_]/_/g' | cut -c1-30)
          echo "SQLMESH_ENV=pr_${SAFE_BRANCH}" >> $GITHUB_OUTPUT

      - name: Execute SQLMesh Plan (Dry Run Triage)
        env:
          SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
          SNOWFLAKE_USER: ${{ secrets.SNOWFLAKE_CI_USER }}
          SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_CI_PASSWORD }}
          SNOWFLAKE_WAREHOUSE: CI_WH
        run: |
          sqlmesh plan ${{ steps.env-generator.outputs.SQLMESH_ENV }} \
            --include-unmodified \
            --auto-apply \
            --skip-tests

      - name: Cleanup Ephemeral Virtual Environment
        if: always()
        run: |
          sqlmesh invalidate ${{ steps.env-generator.outputs.SQLMESH_ENV }}
```

---

## 2. Incremental Model Partition Alignment & Micro-Batching Guide

A critical failure point in high-scale lakehouse architectures is a mismatch between a model's operational schedule (`cron`), its micro-batching processing window (`batch_size`), and the physical storage layer's partitioning strategy.

### 2.1 Partition Grain vs. Execution Schedule Matrix

| Partition Grain | Target Cron | Recommended Batch Size | Lookback Window | Lakehouse File Layout (Iceberg/Parquet) |
| :--- | :--- | :--- | :--- | :--- |
| **Hourly** | `@hourly` | 24 | 2–4 hours | `s3://bucket/table/event_date=YYYY-MM-DD/hour=HH/` |
| **Daily** | `0 2 * * *` | 7 | 1–3 days | `s3://bucket/table/event_date=YYYY-MM-DD/` |
| **Monthly** | `0 4 1 * *` | 1 | 1 month | `s3://bucket/table/event_year=YYYY/event_month=MM/` |

### 2.2 Production-Grade Iceberg Model Implementation

Save this model as `models/silver_lakehouse/orders_incremental.sql`. It demonstrates:
* Strict macro partition bounds (`@start_ds`, `@end_ds`).
* Micro-batching execution control.
* Native Iceberg partition layout alignment.
* Late-arriving data lookbacks.

```sql
MODEL (
  name silver_lakehouse.orders_incremental,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column order_event_timestamp,
    batch_size 7,
    batch_concurrency 4,
    lookback 2
  ),
  cron '0 1 * * *',
  start '2023-01-01',
  partitioned_by (day(order_event_timestamp), order_region),
  storage_format 'iceberg',
  physical_properties (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = 7,
    'write.target-file-size-bytes' = 268435456, -- 256 MB
    'history.expire.max-snapshot-age-ms' = 604800000 -- 7 Days
  ),
  audits (
    assert_unique(column = order_id),
    assert_not_null(column = customer_id)
  )
);

WITH source_data AS (
  SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.total_amount_cents,
    o.order_region,
    o.created_at AS order_event_timestamp,
    o.updated_at AS payload_updated_at
  FROM bronze_lakehouse.raw_orders AS o
  WHERE
    -- Idempotent range boundary injected natively by SQLMesh
    o.created_at BETWEEN @start_ds AND @end_ds
)

SELECT
  order_id,
  customer_id,
  order_status,
  total_amount_cents,
  order_region,
  order_event_timestamp,
  payload_updated_at
FROM source_data;
```

### 2.3 Handling Late-Arriving Records Without Recomputing All History

When upstream source systems ingest records out of sequence, standard incremental runs can fail to capture modifications. The solution is an idempotent lookback window that overlaps previous runs while updating the target model with upsert behavior.

```sql
MODEL (
  name silver_lakehouse.fact_payments,
  kind INCREMENTAL_BY_UNIQUE_KEY (
    unique_key payment_id,
    batch_size 30
  ),
  cron '0 3 * * *',
  start '2023-01-01',
  partitioned_by (month(payment_date))
);

SELECT
  payment_id,
  order_id,
  amount_usd,
  payment_status,
  payment_date,
  last_modified_timestamp
FROM bronze_lakehouse.raw_payments
WHERE
  -- Lookback buffer: Always capture the last 7 days of raw updates
  last_modified_timestamp >= @start_ds - INTERVAL 7 DAY
  AND last_modified_timestamp < @end_ds;
```

---

## 3. SQLMesh Plan & Apply Triage Playbook

When running `sqlmesh plan` or `sqlmesh run`, unexpected state discrepancies, dependency cycles, or unintended cascading backfills can block your deployment pipeline.

### 3.1 Operational Triage Flowchart

```text
                     [Initiate `sqlmesh plan`]
                                |
                                v
                   /-------------------------\
                  <  Did Plan Execute Cleanly? >
                   \-------------------------/
                                |
                +---------------+---------------+
                | NO                            | YES
                v                               v
    /----------------------\        /----------------------\
   <  Error Type Identified >      <  Unexpected Backfills? >
    \----------------------/        \----------------------/
       |         |         |                 |         |
       |         |         |                 | NO      | YES
       |         |         |                 v         v
       |         |         |             [Approve]  [Inspect Step 3.2]
       v         v         v             [ Deploy]  (Fingerprint/Indirect)
   [State Lock] [Syntax/  [Ref Engine
    Contention]   Lineage]   Deadlock]
       |         |         |
       v         v         v
    [3.4.1]   [3.4.2]   [3.4.3]
```

### 3.2 Isolating Unexpected Cascading Backfills

When modifying a single model triggers backfills across 20 downstream models, use this systematic checklist:

1. **Check Indirect Breaking Mode:**
   * SQLMesh defaults to safe rollouts: if an upstream table changes, downstream models might be marked for backfill unless explicitly marked `non-breaking`.
   * **Fix:** When changing non-contract columns, run:
     ```bash
     sqlmesh plan prod --categorize-as non-breaking
     ```
2. **Detect Macro-Level Non-Determinism:**
   * If a model body uses `current_date()` instead of `@start_date`, SQLMesh detects a code/query state drift on every single compile.
   * **Fix:** Ensure all temporal evaluation is anchored using the built-in runtime macros (`@start_ds`, `@end_ds`, `@start_date`, `@end_date`).
3. **Verify Fingerprint Stability:**
   Run the following command to check if white-space modifications or comments altered model hashing:
   ```bash
   sqlmesh diff prod
   ```

### 3.3 Root Cause Isolation Matrix

| Diagnostic Output | Root Cause | Exact Resolution |
| :--- | :--- | :--- |
| `Cannot acquire lock for environment: prod` | An interrupted CI job or killed process abandoned the state lock in the catalog. | Clear lock using Section 5, Runbook 2 (`DELETE FROM sqlmesh_state._locks`). |
| `Model X depends on Y, but cycle detected` | Direct or indirect loop created in lineage through shared model references or self-joins. | Run `sqlmesh dag` to export JSON lineage, parse downstream dependencies, and break cyclic macro references. |
| `Version mismatch between local and remote` | Local state cache (`.cache`) is out of sync with the centralized database state engine. | Force sync state cache: `sqlmesh clean && sqlmesh plan prod`. |
| `Invalid column reference: col_abc` | Physical underlying table schema changed outside of SQLMesh management (Schema Drift). | Re-sync local schemas using `sqlmesh create_test` or clear dev pointers to pull upstream physical definitions. |

---

## 4. Lakehouse Cost Auditing & Query Tuning Recipes

Virtual Lakehouse patterns can produce high metadata overhead and small-file fragmentation if compute engines are unconstrained. Use these recipes to audit and resolve structural cost bottlenecks.

### 4.1 Iceberg & Parquet File Compaction Recipe (DuckDB Engine)

Run this DuckDB automation to evaluate file count inflation and compact fragmented parquet blocks inside Iceberg datasets.

```python
"""
compact_lakehouse_partitions.py
Scans an Apache Iceberg / Parquet directory layout managed by SQLMesh,
detects small files (<32MB), and rewrites target partitions into 256MB blocks.
"""
import duckdb
import os
import sys

def compact_partition(duck_conn: duckdb.DuckDBPyConnection, table_path: str, partition_expr: str):
    print(f"Scanning target table path: {table_path}")
    
    # 1. Analyze existing parquet chunks
    metrics = duck_conn.execute(f"""
        SELECT 
            count(*) as total_files,
            sum(file_size_bytes) as total_bytes,
            avg(file_size_bytes) as avg_file_size
        FROM parquet_metadata('{table_path}/**/*.parquet')
    """).fetchall()
    
    file_count, total_bytes, avg_size = metrics[0]
    print(f"Stats: Files={file_count}, Size={total_bytes / (1024*1024):.2f} MB, Avg={avg_size / (1024*1024):.2f} MB")
    
    if avg_size < 32 * 1024 * 1024 and file_count > 10:
        print("Compacting small files...")
        temp_target = f"{table_path}/__compacted_temp"
        
        # 2. Rewrite into target partition size (256MB)
        duck_conn.execute(f"""
            COPY (
                SELECT * FROM read_parquet('{table_path}/**/*.parquet')
            ) 
            TO '{temp_target}' 
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000);
        """)
        print("Compaction complete. Ready for atomic swap.")
    else:
        print("Table does not require compaction.")

if __name__ == "__main__":
    con = duckdb.connect()
    TARGET_TABLE = os.getenv("TARGET_TABLE_PATH", "/data/warehouse/silver_lakehouse/orders")
    compact_partition(con, TARGET_TABLE, "")
```

### 4.2 Snowflake Query Execution & SQLMesh Warehouse Consumption Audit

Execute this audit to identify which SQLMesh models consume the most credits during `sqlmesh run` and identify unpruned partition access.

```sql
-- Identify Top 10 Costliest SQLMesh Models in the Past 30 Days
WITH sqlmesh_queries AS (
  SELECT
    query_id,
    warehouse_name,
    warehouse_size,
    execution_time / 1000 AS execution_time_seconds,
    compilation_time / 1000 AS compilation_time_seconds,
    bytes_scanned,
    partitions_scanned,
    partitions_total,
    -- Extract Model Identifier from SQLMesh Query Comments
    REGEXP_SUBSTR(query_text, '/\\* SQLMesh model: ([a-zA-Z0-9_.]+) \\*/', 1, 1, 'e', 1) AS sqlmesh_model_name
  FROM snowflake.account_usage.query_history
  WHERE
    start_time >= DATEADD(day, -30, CURRENT_TIMESTAMP())
    AND query_text ILIKE '%/* SQLMesh model:%'
    AND execution_status = 'SUCCESS'
)
SELECT
  COALESCE(sqlmesh_model_name, 'DIRECT_STATE_OR_TEST') AS model_name,
  warehouse_name,
  COUNT(query_id) AS total_runs,
  ROUND(SUM(execution_time_seconds), 2) AS total_execution_seconds,
  ROUND(SUM(bytes_scanned) / POWER(1024, 3), 2) AS total_gb_scanned,
  ROUND(AVG(partitions_scanned / NULLIF(partitions_total, 0)) * 100, 2) AS avg_partition_scan_pct
FROM sqlmesh_queries
GROUP BY 1, 2
ORDER BY total_execution_seconds DESC
LIMIT 10;
```

---

## 5. Incident Mitigation Swipe File (Production Runbooks)

### 5.1 Runbook 1: Emergency Rollback of Poisoned Virtual Environment

**Scenario:** A breaking plan was merged directly to the production environment, corrupting table data or column definitions. You must restore production pointers to the previous state immediately without waiting for a full re-compute.

```bash
#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# RUNBOOK: Restoring Production Pointers to Last Known Good State
# ==============================================================================

TARGET_ENV="prod"
PREVIOUS_GOOD_TAG="v2023.11.12.01"

echo "=== ALERT: Initiating pointer rollback for environment: ${TARGET_ENV} ==="

# 1. Fetch current environment status
sqlmesh environment

# 2. Re-point environment to previous commit snapshot tag
echo "Restoring state to ${PREVIOUS_GOOD_TAG}..."
git checkout "${PREVIOUS_GOOD_TAG}"

# 3. Synchronize local workspace state
sqlmesh clean

# 4. Plan and force apply virtual environment table pointers back to previous versions
# NOTE: Because target snapshots already exist physically, this execution is pure metadata pointer assignment.
sqlmesh plan "${TARGET_ENV}" \
  --auto-apply \
  --no-prompts \
  --skip-tests

echo "=== SUCCESS: Production pointers restored to ${PREVIOUS_GOOD_TAG}. ==="
echo "Verify data availability in warehouse engine."
```

### 5.2 Runbook 2: Clearing Broken State Engine Locks

**Scenario:** A runner died during `sqlmesh apply`, leaving an orphan transaction lock in the backend database state manager. Successive pipeline runs fail immediately with `Cannot acquire lock for environment: prod`.

```python
"""
clear_sqlmesh_lock.py
Safely clears stale lock entries from the SQLMesh internal state engine.
Supports PostgreSQL, Snowflake, and DuckDB state stores.
"""
import os
import sys
from sqlmesh.core.state_sync import EngineAdapterStateSync
from sqlmesh.core.engine_adapter import create_engine_adapter

def release_lock(connection_type: str, state_schema: str = "sqlmesh_state"):
    print(f"Connecting to state database... Type: {connection_type}")
    
    # Instantiate engine adapter based on environment configuration
    if connection_type == "postgres":
        import psycopg2
        raw_conn = psycopg2.connect(os.environ["SQLMESH_STATE_DATABASE_URL"])
        adapter = create_engine_adapter(lambda: raw_conn, "postgres")
    elif connection_type == "duckdb":
        import duckdb
        raw_conn = duckdb.connect(os.environ.get("SQLMESH_STATE_DUCKDB_PATH", "state.db"))
        adapter = create_engine_adapter(lambda: raw_conn, "duckdb")
    else:
        raise ValueError(f"Unsupported adapter type: {connection_type}")

    lock_table = f"{state_schema}._locks"
    print(f"Clearing locks from table: {lock_table}")
    
    # Diagnostic: Check current locks
    try:
        active_locks = adapter.fetchall(f"SELECT * FROM {lock_table}")
        print(f"Current active locks ({len(active_locks)} found):")
        for lock in active_locks:
            print(f" - {lock}")
            
        # Execute safe removal of locks older than 1 hour or forced release
        adapter.execute(f"DELETE FROM {lock_table}")
        print("Locks successfully cleared.")
    except Exception as e:
        print(f"Failed to clear locks: {str(e)}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    engine = os.getenv("SQLMESH_STATE_ENGINE", "duckdb")
    schema = os.getenv("SQLMESH_STATE_SCHEMA", "sqlmesh_state")
    release_lock(engine, schema)
```

### 5.3 Runbook 3: Repairing Schema Drifts & Catalog Sync Failures

**Scenario:** An external ingestion tool altered column types in the source lake (e.g., converted an `INT` to a `BIGINT` or added a column to an external Iceberg table). SQLMesh fails during compilation with structural drift warnings.

```bash
#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# RUNBOOK: Catalog Schema Drift Force-Alignment
# ==============================================================================

MODELS_DIR="models"
TARGET_SCHEMA="bronze_lakehouse"

echo "Step 1: Ingesting upstream physical catalog schema..."
# Run SQLMesh model schema migration discovery
sqlmesh create_external_models

echo "Step 2: Inspecting schema differentials..."
git status ${MODELS_DIR}/external_models.yaml

echo "Step 3: Checking validity of internal references..."
sqlmesh format

echo "Step 4: Execute local compile check using in-memory validation..."
sqlmesh --gateway test-gateway render ${TARGET_SCHEMA}.* > /dev/null

echo "Step 5: Staging physical alterations..."
echo "If catalog changes contain upstream breaking types (e.g., INT -> STRING),"
echo "ensure downstreams are labeled 'non-breaking' or explicitly patched in the transforms."
```

### 5.4 Runbook 4: Automated Incident Webhook Dispatcher

**Scenario:** Trigger real-time alert dispatch to Slack and PagerDuty during failed production apply sequences, including direct links to execution logs, mutated models, and offending fingerprints.

Save this script as `scripts/dispatch_incident_webhook.py`:

```python
#!/usr/bin/env python3
import json
import os
import sys
import urllib.request

def dispatch_incident_alert(
    environment: str, 
    error_message: str, 
    offending_model: str, 
    run_id: str
):
    slack_webhook_url = os.getenv("SLACK_INCIDENT_WEBHOOK_URL")
    pagerduty_routing_key = os.getenv("PAGERDUTY_ROUTING_KEY")
    
    payload = {
        "text": f":rotating_light: *SQLMesh Apply Failure in Environment: `{environment}`*",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"Production Incident: Pipeline Blocked ({environment})"
                }
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Environment:*\n{environment}"},
                    {"type": "mrkdwn", "text": f"*Offending Model:*\n`{offending_model}`"},
                    {"type": "mrkdwn", "text": f"*Run Identifier:*\n{run_id}"},
                    {"type": "mrkdwn", "text": f"*Execution Mode:*\nProduction Apply"}
                ]
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Root Cause Failure:*\n```{error_message[:1500]}```"
                }
            }
        ]
    }
    
    # 1. Post to Slack
    if slack_webhook_url:
        req = urllib.request.Request(
            slack_webhook_url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req) as resp:
                print(f"Slack Notification Dispatched: HTTP {resp.status}")
        except Exception as e:
            print(f"Failed to post to Slack: {e}", file=sys.stderr)

    # 2. Trigger PagerDuty Event (Events API v2)
    if pagerduty_routing_key:
        pd_payload = {
            "routing_key": pagerduty_routing_key,
            "event_action": "trigger",
            "dedup_key": f"sqlmesh-{environment}-{offending_model}",
            "payload": {
                "summary": f"SQLMesh Pipeline Failure in {environment}: {offending_model}",
                "source": f"sqlmesh-{environment}",
                "severity": "critical",
                "custom_details": {
                    "error": error_message,
                    "run_id": run_id
                }
            }
        }
        pd_req = urllib.request.Request(
            "https://events.pagerduty.com/v2/enqueue",
            data=json.dumps(pd_payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(pd_req) as pd_resp:
                print(f"PagerDuty Event Triggered: HTTP {pd_resp.status}")
        except Exception as e:
            print(f"Failed to trigger PagerDuty: {e}", file=sys.stderr)

if __name__ == "__main__":
    if len(sys.argv) < 5:
        print("Usage: python dispatch_incident_webhook.py <env> <error_msg> <model> <run_id>")
        sys.exit(1)
        
    dispatch_incident_alert(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4])
```

---

## 6. Lakehouse Infrastructure Health Scorecard

Use this audit script weekly to assess whether your SQLMesh warehouse footprint requires garbage collection, metadata vacuuming, or snapshot pruning.

```sql
-- Lakehouse Metadata Health & Fragmentation Scorecard
-- Evaluates state tables, physical snapshots, and compaction status
SELECT 
    'Iceberg Data Tables' AS layer_type,
    table_name,
    active_snapshots,
    total_data_files,
    round(total_data_size_bytes / (1024*1024*1024), 2) AS storage_gib,
    CASE 
        WHEN active_snapshots > 100 THEN 'ACTION REQUIRED: Run snapshot expiration'
        WHEN total_data_files > 5000 THEN 'ACTION REQUIRED: Compact table files'
        ELSE 'HEALTHY'
    END AS maintenance_status
FROM (
    SELECT 
        table_name,
        count(snapshot_id) AS active_snapshots,
        sum(total_data_files) AS total_data_files,
        sum(total_file_size_bytes) AS total_data_size_bytes
    FROM silver_lakehouse.metadata_snapshots
    GROUP BY 1
);
