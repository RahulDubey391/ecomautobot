# Module 3: Slim CI/CD Pipelines, Incremental Merge Strategies & DuckDB Edge Analytics

This guide details the deployment of automated continuous integration via `dbt state:modified`, robust data warehousing through battle-tested incremental strategies and SCD Type-2 snapshots, and serverless analytics using DuckDB and MotherDuck.

---

## 1. Production Slim CI/CD Engine with GitHub Actions

A naive CI pipeline compiles and runs an entire dbt DAG on every pull request. In enterprise environments with hundreds or thousands of models, this approach wastes compute credits, locks warehouse resources, and balloons PR validation times from minutes to hours.

Slim CI solves this by comparing the state of the pull request's code against the production environment’s compiled manifest (`manifest.json`), only executing modified models and their immediate downstream dependencies.

```
       [ Production Branch (main) ]
                     │
         (Merge / Scheduled Run)
                     │
                     ▼
       Compile & Export manifest.json ─────► [ S3 / GCS Artifact Bucket ]
                                                         │
                                                         │ Pulls manifest.json
                                                         ▼
[ Pull Request Branch ] ─────────────────► [ GitHub Actions Runner ]
                                                         │
                                             dbt build --select state:modified+
                                             --defer --state ./prod-manifest
                                                         │
                                                         ▼
                                            [ Ephemeral Schema: CI_PR_482 ]
                                            (Runs changed models + tests)
                                                         │
                                                         ▼
                                            [ Drop Ephemeral Schema ]
```

### 1.1 Production Manifest Exporter Workflow

To enable state comparison, your production deployment must persist its `manifest.json` after every run to an accessible object store.

Create `.github/workflows/dbt_prod_manifest.yml`:

```yaml
name: dbt Production State Exporter

on:
  push:
    branches:
      - main
  workflow_dispatch:

permissions:
  id-token: write
  contents: read

env:
  DBT_PROFILES_DIR: ./profiles
  DBT_SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
  DBT_SNOWFLAKE_USER: ${{ secrets.SNOWFLAKE_USER }}
  DBT_SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_PASSWORD }}
  DBT_SNOWFLAKE_ROLE: TRANSFORM_PROD_ROLE
  DBT_SNOWFLAKE_DATABASE: ANALYTICS_PROD
  DBT_SNOWFLAKE_WAREHOUSE: TRANSFORMING_WH
  AWS_REGION: us-east-1
  STATE_BUCKET_NAME: enterprise-analytics-dbt-state-store

jobs:
  export-state:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Codebase
        uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install dbt Dependencies
        run: |
          pip install --upgrade pip
          pip install dbt-core==1.8.0 dbt-snowflake==1.8.0

      - name: Install Package Dependencies
        run: dbt deps

      - name: Configure AWS Credentials (OIDC)
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/dbt-ci-artifact-uploader
          aws-region: ${{ env.AWS_REGION }}

      - name: Compile dbt Production Artifacts
        run: |
          dbt compile --target prod

      - name: Push Manifest to S3
        run: |
          aws s3 cp target/manifest.json s3://${{ env.STATE_BUCKET_NAME }}/production/manifest.json
          aws s3 cp target/semantic_manifest.json s3://${{ env.STATE_BUCKET_NAME }}/production/semantic_manifest.json || true
```

### 1.2 Ephemeral Slim CI Build with Automatic Tear-Down

When a PR is opened, the CI job pulls the latest production `manifest.json`, provisions an isolated schema (e.g., `ANALYTICS_PROD.DBT_CI_PR_${{ github.event.number }}`), builds only the modified models and downstream nodes using `--defer`, runs all affected tests, and destroys the schema upon completion.

Create `.github/workflows/dbt_slim_ci.yml`:

```yaml
name: dbt Slim CI Engine

on:
  pull_request:
    types: [opened, synchronize, reopened, ready_for_review]
    branches:
      - main
    paths:
      - 'models/**'
      - 'seeds/**'
      - 'snapshots/**'
      - 'tests/**'
      - 'macros/**'
      - 'dbt_project.yml'
      - 'packages.yml'

concurrency:
  group: ci-${{ github.workflow }}-${{ github.head_ref || github.run_id }}
  cancel-in-progress: true

permissions:
  id-token: write
  contents: read
  pull-requests: write

env:
  DBT_PROFILES_DIR: ./profiles
  DBT_SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
  DBT_SNOWFLAKE_USER: ${{ secrets.SNOWFLAKE_CI_USER }}
  DBT_SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_CI_PASSWORD }}
  DBT_SNOWFLAKE_ROLE: TRANSFORM_CI_ROLE
  DBT_SNOWFLAKE_DATABASE: ANALYTICS_PROD
  DBT_SNOWFLAKE_WAREHOUSE: CI_WH
  PR_SCHEMA: DBT_CI_PR_${{ github.event.number }}
  AWS_REGION: us-east-1
  STATE_BUCKET_NAME: enterprise-analytics-dbt-state-store

jobs:
  run-slim-ci:
    if: github.event.pull_request.draft == false
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Source Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python Runtime
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Dependencies
        run: |
          pip install --upgrade pip
          pip install dbt-core==1.8.0 dbt-snowflake==1.8.0 snowflake-connector-python==3.10.0

      - name: Install dbt Packages
        run: dbt deps

      - name: Authenticate to Cloud Storage via OIDC
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/dbt-ci-artifact-reader
          aws-region: ${{ env.AWS_REGION }}

      - name: Download Production State Manifest
        run: |
          mkdir -p state
          aws s3 cp s3://${{ env.STATE_BUCKET_NAME }}/production/manifest.json ./state/manifest.json

      - name: Execute Slim CI Build (state:modified+)
        id: dbt_build
        run: |
          dbt build \
            --target ci \
            --select state:modified+ \
            --defer \
            --state ./state \
            --vars "{\"ci_schema_override\": \"${{ env.PR_SCHEMA }}\"}"

      - name: Drop Ephemeral CI Schema
        if: always()
        run: |
          python -c '
          import os
          import snowflake.connector

          conn = snowflake.connector.connect(
              user=os.environ["DBT_SNOWFLAKE_USER"],
              password=os.environ["DBT_SNOWFLAKE_PASSWORD"],
              account=os.environ["DBT_SNOWFLAKE_ACCOUNT"],
              warehouse=os.environ["DBT_SNOWFLAKE_WAREHOUSE"],
              database=os.environ["DBT_SNOWFLAKE_DATABASE"],
              role=os.environ["DBT_SNOWFLAKE_ROLE"]
          )
          cs = conn.cursor()
          schema_name = os.environ["PR_SCHEMA"]
          try:
              cs.execute(f"DROP SCHEMA IF EXISTS {schema_name}")
              print(f"Successfully dropped ephemeral schema: {schema_name}")
          finally:
              cs.close()
              conn.close()
          '

      - name: Post Failure Summary to PR
        if: failure() && steps.dbt_build.outcome == 'failure'
        uses: actions/github-script@v7
        with:
          github-token: ${{ secrets.GITHUB_TOKEN }}
          script: |
            const message = `### ❌ Slim CI Pipeline Failed
            The dbt build run identified structural breaking changes, missing deferral mappings, or unit/data test regressions against upstream production state.
            **Run Context:**
            - **Target Schema:** \`${process.env.PR_SCHEMA}\`
            - **Workflow Run:** [View Execution Log](${context.serverUrl}/${context.repo.owner}/${context.repo.repo}/actions/runs/${context.runId})
            
            Please pull latest changes from \`main\`, execute \`dbt compile\`, and run impacted downstream tests before re-requesting review.`;
            github.rest.issues.createComment({
              issue_number: context.issue.number,
              owner: context.repo.owner,
              repo: context.repo.repo,
              body: message
            });
```

### 1.3 Zero-Copy Clone for Fast CI Runs (Snowflake Engine)

When modified models need to read data from large upstream tables that were *not* modified, `--defer` redirects queries back to the production schema. However, if your tests mutate data, or if you are using BigQuery or engines where deferral still queries live production tables, you can use Snowflake Zero-Copy Cloning to instantiate the parent database metadata instantaneously without duplicating physical storage costs.

Here is an automated macro that clones the target schema or table metadata before the run starts:

`macros/clone_upstream_environment.sql`:
```sql
{% macro clone_upstream_environment(source_schema, target_schema) %}
  {% set clone_query %}
    CREATE OR REPLACE SCHEMA {{ target_schema }} CLONE {{ source_schema }};
  {% endset %}

  {% do log("Cloning upstream schema: " ~ source_schema ~ " into " ~ target_schema, info=True) %}
  {% do run_query(clone_query) %}
  {% do log("Zero-copy clone operationalized successfully.", info=True) %}
{% endmacro %}
```

---

## 2. Advanced Incremental Strategies: Merge, Insert-Overwrite & Microbatching

Incremental processing is critical for cost and performance at scale. The default append-only approach leads to duplicated records whenever upstream extracts restate or mutate data.

### 2.1 Strategy Comparison Matrix

| Strategy | Engine Compatibility | Read Cost | Write Cost | Schema Drift Resiliency | Primary Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`merge`** | Snowflake, BigQuery, Databricks | High (Full scan of target match keys) | Moderate | High (Supports updates and schema evolution via macro) | Dimension enrichment, slowly mutating transactions |
| **`insert_overwrite`** | BigQuery, Snowflake, Databricks, DuckDB | Low (Scans target partition only) | Low | Low (Partitions must align strictly) | Append-only event streams with dynamic late arrival |
| **`delete+insert`** | Snowflake, BigQuery, Postgres | High (Full delete scan) | High | Moderate | Rebuilding windows where `merge` engine optimization stalls |
| **`microbatch`** | dbt-core $\ge$ 1.9 (Snowflake, BQ) | Minimal (Segmented strictly by time slice) | Minimal | High | Massive enterprise clickstreams, continuous metrics |

### 2.2 Production Incremental Silver-to-Gold Model: `fct_orders.sql`

This model demonstrates an idempotent merge pattern. It handles late-arriving records via a lookback window, handles data restatements gracefully, validates uniqueness on composite keys, and optimizes prune efficiency via Snowflake cluster keys and BigQuery partitioning.

`models/marts/core/fct_orders.sql`:
```sql
{{
  config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    merge_update_columns=['order_status', 'updated_at', 'total_amount_cents', 'payment_status', 'shipping_address_id'],
    cluster_by=['order_date'],
    on_schema_change='sync_all_columns',
    persist_docs={'relation': true, 'columns': true}
  )
}}

WITH source_orders AS (
    SELECT *
    FROM {{ ref('stg_pos__orders') }}
    {% if is_incremental() %}
      -- Dynamic 3-day lookback window prevents dropped mutations from late-arriving transactional logs
      WHERE updated_at >= (
          SELECT DATEADD('day', -3, MAX(updated_at)) 
          FROM {{ this }}
      )
    {% endif %}
),

source_payments AS (
    SELECT
        order_id,
        status AS payment_status,
        updated_at AS payment_updated_at,
        ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY updated_at DESC) AS dedup_rank
    FROM {{ ref('stg_payments__transactions') }}
    {% if is_incremental() %}
      WHERE updated_at >= (
          SELECT DATEADD('day', -3, MAX(updated_at)) 
          FROM {{ this }}
      )
    {% endif %}
),

deduped_payments AS (
    SELECT 
        order_id,
        payment_status
    FROM source_payments
    WHERE dedup_rank = 1
),

enriched_orders AS (
    SELECT
        so.order_id,
        so.customer_id,
        so.shipping_address_id,
        DATE(so.created_at) AS order_date,
        so.order_status,
        COALESCE(dp.payment_status, 'UNKNOWN') AS payment_status,
        so.total_amount_cents,
        so.created_at,
        so.updated_at
    FROM source_orders so
    LEFT JOIN deduped_payments dp 
        ON so.order_id = dp.order_id
)

SELECT * FROM enriched_orders
```

### 2.3 BigQuery Optimized `insert_overwrite` Pattern

When deploying high-volume clickstream or event analytics to BigQuery, running `MERGE` across petabyte-scale tables will quickly drain query slot allocations. The `insert_overwrite` strategy prunes costs by rewriting only the dynamic partitions matching the lookback window.

`models/marts/events/fct_web_events.sql`:
```sql
{{
  config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={
      "field": "event_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by=['user_id', 'event_name'],
    on_schema_change='fail'
  )
}}

WITH source_events AS (
    SELECT
        event_id,
        user_id,
        session_id,
        event_name,
        event_payload,
        event_timestamp,
        DATE(event_timestamp) AS event_date
    FROM {{ ref('stg_telemetry__events') }}
    {% if is_incremental() %}
      WHERE event_timestamp >= (
          SELECT TIMESTAMP_SUB(_dbt_max_partition, INTERVAL 2 DAY)
      )
    {% endif %}
)

SELECT
    event_id,
    user_id,
    session_id,
    event_name,
    event_payload,
    event_timestamp,
    event_date
FROM source_events
```

---

## 3. Production SCD Type-2 Snapshots & Temporal Integrity

Snapshots manage state persistence when tracking slowly changing dimensions (SCD Type-2) from operational databases that update in place.

```
Source System: Single record updates in-place
+----------+-----------------------+---------------------+
| user_id  | plan_tier             | updated_at          |
+----------+-----------------------+---------------------+
| 1049     | Pro (was: Starter)    | 2024-03-01 10:00:00 |
+----------+-----------------------+---------------------+
                                │
                        dbt snapshot run
                                │
                                ▼
Target SCD-2 Dimension: Preserves full historical lineage
+----------+-----------+---------------------+---------------------+-------------------------+
| user_id  | plan_tier | dbt_valid_from      | dbt_valid_to        | dbt_scd_id              |
+----------+-----------+---------------------+---------------------+-------------------------+
| 1049     | Starter   | 2024-01-15 08:30:00 | 2024-03-01 10:00:00 | 8f14e4... (archived)   |
| 1049     | Pro       | 2024-03-01 10:00:00 | NULL                | a3c91d... (active)     |
+----------+-----------+---------------------+---------------------+-------------------------+
```

### 3.1 Snapshot Anti-Patterns and Production Best Practices

- **Never use `check` strategy on large tables if a timestamp is available.** Checking hashes across 50 columns introduces query overhead and table scans. Always prioritize high-watermark `updated_at` timestamps.
- **Handling Hard Deletes (Tomestones):** If records are physically deleted from operational source databases, dbt snapshots silently ignore the deletion, treating the record as perpetually active (`dbt_valid_to IS NULL`). Use `invalidate_hard_deletes=True` to automatically set the `dbt_valid_to` timestamp when a key disappears from the source dataset.
- **Data Contract on Snapshots:** Wrap raw sources feeding snapshots with strict schema validations to prevent downstream snapshot corruption when operational columns change.

### 3.2 Robust Snapshot Definition: `snapshots/customers_snapshot.sql`

```sql
{% snapshot customers_snapshot %}

{{
    config(
      target_database='ANALYTICS_PROD',
      target_schema='SNAPSHOTS',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at',
      invalidate_hard_deletes=True,
    )
}}

SELECT
    customer_id,
    first_name,
    last_name,
    email,
    current_tier,
    account_status,
    country_code,
    CAST(updated_at AS TIMESTAMP_NTZ) AS updated_at
FROM {{ source('raw_crm', 'customers') }}

{% endsnapshot %}
```

### 3.3 Downstream Consumption: Dimension Point-in-Time Join Pattern

Exposing an SCD Type-2 snapshot directly to end-user BI tools often leads to cartesian products when business users join fact records without date range filters.

Create a curated dimension view that surfaces the currently active records, while providing an exact Point-In-Time (PIT) macro for joining historical snapshots:

`models/marts/core/dim_customers.sql`:
```sql
{{
  config(
    materialized='view',
    tags=['core', 'daily']
  )
}}

SELECT
    dbt_scd_id,
    customer_id,
    first_name,
    last_name,
    email,
    current_tier,
    account_status,
    country_code,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    COALESCE(dbt_valid_to IS NULL, FALSE) AS is_current_record
FROM {{ ref('customers_snapshot') }}
```

`macros/point_in_time_join.sql`:
```sql
{% macro point_in_time_join(fact_alias, snapshot_alias, join_key, event_time_column) %}
    LEFT JOIN {{ snapshot_alias }}
        ON {{ fact_alias }}.{{ join_key }} = {{ snapshot_alias }}.{{ join_key }}
        AND {{ fact_alias }}.{{ event_time_column }} >= {{ snapshot_alias }}.dbt_valid_from
        AND (
            {{ fact_alias }}.{{ event_time_column }} < {{ snapshot_alias }}.dbt_valid_to
            OR {{ snapshot_alias }}.dbt_valid_to IS NULL
        )
{% endmacro %}
```

---

## 4. In-Process Edge Analytics: DuckDB & MotherDuck Architecture

Enterprise data architectures often route smaller analytic workloads—such as local pipelines, developer sandboxes, PR validation for non-cloud models, or edge IoT syncs—through expensive cloud warehouses. DuckDB runs locally in-process with columnar execution, while MotherDuck provides a collaborative cloud layer on top of it.

```
       [ Upstream Cloud / Storage Layer ]
        (Parquet on S3 / Google Cloud)
                      │
                      ▼
 ┌──────────────────────────────────────────────┐
 │          DUCKDB / MOTHERDUCK HYBRID          │
 │                                              │
 │  1. In-process DuckDB executes vectorized    │
 │     SQL against remote Parquet metadata.     │
 │                                              │
 │  2. MotherDuck persists gold aggregate cache │
 │     with zero warehouse idle spend.          │
 └──────────────────────────────────────────────┘
                      │
                      ▼
   [ Fast Sub-Second Edge Consumption APIs ]
```

### 4.1 Enterprise Multi-Engine `profiles.yml`

This profile seamlessly bridges local fast-tier development (DuckDB), edge analytics (MotherDuck), and enterprise enterprise workloads (Snowflake).

`profiles/profiles.yml`:
```yaml
enterprise_analytics:
  target: dev

  outputs:
    # 1. Local execution: in-memory or embedded file for blazing fast local debugging
    dev:
      type: duckdb
      path: './analytics_local.duckdb'
      threads: 4
      extensions:
        - httpfs
        - parquet
      settings:
        preserve_insertion_order: false
        memory_limit: '4GB'

    # 2. Cloud-augmented edge: MotherDuck hybrid mode
    edge_prod:
      type: duckdb
      path: 'md:enterprise_gold_analytics?motherduck_token={{ env_var("MOTHERDUCK_TOKEN") }}'
      threads: 8
      settings:
        motherduck_stage_early_results: true

    # 3. Slim CI Engine: ephemeral schemas via Snowflake
    ci:
      type: snowflake
      account: "{{ env_var('DBT_SNOWFLAKE_ACCOUNT') }}"
      user: "{{ env_var('DBT_SNOWFLAKE_USER') }}"
      password: "{{ env_var('DBT_SNOWFLAKE_PASSWORD') }}"
      role: "{{ env_var('DBT_SNOWFLAKE_ROLE') }}"
      database: "{{ env_var('DBT_SNOWFLAKE_DATABASE') }}"
      warehouse: "{{ env_var('DBT_SNOWFLAKE_WAREHOUSE') }}"
      schema: "{{ var('ci_schema_override', 'DBT_CI_SCRATCH') }}"
      threads: 4
      client_session_keep_alive: False

    # 4. Production Warehouse Engine
    prod:
      type: snowflake
      account: "{{ env_var('DBT_SNOWFLAKE_ACCOUNT') }}"
      user: "{{ env_var('DBT_SNOWFLAKE_USER') }}"
      password: "{{ env_var('DBT_SNOWFLAKE_PASSWORD') }}"
      role: "{{ env_var('DBT_SNOWFLAKE_ROLE') }}"
      database: "{{ env_var('DBT_SNOWFLAKE_DATABASE') }}"
      warehouse: "{{ env_var('DBT_SNOWFLAKE_WAREHOUSE') }}"
      schema: CORE
      threads: 8
      client_session_keep_alive: False
```

### 4.2 Cross-Platform dbt Model: High-Speed Parquet Processing

Here is a model that leverages DuckDB's native Parquet scanning engines to read partitioned cloud storage logs directly, transforming them into a cached aggregate table without loading the raw data into warehouse tables first.

`models/marts/telemetry/edge_active_devices.sql`:
```sql
{{
  config(
    materialized='table',
    post_hook=[
      "CREATE INDEX IF NOT EXISTS idx_device_country ON {{ this }} (country_code)"
    ] if target.name in ['dev', 'edge_prod'] else []
  )
}}

WITH base_parquet AS (
    {% if target.name in ['dev', 'edge_prod'] %}
    -- Directly leverage DuckDB HTTPFS vectorized parquet reader
    SELECT
        device_id,
        user_id,
        country_code,
        app_version,
        timestamp
    FROM read_parquet('s3://prod-iot-event-telemetry/year=2024/month=03/*.parquet')
    {% else %}
    -- Standard warehouse-backed upstream reference for Snowflake/BigQuery
    SELECT
        device_id,
        user_id,
        country_code,
        app_version,
        timestamp
    FROM {{ ref('stg_telemetry__ping_events') }}
    {% endif %}
),

daily_aggregates AS (
    SELECT
        DATE_TRUNC('day', timestamp) AS active_date,
        country_code,
        app_version,
        COUNT(DISTINCT device_id) AS distinct_devices,
        COUNT(DISTINCT user_id) AS distinct_users,
        COUNT(*) AS total_events
    FROM base_parquet
    GROUP BY 1, 2, 3
)

SELECT * FROM daily_aggregates
```

### 4.3 Python Edge Orchestration Engine: `duckdb_edge_runner.py`

This script automates in-process transformations on embedded edge environments (e.g., micro-services, AWS ECS/Fargate tasks, local compute nodes), reads data directly from an S3 bucket, executes the dbt models, and writes the transformed aggregates into MotherDuck.

`scripts/duckdb_edge_runner.py`:
```python
#!/usr/bin/env python3
"""
Enterprise DuckDB & MotherDuck Automation Pipeline.
Orchestrates in-process execution, reads S3 Parquet lakes,
and syncs transformed state directly to MotherDuck.
"""

import os
import sys
import argparse
import duckdb
from dbt.cli.main import dbtRunner, dbtRunnerResult


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DuckDB/MotherDuck Edge Runner")
    parser.add_argument(
        "--target",
        default="edge_prod",
        choices=["dev", "edge_prod"],
        help="Target environment output",
    )
    parser.add_argument(
        "--s3-bucket",
        required=True,
        help="Target S3 telemetry bucket",
    )
    return parser.parse_args()


def verify_environment(target: str):
    if target == "edge_prod" and not os.getenv("MOTHERDUCK_TOKEN"):
        print("ERROR: MOTHERDUCK_TOKEN environment variable is not defined.")
        sys.exit(1)
    if not os.getenv("AWS_ACCESS_KEY_ID") or not os.getenv("AWS_SECRET_ACCESS_KEY"):
        print("WARNING: AWS credentials missing. DuckDB direct S3 queries may fail if data is private.")


def run_edge_dbt_models(target: str):
    print(f"[*] Initializing dbt CLI Runner for target: {target}...")
    dbt = dbtRunner()
    cli_args = [
        "build",
        "--project-dir", ".",
        "--profiles-dir", "./profiles",
        "--target", target,
        "--select", "tag:edge_analytics"
    ]
    
    res: dbtRunnerResult = dbt.invoke(cli_args)
    if not res.success:
        print("ERROR: dbt execution failed.")
        if res.exception:
            print(f"Exception: {res.exception}")
        sys.exit(1)
    print("[*] dbt transformation pipeline completed successfully.")


def run_direct_vectorized_export(s3_bucket: str, motherduck_token: str):
    """
    Direct in-memory DuckDB acceleration for operations that bypass dbt compiling.
    Pulls high-velocity parquet directly from S3 and projects into MotherDuck.
    """
    print("[*] Executing in-memory DuckDB aggregation sweep...")
    con = duckdb.connect(f"md:enterprise_gold_analytics?motherduck_token={motherduck_token}")
    
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    
    query = f"""
    CREATE OR REPLACE TABLE enterprise_gold_analytics.main.fct_hourly_metrics AS
    SELECT
        time_bucket(INTERVAL '1 hour', to_timestamp(timestamp)) AS window_start,
        app_version,
        COUNT(DISTINCT device_id) as total_connected_devices,
        COUNT(*) as raw_packet_count
    FROM read_parquet('s3://{s3_bucket}/stream/*/*/*.parquet')
    GROUP BY 1, 2
    ORDER BY 1 DESC;
    """
    
    con.execute(query)
    record_count = con.execute("SELECT COUNT(*) FROM enterprise_gold_analytics.main.fct_hourly_metrics").fetchone()[0]
    print(f"[+] Direct Ingest Complete: {record_count} aggregate segments loaded into MotherDuck.")
    con.close()


def main():
    args = parse_args()
    verify_environment(args.target)
    
    # Step 1: Run dbt models to compile the local or MotherDuck DAG
    run_edge_dbt_models(args.target)
    
    # Step 2: Run direct DuckDB vectorized operations if using MotherDuck
    if args.target == "edge_prod":
        token = os.environ["MOTHERDUCK_TOKEN"]
        run_direct_vectorized_export(args.s3_bucket, token)


if __name__ == "__main__":
    main()
```

---

## 5. Verification Runbook & Local Testing Checklist

Use this runbook to validate changes before merging to production.

```
+----------------------------------------------------------------------------------------------------+
|                                    SLIM CI VALIDATION RUNBOOK                                      |
+----------------------------------------------------------------------------------------------------+
  [ ] Step 1: Generate reference state
      $ dbt compile --target prod --target-path target/prod_manifest/

  [ ] Step 2: Make local changes (modify a staging model, e.g., models/
