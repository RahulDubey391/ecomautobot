# Module 4: Data Quality Audits, Performance Tuning & Observability Swipe File

This deliverable contains production-hardened auditing rubrics, CI/CD contract validation workflows, cost-tuning matrices across DuckDB, Snowflake, and BigQuery, zero-drift `dbt-expectations` and `elementary` configurations, and operational incident runbooks for analytics engineering teams.

---

## 1. Data Contract Enforcement & Pre-Merge Validation Rubric

Data contracts enforce schema boundaries, column-level data types, nullability invariants, and semantic expectations at the boundary between ingestion and downstream analytical marts.

### Pre-Merge Contract Validation Rubric

Use this checklist during Pull Request reviews for any model modifying the silver-to-gold boundary (`models/marts/`):

| Evaluation Dimension | Pass Criteria | Reject Trigger | Validation Method |
| :--- | :--- | :--- | :--- |
| **Schema Invariance** | Zero columns removed or renamed. Data types strictly identical or safe widening (e.g., `INT` to `BIGINT`). | Any dropped column, renamed field, or narrowing type (e.g., `VARCHAR(255)` to `VARCHAR(50)`). | `dbt-osmosis` diff or native `contract: {enforced: true}` compilation failure. |
| **Nullability Guarantees** | Primary keys, foreign keys, and status flags maintain explicit `not_null` assertions. | Removal of `not_null` constraints without an RFC signed off by downstream data consumers. | dbt YAML parsing with native `constraints` validation. |
| **Semantic Invariance** | Categorical value enums match existing business definitions. | New undocumented status string added to an existing enum/status domain. | `dbt_expectations.expect_column_values_to_be_in_set` assertion failure. |
| **SLA & Freshness** | Maximum pipeline run runtime does not increase model run time by $> 15\%$. | Pipeline run wall-clock duration degrades by $\ge 20\%$ in staging environment. | Slim CI run comparison against production `manifest.json`. |
| **Downstream Blast Radius** | Downstream dependencies mapped and confirmed zero breaking lineage impacts. | Undocumented breaking changes to BI semantic layer dimensions or exposures. | `dbt list --select <modified_model>+ --resource-type exposure` |

---

### Production dbt Model Contract Template

Save this template as `models/marts/core/fct_orders.yml`. This specification enforces explicit data contracts at the dbt core engine level.

```yaml
version: 2

models:
  - name: fct_orders
    description: "Gold layer orders fact model containing consolidated financial and fulfillment metrics per transaction."
    config:
      contract:
        enforced: true
      materialized: incremental
      incremental_strategy: merge
      unique_key: order_id
      on_schema_change: append_new_columns
    columns:
      - name: order_id
        data_type: string
        description: "Surrogate primary key generated from natural order number and system tenant identifier."
        constraints:
          - type: not_null
          - type: primary_key
        data_tests:
          - not_null
          - unique

      - name: customer_id
        data_type: string
        description: "Foreign key referencing dim_customers."
        constraints:
          - type: not_null
        data_tests:
          - not_null
          - relationships:
              to: ref('dim_customers')
              field: customer_id

      - name: order_status
        data_type: string
        description: "Lifecycle status of the order."
        constraints:
          - type: not_null
        data_tests:
          - not_null
          - dbt_expectations.expect_column_values_to_be_in_set:
              value_set: ['placed', 'processing', 'shipped', 'cancelled', 'refunded']

      - name: order_date
        data_type: date
        description: "Calendar date when the customer placed the order (UTC)."
        constraints:
          - type: not_null
        data_tests:
          - not_null
          - dbt_expectations.expect_row_values_to_have_recent_data:
              datepart: day
              interval: 3

      - name: gross_amount_usd
        data_type: numeric(18,4)
        description: "Total order value before promotional discounts and inclusive of line-item base pricing."
        constraints:
          - type: not_null
        data_tests:
          - not_null
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: 0.0000
              strictly: false

      - name: discount_amount_usd
        data_type: numeric(18,4)
        description: "Total coupon and loyalty deductions applied to order."
        constraints:
          - type: not_null
        data_tests:
          - not_null
          - dbt_expectations.expect_column_pair_values_A_to_be_greater_than_B:
              column_A: gross_amount_usd
              column_B: discount_amount_usd
              or_equal: true

      - name: net_amount_usd
        data_type: numeric(18,4)
        description: "Gross amount minus discount amount. Directly maps to GAAP revenue."
        constraints:
          - type: not_null
        data_tests:
          - not_null

      - name: updated_at
        data_type: timestamp_tz
        description: "Timestamp when the record was last mutated in the source system."
        constraints:
          - type: not_null
        data_tests:
          - not_null
```

---

### GitHub Actions CI Workflow: Pre-Merge Contract Enforcer

Place in `.github/workflows/data_contract_enforcement.yml`. This pipeline compares incoming Pull Request models against production manifests downloaded from Amazon S3 / Google Cloud Storage to catch breaking changes before code touches staging or production.

```yaml
name: Data Contract & Breaking Change Enforcement

on:
  pull_request:
    branches:
      - main
    paths:
      - 'models/**'
      - 'seeds/**'
      - 'packages.yml'
      - 'dbt_project.yml'

concurrency:
  group: ci-contracts-${{ github.head_ref }}
  cancel-in-progress: true

jobs:
  contract-audit:
    name: Enforce Schema Contracts & Slim CI
    runs-on: ubuntu-latest
    env:
      DBT_PROFILES_DIR: ./
      DBT_TARGET: ci
      SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
      SNOWFLAKE_USER: ${{ secrets.SNOWFLAKE_CI_USER }}
      SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_CI_PASSWORD }}
      SNOWFLAKE_ROLE: CI_ROLE
      SNOWFLAKE_WAREHOUSE: CI_WH
      SNOWFLAKE_DATABASE: ANALYTICS_CI
      SNOWFLAKE_SCHEMA: PR_${{ github.event.number }}

    steps:
      - name: Checkout Source Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install dbt & Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install dbt-snowflake dbt-duckdb elementary-data

      - name: Download Production Manifest
        id: prod-manifest
        run: |
          mkdir -p state
          aws s3 cp s3://${{ secrets.PROD_METADATA_BUCKET }}/production/manifest.json ./state/manifest.json
        env:
          AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
          AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
          AWS_DEFAULT_REGION: 'us-east-1'

      - name: Install dbt Dependencies
        run: dbt deps

      - name: Compile and Audit Contracts against State
        run: |
          echo "Compiling PR code against state comparison..."
          dbt compile --select state:modified+ --state ./state

      - name: Run Contract and Schema Conformance Tests
        run: |
          echo "Executing contract assertions on modified models..."
          dbt build --select state:modified+ --state ./state --fail-fast

      - name: Check for Unintended Dropped Columns via Python Hook
        run: |
          python - << 'EOF'
          import json, sys

          with open('./state/manifest.json') as f:
            prod_manifest = json.load(f)

          with open('./target/manifest.json') as f:
            pr_manifest = json.load(f)

          violations = []
          for unique_id, prod_node in prod_manifest['nodes'].items():
            if unique_id in pr_manifest['nodes'] and unique_id.startswith('model.'):
              pr_node = pr_manifest['nodes'][unique_id]
              prod_cols = set(prod_node.get('columns', {}).keys())
              pr_cols = set(pr_node.get('columns', {}).keys())
              dropped = prod_cols - pr_cols
              if dropped:
                violations.append(f"Model '{unique_id}' drops production columns: {dropped}")

          if violations:
            print("BREAKING DATA CONTRACT VIOLATIONS DETECTED:")
            for v in violations:
              print(f"  [ERROR] {v}")
            sys.exit(1)
          else:
            print("Data Contract Validation: PASS. Zero schema regressions detected.")
          EOF

      - name: Tear Down Ephemeral CI Schema
        if: always()
        run: |
          python - << 'EOF'
          import snowflake.connector
          import os

          ctx = snowflake.connector.connect(
              user=os.environ['SNOWFLAKE_USER'],
              password=os.environ['SNOWFLAKE_PASSWORD'],
              account=os.environ['SNOWFLAKE_ACCOUNT'],
              role=os.environ['SNOWFLAKE_ROLE'],
              warehouse=os.environ['SNOWFLAKE_WAREHOUSE']
          )
          cs = ctx.cursor()
          schema_name = os.environ['SNOWFLAKE_SCHEMA']
          database_name = os.environ['SNOWFLAKE_DATABASE']
          cs.execute(f"DROP SCHEMA IF EXISTS {database_name}.{schema_name}")
          print(f"Dropped ephemeral schema {database_name}.{schema_name}")
          cs.close()
          ctx.close()
          EOF
```

---

## 2. Multi-Engine Performance & Cost Optimization Playbook

### Engine Performance & Tuning Matrix

| Engine | Optimization Domain | Technical Metric / Threshold | Concrete Configuration / Mitigation Action |
| :--- | :--- | :--- | :--- |
| **DuckDB** | Memory Exhaustion / OOMs | Memory utilization $\ge 90\%$ of local machine/pod RAM. | `PRAGMA max_memory='12GB';`<br>`PRAGMA temp_directory='/mnt/fast_nvme/tmp';`<br>`SET preserve_insertion_order=false;` |
| **DuckDB** | Parquet Scanning | Thread contention, high I/O wait times on remote storage. | `SET threads TO 8;`<br>`SET enable_object_cache=true;`<br>`PRAGMA enable_profiling='json';` |
| **Snowflake** | Remote Disk Spilling | Spilling to remote storage $> 10 \text{ GB}$ per query. | Scale up Warehouse size (e.g., Medium to Large) or re-cluster on dominant `JOIN`/`GROUP BY` keys to resolve memory saturation. |
| **Snowflake** | Auto-Suspend Inefficiency | High credit consumption on idle warehouses. | `ALTER WAREHOUSE <wh_name> SET AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;`<br>Isolate ETL, Reporting, and Ad-Hoc queries into independent warehouses. |
| **Snowflake** | Micro-Partition Pruning | Queries scan $> 20\%$ of total micro-partitions for single-day aggregates. | Define Clustering Keys on date/tenant columns:<br>`ALTER TABLE fct_orders CLUSTER BY (order_date, customer_id);` |
| **BigQuery** | Bytes Billed Spikes | Single query scans $> 100 \text{ GB}$ on table scan without filters. | Enforce partition filters:<br>`OPTIONS(require_partition_filter=true)`<br>Partition by day/month on event timestamp, cluster by top 4 filter predicates. |
| **BigQuery** | Shuffle Contention | Reached "Resources exceeded during query execution: Shuffle limit exceeded". | Denormalize wide entities; avoid high-cardinality `JOIN` operations on non-clustered string expressions; convert array unnesting into window operations. |

---

### The 15-Point Warehouse Cost-Auditing Checklist

Run this operational checklist every 30 days to systematically identify and eliminate analytical warehouse waste:

#### Warehouse Sizing & Lifecycle Management
- [ ] **1. Auto-Suspend Enforced on All Compute Clusters:** All Snowflake virtual warehouses have `AUTO_SUSPEND` set to 60 seconds (120 seconds maximum for high-concurrency BI serving layers).
- [ ] **2. Workload Separation by Functional Tier:** Raw ingestion pipelines (Airbyte/Fivetran), scheduled dbt transformation jobs, and interactive BI queries run on isolated compute warehouses to avoid queue resource starvation.
- [ ] **3. Query Timeout Ceilings:** Global statement timeout limits (`STATEMENT_TIMEOUT_IN_SECONDS`) are set to 3,600s (1 hour) on ETL warehouses and 300s (5 minutes) on interactive BI reporting warehouses to kill runaway queries automatically.

#### Storage, Partitioning & Pruning Hygiene
- [ ] **4. BigQuery Partition Pruning Enforced:** `require_partition_filter = true` is explicitly configured on the top 20 highest-volume tables in BigQuery to prevent inadvertent full-table scans.
- [ ] **5. Clustering Key Depth & Maintenance:** No Snowflake table has more than 3 clustering keys. Tables smaller than 1 TB are explicitly *unclustered* to eliminate automatic clustering maintenance credit waste.
- [ ] **6. Ephemeral Object Expiration:** Staging, test, and CI database schemas enforce a 24-hour Time-To-Live (TTL) or automated drop policy via CI runners or database task schedules.
- [ ] **7. Parquet File Compaction (DuckDB/Lakehouse):** Files under 128 MB in the S3/GCS data lake are compacted via background batch jobs to target file sizes between 256 MB and 512 MB to maximize vectorized Parquet reader efficiency.

#### Model Architecture & Materialization Strategy
- [ ] **8. Incremental Model Audit:** Every gold/silver model consuming over 50 million rows is audited for an active, valid `incremental` materialization strategy utilizing a strictly pruned watermarked query window.
- [ ] **9. Full-Refresh Safeguards:** CI/CD deployment pipelines require explicit approval flags or administrative overrides to run `--full-refresh` against production datasets exceeding 500 million rows.
- [ ] **10. View-on-View Nesting Depth:** Model dependency graphs have zero instances where views are stacked more than 3 layers deep without an intermediate ephemeral or table materialization barrier.

#### Data Retention, Time Travel & Cold Archival
- [ ] **11. Snowflake Fail-Safe & Time Travel Rationalization:** Transient schemas (`TRANSIENT` keyword) are used for all staging and development databases, setting `DATA_RETENTION_TIME_IN_DAYS` to `0` or `1` to eliminate unnecessary Fail-Safe storage storage costs.
- [ ] **12. BigQuery Table Expiration Settings:** Ephemeral scratch datasets define `default_table_expiration_days = 7` to automatically purge orphaned experimental and debugging datasets.
- [ ] **13. Cloud Storage Lifecycle Rules:** Underlying external stages (S3, Cloud Storage, Azure Blob) run Object Lifecycle Management rules transferring raw files older than 90 days to Glacier Flexible Retrieval or Coldline storage.

#### Data Observability & Monitoring Automation
- [ ] **14. Automated Cost Spill Alerts:** An alerting webhook triggers when any single dbt model execution consumes greater than \$15.00 in compute or scans over 1 TB of data during a single execution.
- [ ] **15. Unused Table Deprecation Audit:** Upstream data lineage telemetry tracks read queries; any production table receiving zero queries across a rolling 60-day window is flagged for deprecation and dropped after an SLA notification period.

---

## 3. Production Test Coverage Swipe File (`dbt-expectations` & `Elementary`)

### Packages Setup (`packages.yml`)

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.0
  - package: calogica/dbt_expectations
    version: 0.10.4
  - package: elementary-data/elementary
    version: 0.17.0
```

---

### Elementary Observability Configuration (`models/staging/elementary.yml`)

Configure Elementary to perform volume, freshness, and anomaly detection checks across the critical path:

```yaml
version: 2

models:
  - name: stg_stripe__payments
    description: "Ingested payment transactions from the core payments service."
    config:
      elementary:
        timestamp_column: "created_at_utc"
    data_tests:
      # Anomaly test on table row volume
      - elementary.volume_anomalies:
          time_bucket:
            period: day
            count: 1
          training_period:
            period: day
            count: 21
          anomaly_sensitivity: 3.0
          severity: error

      # Anomaly test on freshness/event delay
      - elementary.freshness_anomalies:
          time_bucket:
            period: hour
            count: 1
          training_period:
            period: day
            count: 14
          anomaly_sensitivity: 2.5
          severity: warn

      # Schema change monitoring
      - elementary.schema_changes:
          tags: ['elementary', 'alerts']
          severity: error
          config:
            fail_calc: "sum(failures)"

    columns:
      - name: payment_amount_usd
        data_tests:
          - elementary.column_anomalies:
              column_anomalies:
                - null_count
                - missing_count
                - zero_count
                - average
              time_bucket:
                period: day
                count: 1
              training_period:
                period: day
                count: 14
              anomaly_sensitivity: 3.0

      - name: payment_method
        data_tests:
          - elementary.dimension_anomalies:
              dimensions:
                - payment_method
              time_bucket:
                period: day
                count: 1
              training_period:
                period: day
                count: 14
              anomaly_sensitivity: 3.0
```

---

### Comprehensive `dbt-expectations` Gold-Layer Test Suite

Save this configuration as `models/marts/marketing/dim_customers.yml`:

```yaml
version: 2

models:
  - name: dim_customers
    description: "Customer dimension model incorporating lifetime values and attribution traits."
    data_tests:
      # Verify table row count falls within sane expected limits
      - dbt_expectations.expect_table_row_count_to_be_between:
          min_value: 50000
          max_value: 5000000

      # Compound multi-column primary uniqueness
      - dbt_expectations.expect_compound_columns_to_be_unique:
          column_list: ["customer_id", "tenant_id"]

    columns:
      - name: customer_id
        data_tests:
          - not_null
          - unique

      - name: email_address
        data_tests:
          - not_null
          # Strict regex test for standard email pattern
          - dbt_expectations.expect_column_values_to_match_regex:
              regex: "^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\\.[a-zA-Z0-9-.]+$"

      - name: country_code
        data_tests:
          # Verify length conforms to ISO 3166-1 alpha-2
          - dbt_expectations.expect_column_value_lengths_to_equal:
              value: 2

      - name: lifetime_gross_revenue_usd
        data_tests:
          - not_null
          # Financial boundaries: Revenue cannot be negative
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: 0.00
              strictly: false
          # Outlier / Z-score detection: Identifies extreme corrupted anomalies
          - dbt_expectations.expect_column_stdev_to_be_between:
              min_value: 0
              max_value: 100000

      - name: account_creation_date
        data_tests:
          - not_null
          # Bounds assertion ensuring invalid future dates do not slip into reporting
          - dbt_expectations.expect_row_values_to_have_recent_data:
              datepart: day
              interval: 1
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: "'2018-01-01'"
              max_value: "current_date"

      - name: preferred_currency
        data_tests:
          - dbt_expectations.expect_column_values_to_be_in_set:
              value_set: ['USD', 'EUR', 'GBP', 'CAD', 'AUD']
              quote_values: true
```

---

## 4. Incident Runbooks for Silent Pipeline Failures

```
                              INCIDENT SEVERITY MATRIX
  +-----------------------------------------------------------------------------+
  | LEVEL | DEFINITION                                | INITIAL RESPONSE TARGET |
  |-------+-------------------------------------------+-------------------------|
  | SEV-1 | Silent failure on Tier 1 (CFO/Revenue)    | 15 minutes              |
  | SEV-2 | Silent schema drift / Ingestion stall     | 45 minutes              |
  | SEV-3 | Test failure in non-critical mart        | 4 hours                 |
  +-----------------------------------------------------------------------------+
```

---

### Incident Runbook 1: Downstream Silent Data Loss

**Condition:** Downstream tables contain 0 records, or row count dropped $> 25\%$ compared to the previous run, but all dbt tasks completed with status `SUCCESS` (exit code 0).

```
   Ingestion Source           Silver Transformations              Gold Mart
 [ Airbyte / Fivetran ] ---> [ stg_orders / int_orders ] ---> [ fct_orders ]
           |                            |                            |
    Row Count: 100k              Row Count: 100k              Row Count: 0  <-- ROOT BREAK
                                                      (Silent Failure: Unmatched INNER JOIN)
```

#### Step 1: Immediate Triage & Containment
1. Check the run status and identify the last successful model run using the metadata catalog:
   ```sql
   -- Snowflake / BigQuery Lineage Audit Query
   SELECT 
       table_catalog || '.' || table_schema || '.' || table_name AS full_table_path,
       row_count,
       last_altered
   FROM information_schema.tables 
   WHERE table_name IN ('FCT_ORDERS', 'INT_ORDERS', 'STG_ORDERS')
   ORDER BY last_altered DESC;
   ```
2. Post an immediate incident notification on `#data-incidents`:
   ```
   🚨 INCIDENT DECLARED: SEV-1 Silent Data Loss in FCT_ORDERS
   Impact: Executive and Financial dashboards are missing transactions.
   Actions: Downstream syncs (Reverse ETL to Salesforce/BI exports) are PAUSED.
   Incident Lead: @[Your Name]
   ```

#### Step 2: Root-Cause Investigation Commands
1. Check the target model's incremental merge filters. Inspect whether `is_incremental()` logic wiped the data via an unintended `DELETE` or mismatched `WHERE` clause:
   ```sql
   -- Check current watermarks
   SELECT max(updated_at) AS max_watermark FROM marts.fct_orders;
   SELECT max(updated_at) AS max_source_watermark FROM staging.stg_orders;
   ```
2. Validate whether an `INNER JOIN` in the intermediate layers dropped all matching rows:
   ```sql
   -- Find the join drop-off point
   SELECT 
       COUNT(a.order_id) AS left_table_count,
       COUNT(b.customer_id) AS right_table_count,
       COUNT(*) AS joined_count
   FROM staging.stg_orders a
   LEFT JOIN staging.stg_customers b ON a.customer_id = b.customer_id;
   ```

#### Step 3: Mitigation & Resolution
1. Correct the offending query join syntax (change to `LEFT JOIN` or fix mutated join key logic).
2. Execute a targeted full refresh solely on the corrupted model path:
   ```bash
   dbt run --select fct_orders --full-refresh --target prod
   ```
3. Run Elementary and dbt data tests across the path:
   ```bash
   dbt test --select fct_orders
   ```
4. Confirm row counts and resume paused reverse ETL syncs.

---

### Incident Runbook 2: Warehouse Query Runaway & CPU/Slot Exhaustion

**Condition:** Warehouse queries hang indefinitely, queuing critical transformations, inflating compute costs exponentially, and blocking all scheduled ETL processes.

#### Step 1: Kill Hanging Processes Instantly
Run the appropriate engine termination command:

**Snowflake:**
```sql
-- Find running queries lasting longer than 15 minutes
SELECT 
    query_id,
    user_name,
    warehouse_name,
    execution_status,
    total_elapsed_time / 1000 AS elapsed_seconds,
    query_text
FROM table(information_schema.query_history_by_warehouse(
    warehouse_name => 'TRANSFORMING_WH',
    end_time_range_start => dateadd('hour', -1, current_timestamp())
))
WHERE execution_status = 'RUNNING' 
  AND total_elapsed_time > 900000
ORDER BY elapsed_seconds DESC;

-- Terminate query immediately
SELECT system$abort_query('<QUERY_ID>');
```

**BigQuery:**
```bash
# List active jobs consuming excessive slots
bq ls --jobs=true --max_results=20 --state_filter=RUNNING

# Terminate target runaway job
bq cancel <JOB_ID>
```

#### Step 2: Isolate the Triggering Model
1. Inspect the last active lines of the failing dbt run log (`dbt.log`).
2. Search for:
   * Cartesian joins (`CROSS JOIN` or join conditions without equality clauses).
   * Missing partition filters on tables scanning multiple terabytes.
   * Severe regex operations executed across unbounded string blobs.

#### Step 3: Temporary Scaling & Remediation
1. If processing an unusually large raw ingestion backlog, scale up the compute warehouse one size tier to clear the queue, execute the run, then scale back down:
   ```sql
   ALTER WAREHOUSE TRANSFORMING_WH SET WAREHOUSE_SIZE = 'XLARGE';
   ```
2. Once the backlog is processed:
   ```sql
   ALTER WAREHOUSE TRANSFORMING_WH SET WAREHOUSE_SIZE = 'MEDIUM';
   ```
3. Add the model execution failure mitigation to the dbt project by setting the maximum statement runtime at the model configuration level:
   ```sql
   {{ config(
       materialized='incremental',
       query_tag='heavy_transform',
       statement_timeout_in_seconds=1800
   ) }}
   ```

---

### Incident Runbook 3: Schema Drift & Upstream Contract Breach

**Condition:** Upstream application database migrations introduced a breaking structural change (e.g., column renamed, data type altered from `BIGINT` to `VARCHAR`), breaking the automated nightly dbt transformations.

```
Upstream Source App DB          Ingestion / Raw Layer         Staging / Silver Layer
 [ PostgreSQL / MySQL ]  --->   [ raw_app.users ]       --->  [ stg_users.sql ]
      MUTATION:                     RAW LOADED:                   TRANSFORMATION:
  user_id -> account_id          account_id present          Fails: "Column USER_ID
                                 user_id MISSING              does not exist"
```

#### Step 1: Identify the Break Point
Locate the exact column-level mutation directly from your dbt invocation log:
```bash
grep -rn "Database Error" target/run_results.json
```
Query the raw database information schema to see newly appended columns:
```sql
SELECT 
    column_name, 
    data_type, 
    is_nullable
FROM raw.information_schema.columns 
WHERE table_name = 'RAW_CUSTOMERS'
ORDER BY ordinal_position DESC;
```

#### Step 2: Implement Hotfix in Staging Layer
Never alter downstream analytics models to patch an upstream contract breach. Absorb the shock inside the staging model (`models/staging/stg_customers.sql`):

```sql
-- Staging layer normalization hotfix
with source as (
    select * from {{ source('raw_backend', 'raw_customers') }}
),

normalized as (
    select
        -- Gracefully handle mutated column name using COALESCE
        coalesce(
            try_cast(account_id as varchar), 
            try_cast(user_id as varchar)
        ) as customer_id,
        
        -- Safely handle mutated types with TRY_CAST
        try_cast(amount as numeric(18,4)) as amount_usd,
        
        created_at
    from source
)

select * from normalized
```

#### Step 3: Enforce Prevention Mechanisms
1. Add explicit model contracts (`contract: {enforced: true}`) to the staging model so mutations fail in
