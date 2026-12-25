# Module 3: GitHub Actions CI/CD, Zero-Copy Preview & Iceberg Integration

This module delivers production-grade orchestration blueprints for running SQLMesh with DuckDB and Apache Iceberg. You will implement automated pull request (PR) staging environments, interactive GitHub PR bot reports, bi-temporal backfill handling, and zero-downtime atomic production swaps.

---

## 1. Lakehouse Architecture & Engine Topology

SQLMesh decouples the *logical* representation of data (models and virtual environments) from the *physical* storage layer (snapshots and underlying Parquet tables). 

```
                                  PULL REQUEST WORKFLOW
                                  
   Developer PR                      GitHub Actions CI Engine                   Iceberg Storage
+-----------------+              +------------------------------+         +-------------------------+
| PR #412 Open    |              | 1. Spin up ephemeral DuckDB  |         | S3 Bucket:              |
| Modifies:       |  Trigger CI  | 2. Connect to Iceberg Catalog|         | s3://lakehouse-data/    |
| - orders.sql    +------------->| 3. Run Unit Tests & Audits   |         |                         |
| - revenue.sql   |              | 4. Compute Plan: pr_412      |         | /snapshots/orders__v2/  |
+-----------------+              | 5. Execute Non-Breaking Runs |         |   -> Data files written |
                                 | 6. Post Sticky PR Bot Comment|         |                         |
                                 +--------------+---------------+         | /snapshots/revenue__v1/ |
                                                |                         |   -> Zero-copy metadata |
                                                v                         +------------+------------+
                                 +------------------------------+                      ^
                                 | PR Schema: `pr_412`          |                      |
                                 | Views point to new snapshots |----------------------+
                                 | Main schema completely untouched                      
                                 +------------------------------+                      
```

### Physical vs. Virtual Layer Matrix

| Lifecycle Phase | Virtual Layer (View Pointer) | Physical Layer (Iceberg Snapshots) | Compute Cost / Storage Impact |
| :--- | :--- | :--- | :--- |
| **Local Dev** | Schema: `dev_<user>` pointing to dev snapshots | Local DuckDB files or dev S3 namespace | Isolated; zero production risk |
| **PR Staged** | Schema: `pr_<number>` pointing to modified snapshots | New Parquet files written **only** for changed rows/intervals | Minimal; unmodified models reuse prod pointers |
| **Prod Deployment** | Schema: `analytics` views updated atomically | Existing snapshots promoted to production tags | Zero-copy metadata transaction; zero downtime |
| **Rollback** | Schema: `analytics` view pointers reverted | Previous physical snapshots remain immutable | Sub-second restoration; no compute re-run |

---

## 2. Production Engine Configuration (`config.py`)

This configuration enables a dual-engine topology:
- **Local / CI**: DuckDB with the native `iceberg` extension reading from an Iceberg REST Catalog or direct S3 storage.
- **Production / Warehouse**: Direct Iceberg REST catalog connections backed by AWS S3 / MinIO and PostgreSQL for SQLMesh state storage.

Save this file as `config.py` in the root of your SQLMesh repository.

```python
import os
from sqlmesh.core.config import (
    AirflowConfig,
    AutoCategorizeConfig,
    CategorizerConfig,
    Config,
    DuckDBConnectionConfig,
    GatewayConfig,
    ModelDefaultsConfig,
    PostgresConnectionConfig,
)

# Fetch sensitive configuration from environment variables
POSTGRES_STATE_HOST = os.getenv("SQLMESH_STATE_PG_HOST", "postgres-state.internal")
POSTGRES_STATE_PORT = int(os.getenv("SQLMESH_STATE_PG_PORT", "5432"))
POSTGRES_STATE_USER = os.getenv("SQLMESH_STATE_PG_USER", "sqlmesh_admin")
POSTGRES_STATE_PASSWORD = os.getenv("SQLMESH_STATE_PG_PASSWORD", "SetStrongPasswordHere123!")
POSTGRES_STATE_DB = os.getenv("SQLMESH_STATE_PG_DB", "sqlmesh_state")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_WAREHOUSE_BUCKET = os.getenv("S3_WAREHOUSE_BUCKET", "lakehouse-warehouse-prod")
ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "https://catalog.lakehouse.internal/v1")

config = Config(
    gateways={
        # Primary gateway: DuckDB execution engine reading/writing Apache Iceberg formats
        "duckdb_iceberg": GatewayConfig(
            connection=DuckDBConnectionConfig(
                database=f"s3://{S3_WAREHOUSE_BUCKET}/catalog/duckdb_runtime.db",
                extensions=[
                    "httpfs",
                    "parquet",
                    "iceberg",
                    "aws",
                ],
                load_extensions=True,
                init_commands=[
                    f"SET s3_region = '{AWS_REGION}';",
                    "SET s3_url_style = 'vpath';",
                    "CALL load_aws_credentials();",
                    f"CREATE SECRET (TYPE ICEBERG, CATALOG_TYPE 'REST', URI '{ICEBERG_REST_URI}');",
                ],
            ),
            state_connection=PostgresConnectionConfig(
                host=POSTGRES_STATE_HOST,
                port=POSTGRES_STATE_PORT,
                user=POSTGRES_STATE_USER,
                password=POSTGRES_STATE_PASSWORD,
                database=POSTGRES_STATE_DB,
            ),
        ),
        # Fallback local in-memory gateway for offline unit tests
        "unit_test": GatewayConfig(
            connection=DuckDBConnectionConfig(database=":memory:"),
        ),
    },
    default_gateway="duckdb_iceberg",
    model_defaults=ModelDefaultsConfig(
        dialect="duckdb",
        start="2024-01-01",
        cron="@daily",
        table_format="iceberg",
        storage_format="parquet",
    ),
    auto_categorize_changes=AutoCategorizeConfig(
        capture_plans=True,
        categorizer=CategorizerConfig(
            python="semver",
            sql="semver",
        ),
    ),
    pinned_environments={"prod"},
)
```

---

## 3. Bi-Temporal Iceberg Model Blueprint

Bi-temporal modeling tracks both **event time** (valid time: when the business event occurred) and **ingestion time** (system time: when the record arrived in your lakehouse). This handles late-arriving dimensions and non-destructive historical re-computations without duplicate records.

Create `models/marts/fct_orders_bitemporal.sql`:

```sql
MODEL (
  name marts.fct_orders_bitemporal,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column event_timestamp,
    batch_size 30,
    lookback 2
  ),
  cron '@daily',
  grain (order_id, event_timestamp),
  partitioned_by (day(event_timestamp)),
  clustered_by (customer_id, status),
  audits (
    not_null(columns := (order_id, customer_id, gross_amount_cents, event_timestamp)),
    accepted_values(column := status, values := ['PENDING', 'PROCESSING', 'COMPLETED', 'REFUNDED', 'CANCELLED']),
    assert_positive_revenue(column := gross_amount_cents)
  )
);

WITH source_transactions AS (
  SELECT
    t.order_id,
    t.customer_id,
    t.status,
    CAST(t.gross_amount_cents AS BIGINT) AS gross_amount_cents,
    CAST(t.fee_amount_cents AS BIGINT) AS fee_amount_cents,
    t.currency,
    -- Event Time (Business Occurred Time)
    CAST(t.transaction_occurred_at AS TIMESTAMP) AS event_timestamp,
    -- System Time (Processing/Ingestion Time)
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP) AS system_ingested_at,
    -- Iceberg partition tracking metadata
    CAST(strftime(t.transaction_occurred_at, '%Y-%m-%d') AS DATE) AS partition_date
  FROM raw.transactions AS t
  WHERE
    -- Time-range filters populated dynamically by SQLMesh during plans and backfills
    t.transaction_occurred_at BETWEEN @start_ds AND @end_ds
),

ranked_updates AS (
  SELECT
    order_id,
    customer_id,
    status,
    gross_amount_cents,
    fee_amount_cents,
    currency,
    event_timestamp,
    system_ingested_at,
    partition_date,
    ROW_NUMBER() OVER (
      PARTITION BY order_id, event_timestamp 
      ORDER BY system_ingested_at DESC
    ) AS row_rank
  FROM source_transactions
)

SELECT
  order_id,
  customer_id,
  status,
  gross_amount_cents,
  fee_amount_cents,
  currency,
  event_timestamp,
  system_ingested_at,
  partition_date
FROM ranked_updates
WHERE row_rank = 1;
```

Define the custom audit used above in `audits/assert_positive_revenue.sql`:

```sql
AUDIT (
  name assert_positive_revenue
);

SELECT
  order_id,
  @column AS invalid_amount
FROM @this_model
WHERE @column < 0;
```

---

## 4. GitHub Actions CI/CD: Automated PR Staging Workflow

This pipeline triggers on pull requests targeting `main`. It:
1. Spins up an ephemeral runner with DuckDB, Python, and the AWS environment.
2. Validates syntax, schemas, and unit tests.
3. Plans changes into an isolated preview environment named `pr_<PR_NUMBER>`.
4. Executes the staging pipeline against Apache Iceberg data.
5. Emits an automated summary comment directly to the Pull Request.

Save this file as `.github/workflows/sqlmesh_ci.yml`:

```yaml
name: SQLMesh Lakehouse CI

on:
  pull_request:
    branches:
      - main
    paths:
      - 'models/**'
      - 'audits/**'
      - 'macros/**'
      - 'tests/**'
      - 'config.py'
      - '.github/workflows/sqlmesh_ci.yml'

permissions:
  contents: read
  pull-requests: write
  id-token: write

concurrency:
  group: ci-sqlmesh-${{ github.head_ref }}
  cancel-in-progress: true

jobs:
  validate-and-stage:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install "sqlmesh[duckdb,postgres]" pyiceberg awscli

      - name: Configure AWS Credentials (OIDC)
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/GitHubActionsSQLMeshRole
          aws-region: us-east-1

      - name: Run SQLMesh Unit Tests
        run: |
          sqlmesh test --gateway unit_test

      - name: Execute SQLMesh Plan (Staging Environment)
        id: run_plan
        env:
          SQLMESH_STATE_PG_HOST: ${{ secrets.PROD_SQLMESH_STATE_PG_HOST }}
          SQLMESH_STATE_PG_PASSWORD: ${{ secrets.PROD_SQLMESH_STATE_PG_PASSWORD }}
          S3_WAREHOUSE_BUCKET: ${{ secrets.S3_WAREHOUSE_BUCKET }}
          ICEBERG_REST_URI: ${{ secrets.ICEBERG_REST_URI }}
        run: |
          PR_ENV="pr_${{ github.event.pull_request.number }}"
          echo "Target Environment: $PR_ENV"
          
          # Run non-interactive plan targeting the ephemeral preview environment
          # --auto-apply materializes the delta into zero-copy / preview tables
          sqlmesh plan $PR_ENV \
            --include-unmodified \
            --auto-apply \
            --no-prompts \
            --gateway duckdb_iceberg > plan_output.txt 2>&1 || PLAN_EXIT_CODE=$?

          cat plan_output.txt

          if [ ${PLAN_EXIT_CODE:-0} -ne 0 ]; then
            echo "PLAN_STATUS=FAILED" >> $GITHUB_ENV
            exit $PLAN_EXIT_CODE
          else
            echo "PLAN_STATUS=SUCCESS" >> $GITHUB_ENV
          fi

      - name: Parse Plan & Post PR Sticky Comment
        if: always()
        uses: actions/github-script@v7
        with:
          github-token: ${{ secrets.GITHUB_TOKEN }}
          script: |
            const fs = require('fs');
            const prNumber = context.payload.pull_request.number;
            const planStatus = process.env.PLAN_STATUS || 'UNKNOWN';
            
            let planOutput = "";
            try {
              planOutput = fs.readFileSync('plan_output.txt', 'utf8');
            } catch (err) {
              planOutput = "Failed to capture plan output log.";
            }

            // Truncate output to prevent hitting GitHub API character limits
            const maxLen = 4000;
            const truncatedOutput = planOutput.length > maxLen 
              ? planOutput.substring(0, maxLen) + "\n...[Output Truncated]..." 
              : planOutput;

            const icon = planStatus === 'SUCCESS' ? '✅' : '❌';
            const body = `### ${icon} SQLMesh Virtual Lakehouse Preview: \`pr_${prNumber}\`

**Status:** \`${planStatus}\`
**Gateway:** \`duckdb_iceberg\`
**Target Schema:** \`lakehouse_pr_${prNumber}\`

#### Summary of Model Changes & Impact:
\`\`\`text
${truncatedOutput}
\`\`\`

> *Zero-copy pointer resolution active. Unmodified dependencies point to \`prod\` physical snapshots.*`;

            const { data: comments } = await github.rest.issues.listComments({
              owner: context.repo.owner,
              repo: context.repo.repo,
              issue_number: prNumber,
            });

            const botComment = comments.find(comment => 
              comment.user.login === 'github-actions[bot]' && 
              comment.body.includes('SQLMesh Virtual Lakehouse Preview')
            );

            if (botComment) {
              await github.rest.issues.updateComment({
                owner: context.repo.owner,
                repo: context.repo.repo,
                comment_id: botComment.id,
                body: body
              });
            } else {
              await github.rest.issues.createComment({
                owner: context.repo.owner,
                repo: context.repo.repo,
                issue_number: prNumber,
                body: body
              });
            }
```

---

## 5. Zero-Downtime Production Rollout Pipeline

When changes merge to the default branch (`main`), the production deployment pipeline executes:
1. Re-computes the plan against the target `prod` environment.
2. Directs modified models to their pre-materialized Iceberg snapshot identifiers.
3. Swaps the schema view pointers atomically within the Iceberg catalog.
4. Executes comprehensive post-deployment data assertion audits.
5. Performs automatic rollback of virtual pointers if live audits fail.

Save this file as `.github/workflows/sqlmesh_prod.yml`:

```yaml
name: SQLMesh Production Deployment

on:
  push:
    branches:
      - main
    paths:
      - 'models/**'
      - 'audits/**'
      - 'macros/**'
      - 'tests/**'
      - 'config.py'

permissions:
  contents: read
  id-token: write

jobs:
  deploy-prod:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install "sqlmesh[duckdb,postgres]" pyiceberg awscli

      - name: Configure AWS Credentials
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/GitHubActionsSQLMeshRole
          aws-region: us-east-1

      - name: Apply SQLMesh Production Plan
        id: apply_prod
        env:
          SQLMESH_STATE_PG_HOST: ${{ secrets.PROD_SQLMESH_STATE_PG_HOST }}
          SQLMESH_STATE_PG_PASSWORD: ${{ secrets.PROD_SQLMESH_STATE_PG_PASSWORD }}
          S3_WAREHOUSE_BUCKET: ${{ secrets.S3_WAREHOUSE_BUCKET }}
          ICEBERG_REST_URI: ${{ secrets.ICEBERG_REST_URI }}
        run: |
          echo "Starting Atomic Production Promotion..."
          
          # Apply plan to prod environment
          sqlmesh plan prod \
            --auto-apply \
            --no-prompts \
            --gateway duckdb_iceberg

      - name: Run Post-Deploy Health Checks
        id: post_check
        env:
          SQLMESH_STATE_PG_HOST: ${{ secrets.PROD_SQLMESH_STATE_PG_HOST }}
          SQLMESH_STATE_PG_PASSWORD: ${{ secrets.PROD_SQLMESH_STATE_PG_PASSWORD }}
          S3_WAREHOUSE_BUCKET: ${{ secrets.S3_WAREHOUSE_BUCKET }}
          ICEBERG_REST_URI: ${{ secrets.ICEBERG_REST_URI }}
        run: |
          echo "Validating live production state via audits..."
          sqlmesh audit --gateway duckdb_iceberg --environment prod

      - name: Rollback Production on Audit Failure
        if: failure() && steps.apply_prod.outcome == 'success' && steps.post_check.outcome == 'failure'
        env:
          SQLMESH_STATE_PG_HOST: ${{ secrets.PROD_SQLMESH_STATE_PG_HOST }}
          SQLMESH_STATE_PG_PASSWORD: ${{ secrets.PROD_SQLMESH_STATE_PG_PASSWORD }}
          S3_WAREHOUSE_BUCKET: ${{ secrets.S3_WAREHOUSE_BUCKET }}
          ICEBERG_REST_URI: ${{ secrets.ICEBERG_REST_URI }}
        run: |
          echo "CRITICAL: Live audits failed! Rolling back production virtual pointers..."
          # Revert prod pointers to the previous validated snapshot state
          sqlmesh rollback --gateway duckdb_iceberg prod
          echo "Rollback complete: Production state restored to previous known valid snapshot."
          exit 1
```

---

## 6. Bi-Temporal Backfills & Time-Travel Recovery Runbook

When upstream dimensions mutate retroactively or source bugs contaminate data, execute these targeted operational commands.

### Operational CLI Scenarios

#### Scenario A: Non-Destructive Backfill Over Closed Window
You discover a calculation bug affecting records from `2024-02-01` through `2024-02-15`. You must reprocess those intervals without dropping existing physical snapshots or stalling concurrent reads.

```bash
# 1. Preview changes in an isolated backfill environment
sqlmesh plan backfill_fix_feb \
  --start 2024-02-01 \
  --end 2024-02-15 \
  --select-model marts.fct_orders_bitemporal

# 2. Apply and materialize the changes into the staging environment
sqlmesh run backfill_fix_feb

# 3. Test data integrity in the backfill environment
sqlmesh audit --environment backfill_fix_feb

# 4. Atomically promote the backfilled intervals to production
sqlmesh plan prod \
  --start 2024-02-01 \
  --end 2024-02-15 \
  --select-model marts.fct_orders_bitemporal \
  --auto-apply \
  --no-prompts
```

#### Scenario B: Querying Historical States via Iceberg Time-Travel
Use DuckDB's native Iceberg integration to read historical snapshots directly via time-travel queries:

```sql
-- Query snapshot as of 12 hours ago to verify an erroneous state
SELECT 
  order_id, 
  gross_amount_cents, 
  system_ingested_at 
FROM iceberg_scan('s3://lakehouse-warehouse-prod/warehouse/marts/fct_orders_bitemporal', 
                  as_of => now() - INTERVAL '12 hours')
WHERE order_id = 'ORD_9948271';

-- Identify historical snapshot IDs maintained by the Iceberg Catalog
SELECT 
  snapshot_id, 
  parent_id, 
  committed_at, 
  operation 
FROM iceberg_snapshots('s3://lakehouse-warehouse-prod/warehouse/marts/fct_orders_bitemporal')
ORDER BY committed_at DESC 
LIMIT 5;
```

---

## 7. Troubleshooting & Operational Failure Modes

Use this reference table to resolve pipeline, state, and engine failures.

| Failure Symptom | Underlying Root Cause | Exact Resolution Procedure |
| :--- | :--- | :--- |
| `PlanError: Found divergent changes between environment prod and dev` | Migration drift. A developer applied changes directly to production without updating the centralized state database. | Run `sqlmesh fetch prod` to sync local state with the central catalog, or run `sqlmesh plan prod --include-unmodified` to re-synchronize tracking pointers. |
| `IcebergCommitFailedException: Snapshot file missing or concurrent commit collision` | Two parallel CI plans attempted to write metadata back to the Iceberg REST catalog concurrently. | Configure `concurrency: cancel-in-progress: true` in your GitHub Actions workflow. Ensure table writes leverage idempotent append mode. |
| `AuditError: Column 'gross_amount_cents' contains negative values` | Upstream upstream ingestion delivered negative refunds disguised as charge transactions. | The CI pipeline blocks automatically. Run `sqlmesh plan pr_<number> --start <date>` locally, verify failure logs in `plan_output.txt`, and patch upstream models with `ABS()` or explicit refund casing. |
| `DuckDB Catalog Error: Secret type ICEBERG not recognized` | Outdated or incomplete DuckDB engine build missing native compilation extensions. | Add `INSTALL iceberg; LOAD iceberg;` into the `init_commands` array in `config.py`. Ensure your runner uses DuckDB version `>=0.10.0`. |
| `StateConnectionError: remaining connection slots are reserved for non-replication superuser connections` | Connection pool exhaustion on the Postgres state tracking database due to unclosed CI worker sessions. | Enable a Postgres connection pooler (e.g., PgBouncer) between SQLMesh and the state engine, or configure `max_connections` in your Postgres state database. |

---

## 8. Deployment Verification Checklist

Verify each requirement before enabling this pipeline in production:

- [ ] **State Database Persistence**: PostgreSQL instance is configured, back-ups are enabled, and credentials are set in GitHub Repository Secrets (`PROD_SQLMESH_STATE_PG_HOST`, `PROD_SQLMESH_STATE_PG_PASSWORD`).
- [ ] **IAM / OIDC Federation**: AWS IAM OpenID Connect Role is configured with granular read/write access limited to the designated Iceberg S3 prefix (`s3://lakehouse-warehouse-prod/*`).
- [ ] **Dual-Engine Validation**: Offline unit tests execute cleanly in-memory via `sqlmesh test --gateway unit_test` without contacting AWS or Postgres.
- [ ] **Sticky Comment Permissions**: GitHub Actions bot has `pull-requests: write` and `contents: read` permissions enabled in repository settings.
- [ ] **Zero-Copy Inspection**: Materialized tables in PR environments do not duplicate storage; verify that unmodified models resolve to the current production snapshot pointers.
- [ ] **Rollback Safety**: Verify that `sqlmesh rollback prod` succeeds in test environments by deliberately failing an audit during staging runs.
