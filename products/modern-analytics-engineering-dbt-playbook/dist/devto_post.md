---
title: Building Production Medallion Architecture with dbt and Data Contracts
published: true
tags: database, devops, programming, tutorial
---

Most analytics repositories start with good intentions: a few clean SQL transformations, a handful of source definitions, and quick dashboard delivery. But as teams scale, the dbt DAG often degrades into an unmaintainable hairball. Downstream dashboards query raw source tables directly, business logic is copy-pasted across three different reporting models, and schema migrations in production upstream silently break downstream metrics.

To build analytics pipelines that survive team growth and upstream schema drift, you need three structural guardrails: a strict Medallion layered architecture, schema-enforced data contracts, and deterministic surrogate key generation.

Here is how to implement these patterns in modern dbt projects.

---

### 1. Enforcing Strict Medallion Boundaries

A resilient dbt project enforces unidirectional data flow across three distinct layers:

1. **Bronze (Staging - `models/staging/`):** 1:1 mirrors of source tables. Perform type casting, column standard renaming, and deduplication here. **Never join tables or inject business logic in Bronze.**
2. **Silver (Intermediate - `models/intermediate/`):** Entity resolution, cross-source joins, state machines, and metric calculations. These should be materialized as `ephemeral`, `table`, or `incremental`.
3. **Gold (Marts - `models/marts/`):** Dimensional models (conformed Star Schemas) or One Big Table (OBT) models consumed directly by BI tools, reverse ETL, or data science workflows.

Here is how a staging model (`stg_stripe__charges.sql`) should look:

```sql
with source as (
    select * from {{ source('stripe', 'charges') }}
),

renamed as (
    select
        id as charge_id,
        customer as customer_id,
        -- Normalize currency units immediately
        cast(amount as {{ dbt.type_numeric() }}) / 100.0 as amount_usd,
        status as payment_status,
        cast(created as {{ dbt.type_timestamp() }}) as created_at
    from source
)

select * from renamed
```

### 2. Standardizing Surrogate Keys in Silver

Natural keys across multiple production databases often collide or change formats. In your intermediate models, generate deterministic surrogate keys using cryptographic hashes rather than auto-incrementing integers.

```sql
-- models/intermediate/int_customer_transactions.sql
with charges as (
    select * from {{ ref('stg_stripe__charges') }}
),

events as (
    select * from {{ ref('stg_segment__checkout_events') }}
)

select
    -- Deterministic surrogate key for idempotent merges
    {{ dbt_utils.generate_surrogate_key([
        'c.charge_id',
        'e.session_id'
    ]) }} as transaction_sk,
    c.customer_id,
    c.amount_usd,
    e.attribution_channel,
    c.created_at
from charges c
inner join events e 
    on c.customer_id = e.customer_id
    and c.created_at >= e.session_start_at
```

### 3. Locking In Interfaces with dbt Data Contracts

Starting in dbt Core v1.5+, you can enforce data contracts at compile and run time. If upstream engineering changes an `INTEGER` column to a `VARCHAR`, or drops a column unexpectedly, the dbt build will fail before dirty data contaminates your marts.

Define contracts explicitly in your mart YAML files:

```yaml
version: 2

models:
  - name: fct_customer_transactions
    description: "Gold transactional fact table consumed by executive dashboards."
    config:
      contract:
        enforced: true
    columns:
      - name: transaction_sk
        data_type: string
        description: "Hashed primary key"
        constraints:
          - type: not_null
          - type: primary_key
      - name: customer_id
        data_type: string
        constraints:
          - type: not_null
      - name: amount_usd
        data_type: numeric
      - name: created_at
        data_type: timestamp
```

When `contract.enforced: true` is set, dbt validates the model's SQL schema against the YAML definition before executing DDL. Mismatched data types or missing fields cause an immediate, explicit compilation error.

### 4. Running Fast, Zero-Cost CI with DuckDB

Running extensive integration tests against production Snowflake or BigQuery warehouses on every pull request is slow and expensive. By pairing dbt with DuckDB for your local and CI workflows, you can spin up isolated, in-memory databases inside GitHub Actions runners to compile and test models in seconds.

```yaml
# .github/workflows/dbt_ci.yml (snippet)
name: dbt CI
on: [pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
      - run: pip install dbt-duckdb
      - run: dbt build --target ci
```

DuckDB reads Parquet seeds or fixture data directly, executing full SQL dialect checks and contract validations without provisioning cloud infrastructure.

---

### Level Up Your Data Engineering Stack

Building enterprise-grade analytics pipelines requires more than just SQL syntax—it requires production architecture patterns, testing matrices, and CI automation.

If you want the end-to-end framework, check out [The Modern Analytics Engineering & dbt Playbook](https://rahuldubey15.gumroad.com/l/modern-analytics-engineering-dbt-playbook) ($29). It includes complete, production-ready medallion templates, data contracts, CI/CD configurations for GitHub Actions, and portability setups across DuckDB, Snowflake, and BigQuery so your pipelines scale cleanly without breaking changes.