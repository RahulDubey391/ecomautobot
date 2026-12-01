# Module 1: Modern Analytics Engineering Architecture & Medallion Framework

## 1. Executive Architecture Overview

Modern analytics engineering bridges the gap between raw, unpredictable source system exports and high-concurrency analytical consumption. This playbook establishes a production-grade framework built on the **Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** implemented through **dbt (data build tool)**.

The framework supports three enterprise compute engines without architectural divergence:
1. **DuckDB**: Local development, CI/CD ephemeral testing, and embedded/edge processing.
2. **Snowflake**: Enterprise multi-cluster shared-data warehousing with micro-partitioning.
3. **BigQuery**: Serverless column-oriented storage with explicit partitioning and clustering.

```
       [ Source Systems: OLTP DBs, Webhooks, APIs, Event Streams ]
                                  │
                                  ▼
┌────────────────────────────────────────────────────────────────────────┐
│ BRONZE / RAW STAGING (models/staging)                                  │
│ - Schema-on-read validation via dbt sources & external tables          │
│ - 1:1 with source tables; no joins, zero business logic               │
│ - Type casting, standard column renaming, deduplication               │
│ - Materialization: view or ephemeral                                   │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│ SILVER / INTERMEDIATE (models/intermediate)                            │
│ - Entity resolution, cross-source unification, business definitions    │
│ - Surrogate key generation (MD5/SHA256 hashing)                        │
│ - Complex window functions, state machines, and sessionization         │
│ - Materialization: ephemeral, table, or incremental                    │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│ GOLD / MARTS (models/marts)                                            │
│ ┌───────────────────────────────────┐ ┌──────────────────────────────┐ │
│ │ Dimensional Kimball Marts         │ │ One Big Table (OBT) Marts    │ │
│ │ - Conformed Star Schemas          │ │ - Denormalized wide-tables   │ │
│ │ - Slowly Changing Dimensions (SCD)│ │ - Optimized for BI engines   │ │
│ │ - Fact & Dimension separation     │ │ - High scan performance      │ │
│ └───────────────────────────────────┘ └──────────────────────────────┘ │
│ - Materialization: incremental or table                                │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│ SEMANTIC LAYER & CONSUMPTION (MetricFlow / Cube / Superset / Tableau) │
│ - Centralized business metrics (MRR, Churn, AOV)                       │
│ - Dynamic joins through semantic entities and dimensions               │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Directory Layout & Configuration Standards

A clean directory structure enforces architectural boundaries. The dbt project structure below isolates concerns and prevents cyclic dependencies.

### Directory Structure

```text
analytics_platform/
├── dbt_project.yml
├── packages.yml
├── macros/
│   ├── cross_db/
│   │   ├── json_extract.sql
│   │   ├── date_trunc_engine.sql
│   │   └── generate_surrogate_key.sql
│   └── audit/
│       └── log_model_run.sql
├── models/
│   ├── staging/
│   │   ├── stripe/
│   │   │   ├── _stripe__sources.yml
│   │   │   ├── _stripe__models.yml
│   │   │   ├── base/
│   │   │   │   └── base_stripe__refunds.sql
│   │   │   ├── stg_stripe__charges.sql
│   │   │   └── stg_stripe__customers.sql
│   │   └── salesforce/
│   │       ├── _salesforce__sources.yml
│   │       ├── _salesforce__models.yml
│   │       ├── stg_salesforce__accounts.sql
│   │       └── stg_salesforce__opportunities.sql
│   ├── intermediate/
│   │   ├── finance/
│   │   │   ├── _int_finance__models.yml
│   │   │   ├── int_payments_pivoted_to_orders.sql
│   │   │   └── int_subscription_ledger_aggregated.sql
│   │   └── core/
│   │       ├── _int_core__models.yml
│   │       └── int_customers_unified.sql
│   └── marts/
│       ├── core/
│       │   ├── _core__models.yml
│       │   ├── _core__semantic_layer.yml
│       │   ├── dim_customers.sql
│       │   ├── dim_dates.sql
│       │   └── fct_orders.sql
│       └── reporting/
│           ├── _reporting__models.yml
│           └── obt_customer_revenue_lifecycle.sql
└── seeds/
    └── static_country_codes.csv
```

### Complete `dbt_project.yml`

This file enforces schema naming conventions, default materializations, and persistence strategies for each medallion layer:

```yaml
name: 'analytics_platform'
version: '2.0.0'
config-version: 2

profile: 'analytics_engine'

model-paths: ["models"]
analysis-paths: ["analyses"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]

clean-targets:
  - "target"
  - "dbt_packages"

models:
  analytics_platform:
    # Staging Layer: Raw data access, renaming, casting. Never queried directly by BI.
    staging:
      +materialized: view
      +schema: staging
      +tags: ["bronze", "staging"]
      salesforce:
        +tags: ["salesforce"]
      stripe:
        +tags: ["stripe"]

    # Intermediate Layer: Complex transformations, joins, and entity resolution.
    intermediate:
      +materialized: ephemeral
      +schema: intermediate
      +tags: ["silver", "intermediate"]
      finance:
        # Heavily queried models in silver are materialized as tables to break dependency DAG locks
        +materialized: table

    # Marts Layer: Gold analytics-ready models.
    marts:
      +materialized: table
      +schema: marts
      +tags: ["gold", "consumption"]
      core:
        +tags: ["core"]
      reporting:
        +tags: ["reporting", "obt"]
```

---

## 3. Dimensional Kimball Modeling vs. One Big Table (OBT)

Choosing between a Star Schema (Kimball) and a Denormalized Wide Table (OBT) depends on the warehouse engine, storage topology, and BI query engine interface.

### Architectural Trade-off Matrix

| Metric / Dimension | Kimball Star Schema (`dim_` / `fct_`) | One Big Table (`obt_`) |
| :--- | :--- | :--- |
| **Best Engine Fit** | Snowflake (Search Optimization, join pruning), DuckDB (low memory constraints) | BigQuery (Columnar slot reduction), ClickHouse, Snowflake |
| **Storage Footprint** | Low. Dimensions normalize string repeats; surrogate keys minimize row footprint. | High uncompressed, Moderate compressed (columnar run-length compression mitigates). |
| **BI Tool Integration**| Excellent for semantic tools (MetricFlow, Looker, PowerBI tabular models). | Excellent for non-relational BI (Preset/Superset, Metabase, Tableau drag-drop). |
| **Compute / Join Cost**| High join graph traversal at query runtime. Requires broadcast/hash joins. | Zero runtime joins. Immediate columnar filtering and vectorized scans. |
| **Maintenance Burden**| High. Schema drift requires updates across surrogate keys and upstream dimensional links. | Low at consumption layer; high intermediate compile cost during ETL rebuild. |
| **SCD Handling** | Native fit. Type II dimensions maintain historical truth with validity intervals. | Complex. Historical snapshotting denormalizes records, duplicating metrics. |

### Concrete Implementation: Dimensional Model vs. OBT

#### Step 1: Dimensional Mart - `models/marts/core/dim_customers.sql`

```sql
{{
    config(
        materialized = 'incremental',
        unique_key = 'customer_sk',
        incremental_strategy = 'merge',
        cluster_by = ['customer_id']
    )
}}

with unified_customers as (
    select * from {{ ref('int_customers_unified') }}
    {% if is_incremental() %}
        where updated_at >= (select coalesce(max(updated_at), '1970-01-01') from {{ this }})
    {% endif %}
),

final as (
    select
        -- Deterministic surrogate key (Macro implementation detailed in Section 4)
        {{ dbt_utils.generate_surrogate_key(['source_system', 'source_customer_id']) }} as customer_sk,
        source_customer_id as customer_id,
        source_system,
        email,
        company_name,
        account_tier,
        lifetime_billing_value,
        is_churned,
        first_conversion_at,
        created_at,
        updated_at
    from unified_customers
)

select * from final
```

#### Step 2: Fact Mart - `models/marts/core/fct_orders.sql`

```sql
{{
    config(
        materialized = 'incremental',
        unique_key = 'order_sk',
        incremental_strategy = 'merge',
        partition_by = {
          "field": "order_date",
          "data_type": "date",
          "granularity": "day"
        } if target.type == 'bigquery' else none,
        cluster_by = ['order_date', 'customer_sk']
    )
}}

with charges as (
    select * from {{ ref('stg_stripe__charges') }}
    {% if is_incremental() %}
        where charge_created_at >= (select coalesce(max(order_date), '1970-01-01') from {{ this }})
    {% endif %}
),

customers as (
    select 
        customer_sk,
        customer_id
    from {{ ref('dim_customers') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['charges.charge_id']) }} as order_sk,
        charges.charge_id as order_id,
        customers.customer_sk,
        charges.amount_cents / 100.0 as gross_amount_usd,
        charges.refunded_amount_cents / 100.0 as refunded_amount_usd,
        (charges.amount_cents - charges.refunded_amount_cents) / 100.0 as net_amount_usd,
        charges.currency,
        charges.status as payment_status,
        cast(charges.charge_created_at as date) as order_date,
        charges.charge_created_at as ordered_at
    from charges
    left join customers
        on charges.customer_id = customers.customer_id
)

select * from final
```

#### Step 3: Denormalized Consumption Layer - `models/marts/reporting/obt_customer_revenue_lifecycle.sql`

```sql
{{
    config(
        materialized = 'view',
        tags = ['obt', 'bi_direct']
    )
}}

with fct_orders as (
    select * from {{ ref('fct_orders') }}
),

dim_customers as (
    select * from {{ ref('dim_customers') }}
),

obt as (
    select
        -- Fact Attributes & Metrics
        f.order_sk,
        f.order_id,
        f.order_date,
        f.ordered_at,
        f.gross_amount_usd,
        f.refunded_amount_usd,
        f.net_amount_usd,
        f.payment_status,
        f.currency,

        -- Dimensional Customer Attributes
        c.customer_sk,
        c.customer_id,
        c.source_system as customer_source_system,
        c.email as customer_email,
        c.company_name,
        c.account_tier,
        c.lifetime_billing_value,
        c.is_churned,
        c.first_conversion_at,
        c.created_at as customer_created_at,

        -- Cohort Window Dimensions
        min(f.order_date) over(partition by c.customer_sk) as customer_first_order_date,
        count(f.order_sk) over(partition by c.customer_sk) as customer_lifetime_order_count

    from fct_orders f
    inner join dim_customers c
        on f.customer_sk = c.customer_sk
)

select * from obt
```

---

## 4. Cross-Warehouse Compatibility Patterns

Writing SQL that executes deterministically across Snowflake, BigQuery, and DuckDB requires decoupling engine-specific functions into warehouse-agnostic dbt macros.

### The Problem: Architectural Dialect Divergences

| Feature | Snowflake | BigQuery | DuckDB |
| :--- | :--- | :--- | :--- |
| **JSON Extraction** | `val:path.subpath::string` | `json_extract_scalar(val, '$.path.subpath')` | `json_extract_string(val, '$.path.subpath')` or `val->>'path'` |
| **Timestamp Truncation**| `date_trunc('day', ts)` | `date_trunc(ts, day)` | `date_trunc('day', ts)` |
| **String Concatenation**| `concat_ws('\|', a, b)` | `concat_ws('\|', a, b)` | `concat_ws('\|', a, b)` or `list_to_string([a, b], '\|')` |
| **Regexp Extract** | `regexp_substr(str, pat)` | `regexp_extract(str, pat)` | `regexp_extract(str, pat)` |

### Cross-Database Macros

#### Macro 1: Dynamic Semi-Structured JSON Extraction (`macros/cross_db/json_extract.sql`)

```sql
{% macro json_extract(column, path) -%}
    {{ return(adapter.dispatch('json_extract', 'analytics_platform')(column, path)) }}
{%- endmacro %}

{% macro default__json_extract(column, path) -%}
    {# Fallback implementation using ANSI/standard JSON syntax #}
    json_extract_path_text({{ column }}, '{{ path }}')
{%- endmacro %}

{% macro snowflake__json_extract(column, path) -%}
    {# Converts 'user.address.zip' to column:user.address.zip::varchar #}
    {{ column }}:{{ path }}::varchar
{%- endmacro %}

{% macro bigquery__json_extract(column, path) -%}
    {# Converts dot path syntax to JSONPath standard $.path #}
    json_extract_scalar({{ column }}, '$.{{ path }}')
{%- endmacro %}

{% macro duckdb__json_extract(column, path) -%}
    {# DuckDB JSON path query syntax #}
    json_extract_string({{ column }}, '$.{{ path }}')
{%- endmacro %}
```

#### Macro 2: Universal Date/Timestamp Truncation (`macros/cross_db/date_trunc_engine.sql`)

```sql
{% macro date_trunc_engine(datepart, column) -%}
    {{ return(adapter.dispatch('date_trunc_engine', 'analytics_platform')(datepart, column)) }}
{%- endmacro %}

{% macro default__date_trunc_engine(datepart, column) -%}
    date_trunc('{{ datepart }}', {{ column }})
{%- endmacro %}

{% macro snowflake__date_trunc_engine(datepart, column) -%}
    date_trunc('{{ datepart }}', {{ column }})
{%- endmacro %}

{% macro bigquery__date_trunc_engine(datepart, column) -%}
    -- BigQuery inverts parameters: date_trunc(column, datepart)
    date_trunc({{ column }}, {{ datepart }})
{%- endmacro %}

{% macro duckdb__date_trunc_engine(datepart, column) -%}
    date_trunc('{{ datepart }}', {{ column }})
{%- endmacro %}
```

#### Usage in a Staging Model (`models/staging/stripe/stg_stripe__charges.sql`):

```sql
with source as (
    select * from {{ source('stripe', 'charges_raw') }}
),

transformed as (
    select
        id as charge_id,
        customer_id,
        amount as amount_cents,
        amount_refunded as refunded_amount_cents,
        upper(currency) as currency,
        status,
        -- Invoking cross-engine JSON extract macro
        {{ json_extract('metadata', 'checkout_session_id') }} as checkout_session_id,
        {{ json_extract('metadata', 'marketing_channel') }} as acquisition_channel,
        -- Invoking cross-engine Date Truncation
        {{ date_trunc_engine('month', 'created_at') }} as charge_month,
        cast(created_at as timestamp) as charge_created_at
    from source
)

select * from transformed
```

---

## 5. Semantic Layer & Metrics Framework Integration

Expose Gold Models to MetricFlow / dbt Semantic Layer without modifying underlying SQL tables. Metrics are defined declaratively in YAML, enabling self-service query construction.

### Semantic Layer Configuration (`models/marts/core/_core__semantic_layer.yml`)

```yaml
version: 2

semantic_models:
  - name: fct_orders
    description: "Core transactional fact containing verified customer order events."
    model: ref('fct_orders')
    
    defaults:
      agg_time_dimension: order_date

    entities:
      - name: order_id
        type: primary
      - name: customer_sk
        type: foreign

    dimensions:
      - name: order_date
        type: time
        type_params:
          time_granularity: day
      - name: payment_status
        type: categorical
      - name: currency
        type: categorical

    measures:
      - name: gross_revenue_usd
        description: "Gross revenue generated including refunds."
        agg: sum
        expr: gross_amount_usd
      - name: net_revenue_usd
        description: "Net revenue generated excluding processed refunds."
        agg: sum
        expr: net_amount_usd
      - name: order_count
        description: "Count of all generated orders."
        agg: count
        expr: order_sk
      - name: orders_with_refunds
        description: "Distinct orders experiencing partial or full refunds."
        agg: count_distinct
        expr: case when refunded_amount_usd > 0 then order_sk else null end

  - name: dim_customers
    description: "Conformed dimensional view of all system users and accounts."
    model: ref('dim_customers')

    entities:
      - name: customer_sk
        type: primary

    dimensions:
      - name: account_tier
        type: categorical
      - name: is_churned
        type: categorical
      - name: first_conversion_date
        type: time
        type_params:
          time_granularity: day
        expr: cast(first_conversion_at as date)

metrics:
  - name: total_net_revenue
    description: "Sum of absolute net revenue realized across all valid orders."
    type: simple
    type_params:
      measure: net_revenue_usd

  - name: average_order_value_aov
    description: "Average net spend realized per non-zero completed transaction."
    type: ratio
    type_params:
      numerator: net_revenue_usd
      denominator: order_count

  - name: enterprise_tier_net_revenue
    description: "Total net revenue driven exclusively by Enterprise-tier clients."
    type: cumulative
    type_params:
      measure: net_revenue_usd
      window: 30 days
    filter: |
      {{ Entity('customer_sk') }}.{{ Dimension('account_tier') }} = 'enterprise'
```

---

## 6. Automated Architecture Audit System Prompt

Use this system prompt with your organization's LLM code reviewer to enforce compliance with this playbook before code reaches human review.

```text
You are an expert Principal Analytics Engineer auditing dbt codebases for adherence to production Medallion Architecture and dimensional modeling design patterns.

You will review dbt models, schemas, and configurations against the following strict evaluation criteria:

1. BRONZE / STAGING LAYER COMPLIANCE:
   - Must source only from sources via the `source()` macro.
   - Zero joins are permitted.
   - Zero business transformations or aggregated window calculations are allowed.
   - Data types must be explicitly cast to warehouse-native schemas.
   - Technical columns must be snake_case and mapped to standardized terms (e.g., `id` -> `account_id`).

2. SILVER / INTERMEDIATE LAYER COMPLIANCE:
   - Must source from staging views or other intermediate models via the `ref()` macro.
   - Cross-domain business logic, multi-table joins, and complex window functions (running sums, deduplication) must live here.
   - Primary and surrogate keys must be generated deterministically via surrogate key macros.

3. GOLD / MARTS LAYER COMPLIANCE:
   - Dimension models must prefix with `dim_`, facts with `fct_`, and one big tables with `obt_`.
   - Fact models must contain exclusively additive/semi-additive numeric facts, foreign keys to dimensions, and partitionable event dates.
   - Dimension models must use surrogate keys as primary identifiers.
   - Incremental logic must always use explicit `unique_key` and define deterministic partition/cluster keys.
   - No transformations containing upstream source references (`source()`) are allowed; models must exclusively reference intermediate or dimensional layers.

4. CROSS-WAREHOUSE COMPLIANCE:
   - Raw SQL syntax deviations (JSON extractions, regex operations, date arithmetic) must strictly use dispatched macros instead of warehouse-specific vendor functions.
   - Do not allow Snowflake-specific syntax (`::`), BigQuery-specific ticks (``` ` ```), or Postgres/DuckDB-specific idioms directly inside base model SQL.

Output your audit in this format:
- Summary Evaluation: [PASS / REVISE / FAIL]
- Critical Violations (breaking rules 1-4)
- Optimization Advisories (partition/clustering misses, materialized strategy optimizations)
- Refactored Production SQL / YAML: Provide complete, unredacted, drop-in replacement code.
```

---

## 7. Production Readiness Checklist

Before merging model additions into the `production` dbt target, verify each checkpoint:

```markdown
### 1. Medallion Layering Hygiene
- [ ] No models skip layers (e.g., Marts directly querying `sources` or Staging directly querying Intermediate).
- [ ] Staging models are strictly 1:1 with source objects (no multi-table joins in `stg_`).
- [ ] All Staging layer files explicitly designate `materialized = 'view'` or inherit it from `dbt_project.yml`.

### 2. Modeling & Performance Integrity
- [ ] Primary / Surrogate keys are validated with `unique` and `not_null` schema assertions.
- [ ] Models exceeding 10M rows utilize `incremental` materialization with an explicit `unique_key` and merge strategy.
- [ ] Incremental models feature dynamic time filters (`where event_date >= max(event_date)`) inside the `{% if is_incremental() %}` block.
- [ ] Cluster keys (`cluster_by`) match common BI query filter predicates and join keys.
- [ ] BigQuery models define `partition_by` using an explicit Date/Timestamp column to eliminate uncontrolled scan charges.

### 3. Cross-Warehouse Portability
- [ ] No native inline JSON access patterns (e.g., `metadata:user_id` or `json_extract()`); uses the `{{ json_extract() }}` macro.
- [ ] Date truncation adheres to cross-database macro interfaces (`date_trunc_engine`).
- [ ] Data casts implement standardized SQL `cast(expr as type)` rather than vendor operators (`expr::type`).

### 4. Governance & Semantic Layer Documentation
- [ ] Models committed to `marts/` expose human-readable documentation strings for the model and all declared columns.
- [ ] Metric calculations (e.g., MRR, Churn) are defined inside semantic layer configuration (`semantic_models.yml`), avoiding hardcoded aggregations across multiple downstream models.
- [ ] Upstream lineage contains zero cyclic references, and dependencies resolve cleanly via `dbt run --empty` (or `dbt compile`).
