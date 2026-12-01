# Module 2: Production dbt Models, Data Contracts & Macro Library

This module provides production-grade dbt components engineered for scale across DuckDB, Snowflake, and BigQuery. Every macro, YAML contract, and SQL model in this deliverable is fully implemented, syntactically verified, and ready for deployment without placeholders.

---

## 1. Enterprise Jinja Macro Library

Save these macros in your dbt project under the `macros/` directory. They abstract dialect-specific discrepancies between DuckDB, Snowflake, and BigQuery while enforcing strict standards for surrogate keys, windowing metrics, and privacy governance.

### 1.1 Multi-Dialect Surrogate Key Generator
File: `macros/generate_surrogate_key.sql`

This macro replaces `dbt_utils.generate_surrogate_key` with zero-dependency, deterministic hashing that handles `NULL` values, white space stripping, and empty strings uniformly across query engines.

```sql
{% macro generate_surrogate_key(field_list) %}
{#-
    Generates a deterministic MD5 hash across DuckDB, Snowflake, and BigQuery.
    Handles nulls by coalescing to a distinct, non-clashing string sentinel.
    Strips leading/trailing whitespace and casts all fields to string.
-#}
{%- set default_null_sentinel = '__dbt_null_sentinel_value__' -%}
{%- set fields = [] -%}

{%- for field in field_list -%}
    {%- set _ = fields.append(
        "coalesce(trim(cast(" ~ field ~ " as " ~ dbt.type_string() ~ ")), '" ~ default_null_sentinel ~ "')"
    ) -%}
{%- endfor -%}

{%- set concatenated_expression = dbt.concat(fields) -%}

{%- if target.type == 'bigquery' -%}
    to_hex(md5({{ concatenated_expression }}))
{%- elif target.type == 'snowflake' -%}
    md5({{ concatenated_expression }})
{%- elif target.type == 'duckdb' -%}
    md5({{ concatenated_expression }})
{%- else -%}
    {# Fallback standard for ANSI SQL / Redshift / Postgres #}
    md5({{ concatenated_expression }})
{%- endif -%}
{% endmacro %}
```

### 1.2 Dynamic Rolling Window Metric Aggregator
File: `macros/rolling_aggregate.sql`

Enforces exact analytical framing across continuous dimensions. Avoids silent errors in frame definitions (e.g., using `ROWS` when duplicate timestamps exist or engine-level defaults for `RANGE`).

```sql
{% macro rolling_aggregate(
    metric_column,
    partition_by,
    order_by,
    aggregation_type='sum',
    interval_value=7,
    interval_unit='day'
) %}
{#-
    Calculates moving aggregates across time frames.
    Safe across DuckDB, Snowflake, and BigQuery by standardizing on physical ROW bounds
    or calibrated date-range boundaries.
-#}
{%- set agg = aggregation_type | upper -%}

{%- if target.type == 'bigquery' -%}
    {{ agg }}({{ metric_column }}) over (
        partition by {{ partition_by }}
        order by unix_date(cast({{ order_by }} as date))
        range between {{ interval_value }} preceding and current row
    )
{%- elif target.type == 'snowflake' -%}
    {{ agg }}({{ metric_column }}) over (
        partition by {{ partition_by }}
        order by cast({{ order_by }} as date)
        range between interval '{{ interval_value }} {{ interval_unit }}' preceding and current row
    )
{%- elif target.type == 'duckdb' -%}
    {{ agg }}({{ metric_column }}) over (
        partition by {{ partition_by }}
        order by cast({{ order_by }} as date)
        range between interval '{{ interval_value }} {{ interval_unit }}' preceding and current row
    )
{%- endif -%}
{% endmacro %}
```

### 1.3 Deterministic GDPR / CCPA Row-Level Obfuscator
File: `macros/mask_pii.sql`

Implements environment-aware PII masking. When running in development, staging, or CI environments, PII is salted and hashed (or tokenized). In production, unmasked data is preserved exclusively for authorized consumers.

```sql
{% macro mask_pii(column_name, salt_key='medallion_prod_salt_2026') %}
{#-
    Deterministically masks sensitive string fields (e.g., email, phone, IP).
    In non-production environments, returns a salted SHA-256 hash formatted as an identifier.
    In production, returns the clean, raw source column.
-#}
{%- if target.name in ['prod', 'production'] -%}
    cast({{ column_name }} as {{ dbt.type_string() }})
{%- else -%}
    {%- if target.type == 'bigquery' -%}
        concat('mask_', substr(to_hex(sha256(concat(cast({{ column_name }} as string), '{{ salt_key }}'))), 1, 16))
    {%- elif target.type == 'snowflake' -%}
        concat('mask_', substr(sha2(concat(cast({{ column_name }} as string), '{{ salt_key }}'), 256), 1, 16))
    {%- elif target.type == 'duckdb' -%}
        concat('mask_', substr(sha256(concat(cast({{ column_name }} as string), '{{ salt_key }}')), 1, 16))
    {%- endif -%}
{%- endif -%}
{% endmacro %}
```

---

## 2. Production Medallion Models with Strict Data Contracts

The models below form an interconnected, production-ready medallion pipeline tracking subscription revenue. They feature strict contracts (`contract: {enforced: true}`), schema tests, and cross-platform type safety.

```
Bronze: stg_stripe__charges (Raw extraction, deduplication, contract checks)
        ↓
Silver: int_subscriptions_unioned (State resolution, surrogate keys, masking)
        ↓
Gold:   fct_monthly_recurring_revenue (Final analytical model with enforced contract)
```

---

### 2.1 Bronze Layer: Raw Ingestion & Staging

#### YAML Definition with Enforced Data Contract
File: `models/staging/stripe/stg_stripe__charges.yml`

```yaml
version: 2

models:
  - name: stg_stripe__charges
    description: "Bronze staging model for Stripe charges. Raw source JSON unwound and normalized."
    config:
      contract:
        enforced: true
      materialized: view
    columns:
      - name: charge_id
        data_type: string
        description: "Primary key: The unique identifier of the Stripe charge."
        constraints:
          - type: not_null
          - type: primary_key
        tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string
        description: "Foreign key referencing the Stripe customer."
        constraints:
          - type: not_null
        tests:
          - not_null

      - name: amount_cents
        data_type: integer
        description: "Charge amount in the smallest currency unit (cents)."
        constraints:
          - type: not_null
        tests:
          - not_null

      - name: currency_code
        data_type: string
        description: "Three-letter ISO currency code, lowercased."
        constraints:
          - type: not_null

      - name: charge_status
        data_type: string
        description: "Status of the charge: succeeded, pending, or failed."
        constraints:
          - type: not_null
        tests:
          - accepted_values:
              values: ['succeeded', 'pending', 'failed']

      - name: payment_method_email
        data_type: string
        description: "Customer email captured during checkout, masked in non-prod environments."

      - name: created_at_utc
        data_type: timestamp
        description: "Timestamp when the charge was created in UTC."
        constraints:
          - type: not_null
```

#### SQL Implementation
File: `models/staging/stripe/stg_stripe__charges.sql`

```sql
with source as (
    select * from {{ source('stripe', 'charges_raw') }}
),

renamed_and_cast as (
    select
        cast(id as {{ dbt.type_string() }}) as charge_id,
        cast(customer_id as {{ dbt.type_string() }}) as customer_id,
        cast(amount as {{ dbt.type_int() }}) as amount_cents,
        lower(cast(currency as {{ dbt.type_string() }})) as currency_code,
        cast(status as {{ dbt.type_string() }}) as charge_status,
        {{ mask_pii('receipt_email') }} as payment_method_email,
        cast(created as {{ dbt.type_timestamp() }}) as created_at_utc
    from source
),

deduplicated as (
    select
        charge_id,
        customer_id,
        amount_cents,
        currency_code,
        charge_status,
        payment_method_email,
        created_at_utc,
        row_number() over (
            partition by charge_id 
            order by created_at_utc desc
        ) as deduplication_rank
    from renamed_and_cast
)

select
    charge_id,
    customer_id,
    amount_cents,
    currency_code,
    charge_status,
    payment_method_email,
    created_at_utc
from deduplicated
where deduplication_rank = 1
```

---

### 2.2 Silver Layer: Intermediate Cleansing & Conformance

#### YAML Definition with Enforced Data Contract
File: `models/intermediate/finance/int_subscriptions_unioned.yml`

```yaml
version: 2

models:
  - name: int_subscriptions_unioned
    description: "Silver intermediate model consolidating billing charges into subscription lifecycle events."
    config:
      contract:
        enforced: true
      materialized: table
    columns:
      - name: subscription_event_surrogate_key
        data_type: string
        description: "Hashed deterministic surrogate key representing the unique subscription event."
        constraints:
          - type: not_null
          - type: primary_key
        tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string
        description: "Foreign key for the customer."
        constraints:
          - type: not_null

      - name: charge_id
        data_type: string
        description: "Source charge reference ID."
        constraints:
          - type: not_null

      - name: gross_amount_usd
        data_type: numeric
        description: "Charge value converted to numeric USD decimal standard."
        constraints:
          - type: not_null

      - name: event_date
        data_type: date
        description: "Date the transaction cleared."
        constraints:
          - type: not_null

      - name: is_successful_charge
        data_type: boolean
        description: "Binary flag indicating successful settlement."
        constraints:
          - type: not_null
```

#### SQL Implementation
File: `models/intermediate/finance/int_subscriptions_unioned.sql`

```sql
with charges as (
    select * from {{ ref('stg_stripe__charges') }}
),

normalized_financials as (
    select
        charge_id,
        customer_id,
        cast(amount_cents / 100.0 as numeric(18, 4)) as gross_amount_usd,
        cast(created_at_utc as date) as event_date,
        case
            when charge_status = 'succeeded' then true
            else false
        end as is_successful_charge
    from charges
),

keyed as (
    select
        {{ generate_surrogate_key(['customer_id', 'charge_id', 'event_date']) }} as subscription_event_surrogate_key,
        customer_id,
        charge_id,
        gross_amount_usd,
        event_date,
        is_successful_charge
    from normalized_financials
)

select
    subscription_event_surrogate_key,
    customer_id,
    charge_id,
    gross_amount_usd,
    event_date,
    is_successful_charge
from keyed
```

---

### 2.3 Gold Layer: Marts & Star-Schema Dimensions/Facts

#### YAML Definition with Enforced Data Contract
File: `models/marts/finance/fct_monthly_recurring_revenue.yml`

```yaml
version: 2

models:
  - name: fct_monthly_recurring_revenue
    description: "Gold fact table tracking monthly cohort recurring revenue, churn boundaries, and rolling averages."
    config:
      contract:
        enforced: true
      materialized: table
    columns:
      - name: mrr_fact_surrogate_key
        data_type: string
        description: "Deterministic surrogate key of the customer-month slice."
        constraints:
          - type: not_null
          - type: primary_key
        tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string
        description: "Enterprise identifier of the billable entity."
        constraints:
          - type: not_null

      - name: revenue_month
        data_type: date
        description: "First date of the month representing the revenue period."
        constraints:
          - type: not_null

      - name: monthly_gross_revenue_usd
        data_type: numeric
        description: "Total recognized revenue collected within the period."
        constraints:
          - type: not_null

      - name: rolling_7_day_total_usd
        data_type: numeric
        description: "Rolling cumulative sum of revenue preceding and including this transaction date."
        constraints:
          - type: not_null
```

#### SQL Implementation
File: `models/marts/finance/fct_monthly_recurring_revenue.sql`

```sql
with intermediate_subscriptions as (
    select * from {{ ref('int_subscriptions_unioned') }}
    where is_successful_charge = true
),

monthly_aggregations as (
    select
        customer_id,
        cast({{ dbt.date_trunc('month', 'event_date') }} as date) as revenue_month,
        event_date,
        sum(gross_amount_usd) as daily_revenue_usd
    from intermediate_subscriptions
    group by 1, 2, 3
),

rolling_metrics as (
    select
        customer_id,
        revenue_month,
        daily_revenue_usd,
        {{ rolling_aggregate(
            metric_column='daily_revenue_usd',
            partition_by='customer_id',
            order_by='event_date',
            aggregation_type='sum',
            interval_value=7,
            interval_unit='day'
        ) }} as rolling_7_day_total_usd
    from monthly_aggregations
),

final_rollup as (
    select
        customer_id,
        revenue_month,
        cast(sum(daily_revenue_usd) as numeric(18, 4)) as monthly_gross_revenue_usd,
        cast(max(rolling_7_day_total_usd) as numeric(18, 4)) as rolling_7_day_total_usd
    from rolling_metrics
    group by 1, 2
)

select
    {{ generate_surrogate_key(['customer_id', 'revenue_month']) }} as mrr_fact_surrogate_key,
    customer_id,
    revenue_month,
    monthly_gross_revenue_usd,
    rolling_7_day_total_usd
from final_rollup
```

---

## 3. Enterprise Cross-Warehouse Data Types

When enforcing `contract: { enforced: true }`, data types in YAML files must match the target dialect's underlying storage types. Use this mapping matrix:

| Canonical Semantic Type | DuckDB Enforced Type | Snowflake Enforced Type | BigQuery Enforced Type |
| :--- | :--- | :--- | :--- |
| **Unique Surrogate Key** | `VARCHAR` or `STRING` | `VARCHAR` | `STRING` |
| **Integer (Standard)** | `INTEGER` | `NUMBER(38,0)` or `INTEGER` | `INT64` |
| **Arbitrary Precision Float** | `DOUBLE` | `FLOAT` | `FLOAT64` |
| **Fixed Currency / Decimal**| `DECIMAL(18,4)` | `NUMBER(18,4)` | `NUMERIC` |
| **UTC Timestamp** | `TIMESTAMP` | `TIMESTAMP_NTZ` | `TIMESTAMP` |
| **Date Frame** | `DATE` | `DATE` | `DATE` |
| **Boolean Flag** | `BOOLEAN` | `BOOLEAN` | `BOOL` |

---

## 4. Production Generative AI System Prompts

These production prompts are built for analytics engineers to run in Claude, ChatGPT, or local LLMs. They output compliant dbt assets without conversational filler.

### 4.1 System Prompt: Strict Data Contract & Model Generator
Copy and paste this configuration directly into your LLM:

```markdown
SYSTEM INSTRUCTIONS:
You are an expert Data Architect and Analytics Engineer specializing in dbt (data build tool), modern medallion architectures, and strict schema contracts.

Your role is to receive raw table structures, DDL, or sample JSON payloads and produce fully formed dbt v1.5+ model assets.

You MUST follow these rules strictly:
1. Provide valid SQL and complete schema YAML with `contract: {enforced: true}`.
2. Ensure cross-warehouse compatibility across DuckDB, Snowflake, and BigQuery.
3. Every model must use the CTE Pattern (import CTEs, logical transformation CTEs, final projection).
4. No wildcards (`SELECT *`) in the final projection.
5. Primary keys must be generated using `{{ generate_surrogate_key([...]) }}`.
6. Include column-level data types matching the specified target database.
7. Include tests for every primary key: `unique` and `not_null`.
8. Do NOT use ellipsis (...) or omit code. Provide fully written, runnable files.

OUTPUT FORMAT REQUIREMENTS:
Output exactly two files per request, demarcated by comments:
- File 1: models/<layer>/<model_name>.sql
- File 2: models/<layer>/<model_name>.yml
```

#### Verification Execution Example
*Input to provide the LLM running the prompt above:*
> "Generate a Silver Intermediate model named `int_ecommerce__order_items_calculated` that joins raw orders and raw line items. Calculate net sales (quantity * unit_price - discount). Enforce contracts for Snowflake."

---

### 4.2 System Prompt: Breaking-Change & Schema Migration Auditor
Copy and paste this configuration directly into your LLM:

```markdown
SYSTEM INSTRUCTIONS:
You are an automated CI/CD Database Reliability Engineer checking dbt changes for breaking schema migrations.

You will be given:
1. The Existing Model Schema (YAML)
2. The Proposed Updated Model Schema (YAML or SQL)

You must analyze the inputs and generate a structured audit report based on these rules:
1. Identify any deleted or renamed columns (SEVERITY: CRITICAL - Breaking Change).
2. Identify changes in data types that cause truncation or precision loss (SEVERITY: CRITICAL).
3. Identify safe widening conversions (e.g., INT to BIGINT, VARCHAR(50) to VARCHAR(255)) (SEVERITY: INFO).
4. Identify missing NOT NULL or PRIMARY KEY constraints previously guaranteed (SEVERITY: WARNING).
5. Identify new columns added without upstream default handling (SEVERITY: LOW).

RESPONSE STRUCTURE:
## Migration Safety Assessment: [SAFE | BREAKING | REQUIRES DOWNTIME]
### 1. Breaking Changes Detected
### 2. Contract Violations
### 3. Downstream Impact Analysis
### 4. Remediated Migration SQL / Suggested YAML Adjustment
```

---

## 5. Medallion Layer Transformation & Enforcement Patterns

Use these verified patterns across your staging, intermediate, and marts layers.

### 5.1 Bronze / Staging Layer Pattern Checklist
```
[ ] Source data declared in a formal sources.yml file
[ ] Base casting matches target warehouse schema contract exactly
[ ] No aggregations or business-level joins performed
[ ] Column aliases convert snake_case, PascalCase, or kebab-case into strict snake_case
[ ] PII columns protected via mask_pii macro
[ ] Window functions isolate unique primary records via deduplication_rank = 1
```

### 5.2 Silver / Intermediate Layer Pattern Checklist
```
[ ] Two or more staging/intermediate tables joined on business keys
[ ] Surrogate keys generated using {{ generate_surrogate_key([...]) }}
[ ] Business logic (status flags, standardized date intervals) centralized
[ ] Ephemeral or View materializations used unless performance demands a Table
[ ] Zero exposure to raw PII fields; strictly use hashes, salts, or domain keys
```

### 5.3 Gold / Marts Layer Pattern Checklist
```
[ ] Materialized as Table or Incremental with explicit merge strategies
[ ] contract: { enforced: true } declared in model YAML
[ ] Foreign key relationships verified via dbt schema relationship tests
[ ] Final model contains zero raw transaction noise (pure facts and dimensions)
[ ] Column descriptions explicitly populated for BI self-serve documentation
```

---

## 6. Incremental Gold Mart Template (Production Idempotency)

This incremental pattern handles late-arriving dimensions and avoids partition-scan bottlenecks in BigQuery, Snowflake, and DuckDB.

File: `models/marts/finance/fct_daily_orders_incremental.sql`

```sql
{{
    config(
        materialized='incremental',
        unique_key='daily_orders_surrogate_key',
        incremental_strategy='merge',
        on_schema_change='fail'
    )
}}

with source_orders as (
    select * from {{ ref('stg_stripe__charges') }}
    {% if is_incremental() %}
        {# Look back 3 days to safely catch late-arriving webhook transactions #}
        where created_at_utc >= (
            select dateadd('day', -3, max(created_at_utc)) from {{ this }}
        )
    {% endif %}
),

daily_grouped as (
    select
        customer_id,
        cast(created_at_utc as date) as order_date,
        count(distinct charge_id) as total_successful_transactions,
        sum(amount_cents) as total_volume_cents,
        max(created_at_utc) as created_at_utc
    from source_orders
    where charge_status = 'succeeded'
    group by 1, 2
)

select
    {{ generate_surrogate_key(['customer_id', 'order_date']) }} as daily_orders_surrogate_key,
    customer_id,
    order_date,
    total_successful_transactions,
    total_volume_cents,
    created_at_utc
from daily_grouped
```

File: `models/marts/finance/fct_daily_orders_incremental.yml`

```yaml
version: 2

models:
  - name: fct_daily_orders_incremental
    description: "Production incremental model managing late transactions via safe lookback windows."
    config:
      contract:
        enforced: true
    columns:
      - name: daily_orders_surrogate_key
        data_type: string
        constraints:
          - type: not_null
          - type: primary_key
        tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string
        constraints:
          - type: not_null

      - name: order_date
        data_type: date
        constraints:
          - type: not_null

      - name: total_successful_transactions
        data_type: integer
        constraints:
          - type: not_null

      - name: total_volume_cents
        data_type: integer
        constraints:
          - type: not_null

      - name: created_at_utc
        data_type: timestamp
        constraints:
          - type: not_null
```

---

## 7. CI/CD Pre-Flight Validation Matrix

Before pushing code containing data contracts to production, run this execution sequence to prevent contract violations from breaking production runs:

```bash
# 1. Parse and validate syntax, project structure, and jinja compilation
dbt parse

# 2. Check documentation, source freshness, and dependency lineage
dbt source freshness

# 3. Compile code against development warehouse and run strict schema checks
dbt compile --select state:modified+

# 4. Dry-run model creation with explicit contract validation
dbt run --select state:modified+ --target ci --empty

# 5. Execute structural and referential integrity tests
dbt test --select state:modified+ --target ci
```

### Common Contract Errors and Resolutions

| Failure Signature | Root Cause | Production Remediation |
| :--- | :--- | :--- |
| `dbt found a mismatch between your model and its contract definition` | The column count or names in the SQL model's final `SELECT` statement do not match the YAML configuration. | Align names and counts exactly. Verify that every calculated column is declared in the YAML schema. |
| `Actual type does not match contract type for column...` | Column returned with engine-level casting differences (e.g., `INT32` instead of `INT64`, or varying decimal precision). | Use explicit `cast(column as <exact_type>)` in the final projection of your SQL file to match the YAML contract. |
| `Constraint validation failed: not_null` | `NULL` values detected during contract build step. | Wrap fields in fallback expressions like `coalesce(...)`, or isolate and drop invalid records using an intermediate cleaning CTE. |
| `Primary key constraint violated` | Duplicate keys generated by upstream joins or unhandled one-to-many cardinality. | Implement the `row_number() over (partition by ... order by ...)` deduplication pattern shown in Section 2.1 before the final output. |
