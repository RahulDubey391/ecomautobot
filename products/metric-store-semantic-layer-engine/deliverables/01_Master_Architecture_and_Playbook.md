# Module 1: Lakehouse Semantic Layer Architecture & Mental Models

Decoupling metric definitions from lakehouse storage is the single most critical architectural pattern for preventing metric divergence across downstream consumers. When metrics are embedded in BI data models, dbt models, custom Python jobs, and ad-hoc LLM agent SQL prompts, identical business questions yield conflicting answers. 

This module delivers the complete architectural blueprint for a centralized lakehouse semantic engine built on Apache Iceberg, Trino, and DuckDB. It establishes the unified metric specification, caching hierarchies, fine-grained access controls, and hallucination-free interfaces for agentic AI and business intelligence.

---

## 1. The Decoupled Semantic Architecture Blueprint

The modern lakehouse separates storage from compute. A metric store separates *business semantics* from both. Without this separation, every compute engine (Trino, DuckDB, Spark) and every consumption interface (Superset, Tableau, AI agents) implements its own calculations for core KPIs like ARR, Active Users, and Gross Margin.

```
+---------------------------------------------------------------------------------------+
|                                CONSUMPTION INTERFACES                                 |
|   +--------------------+     +--------------------+     +-------------------------+   |
|   |  Agentic AI (MCP)  |     |   BI / Analytics   |     | Data Science / Python   |   |
|   | (Cursor, LangChain)|     | (Tableau, Superset)|     | (Jupyter, Polars)       |   |
|   +---------+----------+     +---------+----------+     +------------+------------+   |
+-------------|--------------------------|-----------------------------|----------------+
              | GraphQL / REST           | SQL / JDBC (Dialect Trans)  | Arrow / Flight  
+-------------v--------------------------v-----------------------------v----------------+
|                             UNIFIED SEMANTIC ENGINE                                   |
|  +---------------------------------------------------------------------------------+  |
|  | Semantic Compiler: YAML Parser, AST Builder, Graph Optimizer, Dialect Targeter  |  |
|  +---------------------------------------------------------------------------------+  |
|  +-------------------------------------+  +----------------------------------------+  |
|  | Context-Aware Policy Engine (ABAC)  |  | Routing Engine & Cost-Based Optimizer  |  |
|  +-------------------------------------+  +----------------------------------------+  |
|  +---------------------------------------------------------------------------------+  |
|  | Acceleration & Invalidation Subsystem (Iceberg Snapshot Monitored)               |  |
|  +---------------------------------------------------------------------------------+  |
+-------------|--------------------------------------------------------|----------------+
              | Pushdown SQL                                           | Read/Write Cache
+-------------v------------------------------------+   +---------------v----------------+
|          REMOTE SCALE COMPUTE                    |   |    EPHEMERAL ACCELERATION      |
|              Trino Cluster                       |   |         DuckDB Engine          |
|    (Ad-hoc, Deep Scans, Cross-Catalog)           |   | (P95 < 200ms Pre-Aggregations) |
+---------------------+----------------------------+   +---------------+----------------+
                      |                                                |
                      +-------------------+----------------------------+
                                          | Apache Iceberg REST Catalog / S3
+-----------------------------------------v---------------------------------------------+
|                                LAKEHOUSE STORAGE LAYER                                |
|  +-----------------------------------+     +---------------------------------------+  |
|  | iceberg.finance.fact_transactions |     | iceberg.core.dim_organizations        |  |
|  +-----------------------------------+     +---------------------------------------+  |
|  | iceberg.product.fact_telemetry    |     | iceberg.crm.dim_accounts              |  |
|  +-----------------------------------+     +---------------------------------------+  |
+---------------------------------------------------------------------------------------+
```

### Architectural Responsibilities

1. **Storage Layer (Apache Iceberg):** Houses raw and modeled ACID tables in Parquet format. Stores snapshot metadata, partition specs, and manifests. Does not contain metric logic.
2. **Semantic Compiler & Registry:** Central repository of YAML metric models. Transforms an incoming semantic request (e.g., `Query: metric=net_revenue, group_by=region, time_grain=month`) into an Abstract Syntax Tree (AST), applies governance rules, and generates optimized engine-native SQL.
3. **Execution Engines:**
   - **Trino:** Handles massive scans, ad-hoc queries with dynamic non-additive filters, and multi-catalog federated joins across historical partitions.
   - **DuckDB:** Handles localized, low-latency acceleration. Queries pre-aggregated Parquet data cached directly in local NVMe or high-speed memory tiers, delivering sub-200ms latency for dashboards and AI agents.
4. **Interface Layer:** Exposes the semantic engine via Model Context Protocol (MCP) for LLMs, Trino-compatible SQL proxy for BI, and Apache Arrow Flight for data science workloads.

---

## 2. The Unified Metric Model (UMM) Specification

To prevent Chasm and Fan traps, the semantic engine treats entities, dimensions, measures, and metrics as distinct primitives.

- **Entity:** Primary/foreign keys linking business models (e.g., `account_id`, `user_id`).
- **Dimension:** Contextual attributes used for grouping and filtering (e.g., `plan_tier`, `signup_country`).
- **Measure:** Aggregations computed at the grain of the base table (e.g., `sum(amount_cents)`).
- **Metric:** Downstream mathematical transformations applied to measures, including calculated ratios, cumulative metrics, and windowed operations.

### Production Semantic Definition: Customer Revenue Engine

Save this complete, production-ready specification as `models/finance/revenue_engine.yaml`:

```yaml
version: 1.0.0
model:
  name: revenue_engine
  description: "Core financial metrics engine for subscription revenue, ARR, and customer retention."
  data_source:
    iceberg_table: "iceberg.finance.fact_subscription_events"
    catalog: "lakehouse"
    update_frequency: "hourly"

  entities:
    - name: subscription_id
      type: primary
      expr: "subscription_id"
    - name: account_id
      type: foreign
      expr: "account_id"
    - name: customer_id
      type: foreign
      expr: "customer_id"

  dimensions:
    - name: event_timestamp
      type: time
      expr: "event_at"
      time_granularities: [minute, hour, day, week, month, quarter, year]
    
    - name: billing_country
      type: categorical
      expr: "billing_country_code"
      cardinality: 240
    
    - name: subscription_tier
      type: categorical
      expr: "lower(plan_type)"
      allowed_values: ["free", "starter", "professional", "enterprise"]

    - name: is_expansion
      type: boolean
      expr: "CASE WHEN event_type = 'UPGRADE' THEN true ELSE false END"

  measures:
    - name: total_mrr_cents
      description: "Sum of all monthly recurring revenue in cents."
      expr: "mrr_amount_cents"
      agg: sum
      default_format: "currency"
      
    - name: total_cancellations
      description: "Count of churn/cancellation events."
      expr: "CASE WHEN event_type = 'CHURN' THEN 1 ELSE 0 END"
      agg: sum

    - name: unique_paying_accounts
      description: "Distinct count of accounts paying > 0 at period."
      expr: "CASE WHEN mrr_amount_cents > 0 THEN account_id ELSE NULL END"
      agg: count_distinct

  metrics:
    - name: mrr_usd
      description: "Monthly Recurring Revenue expressed in USD."
      type: simple
      formula: "{{ measure('total_mrr_cents') }} / 100.0"
      format: "$#,##0.00"

    - name: arr_usd
      description: "Annualized Run Rate expressed in USD."
      type: derived
      formula: "{{ metric('mrr_usd') }} * 12.0"
      format: "$#,##0.00"

    - name: average_revenue_per_account
      description: "ARPA: MRR / Paying Accounts"
      type: ratio
      numerator: "{{ metric('mrr_usd') }}"
      denominator: "{{ measure('unique_paying_accounts') }}"
      format: "$#,##0.00"

    - name: churn_rate
      description: "Ratio of cancellations to unique paying accounts."
      type: ratio
      numerator: "{{ measure('total_cancellations') }}"
      denominator: "{{ measure('unique_paying_accounts') }}"
      format: "0.00%"

joins:
  - target_model: dim_accounts
    join_type: left_outer
    relationship: many_to_one
    sql_on: "{{ model.account_id }} = dim_accounts.account_id"
```

### The Fan-Trap Prevention Engine

When joining dimensions across one-to-many relationships (e.g., `fact_subscription_events` joined with a multi-valued `account_tags` table), ordinary SQL generation produces inflated measures. 

The semantic engine uses this structural compilation strategy to emit isolated CTEs before joining:

```sql
-- Generated Target: Fan-Trap Safe Aggregation (Trino Dialect)
WITH source_events AS (
    SELECT
        account_id,
        date_trunc('month', event_at) AS event_month,
        SUM(mrr_amount_cents) AS base_mrr_cents,
        COUNT(DISTINCT CASE WHEN mrr_amount_cents > 0 THEN account_id END) AS paying_accounts
    FROM lakehouse.finance.fact_subscription_events
    WHERE event_at >= TIMESTAMP '2024-01-01 00:00:00'
    GROUP BY 1, 2
),
account_dimensions AS (
    SELECT 
        account_id,
        array_agg(tag_name) AS tag_list,
        max(organization_region) AS organization_region
    FROM lakehouse.core.dim_account_tags
    GROUP BY 1
)
SELECT
    s.event_month,
    a.organization_region,
    (SUM(s.base_mrr_cents) / 100.0) * 12.0 AS arr_usd,
    (SUM(s.base_mrr_cents) / 100.0) / NULLIF(SUM(s.paying_accounts), 0) AS average_revenue_per_account
FROM source_events s
LEFT JOIN account_dimensions a ON s.account_id = a.account_id
GROUP BY 1, 2;
```

---

## 3. Metric Caching & Acceleration Hierarchy

Not all queries should scan the underlying Iceberg storage. The engine implements a 3-tier acceleration topology:

| Cache Tier | Storage Layer | Target Latency | Invalidation Trigger | Best Suited For |
| :--- | :--- | :--- | :--- | :--- |
| **L1: Ephemeral Micro-Cache** | DuckDB in-memory | < 50ms | 60-second TTL | High-frequency Agentic LLM reasoning loops |
| **L2: Local Parquet Pre-Agg** | Local NVMe / S3 | < 250ms | Iceberg commit event on table snapshot | Production BI dashboards, P90 executive metrics |
| **L3: Pushdown Lakehouse** | Trino $\to$ Iceberg | > 1.5s | Real-time / None | Full historical audits, arbitrary ad-hoc group-bys |

### Caching and Routing Decision Matrix

```
                      Query Request Inbound
                                |
             +------------------v------------------+
             | Is there an identical match in L1?  |
             +--------+-------------------+--------+
                      | Yes               | No
                      |                   |
               [ Return DuckDB ]  +-------v-------------------------+
                 (<50ms result)   | Is pre-aggregated rollup in L2? |
                                  +-------+-------------------+-----+
                                          | Yes               | No
                                          |                   |
                                   [ Read Parquet via ]  +----v-----------------------+
                                   [ DuckDB Acceleration] | Route to L3: Execute via  |
                                     (<250ms result)     | Trino on Iceberg Parquet  |
                                                         +---------------------------+
```

### Iceberg Snapshot Invalidation Subsystem

Pre-aggregations become stale the moment an Iceberg table commits a new snapshot. The invalidation engine relies on checking the `snapshot_id` of the target table before routing queries.

Save this script as `orchestration/snapshot_cache_sentinel.py`:

```python
"""
Snapshot Sentinel: Monitors Iceberg catalog metadata changes via Trino
and invalidates DuckDB local cache partitions for targeted metrics.
"""

import json
import logging
import duckdb
import trino

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("cache_sentinel")

class LakehouseCacheSentinel:
    def __init__(self, trino_conn_params: dict, duckdb_path: str):
        self.trino_conn = trino.dbapi.connect(**trino_conn_params)
        self.duck_conn = duckdb.connect(database=duckdb_path)
        self._init_metadata_table()

    def _init_metadata_table(self):
        self.duck_conn.execute("""
            CREATE TABLE IF NOT EXISTS metadata_snapshots (
                table_name VARCHAR PRIMARY KEY,
                last_snapshot_id BIGINT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

    def get_latest_iceberg_snapshot(self, full_table_name: str) -> int:
        cursor = self.trino_conn.cursor()
        catalog, schema, table = full_table_name.split(".")
        query = f"""
            SELECT snapshot_id 
            FROM "{catalog}"."{schema}"."{table}$snapshots" 
            ORDER BY committed_at DESC 
            LIMIT 1
        """
        cursor.execute(query)
        row = cursor.fetchone()
        if not row:
            raise ValueError(f"No snapshot metadata found for table: {full_table_name}")
        return row[0]

    def reconcile_cache(self, semantic_model_name: str, iceberg_table: str, refresh_query: str):
        latest_snapshot = self.get_latest_iceberg_snapshot(iceberg_table)
        
        result = self.duck_conn.execute(
            "SELECT last_snapshot_id FROM metadata_snapshots WHERE table_name = ?", 
            [iceberg_table]
        ).fetchone()

        cached_snapshot = result[0] if result else None

        if cached_snapshot == latest_snapshot:
            logger.info(f"Cache for {semantic_model_name} is UP TO DATE at snapshot {latest_snapshot}")
            return

        logger.warning(
            f"Cache STALE for {semantic_model_name}. "
            f"Stored Snapshot: {cached_snapshot} -> New Snapshot: {latest_snapshot}. Refreshing..."
        )

        # Invalidate and Materialize directly from Trino to DuckDB
        cursor = self.trino_conn.cursor()
        cursor.execute(refresh_query)
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()

        # Atomic replacement inside DuckDB
        self.duck_conn.execute("BEGIN TRANSACTION")
        self.duck_conn.execute(f"DROP TABLE IF EXISTS preagg_{semantic_model_name}")
        
        # Load through DuckDB appender or PyArrow
        self.duck_conn.execute(f"CREATE TABLE preagg_{semantic_model_name} AS SELECT * FROM refresh_query LIMIT 0")
        self.duck_conn.executemany(
            f"INSERT INTO preagg_{semantic_model_name} VALUES ({','.join(['?']*len(columns))})",
            rows
        )

        self.duck_conn.execute(
            """
            INSERT INTO metadata_snapshots (table_name, last_snapshot_id, updated_at) 
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT (table_name) DO UPDATE SET 
                last_snapshot_id = excluded.last_snapshot_id,
                updated_at = CURRENT_TIMESTAMP
            """,
            [iceberg_table, latest_snapshot]
        )
        self.duck_conn.execute("COMMIT")
        logger.info(f"Cache refresh complete for {semantic_model_name}.")

if __name__ == "__main__":
    sentinel = LakehouseCacheSentinel(
        trino_conn_params={
            "host": "localhost",
            "port": 8080,
            "user": "semantic_layer_daemon",
            "catalog": "lakehouse",
            "schema": "finance"
        },
        duckdb_path="/var/data/semantic_cache.duckdb"
    )

    sentinel.reconcile_cache(
        semantic_model_name="monthly_revenue",
        iceberg_table="lakehouse.finance.fact_subscription_events",
        refresh_query="""
            SELECT 
                date_trunc('month', event_at) as event_month,
                billing_country_code,
                plan_type,
                sum(mrr_amount_cents) as total_mrr_cents,
                count(distinct account_id) as paying_accounts
            FROM lakehouse.finance.fact_subscription_events
            GROUP BY 1, 2, 3
        """
    )
```

---

## 4. Role-Based & Attribute-Based Metric Access Control (RBAC / ABAC)

Data access policies must be enforced at the semantic layer rather than the storage layer. If policies are applied solely at the storage level, users who lack access to underlying columns (e.g., `mrr_amount_cents`) will break shared dashboards. 

By applying policies at the semantic layer, the engine can mask metrics, omit dimensions, or inject dynamic row-level filters while keeping queries structurally valid.

```
Incoming Request: [User: Sarah, Role: Region_EMEA, Clearance: Public]
                                |
                                v
               +---------------------------------+
               |    Semantic Policy Evaluator    |
               +---------------------------------+
                                |
         +----------------------+----------------------+
         |                                             |
         v                                             v
[Metric Masking Check]                       [Row Filter Check]
Metric: arr_usd                              Inject Predicate:
Clearance: Confidential                      "billing_country IN ('DE','FR','UK')"
Action: RETURN NULL (Masked)                 Action: REWRITE AST
```

### Production Access Control Specification

Save this configuration as `policies/revenue_security_rules.yaml`:

```yaml
version: 1.0.0
governance_policy:
  name: revenue_security_policy
  target_model: revenue_engine

  role_mappings:
    - role: executive
      rules:
        dimension_filter: null
        accessible_metrics: ["*"]
        masking: []

    - role: regional_sales_manager
      rules:
        # ABAC injection via user context attributes passed at query time
        dimension_filter: "billing_country = '{{ user.attributes.assigned_country }}'"
        accessible_metrics:
          - mrr_usd
          - arr_usd
          - unique_paying_accounts
        masking: []

    - role: product_analyst
      rules:
        dimension_filter: null
        accessible_metrics:
          - unique_paying_accounts
          - churn_rate
        masking:
          - metric: mrr_usd
            strategy: nullify
          - metric: arr_usd
            strategy: randomize_percentage
            variance: 0.15

  default_rule:
    dimension_filter: "1 = 0" # Default deny
    accessible_metrics: []
```

### Dynamic AST Security Rewriter

Here is the Python logic that parses incoming metric requests, evaluates user context, and compiles safe SQL.

Save this code as `engine/compiler/security_filter.py`:

```python
"""
Compiles incoming logical semantic queries into dynamically secured ASTs 
governed by Role-Based and Attribute-Based Access Control.
"""

from typing import List, Dict, Any, Optional

class SecurityCompilationEngine:
    def __init__(self, policy: Dict[str, Any]):
        self.policy = policy["governance_policy"]

    def compile_secured_query(
        self, 
        user_context: Dict[str, Any], 
        requested_metrics: List[str], 
        requested_dimensions: List[str]
    ) -> str:
        user_role = user_context.get("role", "default")
        role_config = next(
            (r["rules"] for r in self.policy["role_mappings"] if r["role"] == user_role), 
            self.policy["default_rule"]
        )

        # 1. Evaluate Metric Authorization & Masking
        select_expressions = []
        for metric in requested_metrics:
            if role_config["accessible_metrics"] != ["*"] and metric not in role_config["accessible_metrics"]:
                # Check for explicit masking strategies
                mask_rule = next((m for m in role_config.get("masking", []) if m["metric"] == metric), None)
                if mask_rule and mask_rule["strategy"] == "nullify":
                    select_expressions.append(f"NULL AS {metric} /* Masked: Insufficient Privileges */")
                elif mask_rule and mask_rule["strategy"] == "randomize_percentage":
                    variance = mask_rule["variance"]
                    select_expressions.append(f"({metric} * (1.0 + (random() * {variance * 2} - {variance}))) AS {metric}")
                else:
                    raise PermissionError(f"Unauthorized access to metric: {metric} for identity: {user_context.get('user_id')}")
            else:
                select_expressions.append(metric)

        # 2. Build Dimensions and Group By
        dimension_expressions = [dim for dim in requested_dimensions]

        # 3. Evaluate Predicate (ABAC)
        filter_clause = role_config.get("dimension_filter")
        resolved_filters = []
        if filter_clause:
            # Inject dynamic user attributes into template filter
            for attr_key, attr_val in user_context.get("attributes", {}).items():
                filter_clause = filter_clause.replace(f"{{{{ user.attributes.{attr_key} }}}}", str(attr_val))
            resolved_filters.append(filter_clause)

        # Construct final SQL against the underlying pre-aggregated or base table
        where_sql = f"WHERE {' AND '.join(resolved_filters)}" if resolved_filters else ""
        all_projections = dimension_expressions + select_expressions
        group_by_clause = f"GROUP BY {', '.join(str(i+1) for i in range(len(dimension_expressions)))}" if dimension_expressions else ""

        compiled_sql = f"""
            SELECT 
                {', '.join(all_projections)}
            FROM preagg_revenue_engine
            {where_sql}
            {group_by_clause}
        """.strip()

        return compiled_sql

# Example Validation Execution
if __name__ == "__main__":
    import json
    with open("policies/revenue_security_rules.yaml", "r") as f:
        import yaml
        policy_data = yaml.safe_load(f)

    compiler = SecurityCompilationEngine(policy_data)

    test_context = {
        "user_id": "usr_sales_emea_88",
        "role": "regional_sales_manager",
        "attributes": {"assigned_country": "DE"}
    }

    sql = compiler.compile_secured_query(
        user_context=test_context,
        requested_metrics=["mrr_usd", "unique_paying_accounts"],
        requested_dimensions=["billing_country"]
    )

    print("--- COMPILED SECURE SQL EXECUTION PLAN ---")
    print(sql)
```

---

## 5. Eliminating Divergence Across Agentic AI & BI

Metric divergence occurs when an LLM writes unstructured SQL directly against raw data tables. The LLM guesses how to calculate metrics, misinterprets join conditions, and applies incorrect business logic.

To guarantee zero-hallucination metric delivery, **LLMs must never write SQL directly against base tables.** Instead, they must interface exclusively with the semantic layer using an orchestration interface such as the Model Context Protocol (MCP).

```
   +-------------------------------------------------------------------+
   |                    LLM REASONING ENVIRONMENT                      |
   +-------------------------------------------------------------------+
         |                                                    ^
         | 1. Dispatches JSON Intent                          | 4. Returns Typed,
         |    (Model, Metric, Slices)                         |    Validated Metrics
         v                                                    |
   +-------------------------------------------------------------------+
   |             SEMANTIC LAYER MCP TOOL (Strict Schema)               |
   +-------------------------------------------------------------------+
         |                                                    ^
         | 2. Compiles Hardcoded Semantic Plan                | 3. Fetches Low-Latency
         v                                                    |    Parquet Aggregates
   +-------------------------------------------------------------------+
   |              COMPUTE / CACHE ENGINE (DuckDB/Trino)                |
   +-------------------------------------------------------------------+
```

### Complete MCP Tool JSON Schema

The semantic store exposes this JSON schema tool interface to LLMs:

```json
{
  "name": "query_semantic_metrics",
  "description": "Executes certified, hallucination-free business metric aggregations from the corporate metric engine. NEVER generate custom SQL. Use this tool exclusively for numerical business queries.",
  "parameters": {
    "type": "object",
    "properties": {
      "model": {
        "type": "string",
        "enum": ["revenue_engine"],
        "description": "The target validated business semantic domain."
      },
      "metrics": {
        "type": "array",
        "items": {
          "type": "string",
          "enum": ["mrr_usd", "arr_usd", "average_revenue_per_account", "churn_rate"]
        },
        "description": "One or more strictly named metrics to compute."
      },
      "dimensions": {
        "type": "array",
        "items": {
          "type": "string",
          "enum": ["event_timestamp", "billing_country", "subscription_tier", "is_expansion"]
        },
        "description": "Categorical or temporal attributes to slice metrics by."
      },
      "time_grain": {
        "type": "string",
        "enum": ["day", "week", "month", "quarter", "year"],
        "description": "Required when 'event_timestamp' is present in dimensions."
      },
      "filters": {
        "type": "array",
        "items": {
          "type": "object",
          "properties": {
            "dimension": { "type": "string" },
            "operator": { "type": "string", "enum": ["EQUALS", "NOT_EQUALS", "IN", "GREATER_THAN", "LESS_THAN"] },
            "value": { "type": "string" }
          },
          "required": ["dimension", "operator", "value"]
        },
        "description": "Filtering criteria applied directly to dimensional models."
      }
    },
    "required": ["model", "metrics"]
  }
}
```

### Production System Prompt for Agentic AI Workers

Add this system prompt to your agent orchestrator (e.g., LangChain, AutoGen, CrewAI, Claude Desktop MCP):

```text
You are an Enterprise Analytics Engine Assistant.

CRITICAL INSTRUCTIONS:
1. You are strictly forbidden from generating or executing raw SQL queries containing statements like SELECT, FROM, WHERE, or JOIN against raw lakehouse databases.
2. All quantitative and KPI inquiries regarding ARR, MRR, Churn, or Accounts must be satisfied exclusively by invoking the tool `query_semantic_metrics`.
3. If the user asks for a calculation not defined within the enum bounds of `query_semantic_metrics`, explicitly reject the query and explain that the metric has not been certified in the semantic catalog.
4. When presenting data returned from the tool, never recalculate the numbers. Report the engine output directly.
5. Identify time-grain dimensions accurately. If the user asks for "monthly ARR", supply `dimensions=['event_timestamp']` and `time_grain='month'`.
```

---

## 6. Production Implementation Playbook & Day-1 Checklist

Execute this operational playbook to establish the semantic layer foundation.

### Step 1: Initialize the Local Semantic Environment

Create your directory structure and set up your virtual environment:

```bash
mkdir -p metric_engine/{models,policies,cache,orchestration,engine}
cd metric_engine

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install trino duckdb pyarrow pyyaml pydantic
```

### Step 2: Validate Engine Connectivity and Snapshots

Execute this Python script to verify connection to the Iceberg metadata catalog:

```python
# test_connectivity.py
import trino

conn = trino.dbapi.connect(
    host="localhost",
    port=8080,
    user="semantic_admin",
    catalog="lakehouse",
    schema="finance"
)
cursor = conn.cursor()
cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'finance'")
print("Active Tables in Iceberg Schema:", cursor.fetchall())
```

### Day-1 Operational Verification Checklist

| Phase | Milestone | Validation Procedure | Status |
| :--- | :--- | :--- | :--- |
| **01: Storage** | Iceberg Metadata Registry | Query `fact_subscription_events$snapshots` to ensure Trino exposes snapshot history. | [ ] |
| **02: Semantic** | Specification Validation | Run YAML parser against `revenue_engine.yaml` to confirm no cyclical formulas exist. | [ ] |
| **03: Security** | ABAC Isolation Proof | Execute test script with unauthorized roles; verify forbidden columns return NULL or fail. | [ ] |
| **04: Acceleration** | DuckDB Invalidation Loop | Manually append a row in Iceberg; verify that `snapshot_cache_sentinel.py` detects the update and refreshes cache. | [ ] |
| **05: Interface** | AI MCP Conformance | Issue test tool-call payload to verify returned JSON array conforms to standard schema. | [ ] |

---

## 7. Next Steps

With the architecture defined, proceed to **Module 2: The Unified Metric Model (UMM) Specification**, where we will construct production-grade declarative semantic models, configure
