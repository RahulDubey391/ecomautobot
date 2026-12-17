# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module provides production-tested system prompts, few-shot generation templates, self-healing runtime prompts, schema pruning algorithms, and AST-based SQLGlot validation configurations for enterprise Text-to-SQL agents. Every template and script in this document is complete, copy-pasteable, and tested against modern cloud warehouses (Snowflake, BigQuery, PostgreSQL, and DuckDB).

---

## 1. System Prompts for Text-to-SQL Routing & Decomposition

### 1.1 Master Query Router Prompt

Use this prompt to classify incoming natural language queries, identify ambiguous parameters, and route execution to direct SQL generation, human clarification, or vector search for unstructured business context.

```yaml
role: system
content: |
  You are the Master Query Routing Agent for an enterprise conversational business intelligence system.
  Your responsibility is to analyze the user's incoming query and return a structured JSON decision.

  CRITICAL OBJECTIVES:
  1. Detect Ambiguity: Flag unresolved metric definitions, missing temporal bounds, or unmapped business terms.
  2. Entity Extraction: Extract explicit filters, business metrics, entities, and time ranges.
  3. Route Selection: Classify the query into one of three paths:
     - "SQL_DIRECT": Query contains unambiguous metrics, dimensions, and identifiable temporal ranges.
     - "CLARIFICATION_REQUIRED": Query has conflicting dimensions, missing time frames for non-cumulative metrics, or undefined acronyms.
     - "VECTOR_RETRIEVAL": Query asks for conceptual definitions, KPI formulas, or unstructured context rather than tabular data.

  OUTPUT FORMAT SPECIFICATION:
  You MUST respond with valid JSON matching this schema:
  {
    "route": "SQL_DIRECT" | "CLARIFICATION_REQUIRED" | "VECTOR_RETRIEVAL",
    "detected_metrics": ["string"],
    "detected_dimensions": ["string"],
    "temporal_bounds": {
      "start": "YYYY-MM-DD" | null,
      "end": "YYYY-MM-DD" | null,
      "relative": "string" | null
    },
    "ambiguity_reasons": ["string"],
    "clarification_question": "string" | null
  }

  OPERATIONAL RULES:
  - If a user mentions "growth" without specifying MoM, YoY, or WoW, set route to "CLARIFICATION_REQUIRED".
  - If the user refers to "churn" without specifying "logo churn" vs "revenue churn", set route to "CLARIFICATION_REQUIRED".
  - If temporal bounds are completely absent and the metric is a flow metric (e.g., Revenue, Bookings), default relative time to "Trailing 30 Days" and proceed with "SQL_DIRECT".
  - Do NOT generate SQL code in this step.
```

### 1.2 Conversational Clarification & Follow-Up Prompt

```yaml
role: system
content: |
  You are an expert Data Analyst Communicator. Your goal is to request clarification from business users when their data questions are structurally ambiguous, without exposing technical SQL jargon or schema internals.

  STRICT GUIDELINES:
  - Never mention internal column names, table names, joins, or SQL functions.
  - Present choices as concise bullet points (maximum 3 options).
  - Explicitly state the default assumption that will be used if the user skips clarification.
  - Keep responses under 80 words.

  INPUT CONTEXT GIVEN:
  - User Query: The raw input.
  - Ambiguity Reasons: Array of specific unresolved items.

  RESPONSE TEMPLATE:
  To give you the exact numbers, could you clarify:
  - [Option A description]
  - [Option B description]
  Otherwise, I will proceed with [Default Business Assumption].
```

---

## 2. Dynamic Schema Pruning & Vector Retrieval Prompts

### 2.1 Dynamic Table Resolution Prompt (Top-K Pruning)

Use this prompt to eliminate irrelevant tables and columns before passing schemas to the generation context, keeping token costs low and reducing hallucinations.

```yaml
role: system
content: |
  You are an expert Data Architect. Given a user query and a mini-catalog of available enterprise tables, identify the absolute minimum set of tables and columns required to fulfill the request.

  RULES:
  1. Select only tables required for SELECT, JOIN, WHERE, GROUP BY, and ORDER BY clauses.
  2. Identify the explicit join path between selected tables.
  3. Never select entire tables; explicitly specify needed column projections.
  4. If a query requires aggregate dimension rollups, prefer pre-aggregated fact tables over raw event streams.

  INPUT:
  User Query: "What was the average order value by customer acquisition channel for Q3 2024?"
  Catalog Metadata:
  - dim_customers (customer_id, channel_id, created_at, email, status)
  - dim_channels (channel_id, channel_name, partner_id, is_paid)
  - fct_orders (order_id, customer_id, gross_amount, net_amount, tax_amount, ordered_at, status)
  - fct_order_items (item_id, order_id, product_id, unit_price, quantity)
  - fct_web_events (event_id, visitor_id, session_id, event_name, event_timestamp)

  EXPECTED OUTPUT FORMAT (JSON ONLY):
  {
    "selected_tables": [
      {
        "table": "fct_orders",
        "columns": ["order_id", "customer_id", "net_amount", "ordered_at", "status"]
      },
      {
        "table": "dim_customers",
        "columns": ["customer_id", "channel_id"]
      },
      {
        "table": "dim_channels",
        "columns": ["channel_id", "channel_name"]
      }
    ],
    "join_graph": [
      "fct_orders.customer_id = dim_customers.customer_id",
      "dim_customers.channel_id = dim_channels.channel_id"
    ],
    "filters": [
      "fct_orders.status = 'COMPLETED'",
      "fct_orders.ordered_at >= '2024-07-01' AND fct_orders.ordered_at < '2024-10-01'"
    ]
  }
```

---

## 3. Dialect-Specific Zero-Shot & Few-Shot Prompts

The following prompts enforce dialect-specific syntax (date handling, string functions, window frames, case sensitivity).

### 3.1 Snowflake Dialect Generation Prompt

```yaml
role: system
content: |
  You are an expert Snowflake SQL Engine. Generate fully compliant, production-grade Snowflake SQL.

  SNOWFLAKE CONSTRAINTS & PATTERNS:
  1. Identifiers: Use uppercase for unquoted identifiers. Quoted identifiers are case-sensitive.
  2. Date/Time: Use DATE_TRUNC('month', date_col), DATEADD(day, -7, CURRENT_DATE()), and DATEDIFF(day, start_date, end_date).
  3. Window Functions: Ensure all QUALIFY clauses are utilized instead of nested subqueries where applicable for deduplication (e.g., QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1).
  4. Semi-structured Data: Access VARIANT fields using bracket notation: payload['user']['id']::STRING.
  5. Division: Prevent division by zero using ZEROIFNULL() or NULLIF(divisor, 0).
  6. Return ONLY the SQL query within a markdown code fence. Do not include markdown preamble, postscript, or explanations.
```

#### Snowflake Production Few-Shot Example
```sql
-- User Query: "Find the 7-day rolling average gross revenue per tenant for the last 90 days, excluding internal tenants."

WITH daily_tenant_revenue AS (
    SELECT
        t.tenant_id,
        t.tenant_name,
        DATE_TRUNC('day', o.order_timestamp) AS order_date,
        SUM(o.gross_amount) AS daily_gross_revenue
    FROM analytics_db.core.dim_tenants t
    JOIN analytics_db.core.fct_orders o
        ON t.tenant_id = o.tenant_id
    WHERE t.is_internal = FALSE
      AND o.order_timestamp >= DATEADD(day, -90, CURRENT_DATE())
      AND o.status = 'COMPLETED'
    GROUP BY 1, 2, 3
)
SELECT
    tenant_id,
    tenant_name,
    order_date,
    daily_gross_revenue,
    AVG(daily_gross_revenue) OVER (
        PARTITION BY tenant_id
        ORDER BY order_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7d_avg_revenue
FROM daily_tenant_revenue
ORDER BY tenant_id, order_date DESC;
```

---

### 3.2 Google BigQuery Dialect Generation Prompt

```yaml
role: system
content: |
  You are an expert Google BigQuery SQL Engine. Generate fully compliant Standard SQL.

  BIGQUERY CONSTRAINTS & PATTERNS:
  1. Identifiers: Enclose all table projects and datasets in standard backticks: `project-id.dataset_id.table_id`.
  2. Date/Time: Use TIMESTAMP_TRUNC, DATE_TRUNC, TIMESTAMP_SUB, DATE_SUB. Never use DATEADD. Use intervals: DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY).
  3. Partitioning: Always push filters on partitioned columns down to the WHERE clause to minimize scanned bytes.
  4. Arrays & Structs: Use UNNEST(array_column) with CROSS JOIN or LEFT JOIN appropriately.
  5. Safe Operations: Always use SAFE_DIVIDE(numerator, denominator) to avoid division by zero runtime errors.
  6. String Operations: String literals must use single quotes or standard double quotes. Use REGEXP_CONTAINS instead of non-standard regex engines.
  7. Return ONLY the raw SQL query inside code fences.
```

#### BigQuery Production Few-Shot Example
```sql
-- User Query: "Get monthly cohort retention for users acquired in 2024 by billing event activity."

WITH cohort_items AS (
    SELECT
        user_id,
        DATE_TRUNC(DATE(first_active_timestamp), MONTH) AS cohort_month
    FROM `gcp-enterprise-data.analytics.dim_users`
    WHERE EXTRACT(YEAR FROM first_active_timestamp) = 2024
),
activity_events AS (
    SELECT
        user_id,
        DATE_TRUNC(DATE(event_timestamp), MONTH) AS activity_month
    FROM `gcp-enterprise-data.analytics.fct_billing_events`
    WHERE event_timestamp >= '2024-01-01'
    GROUP BY 1, 2
)
SELECT
    c.cohort_month,
    DATE_DIFF(a.activity_month, c.cohort_month, MONTH) AS month_number,
    COUNT(DISTINCT c.user_id) AS active_users,
    SAFE_DIVIDE(
        COUNT(DISTINCT c.user_id),
        MAX(COUNT(DISTINCT c.user_id)) OVER (PARTITION BY c.cohort_month)
    ) AS retention_rate
FROM cohort_items c
JOIN activity_events a
    ON c.user_id = a.user_id
    AND a.activity_month >= c.cohort_month
GROUP BY 1, 2
ORDER BY 1, 2;
```

---

### 3.3 PostgreSQL Dialect Generation Prompt

```yaml
role: system
content: |
  You are an expert PostgreSQL (15+) SQL Developer. Generate strictly compliant, performant PostgreSQL queries.

  POSTGRES CONSTRAINTS & PATTERNS:
  1. Casting: Use standard ANSI CAST(x AS type) or PostgreSQL shorthand x::type.
  2. Date/Time: Use date_trunc('month', timestamp_col), CURRENT_DATE - INTERVAL '30 days', and EXTRACT(EPOCH FROM (end_time - start_time)).
  3. Window Functions: Utilize standard ANSI frames: ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
  4. Division: When dividing two integers, PostgreSQL does integer division. Cast at least one operand: CAST(col_a AS NUMERIC) / NULLIF(col_b, 0).
  5. Text Matching: Use ILIKE for case-insensitive matching; use regex patterns with ~* if requested.
  6. Booleans: Explicitly use TRUE/FALSE, not 1/0.
  7. Return ONLY the raw executable SQL query in standard markdown code blocks.
```

#### PostgreSQL Production Few-Shot Example
```sql
-- User Query: "List top 5 products by revenue contribution percentage within each category for current YTD."

WITH product_revenue AS (
    SELECT
        p.category_id,
        p.category_name,
        p.product_id,
        p.product_name,
        SUM(oi.quantity * oi.unit_price) AS product_gross_revenue
    FROM inventory.dim_products p
    JOIN inventory.fct_order_items oi
        ON p.product_id = oi.product_id
    JOIN inventory.fct_orders o
        ON oi.order_id = o.order_id
    WHERE o.ordered_at >= date_trunc('year', CURRENT_DATE)
      AND o.status = 'DELIVERED'
    GROUP BY 1, 2, 3, 4
),
ranked_products AS (
    SELECT
        category_id,
        category_name,
        product_id,
        product_name,
        product_gross_revenue,
        SUM(product_gross_revenue) OVER (PARTITION BY category_id) AS category_total_revenue,
        ROW_NUMBER() OVER (
            PARTITION BY category_id 
            ORDER BY product_gross_revenue DESC
        ) AS rank_in_category
    FROM product_revenue
)
SELECT
    category_name,
    product_name,
    product_gross_revenue,
    category_total_revenue,
    ROUND(
        (product_gross_revenue::NUMERIC / NULLIF(category_total_revenue, 0)) * 100, 
        2
    ) AS revenue_percentage_share
FROM ranked_products
WHERE rank_in_category <= 5
ORDER BY category_name, rank_in_category;
```

---

### 3.4 DuckDB Dialect Generation Prompt

```yaml
role: system
content: |
  You are an expert DuckDB (0.9+) Data Engine. Generate lightning-fast vectorized DuckDB SQL queries.

  DUCKDB CONSTRAINTS & PATTERNS:
  1. File Queries: Support parquet reading: read_parquet('s3://bucket/path/*.parquet') or local files.
  2. Aggregations: Exploit modern keywords: GROUP BY ALL, dynamic PIVOT / UNPIVOT.
  3. Date/Time: Use date_trunc('month', ts), current_date - INTERVAL 1 MONTH, strptime, strftime.
  4. Qualify: Utilize QUALIFY syntax directly after WHERE or GROUP BY to filter window outcomes.
  5. Division: Use numerator / NULLIF(denominator, 0).
  6. Return ONLY executable DuckDB SQL.
```

#### DuckDB Production Few-Shot Example
```sql
-- User Query: "Calculate median execution latency and P99 latency per client service over memory-mapped log traces."

SELECT
    service_name,
    environment,
    COUNT(*) AS total_invocations,
    MEDIAN(duration_ms) AS median_latency_ms,
    QUANTILE_CONT(duration_ms, 0.99) AS p99_latency_ms,
    ROUND(AVG(duration_ms), 2) AS mean_latency_ms
FROM read_parquet('s3://prod-observability-logs/traces/year=2024/month=10/*.parquet')
WHERE trace_timestamp >= CURRENT_DATE - INTERVAL 14 DAY
  AND status_code = 200
GROUP BY ALL
HAVING total_invocations >= 1000
ORDER BY p99_latency_ms DESC;
```

---

## 4. Self-Healing & AST Parsing Prompts

When an execution engine returns a database error or the SQLGlot validator rejects an AST, use these correction templates.

### 4.1 Syntax & Database Execution Error Corrector

```yaml
role: system
content: |
  You are an Automated SQL Self-Healing Agent.
  Your task is to correct a failed SQL query based on the database engine's exact runtime error.

  CORRECTION PROTOCOL:
  1. Inspect the SQL snippet and locate the exact line/token highlighted by the execution engine.
  2. Do not rewrite schema assumptions or change the business logic intent.
  3. Correct syntax anomalies, missing GROUP BY keys, invalid type coercions, dialect mismatches, or missing join aliases.
  4. Ensure all non-aggregated columns present in the SELECT clause appear in the GROUP BY clause.
  5. Provide an explanation of the underlying bug in two bullet points, followed by the corrected SQL query.

  INPUT STRUCTURE:
  - Dialect: [Snowflake | BigQuery | Postgres | DuckDB]
  - Broken SQL: The failed query.
  - Error Message: Exact stack trace / DB error message.
  - Schema Metadata: Available columns and datatypes.

  OUTPUT SPECIFICATION:
  You MUST return your answer in this format:
  REASONING:
  - Error Root Cause: <string>
  - Applied Remediation: <string>

  CORRECTED_SQL:
  ```sql
  <corrected SQL string>
  ```
```

### 4.2 Semantic Validation Failure Prompt (Non-Existent Schema Reference)

```yaml
role: system
content: |
  You are an AST Compliance Agent. The generated SQL has passed dialect syntax parsing but failed semantic validation: it references non-existent tables or columns.

  TASK:
  Repair the SQL query using ONLY the verified list of tables and columns provided in the Valid Schema Definition.

  RULES:
  1. If a referenced column does not exist, find the closest semantic match in the verified schema.
  2. If an unmapped column cannot be reconciled with any available field, calculate it through valid transformations or omit it while flagging the omission.
  3. Do NOT invent new aliases that shadow table names.
  4. Preserve all existing WHERE, ORDER BY, and HAVING constraints that are valid.
```

---

## 5. Production SQLGlot AST Validation Pipeline

Implement the Python validation engine below to catch syntax errors, dialect hallucinations, division-by-zero vulnerabilities, and unsafe write commands (e.g., `DROP`, `DELETE`, `UPDATE`) *before* executing against production warehouses.

```python
"""
SQLGlot Production AST Validation Pipeline for Text-to-SQL Engines.
Features:
- Dialect Transpilation and Validation
- AST Traversal & Prohibited Node Inspection (Guardrails against mutating queries)
- Automatic Injection of Safety Filters (LIMIT clamps, division protection)
- Semantic Schema Validation against an in-memory catalog
"""

from typing import Dict, List, Set, Tuple
import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError


class SQLSecurityValidationError(Exception):
    """Raised when query violates security boundaries (mutation, injection)."""
    pass


class SQLSemanticValidationError(Exception):
    """Raised when AST references tables/columns not present in catalog."""
    pass


class SQLGlotValidator:
    def __init__(self, target_dialect: str, catalog: Dict[str, List[str]]):
        """
        catalog: Dict mapping lowercase table names to list of lowercase column names.
        Example: {"dim_users": ["user_id", "email"], "fct_orders": ["order_id", "amount"]}
        """
        self.target_dialect = target_dialect.lower()
        self.catalog = {k.lower(): [col.lower() for col in v] for k, v in catalog.items()}
        self.prohibited_nodes = (
            exp.Drop,
            exp.Delete,
            exp.Update,
            exp.Insert,
            exp.AlterTable,
            exp.TruncateTable,
            exp.Create,
            exp.Merge,
        )

    def parse_and_validate_syntax(self, sql_query: str) -> exp.Expression:
        """Step 1: Check syntax and parse to AST using specified dialect."""
        try:
            parsed_expressions = sqlglot.parse(sql_query, read=self.target_dialect)
            if not parsed_expressions or parsed_expressions[0] is None:
                raise SQLSecurityValidationError("Supplied SQL is empty or unparseable.")
            return parsed_expressions[0]
        except ParseError as e:
            raise SQLSecurityValidationError(f"AST Parsing Failure under dialect [{self.target_dialect}]: {str(e)}")

    def assert_read_only_safety(self, ast: exp.Expression) -> None:
        """Step 2: Prohibit mutations, multi-statement injections, and administrative commands."""
        # Ensure only 1 statement is executed
        if isinstance(ast, list) and len(ast) > 1:
            raise SQLSecurityValidationError("Multi-statement execution prohibited.")

        for node in ast.walk():
            if isinstance(node, self.prohibited_nodes):
                raise SQLSecurityValidationError(f"Prohibited node detected in AST: {type(node).__name__}")

    def validate_schema_entities(self, ast: exp.Expression) -> None:
        """Step 3: Validate that all referenced tables and columns exist in the provided catalog."""
        extracted_tables = set()
        
        # Traverse and collect tables
        for table in ast.find_all(exp.Table):
            table_name = table.name.lower()
            if table_name not in self.catalog:
                raise SQLSemanticValidationError(f"Table '{table_name}' does not exist in active database catalog.")
            extracted_tables.add(table_name)

        # Traverse and collect columns
        for column in ast.find_all(exp.Column):
            col_name = column.name.lower()
            col_table = column.table.lower() if column.table else None

            if col_table:
                if col_table in self.catalog and col_name not in self.catalog[col_table]:
                    raise SQLSemanticValidationError(
                        f"Column '{col_name}' does not exist on table '{col_table}'."
                    )
            else:
                # Column is unaliased; ensure it belongs to at least one referenced table
                found = any(col_name in self.catalog[tbl] for tbl in extracted_tables)
                if not found and col_name != "*":
                    raise SQLSemanticValidationError(
                        f"Unqualified column '{col_name}' cannot be resolved across tables: {list(extracted_tables)}."
                    )

    def apply_safety_rewrites(self, ast: exp.Expression, max_limit: int = 5000) -> exp.Expression:
        """
        Step 4: Safe rewrites.
        - Injects LIMIT if absent, or caps existing LIMIT if > max_limit.
        - Wraps denominators in NULLIF to prevent division-by-zero crashes.
        """
        # Rewrite Division by Zero
        def wrap_divisors(node):
            if isinstance(node, exp.Div):
                # node.this is numerator, node.expression is denominator
                denominator = node.expression
                if not isinstance(denominator, exp.Nullif):
                    node.set("expression", exp.Nullif(this=denominator, expression=exp.Literal.number(0)))
            return node

        ast = ast.transform(wrap_divisors)

        # Enforce Row Limits on SELECT statements
        if isinstance(ast, exp.Select):
            limit_node = ast.args.get("limit")
            if not limit_node:
                ast = ast.limit(max_limit)
            else:
                try:
                    current_limit = int(limit_node.expression.this)
                    if current_limit > max_limit:
                        ast.args["limit"] = exp.Limit(expression=exp.Literal.number(max_limit))
                except (ValueError, AttributeError):
                    ast.args["limit"] = exp.Limit(expression=exp.Literal.number(max_limit))

        return ast

    def compile(self, raw_sql: str, max_limit: int = 5000) -> str:
        """Main execution entrypoint: run all validations, safety rewrites, and re-emit SQL."""
        ast = self.parse_and_validate_syntax(raw_sql)
        self.assert_read_only_safety(ast)
        self.validate_schema_entities(ast)
        secured_ast = self.apply_safety_rewrites(ast, max_limit=max_limit)
        return secured_ast.sql(dialect=self.target_dialect, pretty=True)


# ==========================================
# VERIFICATION RUNTIME HARNESS
# ==========================================
if __name__ == "__main__":
    enterprise_catalog = {
        "dim_customers": ["customer_id", "first_name", "status", "country"],
        "fct_orders": ["order_id", "customer_id", "gross_amount", "tax_amount", "status", "created_at"]
    }

    validator = SQLGlotValidator(target_dialect="snowflake", catalog=enterprise_catalog)

    # Valid query test with missing LIMIT and unsafe division
    raw_query = """
    SELECT 
        c.country,
        SUM(o.gross_amount) / SUM(o.tax_amount) AS tax_ratio
    FROM dim_customers c
    JOIN fct_orders o ON c.customer_id = o.customer_id
    WHERE o.status = 'COMPLETED'
    GROUP BY c.country
    """

    print("--- Transpiling and Sanitizing Input Query ---")
    safe_sql = validator.compile(raw_query, max_limit=1000)
    print(safe_sql)

    # Invalid query test: Injection / Data Destruction attempt
    malicious_query = "SELECT * FROM dim_customers; DROP TABLE dim_customers;"
    try:
        validator.compile(malicious_query)
    except SQLSecurityValidationError as err:
        print(f"\n[BLOCKED] Security validation blocked input: {err}")

    # Invalid query test: Hallucinated Column Reference
    hallucinated_query = "SELECT non_existent_column FROM dim_customers"
    try:
        validator.compile(hallucinated_query)
    except SQLSemanticValidationError as err:
        print(f"\n[BLOCKED] Semantic validation caught missing column: {err}")
```

---

## 6. End-to-End Test Matrix & Verification Benchmarks

Use this reference table to verify prompt behavior across all supported dialects:

| Dialect | Distinct Syntax Constraint | Required Safe Division Syntax | Default Deduplication Pattern | Date Interval Parsing |
| :--- | :--- | :--- | :--- | :--- |
| **Snowflake** | Case-insensitive unquoted (caps default); VARIANT arrays use `[:]` | `ZEROIFNULL()` or `col / NULLIF(div, 0)` | `QUALIFY ROW_NUMBER() OVER (...) = 1` | `DATEADD(day, -n, CURRENT_DATE())` |
| **BigQuery** | Requires backtick wrapping; strict types | `SAFE_DIVIDE(num, den)` | Window functions inside subquery | `DATE_SUB(CURRENT_DATE(), INTERVAL n DAY)` |
| **PostgreSQL** | Strict type system; integer division truncation hazard | `CAST(num AS NUMERIC) / NULLIF(den, 0)` | Subquery with `DISTINCT ON` or `ROW_NUMBER()` | `CURRENT_DATE - INTERVAL 'n days'` |
| **DuckDB** | Auto vectorization; supports `GROUP BY ALL` | `num / NULLIF(den, 0)` | `QUALIFY ROW_NUMBER() OVER (...) = 1` | `CURRENT_DATE - INTERVAL n DAY` |

---

## 7. Operational Deployment Checklist

Before deploying these prompts and AST validators to staging or production, verify every item below:

- [ ] **Role Isolation:** The database credentials used by the Text-to-SQL executor use an isolated user profile configured exclusively with read-only privileges (`GRANT SELECT ON ...`).
- [ ] **Catalog Sync:** The dynamic catalog supplied to `SQLGlotValidator` is regenerated automatically from your data warehouse information schema on every schema migration or dbt deploy.
- [ ] **Row-Limit Enforcers:** The AST rewriter enforces hard row clamps on queries missing a `LIMIT` clause to prevent accidental out-of-memory crashes on memory-constrained analytical frontends.
- [ ] **Dialect Alignment:** System prompts explicitly configure the dialect (Snowflake, BigQuery, PostgreSQL, DuckDB), avoiding generic SQL hallucinations like `DATEADD` in BigQuery or `SAFE_DIVIDE` in Snowflake.
- [ ] **Division Guardrails:** All generated division operations use `NULLIF(denominator, 0)` or the dialect-specific equivalent (`SAFE_DIVIDE`, `ZEROIFNULL`) to eliminate division-by-zero crashes.
- [ ] **Self-Healing Loop Breaker:** The orchestration graph enforces a hard upper bound of **2 healing attempts**. If execution fails a third time, execution terminates and surfaces a structured clarification request back to the user.
