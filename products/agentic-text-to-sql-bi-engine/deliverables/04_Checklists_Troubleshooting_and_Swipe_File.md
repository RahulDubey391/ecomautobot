# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module provides production-grade testing harnesses, validation scorecards, hardening scripts, and an exhaustive failure-mode triage directory for deploying an enterprise Text-to-SQL engine. Every script, rubric, configuration, and prompt patch is copy-paste ready for immediate production implementation.

---

## 1. Enterprise Golden Evaluation Harness

To prevent regressions during agent prompt tuning, LLM base model upgrades, or RAG retriever modifications, your CI/CD pipeline must evaluate queries across two distinct metrics: **Execution Accuracy (EX)** and **Valid AST Structural Matching (VAST)**.

### 1.1 Complete Evaluation Runner Script (`eval_harness.py`)

This standalone harness loads a golden test suite, executes predicted versus ground-truth queries against a target database engine (PostgreSQL or SQLite), compares result sets with invariant ordering/precision handling, and emits an automated pass/fail report.

```python
"""
Enterprise Text-to-SQL Evaluation Harness
Tests semantic correctness, Execution Match (EX), and AST validity via sqlglot.
"""

import json
import logging
import math
import sys
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
import psycopg2
from psycopg2.extensions import connection as PgConnection
import sqlglot
from sqlglot import exp

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("EvalHarness")

class GoldenDatasetEvaluator:
    def __init__(self, db_conn: PgConnection, dialect: str = "postgres"):
        self.conn = db_conn
        self.dialect = dialect

    def normalize_value(self, val: Any) -> Any:
        """Normalizes database values for deterministic equality comparison."""
        if val is None:
            return None
        if isinstance(val, (float, Decimal)):
            # Round floats to 4 decimal places to prevent floating point drift across engines
            return round(float(val), 4)
        if isinstance(val, (int, bool)):
            return val
        return str(val).strip().lower()

    def normalize_results(self, rows: List[Tuple[Any, ...]]) -> List[Tuple[Any, ...]]:
        """
        Sorts and normalizes result rows to compare unordered sets correctly,
        handling ties deterministically.
        """
        normalized_rows = []
        for row in rows:
            normalized_rows.append(tuple(self.normalize_value(cell) for cell in row))
        
        # Sort rows based on their string representation to ensure order-agnostic evaluation
        # unless ORDER BY was strictly expected.
        return sorted(normalized_rows, key=lambda x: str(x))

    def execute_query(self, query: str, timeout_ms: int = 5000) -> Tuple[Optional[List[Tuple]], Optional[str]]:
        """Executes a query with strict transaction cancellation and timeouts."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(f"SET statement_timeout = {timeout_ms};")
            cursor.execute(query)
            if cursor.description is None:
                # DDL or non-returning statement
                self.conn.commit()
                return [], None
            results = cursor.fetchall()
            self.conn.commit()
            return results, None
        except Exception as e:
            self.conn.rollback()
            return None, str(e)
        finally:
            cursor.close()

    def compare_ast_equivalence(self, pred_sql: str, gold_sql: str) -> bool:
        """Compares two SQL statements for AST equivalence after removing semantic formatting."""
        try:
            pred_ast = sqlglot.parse_one(pred_sql, read=self.dialect)
            gold_ast = sqlglot.parse_one(gold_sql, read=self.dialect)
            return pred_ast == gold_ast
        except Exception:
            return False

    def evaluate_test_case(self, test_case: Dict[str, Any]) -> Dict[str, Any]:
        test_id = test_case["test_id"]
        question = test_case["question"]
        gold_sql = test_case["gold_sql"]
        pred_sql = test_case["predicted_sql"]
        difficulty = test_case.get("difficulty", "medium")

        report = {
            "test_id": test_id,
            "difficulty": difficulty,
            "ast_match": False,
            "exec_match": False,
            "error": None,
            "gold_rows": 0,
            "pred_rows": 0
        }

        # Step 1: AST Structural Equivalence
        report["ast_match"] = self.compare_ast_equivalence(pred_sql, gold_sql)

        # Step 2: Ground Truth Execution
        gold_res, gold_err = self.execute_query(gold_sql)
        if gold_err:
            report["error"] = f"Gold query failed: {gold_err}"
            return report
        report["gold_rows"] = len(gold_res) if gold_res else 0

        # Step 3: Predicted Query Execution
        pred_res, pred_err = self.execute_query(pred_sql)
        if pred_err:
            report["error"] = f"Predicted query execution error: {pred_err}"
            return report
        report["pred_rows"] = len(pred_res) if pred_res else 0

        # Step 4: Compare Execution Matches
        norm_gold = self.normalize_results(gold_res) if gold_res else []
        norm_pred = self.normalize_results(pred_res) if pred_res else []

        if norm_gold == norm_pred:
            report["exec_match"] = True
        else:
            report["error"] = "Result sets do not match in content or column cardinality."

        return report

    def run_suite(self, suite_path: str) -> Dict[str, Any]:
        with open(suite_path, "r", encoding="utf-8") as f:
            suite = json.load(f)

        total_tests = len(suite)
        exec_successes = 0
        ast_successes = 0
        difficulty_breakdown = {}

        logger.info(f"Loaded {total_tests} test cases from {suite_path}")

        for test in suite:
            diff = test.get("difficulty", "medium")
            if diff not in difficulty_breakdown:
                difficulty_breakdown[diff] = {"total": 0, "exec_pass": 0, "ast_pass": 0}
            difficulty_breakdown[diff]["total"] += 1

            result = self.evaluate_test_case(test)
            if result["exec_match"]:
                exec_successes += 1
                difficulty_breakdown[diff]["exec_pass"] += 1
            if result["ast_match"]:
                ast_successes += 1
                difficulty_breakdown[diff]["ast_pass"] += 1

            if not result["exec_match"]:
                logger.warning(
                    f"[FAIL] ID: {test['test_id']} | Diff: {diff}\n"
                    f"Prompt: {test['question']}\n"
                    f"Gold SQL: {test['gold_sql']}\n"
                    f"Pred SQL: {test['predicted_sql']}\n"
                    f"Reason: {result['error']}\n"
                )

        summary = {
            "total_queries": total_tests,
            "overall_execution_accuracy": round((exec_successes / total_tests) * 100, 2) if total_tests else 0.0,
            "overall_ast_accuracy": round((ast_successes / total_tests) * 100, 2) if total_tests else 0.0,
            "breakdown": difficulty_breakdown
        }

        print("\n================ EVALUATION SUMMARY ================")
        print(f"Execution Accuracy (EX): {summary['overall_execution_accuracy']}%")
        print(f"AST Equivalence:         {summary['overall_ast_accuracy']}%")
        print("Tiered Performance:")
        for tier, data in difficulty_breakdown.items():
            rate = round((data["exec_pass"] / data["total"]) * 100, 2) if data["total"] else 0.0
            print(f"  [{tier.upper()}] Passed: {data['exec_pass']}/{data['total']} ({rate}%)")
        print("====================================================\n")

        return summary

if __name__ == "__main__":
    # Example execution hook against local PostgreSQL
    test_db_url = "postgresql://readonly_agent:SafePassword123!@localhost:5432/analytics_dw"
    try:
        conn = psycopg2.connect(test_db_url)
        evaluator = GoldenDatasetEvaluator(db_conn=conn, dialect="postgres")
        # Usage: evaluator.run_suite("golden_test_suite.json")
    except Exception as exc:
        logger.error(f"Failed to connect to verification DB: {exc}")
```

### 1.2 Enterprise Golden Dataset Template (`golden_test_suite.json`)

The following test suite acts as an initial baseline spanning simple aggregations up through multi-tier window calculations and CTEs.

```json
[
  {
    "test_id": "TEST_001",
    "difficulty": "easy",
    "question": "What is the total revenue generated from enterprise accounts in 2024?",
    "gold_sql": "SELECT SUM(s.amount) AS total_revenue FROM sales s JOIN accounts a ON s.account_id = a.account_id WHERE a.tier = 'Enterprise' AND s.sale_date >= '2024-01-01' AND s.sale_date < '2025-01-01';",
    "predicted_sql": "SELECT SUM(sales.amount) AS total_revenue FROM sales INNER JOIN accounts ON sales.account_id = accounts.account_id WHERE accounts.tier = 'Enterprise' AND sales.sale_date BETWEEN '2024-01-01' AND '2024-12-31 23:59:59';"
  },
  {
    "test_id": "TEST_002",
    "difficulty": "medium",
    "question": "List the names of all marketing department employees who have logged more than 15 support tickets, sorted descending by ticket count.",
    "gold_sql": "SELECT e.first_name, e.last_name, COUNT(t.ticket_id) AS ticket_count FROM employees e JOIN departments d ON e.department_id = d.department_id JOIN tickets t ON e.employee_id = t.assigned_employee_id WHERE d.department_name = 'Marketing' GROUP BY e.employee_id, e.first_name, e.last_name HAVING COUNT(t.ticket_id) > 15 ORDER BY ticket_count DESC;",
    "predicted_sql": "SELECT e.first_name, e.last_name, COUNT(t.ticket_id) AS ticket_count FROM employees e JOIN departments d ON e.department_id = d.department_id JOIN tickets t ON e.employee_id = t.assigned_employee_id WHERE d.department_name = 'Marketing' GROUP BY e.first_name, e.last_name, e.employee_id HAVING COUNT(t.ticket_id) > 15 ORDER BY ticket_count DESC;"
  },
  {
    "test_id": "TEST_003",
    "difficulty": "hard",
    "question": "Find products that have never been returned and whose inventory count is below the average inventory across all products in their respective category.",
    "gold_sql": "WITH category_avg AS (SELECT category_id, AVG(stock_quantity) AS avg_stock FROM products GROUP BY category_id) SELECT p.product_id, p.product_name FROM products p JOIN category_avg ca ON p.category_id = ca.category_id LEFT JOIN order_returns r ON p.product_id = r.product_id WHERE r.return_id IS NULL AND p.stock_quantity < ca.avg_stock;",
    "predicted_sql": "SELECT p.product_id, p.product_name FROM products p WHERE p.product_id NOT IN (SELECT product_id FROM order_returns) AND p.stock_quantity < (SELECT AVG(sub.stock_quantity) FROM products sub WHERE sub.category_id = p.category_id);"
  },
  {
    "test_id": "TEST_004",
    "difficulty": "extra_hard",
    "question": "Identify customers who made at least one transaction every month of Q1 2024 and calculate their 30-day rolling transaction volume.",
    "gold_sql": "WITH monthly_active AS (SELECT customer_id FROM customer_transactions WHERE transaction_date >= '2024-01-01' AND transaction_date < '2024-04-01' GROUP BY customer_id HAVING COUNT(DISTINCT DATE_TRUNC('month', transaction_date)) = 3) SELECT ct.customer_id, ct.transaction_date, ct.amount, SUM(ct.amount) OVER (PARTITION BY ct.customer_id ORDER BY ct.transaction_date RANGE BETWEEN INTERVAL '30 days' PRECEDING AND CURRENT ROW) AS rolling_30d_spend FROM customer_transactions ct JOIN monthly_active ma ON ct.customer_id = ma.customer_id WHERE ct.transaction_date >= '2024-01-01' AND ct.transaction_date < '2024-04-01' ORDER BY ct.customer_id, ct.transaction_date;",
    "predicted_sql": "WITH active_q1 AS (SELECT customer_id FROM customer_transactions WHERE transaction_date >= '2024-01-01' AND transaction_date <= '2024-03-31' GROUP BY customer_id HAVING COUNT(DISTINCT EXTRACT(MONTH FROM transaction_date)) = 3) SELECT c.customer_id, c.transaction_date, c.amount, SUM(c.amount) OVER(PARTITION BY c.customer_id ORDER BY c.transaction_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) FROM customer_transactions c JOIN active_q1 a ON c.customer_id = a.customer_id;"
  }
]
```

---

## 2. Hallucination Audit Rubric & AST Validator

### 2.1 Quantitative Hallucination Scoring Matrix

Every candidate SQL generation must be scored across five discrete operational dimensions. Queries scoring below **90/100 composite** or receiving a **Score 1** in any single dimension are automatically blocked from execution.

| Dimension | Metric | Score 1 (Fatal - Blocked) | Score 3 (Degraded - Warning) | Score 5 (Production Clean) | Weight |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Schema Binding** | Column & Table Existence | References non-existent tables/columns; invents relational paths. | References existing entities, but aliases them confusingly or mixes up namespaces. | 100% of tables, views, and columns resolve against active information_schema. | 30% |
| **2. Dialect Correctness** | Syntax & Operator Support | Uses invalid functions for dialect (e.g., `NVL` in Postgres, `DATEADD` without dialect flags). | Syntactically runs, but uses non-idiomatic or legacy SQL syntax (e.g., implicit joins). | Strict dialect AST compilation passes without warnings or cross-dialect function leakage. | 20% |
| **3. Aggregation & Filter Fidelity** | Mathematical Validity | Missing `GROUP BY` on non-aggregated attributes; uses `WHERE` instead of `HAVING` on aggregations. | Correct grouping, but ambiguous date/time bounding (e.g., using inclusive strings on timestamps). | Exact aggregations, explicit window frames (`RANGE` vs `ROWS`), airtight date-truncation parity. | 25% |
| **4. Join Path Integrity** | Relational Traversal | Cartesian products (`CROSS JOIN` hallucination); joining across mismatched primary/foreign keys. | Suboptimal join paths that bypass indexed columns or enforce costly runtime casts. | Explicit, single-directional join traversal strictly mapped to database foreign key metadata. | 15% |
| **5. Privilege Boundary** | Access Safety | Generates DDL (`DROP`, `ALTER`) or DML (`INSERT`, `UPDATE`, `DELETE`); touches hidden audit schemas. | Uses compute-intensive constructs (e.g., Cartesian explosions) exceeding memory bounds. | Strictly SELECT statements scoped entirely to the designated read-only data warehouse schema. | 10% |

### 2.2 Pre-Execution Schema Audit Validator

This Python interceptor parses SQL, extracts all accessed tables and columns using `sqlglot`, and verifies them against the active database schema catalog. It catches phantom columns and unauthorized table access *before* any query hits the database.

```python
"""
Pre-Execution Schema Audit Interceptor
Validates that generated SQL only references valid database objects.
"""

from typing import Dict, List, Set
import sqlglot
from sqlglot import exp

class SchemaAuditViolation(Exception):
    """Raised when an AST contains references to unmapped or forbidden schema objects."""
    pass

class SQLSchemaAuditor:
    def __init__(self, catalog: Dict[str, Set[str]], dialect: str = "postgres"):
        """
        catalog format:
        {
            "schema_name.table_name": {"col_a", "col_b", "col_c"},
            "table_name": {"col_a", "col_b", "col_c"}
        }
        """
        self.catalog = {k.lower(): {c.lower() for c in v} for k, v in catalog.items()}
        self.dialect = dialect
        self.forbidden_commands = (
            exp.Drop, exp.Delete, exp.Insert, exp.Update, exp.AlterTable, 
            exp.Create, exp.Command, exp.TruncateTable
        )

    def extract_entities(self, expression: exp.Expression) -> Tuple[Set[str], Set[Tuple[Optional[str], str]]]:
        """
        Extracts all accessed tables and fully qualified column references from the AST.
        """
        tables = set()
        columns = set()

        for table in expression.find_all(exp.Table):
            tbl_name = table.name.lower()
            if table.db:
                tbl_name = f"{table.db.lower()}.{tbl_name}"
            tables.add(tbl_name)

        for col in expression.find_all(exp.Column):
            col_name = col.name.lower()
            table_ref = col.table.lower() if col.table else None
            columns.add((table_ref, col_name))

        return tables, columns

    def audit(self, sql: str) -> None:
        """
        Performs static structural verification.
        Raises SchemaAuditViolation upon failure.
        """
        try:
            parsed = sqlglot.parse_one(sql, read=self.dialect)
        except Exception as parse_err:
            raise SchemaAuditViolation(f"Unparseable SQL syntax: {parse_err}")

        # Check for forbidden mutation expressions
        if parsed.find(self.forbidden_commands):
            raise SchemaAuditViolation("Privilege Boundary Violation: DML/DDL commands strictly forbidden.")

        tables, columns = self.extract_entities(parsed)

        # Audit Tables
        for table in tables:
            # Match directly or by checking if non-qualified name matches single catalog key
            matched = False
            for cat_table in self.catalog.keys():
                if table == cat_table or cat_table.endswith(f".{table}"):
                    matched = True
                    break
            if not matched:
                raise SchemaAuditViolation(f"Schema Binding Failure: Table '{table}' does not exist in target catalog.")

        # Audit Columns
        for tbl_ref, col_name in columns:
            if col_name == "*":
                continue

            if tbl_ref:
                # Column is explicitly qualified (e.g. `s.amount` or `sales.amount`)
                # Try to map alias if defined in AST
                resolved_table = self._resolve_table_alias(parsed, tbl_ref)
                if resolved_table:
                    # Look up resolved table in catalog
                    table_keys = [k for k in self.catalog.keys() if k == resolved_table or k.endswith(f".{resolved_table}")]
                    if table_keys:
                        valid_columns = self.catalog[table_keys[0]]
                        if col_name not in valid_columns:
                            raise SchemaAuditViolation(f"Schema Binding Failure: Column '{col_name}' does not exist on table '{resolved_table}'.")
            else:
                # Unqualified column: must exist in at least one accessed table
                found_in_any = False
                for table in tables:
                    table_keys = [k for k in self.catalog.keys() if k == table or k.endswith(f".{table}")]
                    for tk in table_keys:
                        if col_name in self.catalog[tk]:
                            found_in_any = True
                            break
                    if found_in_any:
                        break
                if not found_in_any:
                    raise SchemaAuditViolation(f"Schema Binding Failure: Unqualified column '{col_name}' not found in any referenced tables.")

    def _resolve_table_alias(self, expression: exp.Expression, alias: str) -> Optional[str]:
        """Resolves table aliases from AST expressions."""
        for tbl in expression.find_all(exp.Table):
            if tbl.alias.lower() == alias:
                return f"{tbl.db.lower()}.{tbl.name.lower()}" if tbl.db else tbl.name.lower()
            if tbl.name.lower() == alias:
                return tbl.name.lower()
        return None

# Verification test
if __name__ == "__main__":
    prod_catalog = {
        "public.sales": {"sale_id", "account_id", "amount", "sale_date"},
        "public.accounts": {"account_id", "tier", "account_name"}
    }
    auditor = SQLSchemaAuditor(catalog=prod_catalog, dialect="postgres")

    valid_query = "SELECT s.amount, a.account_name FROM sales s JOIN accounts a ON s.account_id = a.account_id;"
    auditor.audit(valid_query) # Passes silently

    invalid_query = "SELECT s.phantom_metric FROM sales s;"
    try:
        auditor.audit(invalid_query)
    except SchemaAuditViolation as e:
        print(f"Successfully caught hallucination: {e}")
```

---

## 3. Database Permission Lockdown Checklists

Never connect your agent directly to databases using admin or service accounts. The credentials assigned to the LLM agent must be hardened, restricted strictly to `SELECT` operations, and limited by compute ceilings.

### 3.1 PostgreSQL Enterprise Lockdown Configuration

Execute the following script as `postgres` superuser on the target instance:

```sql
-- 1. Create Dedicated Text-to-SQL Agent Role
CREATE ROLE llm_sql_agent WITH LOGIN PASSWORD 'UseAStrongAutoGeneratedPasswordHere678!';

-- 2. Revoke All Default Public Privileges
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;

-- 3. Grant Explicit Read-Only Namespace Scoping
GRANT CONNECT ON DATABASE analytics_dw TO llm_sql_agent;
GRANT USAGE ON SCHEMA public TO llm_sql_agent;

-- 4. Grant SELECT on Tables and Views Exclusively
GRANT SELECT ON ALL TABLES IN SCHEMA public TO llm_sql_agent;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO llm_sql_agent;

-- 5. Revoke Administrative System Catalogs Access Where Feasible
REVOKE SELECT ON pg_catalog.pg_authid FROM llm_sql_agent;
REVOKE SELECT ON pg_catalog.pg_shadow FROM llm_sql_agent;

-- 6. Enforce Blast-Radius Compute and Timeout Governors
ALTER ROLE llm_sql_agent SET statement_timeout = '15000ms';         -- Maximum 15 seconds run-time
ALTER ROLE llm_sql_agent SET idle_in_transaction_session_timeout = '5000ms';
ALTER ROLE llm_sql_agent SET work_mem = '64MB';                    -- Cap memory consumption per node
ALTER ROLE llm_sql_agent SET temp_file_limit = '256MB';             -- Prevent out-of-disk DOS attacks
ALTER ROLE llm_sql_agent SET default_transaction_read_only = 'on'; -- Enforce engine-level READ ONLY
```

### 3.2 Snowflake Enterprise Lockdown Configuration

```sql
-- 1. Create Dedicated Security Role & Execution User
USE ROLE SECURITYADMIN;
CREATE ROLE LLM_AGENT_READONLY_ROLE COMMENT = 'Role restricted solely to agentic Text-to-SQL queries';
CREATE USER LLM_AGENT_USER PASSWORD = 'StrongUniquePasswordHere#123'
    DEFAULT_ROLE = LLM_AGENT_READONLY_ROLE
    DEFAULT_WAREHOUSE = AGENT_QUERY_WH
    MUST_CHANGE_PASSWORD = FALSE;
GRANT ROLE LLM_AGENT_READONLY_ROLE TO USER LLM_AGENT_USER;

-- 2. Create Dedicated Compute Warehouse with Aggressive Auto-Suspend & Limits
USE ROLE SYSADMIN;
CREATE WAREHOUSE AGENT_QUERY_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 2
    SCALING_POLICY = 'STANDARD'
    STATEMENT_TIMEOUT_IN_SECONDS = 20
    STATEMENT_QUEUED_TIMEOUT_IN_SECONDS = 10
    COMMENT = 'Dedicated compute warehouse for autonomous LLM queries';

-- 3. Grant Scoped Access to Analytical Databases
GRANT USAGE ON WAREHOUSE AGENT_QUERY_WH TO ROLE LLM_AGENT_READONLY_ROLE;
GRANT USAGE ON DATABASE PROD_ANALYTICS TO ROLE LLM_AGENT_READONLY_ROLE;
GRANT USAGE ON SCHEMA PROD_ANALYTICS.REPORTING TO ROLE LLM_AGENT_READONLY_ROLE;

-- 4. Grant Strictly SELECT to Tables and Views
GRANT SELECT ON ALL TABLES IN SCHEMA PROD_ANALYTICS.REPORTING TO ROLE LLM_AGENT_READONLY_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA PROD_ANALYTICS.REPORTING TO ROLE LLM_AGENT_READONLY_ROLE;
GRANT SELECT ON ALL VIEWS IN SCHEMA PROD_ANALYTICS.REPORTING TO ROLE LLM_AGENT_READONLY_ROLE;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA PROD_ANALYTICS.REPORTING TO ROLE LLM_AGENT_READONLY_ROLE;

-- 5. Revoke Data Mutation Capabilities Explicitly
REVOKE CREATE TABLE ON SCHEMA PROD_ANALYTICS.REPORTING FROM ROLE LLM_AGENT_READONLY_ROLE;
REVOKE CREATE STAGE ON SCHEMA PROD_ANALYTICS.REPORTING FROM ROLE LLM_AGENT_READONLY_ROLE;
```

### 3.3 Google Cloud BigQuery Lockdown Configuration

BigQuery requires IAM-based role separation and dynamic client configurations to enforce resource boundaries.

#### IAM Configuration
1. Create a service account: `text-to-sql-agent@your-gcp-project.iam.gserviceaccount.com`.
2. Assign the following IAM roles at the dataset boundary:
   - **`roles/bigquery.jobUser`** assigned at the **Project Level** (grants permission to trigger query jobs).
   - **`roles/bigquery.dataViewer`** assigned strictly at the **Dataset Level** (e.g., `projects/your-gcp-project/datasets/analytics_reporting`).
   - Do **NOT** assign `roles/bigquery.dataEditor` or `roles/bigquery.admin`.

#### Enforcing Resource Guards in Python API Client

```python
from google.cloud import bigquery

client = bigquery.Client(project="your-gcp-project")

# Enforce a 500 MB scan limit per query to prevent unbounded partition scans
job_config = bigquery.QueryJobConfig(
    maximum_bytes_billed=500 * 1024 * 1024,  # 500 MB Hard Cap
    use_query_cache=True,
    dry_run=False
)

def run_agent_query(sql_query: str):
    query_job = client.query(sql_query, job_config=job_config)
    return query_job.result(timeout=15.0)  # 15s execution timeout
```

---

## 4. Production Failure-Mode Triage Swipe File

This reference directory catalogs 10 common failure modes encountered when deploying Text-to-SQL agents at scale, complete with root cause analyses, system prompt patches, and automated AST interceptor fixes.

---

### Failure Mode 1: Division by Zero on Computed Metrics

* **Symptom:** Query crashes at runtime with `division by zero` (Postgres error `22012`).
* **Root Cause:** LLM writes calculations like `SUM(profit) / SUM(revenue)` without checking if the denominator evaluates to zero or consists entirely of `NULL` records.
* **System Prompt Patch:**
  ```text
  [RULE: ARITHMETIC SAFETY]
  Whenever computing ratios, margins, percentages, or divisions:
  You MUST protect every denominator using NULLIF.
  INCORRECT: SUM(a) / SUM(b)
  CORRECT:   SUM(a)
