# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Multi-Turn Conversational Analytics & State Management

In enterprise conversational BI, users rarely ask standalone questions. Analytics dialogues progress iteratively: an initial query establishes a baseline cohort, followed by drill-downs, dimension pivoting, outlier filtering, and comparative aggregations.

A naive stateless agent processes each turn independently, dropping table scopes, re-evaluating metrics incorrectly, or hallucinating new joins. A production Conversational BI engine must maintain an explicit, deterministic state vector across turns.

```
+-----------------------------------------------------------------------------------+
|                            CONVERSATION STATE ENGINE                             |
+-----------------------------------------------------------------------------------+
  Turn 1: "Show enterprise revenue by region for 2024"
    │
    ▼
  [SQL State Engine] ───► Extract: Metrics, Slices, Date Ranges, Active Tables
    │
    ▼
  Turn 2: "Drill down into EMEA by country"
    │
    ▼
  [State Merger]     ───► Retain: [Metric: Revenue, Date: 2024, Tier: Enterprise]
                     ───► Mutate: [Region: 'EMEA']
                     ───► Pivot:  [Group By: country (replaces region)]
```

### 1.1 State Schema & Context Representation

To prevent context drift, separate conversation memory into two components:
1. **Semantic Frame (Structured State):** Tracks selected metrics, applied filters, active group-by dimensions, temporal boundaries, and base relations.
2. **Execution History:** Tracks dialect-specific AST structures, generated SQL statements, returned column signatures, and execution latency.

```python
# state_manager.py
from typing import Dict, List, Optional, Any, Literal
from pydantic import BaseModel, Field
import json
from datetime import datetime

class FilterClause(BaseModel):
    column: str
    operator: Literal["=", "!=", ">", "<", ">=", "<=", "IN", "NOT IN", "BETWEEN", "ILIKE"]
    value: Any
    is_temporal: bool = False

class SemanticFrame(BaseModel):
    base_tables: List[str] = Field(default_factory=list)
    selected_metrics: List[str] = Field(default_factory=list)
    dimensions: List[str] = Field(default_factory=list)
    filters: List[FilterClause] = Field(default_factory=list)
    order_by: Optional[str] = None
    limit: Optional[int] = 100
    distinct: bool = False

class TurnContext(BaseModel):
    turn_id: int
    user_prompt: str
    intent: Literal["NEW_QUERY", "DRILL_DOWN", "PIVOT", "FILTER_MUTATION", "RESET"]
    semantic_frame: SemanticFrame
    generated_sql: Optional[str] = None
    error_trace: Optional[str] = None
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat())

class ConversationSession(BaseModel):
    session_id: str
    tenant_id: str
    turns: List[TurnContext] = Field(default_factory=list)

    def get_latest_frame(self) -> SemanticFrame:
        if not self.turns:
            return SemanticFrame()
        return self.turns[-1].semantic_frame
```

### 1.2 Deterministic State Machine Engine

The `ConversationContextManager` processes incoming queries, determines the conversational intent, and mutates the current semantic state deterministically without relying on the LLM to rewrite state from raw text alone.

```python
# context_manager.py
import re
from typing import Tuple

class ConversationContextManager:
    def __init__(self, session: ConversationSession):
        self.session = session

    def classify_intent(self, user_prompt: str) -> str:
        prompt_lower = user_prompt.lower()
        if any(keyword in prompt_lower for keyword in ["start over", "reset", "clear", "new search"]):
            return "RESET"
        if any(keyword in prompt_lower for keyword in ["drill down", "break down", "expand by"]):
            return "DRILL_DOWN"
        if any(keyword in prompt_lower for keyword in ["instead of", "pivot to", "switch to"]):
            return "PIVOT"
        if any(keyword in prompt_lower for keyword in ["filter by", "only", "where", "exclude", "remove"]):
            return "FILTER_MUTATION"
        
        # If short reference to prior context
        if len(prompt_lower.split()) <= 5 and any(token in prompt_lower for token in ["what about", "and for", "how about"]):
            return "FILTER_MUTATION"
            
        return "NEW_QUERY"

    def apply_delta(self, user_prompt: str, extracted_delta: dict) -> SemanticFrame:
        intent = self.classify_intent(user_prompt)
        current_frame = self.session.get_latest_frame()

        if intent == "RESET":
            return SemanticFrame(
                base_tables=extracted_delta.get("base_tables", []),
                selected_metrics=extracted_delta.get("selected_metrics", []),
                dimensions=extracted_delta.get("dimensions", []),
                filters=[FilterClause(**f) for f in extracted_delta.get("filters", [])]
            )

        new_frame = current_frame.model_copy(deep=True)

        if intent == "DRILL_DOWN":
            # Append new dimensions, retain filters and metrics
            for dim in extracted_delta.get("dimensions", []):
                if dim not in new_frame.dimensions:
                    new_frame.dimensions.append(dim)
            for f in extracted_delta.get("filters", []):
                new_frame.filters.append(FilterClause(**f))

        elif intent == "PIVOT":
            # Overwrite dimensions, retain metrics and filters
            if extracted_delta.get("dimensions"):
                new_frame.dimensions = extracted_delta["dimensions"]

        elif intent == "FILTER_MUTATION":
            # Mutate existing filters or append new ones
            incoming_filters = [FilterClause(**f) for f in extracted_delta.get("filters", [])]
            for inc_filter in incoming_filters:
                # Replace filter if column matches, else append
                new_frame.filters = [
                    f for f in new_frame.filters if f.column != inc_filter.column
                ]
                new_frame.filters.append(inc_filter)

        elif intent == "NEW_QUERY":
            new_frame = SemanticFrame(
                base_tables=extracted_delta.get("base_tables", []),
                selected_metrics=extracted_delta.get("selected_metrics", []),
                dimensions=extracted_delta.get("dimensions", []),
                filters=[FilterClause(**f) for f in extracted_delta.get("filters", [])],
                limit=extracted_delta.get("limit", 100)
            )

        # Merge base tables required by new dimensions or metrics
        for tbl in extracted_delta.get("base_tables", []):
            if tbl not in new_frame.base_tables:
                new_frame.base_tables.append(tbl)

        return new_frame
```

### 1.3 Production System Prompt: Context-Aware Refinement

This prompt enforces deterministic frame extraction and prevents the LLM from dropping established filters during multi-turn interactions.

```text
You are an expert Data Analytics Context Engine for an enterprise SQL database.
Your role is to analyze a multi-turn user conversation, compare the active Semantic Frame against the user's latest query, and produce a Delta Update JSON.

### ACTIVE SEMANTIC FRAME:
{active_semantic_frame}

### RECENT EXECUTION HISTORY:
Last Generated SQL: {last_sql}
Last Returned Columns: {last_columns}

### SCHEMA CONTEXT:
Tables Available: {available_tables}
Allowable Metrics: {allowable_metrics}
Allowable Dimensions: {allowable_dimensions}

### INSTRUCTIONS:
1. Classify the user query into one of: ["NEW_QUERY", "DRILL_DOWN", "PIVOT", "FILTER_MUTATION", "RESET"].
2. If the user refers to existing dimensions or metrics (e.g., "now show me for EMEA"), inherit previous context.
3. Detect implied filter mutations (e.g., "what about enterprise?" implies updating customer_tier = 'enterprise').
4. Output MUST be an exact JSON block adhering to the schema below. No Markdown wrappers, no prose.

### REQUIRED OUTPUT SCHEMA:
{
  "intent": "DRILL_DOWN | PIVOT | FILTER_MUTATION | NEW_QUERY | RESET",
  "base_tables": ["table_name"],
  "selected_metrics": ["metric_name"],
  "dimensions": ["dimension_column"],
  "filters": [
    {
      "column": "schema.table.column",
      "operator": "= | != | > | < | >= | <= | IN | NOT IN | BETWEEN | ILIKE",
      "value": "extracted_value",
      "is_temporal": false
    }
  ],
  "order_by": "dimension_or_metric ASC/DESC or null",
  "limit": 100
}
```

---

## 2. Automated Semantic Layer Synchronization (dbt & Cube)

Manual schema synchronization creates out-of-date representations. If an engineer renames a dbt model or alters a Cube measure definition, the Text-to-SQL system fails silently or generates queries against deprecated columns. 

To solve this, build an automated ingest pipeline that parses metadata artifacts (`manifest.json` from dbt or semantic schema definitions from Cube) into a vector-backed semantic repository.

```
+------------------+       +------------------------+       +--------------------------+
|   dbt Core/Cloud |       | Ingestion Engine       |       | Production Agent Store   |
|  manifest.json   | ────► | - Filter model nodes   | ────► | - Metadata Catalog       |
|  catalog.json    |       | - Extract descriptions |       | - Dynamic Schema Pruner  |
+------------------+       | - Map joins & metrics  |       | - Vector Index (Context) |
                           +------------------------+       +--------------------------+
```

### 2.1 Complete dbt Manifest Ingestion Pipeline

The following module parses a dbt `manifest.json` artifact (v10+), extracting models, column data types, descriptions, tests, primary/foreign key relationships, and semantic layer metrics.

```python
# dbt_manifest_sync.py
import json
import logging
from typing import Dict, List, Any
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dbt_sync")

class SyncColumn(BaseModel):
    name: str
    data_type: str
    description: str
    is_primary_key: bool = False
    is_foreign_key: bool = False

class SyncModel(BaseModel):
    unique_id: str
    database: str
    schema_name: str
    name: str
    raw_sql: Optional[str] = None
    description: str
    columns: Dict[str, SyncColumn]
    depends_on_nodes: List[str]
    tags: List[str]

class SyncMetric(BaseModel):
    name: str
    label: str
    description: str
    type: str
    sql: str
    model_reference: str

class DBTArtifactParser:
    def __init__(self, manifest_path: str):
        with open(manifest_path, "r", encoding="utf-8") as f:
            self.manifest = json.load(f)

    def extract_models(self) -> Dict[str, SyncModel]:
        models = {}
        nodes = self.manifest.get("nodes", {})

        for node_id, node in nodes.items():
            if node.get("resource_type") != "model":
                continue

            # Skip ephemeral models (not queryable via SQL engine)
            if node.get("config", {}).get("materialized") == "ephemeral":
                continue

            schema_name = node.get("schema")
            table_name = node.get("alias", node.get("name"))
            columns_dict = {}

            for col_name, col_meta in node.get("columns", {}).items():
                tags = col_meta.get("tags", [])
                columns_dict[col_name] = SyncColumn(
                    name=col_name,
                    data_type=col_meta.get("data_type", "UNKNOWN"),
                    description=col_meta.get("description", ""),
                    is_primary_key="pk" in tags or "primary_key" in tags,
                    is_foreign_key="fk" in tags or "foreign_key" in tags
                )

            models[node_id] = SyncModel(
                unique_id=node_id,
                database=node.get("database"),
                schema_name=schema_name,
                name=table_name,
                description=node.get("description", ""),
                columns=columns_dict,
                depends_on_nodes=node.get("depends_on", {}).get("nodes", []),
                tags=node.get("tags", [])
            )

        logger.info(f"Extracted {len(models)} operational models from manifest.")
        return models

    def extract_semantic_metrics(self) -> List[SyncMetric]:
        metrics = []
        # Support dbt Semantic Layer v1.0+ nodes
        semantic_models = self.manifest.get("semantic_models", {})
        for sm_id, sm in semantic_models.items():
            model_ref = sm.get("node_relation", {}).get("alias")
            for measure in sm.get("measures", []):
                metrics.append(
                    SyncMetric(
                        name=measure.get("name"),
                        label=measure.get("label", measure.get("name")),
                        description=measure.get("description", ""),
                        type=measure.get("agg"),
                        sql=measure.get("expr", measure.get("name")),
                        model_reference=model_ref
                    )
                )
        return metrics

    def export_semantic_catalog(self, output_path: str):
        catalog = {
            "models": {k: v.model_dump() for k, v in self.extract_models().items()},
            "metrics": [m.model_dump() for m in self.extract_semantic_metrics()]
        }
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(catalog, f, indent=2)
        logger.info(f"Exported synchronized catalog to {output_path}")

if __name__ == "__main__":
    parser = DBTArtifactParser(manifest_path="manifest.json")
    parser.export_semantic_catalog(output_path="catalog_semantic_layer.json")
```

### 2.2 Cube.js Semantic Schema Mapping

When working with Cube, the semantic synchronization reads Cube data model YAML files to extract dimensions, measures, and declared join paths.

```yaml
# cube_semantic_mapping.yaml
cubes:
  - name: orders
    sql_table: analytics.fct_orders
    description: "Contains all completed and pending enterprise subscription transactions."
    
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers}.id"
        relationship: many_to_one

      - name: subscriptions
        sql: "{CUBE}.subscription_id = {subscriptions}.id"
        relationship: one_to_one

    measures:
      - name: total_gross_revenue
        sql: "{CUBE}.amount"
        type: sum
        description: "Sum of all order amounts including processing fees."
        format: currency

      - name: completed_order_count
        sql: "{CUBE}.id"
        type: count
        filters:
          - sql: "{CUBE}.status = 'completed'"
        description: "Number of successfully completed transactions."

    dimensions:
      - name: id
        sql: "{CUBE}.id"
        type: number
        primary_key: true

      - name: order_date
        sql: "{CUBE}.created_at"
        type: time
        description: "Timestamp when the transaction was initialized."

      - name: payment_method
        sql: "{CUBE}.payment_method"
        type: string
```

---

## 3. Deterministic JOIN Path Resolution & Graph Traversal

LLMs struggle with complex joins. Common failure modes include:
* Using non-existent keys (e.g., `orders.user_id = users.account_id`).
* Creating unintentional Cartesian products.
* Triggering "chasm traps" (aggregating across multiple one-to-many relationships simultaneously).

Instead of allowing the LLM to write arbitrary `JOIN` clauses, the agent should only select the entities, tables, and filters. The underlying engine resolves the join path deterministically using a weighted graph.

```
       [Dim Customers]
          │ (1.0)
          ▼
   [Fact Invoices] ◄───(1.0)─── [Fact Orders]
          │ (1.5)                     │ (1.0)
          ▼                           ▼
[Dim Organizations]           [Fact Order Items]
```

### 3.1 NetworkX Graph Engine for JOIN Paths

The following module loads declared primary/foreign key relationships into a directed multigraph, applies penalty weights to risky relationship types (e.g., many-to-many), and computes the optimal join sequence between arbitrary target tables.

```python
# join_graph.py
from typing import List, Dict, Set, Tuple
import networkx as nx

class JoinRelationship(BaseModel):
    source_table: str
    target_table: str
    join_type: Literal["INNER", "LEFT", "FULL", "CROSS"]
    on_condition: str
    weight: float = 1.0  # 1.0 = direct PK-FK, 2.0 = junction table, 5.0 = M:N join

class SchemaGraphJoinEngine:
    def __init__(self):
        self.graph = nx.Graph()

    def register_table(self, table_name: str):
        self.graph.add_node(table_name)

    def register_relationship(self, rel: JoinRelationship):
        self.graph.add_edge(
            rel.source_table,
            rel.target_table,
            join_type=rel.join_type,
            on_condition=rel.on_condition,
            weight=rel.weight
        )

    def resolve_join_path(self, target_tables: List[str]) -> List[Tuple[str, str, Dict[str, Any]]]:
        if not target_tables:
            return []
        if len(target_tables) == 1:
            return []

        # Find Minimum Spanning Tree / Steiner Tree connecting target tables
        # Use Dijkstra's shortest path for pairwise connections
        resolved_edges: List[Tuple[str, str, Dict[str, Any]]] = []
        connected_nodes: Set[str] = {target_tables[0]}
        remaining_nodes: Set[str] = set(target_tables[1:])

        while remaining_nodes:
            best_path = None
            min_weight = float("inf")
            target_to_remove = None

            for start_node in connected_nodes:
                for dest_node in remaining_nodes:
                    try:
                        path = nx.shortest_path(self.graph, source=start_node, target=dest_node, weight="weight")
                        path_weight = nx.shortest_path_length(self.graph, source=start_node, target=dest_node, weight="weight")
                        if path_weight < min_weight:
                            min_weight = path_weight
                            best_path = path
                            target_to_remove = dest_node
                    except nx.NetworkXNoPath:
                        continue

            if not best_path:
                raise ValueError(f"Disconnected schema graph: No valid JOIN path between {connected_nodes} and {remaining_nodes}")

            # Add edges along the path to resolved_edges
            for i in range(len(best_path) - 1):
                u, v = best_path[i], best_path[i+1]
                edge_data = self.graph.get_edge_data(u, v)
                edge_tuple = (u, v, edge_data)
                
                # Deduplicate edges
                if not any((e[0] == u and e[1] == v) or (e[0] == v and e[1] == u) for e in resolved_edges):
                    resolved_edges.append(edge_tuple)
                connected_nodes.add(v)

            remaining_nodes.remove(target_to_remove)

        return resolved_edges

    def compile_join_clauses(self, base_table: str, join_edges: List[Tuple[str, str, Dict[str, Any]]]) -> str:
        clauses = []
        joined_tables = {base_table}

        for u, v, data in join_edges:
            target = v if u in joined_tables else u
            source = u if target == v else v
            
            join_type = data.get("join_type", "INNER")
            on_cond = data.get("on_condition")
            clauses.append(f"{join_type} JOIN {target} ON {on_cond}")
            joined_tables.add(target)

        return "\n".join(clauses)
```

### 3.2 Join Weight Policy Matrix

Configure graph edge weights using these deterministic criteria to prevent sub-optimal execution plans:

| Relationship Type | Example Pattern | Edge Weight | Reason / Mitigation |
| :--- | :--- | :--- | :--- |
| **Direct 1:N (Foreign Key)** | `orders.customer_id = customers.id` | **1.0** | Optimal path; index-backed, zero fan-out risk. |
| **1:1 Identifiers** | `user_profiles.user_id = users.id` | **1.0** | Safe scalar lookup. |
| **Bridge/Junction Table** | `users` -> `user_roles` -> `roles` | **2.0** | Requires traversing intermediate entity; double-hop. |
| **Polymorphic Key** | `comments.target_id = posts.id` | **3.5** | Requires conditional predicate on target type; moderate risk. |
| **Many-to-Many Unindexed**| `events.ip = sessions.ip` | **5.0** | Fan-out risk; requires strict pre-aggregation or CTE. |

---

## 4. Autonomous Error Reflection & Self-Healing Execution Loop

Text-to-SQL generation must anticipate runtime failures. Database engines reject queries due to aggregate mismatching, division by zero, non-existent columns, type mismatches, or timeout budgets.

A production engine handles these failures via an **Autonomous Self-Healing Loop**:
1. Run local Abstract Syntax Tree (AST) validation.
2. Dry-run the query using `EXPLAIN` to catch compiler and permission errors without impacting data.
3. If an error occurs, capture the database dialect error trace and map it to an error taxonomy.
4. Route the trace to an isolated reflection sub-agent that applies localized AST and SQL mutations.
5. Bound retries to prevent unbounded execution loops (maximum 3 iterations).

```
   [LLM Generates SQL]
           │
           ▼
   [sqlglot AST Check] ──(Syntax Error)──► [AST Patching Engine] ──┐
           │                                                       │
           ▼ (Pass)                                                │
   [DB Dry-Run (EXPLAIN)] ──(Runtime Error)─► [Reflection Agent] ──┤
           │                                     ▲                 │
           ▼ (Success)                           │ (Max 3 retries) │
   [Execute Query]                               └─────────────────┘
```

### 4.1 Production Self-Healing Engine Implementation

```python
# self_healing_engine.py
import sqlglot
from sqlglot import exp
from typing import Optional, Dict, Any, Tuple
import psycopg2

class QueryExecutionError(Exception):
    def __init__(self, message: str, error_code: str, raw_trace: str):
        super().__init__(message)
        self.error_code = error_code
        self.raw_trace = raw_trace

class SelfHealingSQLEngine:
    def __init__(self, db_connection_uri: str, llm_client: Any, dialect: str = "postgres"):
        self.db_uri = db_connection_uri
        self.llm_client = llm_client
        self.dialect = dialect
        self.max_retries = 3

    def validate_ast(self, sql: str) -> Tuple[bool, Optional[str]]:
        try:
            # Enforce strict parsing
            sqlglot.transpile(sql, read=self.dialect, write=self.dialect, identify=True)
            return True, None
        except sqlglot.errors.ParseError as e:
            return False, f"SQLGlot Syntax Parse Error: {str(e)}"

    def dry_run_explain(self, sql: str) -> Tuple[bool, Optional[str]]:
        conn = None
        try:
            conn = psycopg2.connect(self.db_uri)
            cursor = conn.cursor()
            # Enforce read-only transaction and statement timeout
            cursor.execute("SET TRANSACTION READ ONLY;")
            cursor.execute("SET statement_timeout = '2000ms';")
            cursor.execute(f"EXPLAIN {sql}")
            cursor.fetchall()
            return True, None
        except psycopg2.DatabaseError as db_err:
            error_msg = str(db_err).strip()
            return False, error_msg
        finally:
            if conn:
                conn.rollback()
                conn.close()

    def generate_repaired_sql(self, original_sql: str, error_message: str, schema_context: str) -> str:
        reflection_prompt = f"""
You are an expert SQL troubleshooting engineer.
A SQL query failed during database validation.

### FAILED QUERY:
{original_sql}

### ENGINE DIALECT:
{self.dialect}

### DATABASE ERROR TRACE:
{error_message}

### VERIFIED AVAILABLE SCHEMA:
{schema_context}

### REPAIR RULES:
1. Fix ONLY the reported error. Do not alter working join structures, column aliases, or where clauses unnecessarily.
2. If the error mentions missing GROUP BY columns, add all non-aggregated SELECT columns to GROUP BY.
3. If the error is "division by zero", wrap the denominator in `NULLIF(denominator, 0)`.
4. If a column name is not found, reference the schema context to find the exact column name or synonym.
5. Return ONLY the executable SQL query. Do not wrap in Markdown quotes, do not explain.
"""
        response = self.llm_client.chat.completions.create(
            model="gpt-4o",
            messages=[{"role": "user", "content": reflection_prompt}],
            temperature=0.0
        )
        return response.choices[0].message.content.strip()

    def execute_with_reflection(self, sql: str, schema_context: str) -> Dict[str, Any]:
        current_sql = sql
        iteration = 0
        repair_logs = []

        while iteration < self.max_retries:
            iteration += 1

            # Phase 1: Local AST Parsing
            ast_valid, ast_err = self.validate_ast(current_sql)
            if not ast_valid:
                repair_logs.append({"iteration": iteration, "phase": "AST", "error": ast_err})
                current_sql = self.generate_repaired_sql(current_sql, ast_err, schema_context)
                continue

            # Phase 2: Database Dry-Run (EXPLAIN)
            dry_run_valid, db_err = self.dry_run_explain(current_sql)
            if not dry_run_valid:
                repair_logs.append({"iteration": iteration, "phase": "DRY_RUN", "error": db_err})
                current_sql = self.generate_repaired_sql(current_sql, db_err, schema_context)
                continue

            # Query successfully passed AST validation and EXPLAIN plan
            return {
                "status": "SUCCESS",
                "final_sql": current_sql,
                "iterations_required": iteration,
                "repaired": iteration > 1,
                "repair_logs": repair_logs
            }

        raise QueryExecutionError(
            message=f"Failed to repair SQL query after {self.max_retries} reflection attempts.",
            error_code="MAX_RETRIES_EXCEEDED",
            raw_trace=str(repair_logs)
        )
```

### 4.2 Production Error Taxonomy & Remediation Strategies

| Error Code / Regex | Diagnostic Root Cause | Automated Remediation Rule |
| :--- | :--- | :--- |
| `column "..." must appear in the GROUP BY clause` | Non-aggregate projection variable in analytical aggregate query. | Traverse the AST projection list. Append all `exp.Column` nodes outside of `exp.AggFunc` into `exp.Group`. |
| `division by zero` | Dynamic zero denominator value in metrics (e.g., Conversion Rate). | Locate AST `exp.Div` operations. Wrap the denominator node in `NULLIF(denominator, 0)`. |
| `relation "..." does not exist` | LLM hallucinated table name or neglected schema-qualified prefix. | Query the semantic catalog for schema resolution or map to the nearest schema-qualified node. |
| `column "..." does not exist` | Column hallucination or outdated alias reference. | Run schema-pruner string similarity match against columns for tables in the `FROM`/`JOIN` clauses. |
| `function ... does not exist` | Transpilation mismatch (e.g., using `DATEADD` in PostgreSQL instead of `+ INTERVAL`). | Re-transpile AST via `sqlglot.transpile(read="tsql", write="postgres")`. |

---

## 5. End-to-End Enterprise Case Study: Multi-Tenant B2B SaaS BI

The following end-to-end case study demonstrates an enterprise-grade, multi-tenant billing analytics engine with tenant isolation guardrails.

### 5.1 Architecture Context

* **Database Engine:** PostgreSQL 16
* **Data Scale:** 45M billing transactions across 3,500 enterprise tenants.
* **Security Requirement:** Strict multi-tenant isolation. Queries must inject `tenant_id` constraints across all joined tables or CTEs to prevent data
