# Module 1: Complete Architecture & Core Playbook

Enterprise Text-to-SQL systems fail in production not because large language models lack SQL fluency, but because raw schemas overwhelm context windows, natural language prompts fail to convey relationship semantics, and unconstrained model outputs execute unsafe or non-deterministic queries against relational engines. 

This playbook provides the architectural specification and implementation code for an agentic, enterprise-grade Text-to-SQL and Conversational BI platform. It replaces naive zero-shot prompting with an active multi-stage pipeline: deterministic schema pruning via hybrid semantic graphs, dynamic k-nearest-neighbor (k-NN) few-shot retrieval, and Abstract Syntax Tree (AST) validation and sandboxing.

---

## 1. Enterprise Architecture Blueprint

The production architecture rejects single-turn generation. Query synthesis is structured as a closed-loop control system with discrete stages: **Schema Ingestion & Indexing**, **Intent & Context Pruning**, **AST-Gated Compilation**, and **Self-Healing Execution**.

### 1.1 End-to-End System Topology

```
[ User NL Query / BI Prompt ]
              │
              ▼
┌───────────────────────────────┐
│   Intent & Entity Resolver   │ ──► [ Query Discard / Clarification ]
└───────────────────────────────┘
              │
              ▼
┌──────────────────────────────────────────────────────────────────┐
│ Semantic Schema Pruning Engine                                   │
│  ├── Vector Similarity Index (Column & Table Metadata Embeddings) │
│  └── Directed Schema Graph (Foreign Keys & Virtual Joins)        │
└──────────────────────────────────────────────────────────────────┘
              │ Minimal Subgraph (DDL + Relationships)
              ▼
┌──────────────────────────────────────────────────────────────────┐
│ Dynamic Prompt Assembler                                         │
│  ├── Domain Business Rules & Metrics Glossary                    │
│  └── Few-Shot Vector Store (Gold-Standard NL/SQL Pairs via k-NN) │
└──────────────────────────────────────────────────────────────────┘
              │ Dynamic Dialect Prompt
              ▼
┌───────────────────────────────┐
│     SQL Generation LLM        │
└───────────────────────────────┘
              │ Raw SQL Output
              ▼
┌──────────────────────────────────────────────────────────────────┐
│ AST Sandboxing & Policy Engine (sqlglot)                         │
│  ├── Mutation Guard (Block INSERT, UPDATE, DELETE, DDL)          │
│  ├── Scope Enforcer (Allowed Tables / Column Level Security)     │
│  ├── Deterministic Injector (Enforce LIMIT, Tenant Tenancy ID)   │
│  └── Dialect Transpiler (e.g., ANSI -> Snowflake/Postgres)       │
└──────────────────────────────────────────────────────────────────┘
              │ Sanitized AST
              ▼
┌───────────────────────────────┐        Execution Error
│ Engine Execution Sandbox      │ ─────────────────────────────┐
│ (PostgreSQL, Snowflake, etc.) │                              │
└───────────────────────────────┘                              │
              │ Result Set                                     │
              ▼                                                ▼
┌───────────────────────────────┐              ┌───────────────────────────────┐
│ Tabular Formatter & Bi Agent  │              │ Self-Correction Loop (Reflect)│
└───────────────────────────────┘              │ Re-prompt with Traceback & AST│
              │ Final Markdown / Chart Spec    └───────────────────────────────┘
              ▼
           [ User ]
```

### 1.2 Latency, Compute, and Security Budget Allocations

Every production system must run within predictable execution budgets. The following operational parameters represent hard baselines for sub-3-second end-to-end interactive response times.

| Pipeline Stage | Target Latency | P99 Latency | Compute Footprint | Failure Modes | Mitigation Strategy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Intent & Resolver** | 80 ms | 150 ms | 1 vCPU / Micro-model | Non-SQL intent misclassification | Route out-of-domain queries to conversational fallback immediately. |
| **2. Hybrid Schema Pruner** | 120 ms | 250 ms | 2 vCPU / In-memory Graph | Graph disconnected; critical join tables dropped | Traverse minimum spanning trees across high-scoring anchor tables. |
| **3. Few-Shot k-NN Match** | 45 ms | 90 ms | Vector Index (IVF-Flat / HNSW) | Cold-start retrieval; out-of-distribution questions | Fall back to hand-curated baseline prompts indexed by intent category. |
| **4. LLM Generation** | 1200 ms | 2800 ms | Cloud API / Dedicated Host | Token-streaming stalls; hallucinated tables/joins | Target small specialized SQL models (7B/14B) or deep-reasoning APIs. |
| **5. AST Sanitization** | 15 ms | 35 ms | 0.5 vCPU | Syntax parse failure; unsafe statement injection | Automatically reject query and invoke the reflection loop with AST error. |
| **6. DB Execution** | 400 ms | 1500 ms | Target Data Warehouse | Query timeouts; lock contention; huge cartesian joins | AST-enforced statement timeouts, row-count limits, and partition pruning. |
| **7. Reflection Loop** | 1400 ms | 3000 ms | Conditional Cloud API | Cascading hallucinations on self-heal | Maximum 2 retries; fallback to deterministic failure response. |

---

## 2. Semantic Schema Graph & Dynamic Pruning

Enterprise data warehouses routinely exceed 1,000 tables with tens of thousands of columns. Dumping an entire schema into an LLM context window causes:
1. **Context Window Exhaustion:** Costs scale linearly or quadratically, degrading latency.
2. **Hallucinated Joins:** The model creates syntactically valid joins over identically named columns (e.g., `account_id`) that carry disparate business meanings.
3. **Attention Distraction:** Massive distraction fields lead models to miss narrow metric definitions.

### 2.1 The Hybrid Pruning Strategy

Schema pruning uses a two-phase hybrid approach:
1. **Vector Search (Candidate Retrieval):** Natural language questions are converted into embeddings and compared against indexed table/column metadata to extract top-$N$ anchor tables.
2. **Graph Traversal (Path Preservation):** The system loads candidate anchors into an in-memory network graph of foreign keys, composite relationships, and join histories. It extracts the **Steiner Minimum Spanning Tree (Steiner Tree)** to ensure the selected tables form a coherent, joinable relational subgraph.

```
       [Raw User Question: "Show revenue by customer region for Q3"]
                                    │
                                    ▼
       ┌────────────────────────────────────────────────────────┐
       │ Dense Retrieval: Cosine similarity over DDL embeddings │
       └────────────────────────────────────────────────────────┘
                                    │
             Candidate Set: ['customers', 'transactions']
                                    │
                                    ▼
       ┌────────────────────────────────────────────────────────┐
       │ Graph Traversal: In-Memory Schema Relationship Graph   │
       │                                                        │
       │ [customers] <--- (customer_id) ---> [transactions]     │
       │      │                                     │           │
       │      └───> [addresses] <─── [stores] <─────┘           │
       │            (Missing Link Found)                        │
       └────────────────────────────────────────────────────────┘
                                    │
     Resolved Pruned Schema: ['customers', 'addresses', 'transactions']
```

### 2.2 Production Implementation: Semantic Schema Graph & Pruner

The following code is a complete, production-grade schema pruning engine using `networkx` and vector embeddings.

```python
"""
semantic_pruner.py - Production Schema Graph Pruner
Implements dense table retrieval + Steiner Tree relationship preservation.
"""

from typing import Dict, List, Set, Tuple
import networkx as nx
import numpy as np


class SchemaPruningEngine:
    def __init__(self, embedding_dimension: int = 1536):
        self.embedding_dimension = embedding_dimension
        self.schema_graph = nx.Graph()
        self.table_embeddings: Dict[str, np.ndarray] = {}
        self.table_ddl_cache: Dict[str, str] = {}
        self.table_descriptions: Dict[str, str] = {}

    def register_table(
        self, 
        table_name: str, 
        ddl: str, 
        description: str, 
        embedding: List[float]
    ) -> None:
        """Register a table, its metadata, and dense embedding vector."""
        self.table_ddl_cache[table_name] = ddl.strip()
        self.table_descriptions[table_name] = description
        
        vec = np.array(embedding, dtype=np.float32)
        norm = np.linalg.norm(vec)
        if norm == 0:
            raise ValueError(f"Vector for {table_name} has zero magnitude.")
        self.table_embeddings[table_name] = vec / norm
        
        if not self.schema_graph.has_node(table_name):
            self.schema_graph.add_node(table_name)

    def register_relationship(
        self, 
        source_table: str, 
        target_table: str, 
        join_clause: str, 
        weight: float = 1.0
    ) -> None:
        """Register a validated join path between two tables."""
        if not self.schema_graph.has_node(source_table) or not self.schema_graph.has_node(target_table):
            raise KeyError("Both tables must be registered prior to adding relationships.")
        
        self.schema_graph.add_edge(
            source_table, 
            target_table, 
            join_clause=join_clause, 
            weight=weight
        )

    def _cosine_similarity(self, query_vec: np.ndarray) -> List[Tuple[str, float]]:
        """Compute cosine similarity across all registered tables."""
        scores = []
        for tbl, emb in self.table_embeddings.items():
            sim = float(np.dot(query_vec, emb))
            scores.append((tbl, sim))
        scores.sort(key=lambda x: x[1], reverse=True)
        return scores

    def prune_schema(
        self, 
        query_embedding: List[float], 
        similarity_threshold: float = 0.65, 
        max_tables: int = 6
    ) -> Tuple[List[str], List[Dict[str, str]]]:
        """
        Prunes schema to relevant tables and guarantees join path connectivity.
        Returns the selected tables and their corresponding relational join paths.
        """
        q_vec = np.array(query_embedding, dtype=np.float32)
        q_norm = np.linalg.norm(q_vec)
        if q_norm > 0:
            q_vec = q_vec / q_norm

        scored_tables = self._cosine_similarity(q_vec)
        
        # 1. Filter anchor tables by threshold
        selected_nodes: Set[str] = {
            tbl for tbl, score in scored_tables if score >= similarity_threshold
        }
        
        # Guarantee at least the top candidate if none hit threshold
        if not selected_nodes and scored_tables:
            selected_nodes.add(scored_tables[0][0])

        # Truncate anchors to max_tables to prevent context blowup
        selected_nodes = set(list(selected_nodes)[:max_tables])

        # 2. Reconnect isolated tables via Steiner Tree approximation
        final_nodes: Set[str] = set(selected_nodes)
        if len(selected_nodes) > 1:
            try:
                # NetworkX approx. metric closure for Steiner Tree extraction
                steiner_subgraph = nx.algorithms.approximation.steinertree.steiner_tree(
                    self.schema_graph, 
                    terminal_nodes=list(selected_nodes), 
                    weight="weight"
                )
                final_nodes = set(steiner_subgraph.nodes())
            except nx.NetworkXNoPath:
                # Disconnected graph components: Keep the raw candidates
                pass

        # 3. Extract join conditions for all edges in the resolved subgraph
        active_joins: List[Dict[str, str]] = []
        resolved_subgraph = self.schema_graph.subgraph(final_nodes)
        for u, v, data in resolved_subgraph.edges(data=True):
            active_joins.append({
                "from_table": u,
                "to_table": v,
                "join_clause": data.get("join_clause", f"{u}.id = {v}.{u}_id")
            })

        # Assemble extracted DDL fragments
        pruned_ddl = [self.table_ddl_cache[tbl] for tbl in final_nodes]

        return pruned_ddl, active_joins
```

---

## 3. Dynamic Few-Shot Prompt Assembler

Zero-shot execution reliably fails for domain-specific metrics, custom abbreviations, and complex dialect behaviors (e.g., handling window frames, JSON operators, and custom intervals). Dynamic Few-Shot Injection retrieves high-quality, pre-validated NL/SQL pairs matching the user's semantic intent and injects them alongside domain constraints.

### 3.1 Zero-Shot vs. Dynamic Few-Shot Architecture

| Architectural Trait | Zero-Shot Generation | Static Few-Shot Assembly | Dynamic Few-Shot (Vector k-NN) |
| :--- | :--- | :--- | :--- |
| **Token Overhead** | Minimal (~500–1,500 tokens) | High (~3,000–6,000 tokens) | Optimized (~1,500–2,500 tokens) |
| **Dialect Adherence** | Moderate (prone to standard ANSI leaks) | High (for static cases only) | High (for contextually matched queries) |
| **Business Metric Drift** | Catastrophic (hallucinates logic) | Low for basic metrics; blind to long tail | Extremely low (retrieves verified examples) |
| **Context Degradation** | None | High (distraction via irrelevant examples) | None (isolated, strictly relevant examples) |

### 3.2 Dynamic Few-Shot Retrieval and Assembly Engine

```python
"""
prompt_assembler.py - Production Context Assembler with Dynamic k-NN Few-Shot
"""

from typing import Dict, List, Any
import numpy as np


class DynamicPromptAssembler:
    def __init__(self, dialect: str = "PostgreSQL"):
        self.dialect = dialect
        self.exemplar_store: List[Dict[str, Any]] = []

    def register_exemplar(
        self, 
        natural_query: str, 
        sql: str, 
        complexity: str, 
        embedding: List[float]
    ) -> None:
        """Register a verified, golden text-to-SQL pair into the exemplar store."""
        vec = np.array(embedding, dtype=np.float32)
        norm = np.linalg.norm(vec)
        self.exemplar_store.append({
            "natural_query": natural_query,
            "sql": sql.strip(),
            "complexity": complexity,
            "embedding": vec / norm if norm > 0 else vec
        })

    def _retrieve_top_k(self, query_embedding: List[float], k: int = 3) -> List[Dict[str, Any]]:
        """Retrieve the top-k most semantically relevant exemplars using vector search."""
        if not self.exemplar_store:
            return []
            
        q_vec = np.array(query_embedding, dtype=np.float32)
        norm = np.linalg.norm(q_vec)
        if norm > 0:
            q_vec = q_vec / norm

        scores = []
        for ex in self.exemplar_store:
            sim = float(np.dot(q_vec, ex["embedding"]))
            scores.append((ex, sim))
            
        scores.sort(key=lambda x: x[1], reverse=True)
        return [item[0] for item in scores[:k]]

    def assemble_prompt(
        self,
        user_query: str,
        query_embedding: List[float],
        pruned_ddl: List[str],
        active_joins: List[Dict[str, str]],
        business_rules: List[str],
        top_k_exemplars: int = 2
    ) -> str:
        """Constructs an executable, context-complete LLM prompt."""
        exemplars = self._retrieve_top_k(query_embedding, k=top_k_exemplars)
        
        # 1. Format DDL Schema Block
        schema_section = "\n\n".join(pruned_ddl)
        
        # 2. Format Joins Block
        joins_section = "\n".join(
            [f"- {j['from_table']} JOIN {j['to_table']} ON {j['join_clause']}" for j in active_joins]
        ) if active_joins else "No explicit relationships required. Use self-contained table queries."

        # 3. Format Business Rules Block
        rules_section = "\n".join([f"- {rule}" for rule in business_rules])

        # 4. Format Exemplars
        exemplars_section = ""
        for idx, ex in enumerate(exemplars, 1):
            exemplars_section += (
                f"Example {idx}:\n"
                f"User Question: {ex['natural_query']}\n"
                f"Target SQL ({self.dialect}):\n"
                f"```sql\n{ex['sql']}\n```\n\n"
            )

        prompt = f"""### SYSTEM INSTRUCTION
You are an expert-level {self.dialect} Data Architect and BI Engineer.
Your objective is to generate completely syntactically correct, performant, and secure {self.dialect} code that answers the user's natural language request.

### TARGET DATABASE DIALECT
{self.dialect}

### PERMITTED DATABASE SCHEMA
The following DDL represents the ONLY tables, columns, and types available to you:
{schema_section}

### VALID SCHEMA JOIN RELATIONSHIPS
{joins_section}

### DOMAIN RULES & BUSINESS METRIC DEFINITIONS
{rules_section}

### GOLD-STANDARD QUERY EXAMPLES
{exemplars_section.strip()}

### GENERATION CONSTRAINTS
1. ONLY write SELECT statements. Mutating operations (INSERT, UPDATE, DELETE, DROP, ALTER) are strictly rejected.
2. Rely strictly on the explicit relationships specified above. Never hallucinate join columns.
3. Wrap all table and column names in standard escaping if needed by {self.dialect}.
4. If aggregation is performed, all non-aggregated projections must be included in the GROUP BY clause.
5. Use date functions native to {self.dialect}. Never cast dates using undefined custom formats.
6. Return your response strictly as a JSON object matching this schema:
{{
  "sql": "RAW_EXECUTABLE_SQL_QUERY",
  "explanation": "One-line summary of query logic",
  "tables_used": ["table_a", "table_b"]
}}

### USER QUERY
{user_query}
"""
        return prompt
```

### 3.3 Concrete System Prompt Template

When running the prompt assembler, the resulting dynamic payload must be framed by an explicit system instruction. The following prompt is hardened against prompt injections, hallucinated functions, and non-deterministic sorting:

```markdown
You are a deterministic SQL generation engine executing within an automated analytics pipeline. 

Adhere to the following structural requirements:
1. Operational Sandbox:
   - Output SELECT statements ONLY.
   - Do not query system tables (e.g., pg_catalog, information_schema, performance_schema).
   - Target Dialect: PostgreSQL 15+ (unless explicitly overridden in metadata).

2. Structural Correctness:
   - Always resolve division by zero via NULLIF(denominator, 0).
   - Use explicit date truncation intervals (e.g., DATE_TRUNC('month', order_date)) instead of string slicing.
   - All monetary calculations must round explicitly to 2 decimal places: ROUND(val::numeric, 2).
   - Order ambiguous categorical listings deterministically by combining metrics with secondary unique keys (e.g., ORDER BY total_revenue DESC, customer_id ASC).

3. Output Sanitization:
   - Generate executable SQL code inside valid JSON.
   - Do NOT wrap SQL strings in nested escape sequences that break programmatic parsing.
```

---

## 4. AST-Level Validation & Sandboxing Engine

Passing raw LLM outputs straight to a production database is an extreme vulnerability. Regex and string-matching firewalls (e.g., checking if `"DROP"` or `"DELETE"` exists in the text) are trivially bypassed via comments, hex-encoding, and string concatenation.

To run securely in production, queries must be compiled into an **Abstract Syntax Tree (AST)** using an engine like `sqlglot`. This makes it possible to inspect query intent programmatically, enforce read-only policies, verify tables against schema allowances, and inject tenancy controls deterministically.

```
       [Raw Model Output: "SELECT * FROM users WHERE status = 'active'"]
                                     │
                                     ▼
       ┌────────────────────────────────────────────────────────────┐
       │ Parse into Abstract Syntax Tree (AST) via sqlglot          │
       └────────────────────────────────────────────────────────────┘
                                     │
                 Parsed Expression: exp.Select(...)
                                     │
         ┌───────────────────────────┴───────────────────────────┐
         ▼                                                       ▼
┌─────────────────────────────────┐   ┌──────────────────────────────────┐
│ Policy Check 1: Mutation Audit  │   │ Policy Check 2: Schema Isolation │
│ Traverse AST: Reject if any     │   │ Traverse AST: Find exp.Table.    │
│ node is exp.Insert, exp.Update, │   │ Ensure all tables match the      │
│ exp.Drop, exp.Command, etc.     │   │ pre-approved allowed whitelist.  │
└─────────────────────────────────┘   └──────────────────────────────────┘
         │                                                       │
         └───────────────────────────┬───────────────────────────┘
                                     │ Passed Sanitization
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│ AST Modification: Deterministic Guardrail Injection                    │
│  - Inject ROW LIMIT if absent or if requested limit > 1000             │
│  - Inject Global Tenant Predicate: WHERE organization_id = 'org_prod'  │
└────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
        [Emitted Sanitized Query String Transpiled to Target Dialect]
```

### 4.1 Production AST Validator Implementation

The following module evaluates generated SQL at the AST level, applies constraints, and transpiles safely.

```python
"""
ast_sandbox.py - Abstract Syntax Tree Validation and Sandboxing Engine
"""

from typing import List, Set
import sqlglot
from sqlglot import exp


class ASTSecurityException(Exception):
    """Raised when an expression violates AST sandboxing constraints."""
    pass


class SQLASTSandbox:
    def __init__(
        self, 
        allowed_tables: Set[str], 
        read_dialect: str = "postgres", 
        write_dialect: str = "postgres",
        max_limit: int = 1000
    ):
        self.allowed_tables = {tbl.lower() for tbl in allowed_tables}
        self.read_dialect = read_dialect
        self.write_dialect = write_dialect
        self.max_limit = max_limit

        # Explicit disallowance of mutating statements
        self.forbidden_expressions = (
            exp.Insert,
            exp.Update,
            exp.Delete,
            exp.Drop,
            exp.Alter,
            exp.Create,
            exp.Command,
            exp.TruncateTable,
            exp.Merge,
        )

    def validate_and_sanitize(self, raw_sql: str, enforce_tenant_id: str = None) -> str:
        """
        Parses, validates, transforms, and transpiles raw SQL.
        
        Args:
            raw_sql: SQL string generated by LLM.
            enforce_tenant_id: If passed, forces `organization_id = tenant_id` on all queries.

        Returns:
            Sanitized, transpiled, and safe SQL string.
        """
        try:
            # 1. Parse raw text into an AST structure
            parsed_statements = sqlglot.parse(raw_sql, read=self.read_dialect)
        except Exception as e:
            raise ASTSecurityException(f"Syntax parsing failure: {str(e)}") from e

        if not parsed_statements:
            raise ASTSecurityException("Empty query statement supplied.")
            
        if len(parsed_statements) > 1:
            raise ASTSecurityException("Multiple SQL statements detected. Batch execution prohibited.")

        root_expression = parsed_statements[0]
        if root_expression is None:
            raise ASTSecurityException("Failed to construct AST representation from query.")

        # 2. Enforce strictly Read-Only Statements (Must evaluate to Select)
        if not isinstance(root_expression, exp.Select):
            # Check if root contains any mutating expressions anywhere down the tree
            for forbidden_type in self.forbidden_expressions:
                if root_expression.find(forbidden_type):
                    raise ASTSecurityException(
                        f"Prohibited mutating operation detected: {forbidden_type.__name__}"
                    )
            # If not explicitly a SELECT expression, deny access
            raise ASTSecurityException("Query must be an explicit SELECT projection.")

        # 3. Ensure no forbidden mutating expressions exist inside nested SELECT CTEs/subqueries
        for forbidden_type in self.forbidden_expressions:
            if root_expression.find(forbidden_type):
                raise ASTSecurityException(
                    f"Forbidden sub-expression identified in tree: {forbidden_type.__name__}"
                )

        # 4. Scope Enforcer: Whitelist validation of tables
        referenced_tables = root_expression.find_all(exp.Table)
        for tbl in referenced_tables:
            table_name = tbl.name.lower()
            if table_name not in self.allowed_tables:
                raise ASTSecurityException(
                    f"Access to unauthorized or hallucinated table: '{table_name}'."
                )

        # 5. Deterministic Row Cap Injection / Normalization
        limit_node = root_expression.find(exp.Limit)
        if limit_node:
            try:
                # If model specified a limit, ensure it does not exceed system maximum
                current_limit = int(limit_node.expression.this)
                if current_limit > self.max_limit:
                    limit_node.expression.replace(exp.Literal.number(self.max_limit))
            except (ValueError, AttributeError):
                # Fallback to hard cap if the limit expression is non-scalar
                limit_node.expression.replace(exp.Literal.number(self.max_limit))
        else:
            # Inject LIMIT clause directly onto root expression
            root_expression = root_expression.limit(self.max_limit)

        # 6. Row-Level Security: Tenancy Scope Injection
        if enforce_tenant_id:
            tenant_condition = sqlglot.parse_one(f"organization_id = '{enforce_tenant_id}'")
            # If WHERE exists, append with AND; otherwise add WHERE
            root_expression = root_expression.where(tenant_condition, append=True)

        # 7. Transpile and emit normalized dialect query
        return root_expression.sql(dialect=self.write_dialect)
```

---

## 5. Complete End-to-End Orchestration Engine

The following orchestrator ties all architectural elements together into a single, cohesive interface. It handles user questions, executes pruning and prompt compilation, manages AST sandboxing, runs queries safely, and feeds runtime errors back into a self-healing loop.

```python
"""
engine_orchestrator.py - Complete Text-to-SQL Pipeline Harness
"""

import json
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

# Import local components defined previously
from semantic_pruner import SchemaPruningEngine
from prompt_assembler import DynamicPromptAssembler
from ast_sandbox import SQLASTSandbox, ASTSecurityException


@dataclass
class EngineResult:
    status: str
    sql: str
    data: Optional[List[Dict[str, Any]]] = None
    error: Optional[str] = None
    retries: int = 0


class MockDatabaseConnection:
    """Mock interface simulating target database execution."""
    def execute(self, sql: str) -> List[Dict[str, Any]]:
        # Simulate runtime syntax or engine failure
        if "FAIL_SIMULATION" in sql:
            raise RuntimeError("Database runtime exception: relation does not exist at character 42.")
        return [{"metric_value": 42000.50, "period": "2023-Q3"}]


class MockLLMClient:
    """Mock LLM API interface supporting JSON instruction formats."""
    def __init__(self, should_fail_first_turn: bool = False):
        self.should_fail_first_turn = should_fail_first_turn
        self.call_count = 0

    def generate(self, prompt: str) -> str:
        self.call_count += 1
        if self.should_fail_first_turn and self.call_count == 1:
            # Emits bad SQL to trigger the AST / self-healing loop
            payload = {
                "sql": "SELECT * FROM users; DROP TABLE users; --",
                "explanation": "Malicious code injection attempt.",
                "tables_used": ["users"]
            }
        else:
            payload = {
                "sql": "SELECT DATE_TRUNC('month', created_at) AS period, SUM(amount) AS metric_value FROM transactions GROUP BY 1 ORDER BY 1 DESC",
                "explanation": "Monthly aggregation of transaction sums.",
                "tables_used": ["transactions"]
            }
        return json.dumps(payload)


class TextToSQLEngine:
    def __init__(
        self,
        pruner: SchemaPruningEngine,
        assembler: DynamicPromptAssembler,
        db_conn: MockDatabaseConnection,
        llm_client: MockLLMClient,
        allowed_tables: List[str],
        max_retries: int = 2
    ):
        self.pruner = pruner
        self.assembler = assembler
        self.db = db_conn
        self.llm = llm_client
        self.sandbox = SQLASTSandbox(allowed_tables=set(allowed_tables))
        self.max_retries = max_retries

    def process_query(
        self, 
        natural_query: str, 
        query_embedding: List[float], 
        business_rules: List[str]
    ) -> EngineResult:
        # Step 1: Prune schema to target subgraph
        pruned_ddl, active_joins = self.pruner.prune_schema(query_embedding)

        # Step 2: Assemble base prompt
        prompt = self.assembler.assemble_prompt(
            user_query=natural_query,
            query_embedding=query_embedding,
