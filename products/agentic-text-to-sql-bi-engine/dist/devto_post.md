---
title: Beyond Naive Prompting: Building an Agentic Production Text-to-SQL Engine
published: true
tags: ai, python, dataengineering, machinelearning
---

Enterprise Text-to-SQL projects rarely fail because large language models lack SQL fluency. In benchmark environments with isolated tables, standard foundation models generate syntactically correct queries with high accuracy. 

However, in production enterprise environments, naive zero-shot prompt pipelines collapse rapidly. The issues are predictable:

* **Schema bloat:** Enterprise data warehouses feature hundreds of tables and thousands of sparsely documented columns, exhausting context windows.
* **Ambiguous domain semantics:** A user asking for "active churned users this quarter" implies strict organizational business logic not expressed in schema names.
* **Hallucinated joins and silent data bugs:** Models attempt joins across unindexed, non-key strings or invent non-existent relationships.
* **Unsafe execution risks:** Unconstrained model output can accidentally issue heavy joins, cartesian products, or destructive DDL/DML.

To move Text-to-SQL from fragile prototypes to reliable enterprise Conversational BI, query synthesis must be structured as a closed-loop control system. Here are the core patterns required to build a production-grade agentic engine.

---

### ⚡ 1. Dynamic Schema Pruning with Semantic Subgraphs

Stuffing an entire warehouse schema into a prompt guarantees hallucinations. Instead, use a two-tiered pruning system to present the LLM with only the minimal relational subgraph needed for the user's intent.

1. **Vector-Indexed Schema Metadata:** Index table descriptions, column comments, and business metric definitions into an embedding store.
2. **Directed Graph Assembly:** Maintain an in-memory directed graph of your physical foreign keys and virtual business joins.

When a prompt arrives, retrieve the top-$k$ candidate tables based on semantic similarity. Then, traverse your schema graph to resolve the shortest join paths between those tables. Prune all unreferenced columns and inject only this synthesized mini-DDL into the generation context.

---

### 🛠️ 2. AST Validation and Sandboxing with sqlglot

Never send raw LLM output directly to a database engine. Instead, treat the generated string as an untrusted intermediate representation. Parse it into an Abstract Syntax Tree (AST) using a SQL parser like `sqlglot` to enforce query safety deterministically.

```python
import sqlglot
from sqlglot import exp

def sanitize_and_sandbox(raw_sql: str, dialect: str = "postgres") -> str:
    # Parse raw SQL into an AST
    try:
        parsed = sqlglot.parse_one(raw_sql, read=dialect)
    except Exception as e:
        raise ValueError(f"Invalid SQL syntax: {e}")

    # Enforce strictly read-only execution
    forbidden_types = (exp.Insert, exp.Update, exp.Delete, exp.Drop, exp.AlterTable)
    if any(parsed.find(expr) for expr in forbidden_types):
        raise PermissionError("Mutation statements are strictly forbidden.")

    # Guard against uncontrolled table scans by appending a bounded LIMIT
    if not parsed.find(exp.Limit):
        parsed = parsed.limit(1000)

    return parsed.sql(dialect)
```

This layer acts as an immutable boundary. If the AST parser identifies an illegal mutation, an unsupported vendor dialect feature, or unapproved table access, the query is rejected before it touches your query engine.

---

### 🔁 3. Closed-Loop Self-Healing Execution

Even with schema pruning and static AST inspection, execution-level errors (such as type casting mismatches or division-by-zero errors) can still occur. Rather than failing the user interaction, implement an automated remediation loop:

1. **Execution Capture:** Wrap the query execution block to catch engine-level exceptions (e.g., `psycopg2.errors.UndefinedFunction`).
2. **Targeted Diagnostic Context:** Do not send the entire conversation history back to the model. Construct a lightweight repair prompt containing:
   * The generated SQL query.
   * The specific database error message.
   * The targeted table DDL extracted during step 1.
3. **AST Re-Verification:** Pass the re-synthesized SQL back through the AST sandbox before a second execution attempt.

Limiting the self-healing retry budget to a maximum of 2 iterations fixes the majority of mechanical query errors while avoiding infinite looping or latency spikes.

---

### 📌 Production Readiness Checklist

* [ ] **k-NN Few-Shot Store:** Are you injecting golden, curated domain-specific NL/SQL pairs into the prompt based on embedding proximity?
* [ ] **Query Cost Budgeting:** Are you executing an `EXPLAIN` plan prior to full execution to drop cartesian joins or runaway queries?
* [ ] **Dialect Transpilation:** Is your pipeline explicit about handling target engine quirks (e.g., Snowflake vs. BigQuery vs. PostgreSQL syntax)?

---

### 🚀 Taking It Further

Transitioning from basic text-to-SQL to an autonomous, resilient conversational data agent requires cohesive integration between schema graph indexing, strict query parsing, and self-healing state machines.

👉 For complete architectural blueprints, reference implementation templates, and production playbooks, explore the [Production Agentic Text-to-SQL & Conversational BI Engine Playbook](https://pallavipanda.gumroad.com/l/agentic-text-to-sql-bi-engine).