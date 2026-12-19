---
title: How to Build a Lakehouse Metric Store for Agentic AI and SQL Engines
published: true
tags: dataengineering, ai, python, opensource
---

The modern lakehouse pattern cleanly separates compute from storage. You store data in open table formats like Apache Iceberg, and you query it with Trino, DuckDB, or Spark. However, without a centralized semantic layer, business logic remains scattered across BI dashboards, dbt models, ad-hoc Python notebooks, and LLM prompts.

When three different teams query "Monthly Active Users" or "Gross Margin," they often compute different numbers. Worse, when LLMs generate raw SQL against raw tables, they hallucinate column relationships and produce inaccurate aggregations.

Here is how to decouple business semantics from both storage and compute to deliver reliable metrics to human analysts and AI agents alike.

---

### ⚡ 1. Centralize Metric Definitions via Declarative Specs

Instead of letting downstream tools implement SQL formulas, define business metrics once in declarative YAML. A robust metric specification separates measures (aggregations), dimensions (grouping attributes), and relational joins.

```yaml
version: 1.0
metric_model: customer_revenue
table_reference: iceberg.analytics.fct_orders

dimensions:
  - name: order_date
    type: time
    column: order_timestamp
    granularities: [day, week, month, quarter, year]
  - name: customer_segment
    type: categorical
    column: segment

measures:
  - name: total_revenue
    description: "Sum of finalized transactions excluding refunds"
    expression: "sum(case when status = 'COMPLETED' then amount else 0 end)"
    agg_type: custom
  - name: order_count
    expression: "count(distinct order_id)"
    agg_type: count_distinct
```

By treating this configuration as source-controlled code, you establish a contract. No client constructs raw aggregation clauses directly.

---

### 🛠️ 2. Compile Declarative Queries to Native Engine Dialects

A semantic engine operates as an intermediate compiler. It ingests an intent-based query (e.g., `metric: total_revenue`, `by: customer_segment`), validates access policies (ABAC), builds an Abstract Syntax Tree (AST), and pushes the optimized SQL down to your execution engine.

You can route workloads dynamically based on query characteristics:
* **Interactive / Micro-analytics:** Compile directly to DuckDB on local Arrow buffers.
* **Large-scale distributed scans:** Compile to Trino SQL to query Iceberg manifests in parallel.

```python
class SemanticQueryCompiler:
    def __init__(self, spec_registry, engine="duckdb"):
        self.registry = spec_registry
        self.engine = engine

    def compile(self, metric_name: str, dimensions: list[str], time_filter: str) -> str:
        metric = self.registry.get_measure(metric_name)
        dim_cols = [self.registry.get_dimension(d).column for d in dimensions]
        
        group_by = f"GROUP BY {', '.join(str(i+1) for i in range(len(dim_cols)))}" if dim_cols else ""
        select_clause = ", ".join(dim_cols + [f"{metric.expression} AS {metric_name}"])
        
        sql = f"""
        SELECT {select_clause}
        FROM {self.registry.table_reference}
        WHERE {time_filter}
        {group_by}
        """
        return sql.strip()
```

---

### 📌 3. Expose Hallucination-Free Interfaces for Agentic AI

When generative AI agents write raw SQL, schema ambiguity leads to faulty joins and invalid where clauses. Integrating an agent via a Model Context Protocol (MCP) tool or function call removes raw SQL generation entirely.

Instead of prompting the agent to write SQL, expose semantic operations:

```python
# Schema exposed to the LLM agent via function calling
agent_tools = [
    {
        "name": "query_lakehouse_metrics",
        "description": "Retrieve trusted business metrics without raw SQL",
        "parameters": {
            "type": "object",
            "properties": {
                "metrics": {"type": "array", "items": {"type": "string"}},
                "dimensions": {"type": "array", "items": {"type": "string"}},
                "start_date": {"type": "string"},
                "end_date": {"type": "string"}
            },
            "required": ["metrics", "start_date", "end_date"]
        }
    }
]
```

The LLM agent outputs structured parameters (`metrics=['total_revenue']`), the semantic engine translates them to dialect-specific SQL, executes it against Iceberg, and returns clean tabular data to the agent context.

---

### 🚀 Architectural Checklist for Production

Before deploying your semantic layer into production, ensure you have addressed these components:

1. **Dynamic Caching Hierarchies:** Cache pre-aggregated rollups in DuckDB or memory, falling back to Iceberg scans only for cold data.
2. **Dialect Adaptation:** Isolate SQL dialect emission (Trino vs. DuckDB vs. Snowflake) behind a visitor pattern.
3. **Fine-Grained ABAC:** Filter metrics and dimensions dynamically based on caller identity (BI user vs. automated bot).

👉 If you want a complete, ready-to-run implementation with architecture templates, compiler source code, caching strategies, and agentic AI integration patterns, check out the full [Production Metric Store & Lakehouse Semantic Layer Engine](https://pallavipanda.gumroad.com/l/metric-store-semantic-layer-engine) playbook.