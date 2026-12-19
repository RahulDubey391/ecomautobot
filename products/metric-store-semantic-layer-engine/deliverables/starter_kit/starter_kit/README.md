# Production Metric Store & Lakehouse Semantic Layer Engine

A zero-hallucination semantic layer and declarative metric store built for Lakehouse architectures (DuckDB, Apache Iceberg, Trino) and AI Agent tool calls.

## Overview

AI agents generating ad-hoc SQL frequently produce subtle metric hallucinations (e.g., mismatched grain, incorrect churn formulas, or unhandled deduplications). This starter kit provides:
- **Declarative Semantic Manifest**: Measures, dimensions, joins, and derived metrics defined in YAML.
- **Deterministic SQL Compiler**: Generates optimized pushdown SQL targeting DuckDB or Iceberg/Trino.
- **Agentic Metric API**: REST and Python tool endpoints allowing agents to request metrics by canonical name with strict schema validation and lineage metadata.

## Prerequisites

- Python 3.10+
- Virtual environment manager (`venv` or `conda`)

## Quickstart

1. **Set up virtual environment & dependencies:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Seed Local Lakehouse Data:**
   Generates synthetic customer orders, subscriptions, and products as Parquet tables:
   ```bash
   python -m src.lakehouse
   ```

3. **Run Metric Verification Queries:**
   Compile and test canonical metrics (e.g., `net_revenue`, `active_subscribers`, `arpu`):
   ```bash
   python -m src.compiler
   ```

4. **Start the Semantic Layer API for Agent Tools:**
   ```bash
   uvicorn src.agent_service:app --host 0.0.0.0 --port 8000 --reload
   ```

5. **Inspect OpenAPI Spec & Test Agent Query:**
   Visit `http://localhost:8000/docs` or run a test request:
   ```bash
   curl -X POST http://localhost:8000/api/v1/metrics/query \
     -H "Content-Type: application/json" \
     -d '{
       "metrics": ["net_revenue", "active_subscribers"],
       "dimensions": ["customer_tier"],
       "time_dimension": "created_at",
       "time_grain": "month"
     }'
   ```
