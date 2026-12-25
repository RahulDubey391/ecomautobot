# Production SQLMesh & Virtual Lakehouse Engine Starter Kit

This starter kit demonstrates how to architect a modern virtual lakehouse using **SQLMesh** and **DuckDB**. It demonstrates zero-copy virtual environments, automated schema migrations, column-level lineage tracking, and embedded data contracts with automated audits.

## Prerequisites

- Python 3.10+
- Git

## Quickstart

1. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Execute the automated pipeline runner:**
   Run the Python-driven pipeline manager to seed data, inspect column-level lineage, and execute zero-copy virtual environment plans:
   ```bash
   python scripts/run_virtual_pipeline.py
   ```

4. **Using the SQLMesh CLI directly:**
   You can also interact with the project using native SQLMesh CLI commands:
   ```bash
   # Preview environment changes and plan migrations
   sqlmesh plan dev

   # Apply changes to development environment
   sqlmesh plan dev --auto-apply

   # Promote verified dev state to production (virtual zero-copy promotion)
   sqlmesh plan prod --auto-apply

   # View column-level lineage for the customer lifetime value mart
   sqlmesh lineage lakehouse.fct_customer_ltv
   ```

## Key Architectural Patterns

- **Zero-Copy Virtual Data Environments**: Fast environment branching (`dev`, `prod`) using SQLMesh view-swapping and pointer redirection over DuckDB.
- **Column-Level Lineage**: Automated graph extraction determining exact upstream dependencies for every target metric column.
- **Built-in Quality Audits**: Contract assertions (`not_null`, `unique_values`) executed prior to environment promotion.
