# Production Delta Lake & Databricks Architecture Starter Kit

This starter kit provides a local, end-to-end implementation of enterprise Delta Lake patterns: Medallion Architecture (Bronze -> Silver -> Gold), Liquid Clustering, automated ACID upserts (MERGE CDC), Delta table maintenance, and Unity Catalog governance DDL.

## Prerequisites

- Python 3.10+
- Java 11 or 17 (required for Apache Spark runtime)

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

3. **Run the Delta Lake Pipeline & Liquid Clustering Engine:**
   ```bash
   python src/dlt_pipeline_simulator.py
   ```

4. **Inspect Generated Tables & Metrics:**
   The execution script outputs Delta table history, data quality metrics, and demonstrates Liquid Clustering performance optimization on local storage (`/tmp/delta_lake_warehouse`).

5. **Review Enterprise Unity Catalog DDL:**
   Inspect `sql/unity_catalog_governance.sql` for 3-level namespace configuration, row-level security (RLS), column masking, tag-based governance, and Liquid Clustering migration scripts.
