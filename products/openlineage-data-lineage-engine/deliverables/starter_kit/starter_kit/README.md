# Production OpenLineage & Automated Data Lineage Engine

This starter kit provides a production-grade implementation of OpenLineage event generation, automated SQL column-level lineage extraction, and downstream impact/blast-radius analysis across data pipelines.

## Architecture Overview

- **OpenLineage Emitter (`src/lineage_emitter.py`)**: Emits OpenLineage v1 compliant events (`START`, `COMPLETE`) containing Dataset schemas, Output Dataset facets, and Column-Level Lineage facets (`columnLineage`).
- **SQL Lineage Extractor (`src/sql_parser.py`)**: Parses SQL DDL/DML (Spark SQL / dbt dialect) using AST/parsing primitives to discover input tables, output targets, and column mapping expressions without manual annotations.
- **Blast Radius & Impact Analyzer (`src/impact_analyzer.py`)**: Ingests emitted lineage graphs into a directional acyclic graph (`networkx`) to perform automated blast-radius calculations when an upstream column or table schema changes.

## Prerequisites

- Python 3.10+
- Docker & Docker Compose (optional, for running local Marquez UI backend)

## Quickstart

### 1. Install Dependencies

```bash
cd starter_kit
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. (Optional) Start Marquez Lineage Backend

```bash
docker compose up -d
```
Marquez web UI will be available at `http://localhost:3000` and API endpoint at `http://localhost:5000/api/v1`.

### 3. Run the End-to-End Pipeline & Impact Analysis

Execute the end-to-end pipeline script which simulates Spark and dbt transformations, parses column lineage, emits OpenLineage events, and performs an impact analysis:

```bash
python src/main.py
```

### 4. Run Column-Level Blast Radius Inspection

Test impact analysis directly on arbitrary columns:

```bash
python src/impact_analyzer.py --table bronze.raw_orders --column customer_id
```
