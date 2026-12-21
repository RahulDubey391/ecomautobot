# Production Unity Catalog OSS Lakehouse Engine Starter Kit

This starter kit demonstrates how to orchestrate, secure, and query a multi-engine lakehouse using Open-Source Unity Catalog (UC OSS), MinIO (S3-compatible object storage), and client query engines with credential vending and row/column-level access control enforcement.

## Architecture Overview

- **Metadata & Governance Layer**: Unity Catalog OSS REST server managing catalogs, schemas, tables, credentials, and access control policies.
- **Storage Layer**: Local MinIO S3-compatible bucket (`s3://lakehouse/`).
- **Data Engines**: PyIceberg, Delta Lake, and DuckDB querying tables governed by Unity Catalog with dynamically vended temporary credentials.
- **Policy Enforcement**: Simulated row-level security (RLS) enforcement using UC table metadata and dynamic predicates.

## Prerequisites

- Docker & Docker Compose v2+
- Python 3.10+
- `curl`

## Quickstart

### 1. Launch Unity Catalog & MinIO

```bash
cp .env.example .env
docker compose up -d
```

Verify that:
- MinIO is accessible at `http://localhost:9001` (User: `admin`, Pass: `password123`)
- Unity Catalog OSS server is accessible at `http://localhost:8080/api/2.1/unity-catalog`

### 2. Set Up Local Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Bootstrap Lakehouse Catalog & Tables

Run the catalog manager to create the storage credential, external location, catalog, schema, and delta/iceberg tables with test transaction records:

```bash
python src/catalog_manager.py
```

### 4. Run Governed Queries with Credential Vending & RLS

Run the engine query runner, demonstrating policy enforcement for two different roles (`analyst_us` and `auditor_eu`):

```bash
python src/governed_query_engine.py
```
