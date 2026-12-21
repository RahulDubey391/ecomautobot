# Production Project Nessie & Iceberg Git-for-Data Engine

This starter kit provides a production-grade implementation of Git-style lakehouse branching, Write-Audit-Publish (WAP) workflows, and zero-copy development sandboxes using **Apache Iceberg**, **Project Nessie**, and **MinIO S3** storage.

---

## Architecture Overview

- **Project Nessie**: Git-like catalog tracking Lakehouse commits, references, and zero-copy branches.
- **Apache Iceberg (REST Catalog)**: ACID table format querying metadata and Parquet files over S3.
- **MinIO**: High-performance S3-compatible local object store.
- **Write-Audit-Publish (WAP)**: Isolates writes onto a dedicated staging branch, validates invariants against strict data contracts, and commits into `main` atomically.

---

## Prerequisites

- **Docker & Docker Compose** (v2.20+)
- **Python 3.10+**

---

## Quickstart

### 1. Start Lakehouse Infrastructure

Run the background services (Nessie REST Catalog & MinIO S3):

```bash
docker compose up -d
```

Verify containers are healthy:
```bash
docker compose ps
```
- Nessie REST API: `http://localhost:19120`
- MinIO S3 API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001` (user: `minioadmin`, pass: `minioadmin`)

### 2. Configure Environment & Dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 3. Run the End-to-End Pipeline Demo

Execute the complete branching, isolation, and WAP lifecycle:

```bash
python src/demo_runner.py
```

---

## Key Workflows Demonstrated

1. **Zero-Copy Test Sandbox (`sandbox/analytics-exp`)**:
   Mutates data on a feature branch without impacting consumers reading `main`.
2. **Write-Audit-Publish Pattern (`etl/wap-batch-...`)**:
   Stages ingestion batches on isolated branches, runs assertion queries, and fast-forward merges into production upon passing.
3. **Branch Cleanup**:
   Prunes temporary ETL branches post-merge to maintain a clean metadata lineage.
