# Production Trino & Federated Lakehouse Architecture Engine

Run sub-second distributed SQL federation across Apache Iceberg, S3-compatible object storage (MinIO), and operational OLTP databases (PostgreSQL) with zero vendor lock-in.

## Architecture Overview

```
                                ┌───────────────────────────┐
                                │  Trino Federation Engine  │
                                │   (Distributed SQL CBO)   │
                                └─────────────┬─────────────┘
                                              │
                     ┌────────────────────────┼────────────────────────┐
                     ▼                        ▼                        ▼
          ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐
          │  PostgreSQL (OLTP)  │  │   Iceberg Lakehouse │  │     TPCH Catalog    │
          │   Hot Customer CRM  │  │ MinIO S3 Cold Logs  │  │ Scale Test Datasets │
          └─────────────────────┘  └─────────────────────┘  └─────────────────────┘
```

## Prerequisites

- Docker & Docker Compose (v2.20+)
- Python 3.10+ and `pip`
- 4 GB RAM allocated to Docker

## Quickstart

### 1. Launch Trino and Supporting Infrastructure

```bash
docker compose up -d
```

Verify that Trino and PostgreSQL are healthy:
```bash
docker compose ps
```
Trino web UI will be accessible at [http://localhost:8080](http://localhost:8080).

### 2. Install Local Python Dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Bootstrap Schemas & Seed Data

Execute the seeding script to populate the PostgreSQL transactional database (merchants and user accounts) and create Iceberg tables on S3 object storage:

```bash
python src/setup_and_seed.py
```

### 4. Run Federated Distributed Query Benchmarks

Run the federation engine suite to inspect cost-based query pushdowns, partition pruning, and sub-second cross-engine joins:

```bash
python src/federation_benchmark.py
```
