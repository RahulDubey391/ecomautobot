# Modern Polars & DuckDB Data Pipeline Playbook

This starter kit provides a production-grade blueprint for building zero-overhead, multi-gigabyte/terabyte data pipelines using **Polars LazyFrames** and **DuckDB** over **S3, Parquet, and Delta Lake**—completely eliminating the infrastructure cost and cluster overhead of Apache Spark for single-node vertical workloads.

## Architecture Overview

```
[MinIO (S3-Compatible Object Store) / Local Parquet & Delta Tables]
          │                                 │
          ▼                                 ▼
[Polars Streaming LazyFrames]       [DuckDB In-Process Engine]
 (High-throughput ETL / Windows)     (Complex SQL, Joins, Delta Lake Queries)
          │                                 │
          └───────────► Parquet / Delta ◄───┘
```

## Prerequisites

- Python 3.10+
- Docker & Docker Compose (optional, for local S3 MinIO testing)

## Quickstart

### 1. Set Up Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 2. (Optional) Start Local S3 (MinIO)

```bash
docker compose up -d
```

### 3. Generate Realistic Sample Data

Generate partitioned multi-tenant e-commerce Parquet telemetry data:

```bash
python src/data_generator.py --records 250000 --out-dir ./data/raw
```

### 4. Execute the Polars & DuckDB Pipeline

Run the complete benchmark and transformation flow:

```bash
python src/pipeline.py
```

This will:
1. Execute a streaming Polars `LazyFrame` aggregation pipeline with window functions.
2. Write results into a Delta Lake table with schema enforcement and versioning.
3. Query the Delta Lake table directly using DuckDB without any Spark JVM dependencies.
4. Output real-time execution metrics and comparison reports.