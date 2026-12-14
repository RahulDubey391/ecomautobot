# Production Apache Hudi & Stream Lakehouse Engine Starter Kit

This starter kit provides a production-grade blueprint for building ultra-low-latency streaming lakehouses using Apache Hudi Merge-On-Read (MOR) tables, CDC upsert pipelines, record-level indexing, and incremental change data capture queries.

## Architecture Overview

- **Table Storage Type**: Merge-On-Read (`MERGE_ON_READ`)
  - Writes go into columnar parquet base files + row-oriented log/delta avro files.
  - Read-optimized view provides fast columnar reads, while the Real-time view merges base and log records on-the-fly.
- **Indexing**: Global Record Index / Bloom Filter Indexing for $O(1)$ partition-independent upsert lookups.
- **CDC Operations**: Ingestion pipeline maps upstream CDC flags (`op`: `I`, `U`, `D`) directly to Hudi soft/hard deletes (`_hoodie_is_deleted`).
- **Incremental Views**: Query only the deltas generated between target commit timestamps.

## Prerequisites

- **Python**: 3.9 - 3.11
- **Java**: OpenJDK 11 or 17 (required for Apache Spark)
- **Docker & Docker Compose** (optional: for running MinIO S3 object storage)

## Quickstart

### 1. Environment Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. (Optional) Start MinIO Local Object Store

If you want to simulate AWS S3 storage locally:

```bash
docker compose up -d
```

Access the MinIO console at `http://localhost:9001` (user: `admin`, password: `password123`).

### 3. Generate CDC Event Stream

Run the CDC generator to generate streaming batches of order transactions (inserts, updates, and deletes) into the staging directory:

```bash
python src/cdc_generator.py --output-dir ./data/cdc_stream --batches 3 --events-per-batch 50
```

### 4. Execute Hudi MOR Streaming Pipeline

Process the CDC stream, execute MOR upserts with record-level deduplication, and query both the Real-Time Snapshot and Incremental views:

```bash
python src/hudi_mor_stream_pipeline.py
```

### 5. Inspect Results

The script prints:
- Commit metadata (`_hoodie_commit_time`, `_hoodie_record_key`)
- Real-time snapshot after CDC updates and deletions
- Incremental changes emitted by the latest commit instant
