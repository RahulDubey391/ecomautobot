# Production Apache Flink & Streaming Lakehouse Starter Kit

This repository provides a fully reproducible, containerized local environment for real-time stream processing with **Apache Flink** and an **Apache Iceberg** lakehouse sink on S3-compatible storage (**MinIO**).

## Architecture Overview

- **Message Broker:** Redpanda (Kafka API compatible) for high-throughput raw event ingestion.
- **Stream Engine:** Apache Flink 1.18 (JobManager & TaskManager) configured with Iceberg connector runtime and S3/MinIO plugins.
- **Lakehouse Catalog & Storage:** Apache Iceberg REST catalog backed by MinIO object storage.
- **Stream Pipeline:** Python/PyFlink application with event-time watermarking, anomaly detection, and streaming transactional commits into Iceberg.

---

## Prerequisites

- Docker & Docker Compose v2+
- Python 3.10+ (for local producer & verification tools)
- `curl` and `jq` (optional, for inspecting MinIO and REST catalog)

---

## Quickstart

### 1. Launch Infrastructure

Start Redpanda, MinIO, the Iceberg REST catalog, and the Flink cluster:

```bash
cp .env.example .env
docker compose up -d
```

Check cluster status:
- Flink Dashboard: [http://localhost:8081](http://localhost:8081)
- MinIO Console: [http://localhost:9001](http://localhost:9001) (User: `admin`, Password: `password123`)
- Iceberg REST Catalog: [http://localhost:8181](http://localhost:8181)

### 2. Set Up Local Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Generate Real-Time Event Stream

Run the synthetic financial transaction generator in a background terminal. This generates out-of-order events with periodic anomalies:

```bash
python src/producer.py
```

### 4. Submit the Flink Lakehouse Streaming Job

Execute the streaming pipeline inside the Flink JobManager container:

```bash
docker compose exec jobmanager flink run \
  -py /opt/src/streaming_pipeline.py
```

Alternatively, run the pipeline directly using Flink SQL client:

```bash
docker compose exec jobmanager sql-client.sh -f /opt/sql/iceberg_lakehouse.sql
```

### 5. Inspect and Query the Iceberg Lakehouse

Inspect the written Parquet data files and snapshots committed by Flink using PyIceberg:

```bash
python -c "
from pyiceberg.catalog import load_catalog
catalog = load_catalog('demo', **{
    'type': 'rest',
    'uri': 'http://localhost:8181',
    's3.endpoint': 'http://localhost:9000',
    's3.access-key-id': 'admin',
    's3.secret-access-key': 'password123'
})
table = catalog.load_table('lakehouse.transactions_sink')
print(f'Snapshots committed: {len(table.snapshots())}')
print(table.scan().to_arrow().to_pandas().head())
"
```

### 6. Clean Up

```bash
docker compose down -v
```
