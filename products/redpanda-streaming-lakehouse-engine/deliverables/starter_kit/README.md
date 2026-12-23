# Production Redpanda Streaming Lakehouse Engine Starter Kit

This starter kit provides a hands-on, zero-JVM streaming lakehouse pipeline leveraging:
- **Redpanda**: C++ based sub-millisecond Kafka-compatible streaming engine with built-in Schema Registry.
- **Redpanda Connect (formerly Benthos)**: Ultra-fast, zero-JVM stream transformation and tiered object offloading engine.
- **MinIO S3**: High-performance S3-compatible Lakehouse storage tier.
- **DuckDB**: Fast in-process analytical engine querying tiered JSON/Parquet Lakehouse storage directly over S3.

---

## Architecture Flow

```
[Python Avro Producer] (FastAvro + Wire Format)
       │
       ▼
[Redpanda Broker] (financial.transactions) <──> [Schema Registry: 18081]
       │
       ▼ (Sub-millisecond pull)
[Redpanda Connect Engine]
  ├── Parse & Validate Avro Schema
  ├── Bloblang Transformations & Partition Tagging
  └── Micro-batch write (count=50 / interval=2s)
       │
       ▼
[MinIO S3 Lakehouse Bucket] (s3://lakehouse/data/transactions/dt=YYYY-MM-DD/)
       │
       ▼
[DuckDB / PyIceberg Reader] (Direct SQL Lakehouse Analytics)
```

---

## Prerequisites

- Docker & Docker Compose
- Python 3.10+

---

## 1. Start Infrastructure

Launch the complete local cluster (Redpanda, Redpanda Console, MinIO, and Redpanda Connect):

```bash
docker compose up -d
```

Verify that the containers are healthy:
```bash
docker compose ps
```

Services available:
- **Redpanda Console**: [http://localhost:8080](http://localhost:8080)
- **Redpanda Broker**: `localhost:19092`
- **Schema Registry**: `http://localhost:18081`
- **MinIO Console**: [http://localhost:9001](http://localhost:9001) (`minioadmin` / `minioadmin`)

---

## 2. Python Environment Setup

Create a virtual environment and install the dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

---

## 3. Produce Schema-Enforced Events

Run the event producer. This script automatically registers the Avro transaction schema with Redpanda Schema Registry, generates synthetic transactions with Confluent wire-format headers, and dispatches them:

```bash
python src/producer.py
```

Open Redpanda Console at [http://localhost:8080](http://localhost:8080) to inspect the topic `financial.transactions` and its registered Avro schema.

---

## 4. Query the Streaming Lakehouse Tier

Redpanda Connect processes incoming streaming events, decodes Avro payloads, partitions records by event date, and stages them directly into MinIO S3.

Execute DuckDB to query the tiered lakehouse:

```bash
python src/lakehouse_query.py
```

Output displays aggregated financial volume, merchant stats, and partition paths populated in real-time.

---

## 5. Teardown

To clean up all local containers and volumes:

```bash
docker compose down -v
```
