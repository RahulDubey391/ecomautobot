# Production ClickHouse Real-Time Analytics Engine

A production-grade starter kit demonstrating sub-second analytics, decoupled real-time ingestion from Kafka/Redpanda into ClickHouse, and high-performance pre-aggregation using `SummingMergeTree` and `Materialized Views`.

## Architecture Highlights

1. **Zero-Copy Ingestion**: ClickHouse Kafka Engine (`analytics.events_kafka`) directly pulls from the streaming broker.
2. **Materialized Streaming Transform**: A Materialized View (`analytics.mv_events_kafka`) continuously transfers typed data into a partitioned `MergeTree` table (`analytics.events_raw`).
3. **Real-Time Pre-Aggregation**: A second downstream Materialized View maintains aggregated metrics (`analytics.tenant_hourly_stats`) powered by `SummingMergeTree` for sub-10ms multi-tenant queries.
4. **Lifecycle & Retention**: Built-in declarative `TTL` policies prune raw historical data automatically.

## Prerequisites

- Docker and Docker Compose (v2.x+)
- Python 3.10+

## Quickstart

### 1. Launch the Infrastructure
Start ClickHouse and Redpanda (single-node high performance Kafka API):
```bash
docker compose up -d
```

Verify that ClickHouse is up and schemas are created automatically:
```bash
docker compose logs -f clickhouse
```

### 2. Set Up Python Environment
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Ingest Streaming Telemetry
Publish 25,000 synthetic multi-tenant events to Redpanda:
```bash
python src/producer.py --events 25000 --batch-size 1000
```

ClickHouse's background consumer group will continuously drain the topic and hydrate both `events_raw` and `tenant_hourly_stats`.

### 4. Run Analytical Latency Benchmarks
Run the sub-second query benchmark to inspect p50, p95, and p99 execution times across raw and pre-aggregated tables:
```bash
python src/benchmark.py
```

## Verifying in ClickHouse Client
You can connect directly to ClickHouse via HTTP or native client:
```bash
curl -u default:defaultpassword "http://localhost:8123/?query=SELECT+count()+FROM+analytics.events_raw"
```
