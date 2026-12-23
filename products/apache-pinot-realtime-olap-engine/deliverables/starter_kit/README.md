# Production Apache Pinot Real-Time OLAP Starter Kit

This starter kit provides a production-grade, runnable Apache Pinot architecture featuring:
- **Low-Latency Streaming Ingestion** via Apache Kafka
- **Star-Tree Indexing** configured for high-concurrency sub-50ms user-facing queries
- **Real-Time Consumer** segment tiering and automated partition ingestion
- **End-to-End Orchestration** with Docker Compose and Python pipeline

---

## Architecture Overview

```
[ Synthetic Producer ] 
        │ (10k+ msgs/sec)
        ▼
   [ Apache Kafka ]  (Topic: user-events)
        │
        ▼ (Stream Ingestion via LowLevelConsumer)
[ Apache Pinot Server (Real-time Segment & StarTree Pre-Aggregations) ]
        ▲
        │ (Sub-second SQL Query Execution)
 [ Apache Pinot Broker ] ◄─── [ Query Benchmark Driver ]
```

- **Pinot Controller (`:9000`)**: Manages metadata via Zookeeper and cluster topologies.
- **Pinot Broker (`:8099`)**: Routes queries, merges intermediate results from servers.
- **Pinot Server (`:8098`)**: Ingests directly from Kafka into memory-mapped columnar chunks with pre-aggregated Star-Tree leaves.

---

## Prerequisites

1. **Docker & Docker Compose** (v20+ / Compose v2)
2. **Python 3.10+**

---

## Quickstart

### 1. Launch the Cluster

```bash
docker compose up -d
```

Wait roughly 20-30 seconds for the Pinot Controller, Broker, Server, Zookeeper, and Kafka to initialize. Check status:
```bash
docker compose ps
```

Verify Pinot Console:
- Pinot Controller Web UI: [http://localhost:9000](http://localhost:9000)

### 2. Set Up Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run the Automated Pipeline & Benchmark

```bash
python src/pipeline.py
```

The pipeline will:
1. Register the `user_events` schema and `user_events_REALTIME` table definition configured with Star-Tree pre-aggregation on `(country, device, eventType)`.
2. Stream 12,000 real-time synthetic user events into the Kafka broker (`user-events` topic).
3. Allow Pinot's real-time consumer to consume and build segments.
4. Execute analytical SQL queries with index hints and benchmark roundtrip + internal query scan times.

---

## Star-Tree Index Configuration

Inspect `pinot_config/user_events_table.json`:

```json
"starTreeIndexConfigs": [
  {
    "dimensionsSplitOrder": ["country", "device", "eventType"],
    "functionColumnPairs": ["COUNT__*", "SUM__revenue", "AVG__latencyMs"],
    "maxLeafRecords": 1000
  }
]
```

Queries matching these aggregation dimensions and functions bypass scanning raw records and directly evaluate the Star-Tree leaf nodes, reducing scanned documents by 90%+ and delivering execution times under 20ms at scale.

---

## Teardown

To stop and purge all container data:

```bash
docker compose down -v
```
