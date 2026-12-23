---
title: Architecting Sub-Second Real-Time OLAP with Apache Pinot and Kafka
published: true
tags: dataengineering, opensource, devops, tutorial
---

Serving interactive, user-facing analytics directly on high-throughput event streams exposes the fundamental limits of modern data architectures. Traditional cloud data warehouses excel at complex batch transformations, but when thousands of concurrent users demand multi-dimensional slice-and-dice queries on live data with p99 latencies under 100 milliseconds, analytical warehouses buckle under concurrency costs and refresh latencies.

Pre-computing aggregates into key-value stores like Redis or Cassandra solves the latency problem, but it destroys ad-hoc exploratory filtering across high-cardinality dimensions. 

Apache Pinot bridges this exact gap: a distributed, columnar OLAP datastore designed to handle 100,000+ analytical queries per second directly against raw streaming ingestion pipelines.

Here is how to design and tune a production Pinot cluster for sub-second analytical performance.

---

### ⚡ 1. The Real-Time Scatter-Gather Topology

To scale analytical workloads independently of ingestion throughput, Pinot decouples query coordination from segment storage via Apache Helix and ZooKeeper:

* **Brokers**: Receive incoming SQL queries, prune non-matching segments based on metadata, scatter sub-queries to responsible servers, and gather/merge intermediate results.
* **Real-Time Servers**: Ingest records directly from streaming partitions (e.g., Apache Kafka), maintain in-memory consuming segments, and periodically flush them into immutable columnar segments stored locally on NVMe drives.
* **Deep Store (S3/GCS)**: Acts as the durable, long-term source of truth for committed segments.

By leveraging low-level Kafka consumer partitions, each Pinot real-time server consumes directly from designated topic partitions, allowing dynamic horizontal scaling as stream volume spikes.

---

### 🛠️ 2. Production Real-Time Table Configuration

Configuring a real-time table requires setting up stream ingestion configurations, segment flush thresholds, and inverted indexes for fast filtering. 

Here is a production-tested real-time table definition for streaming clickstream metrics:

```json
{
  "tableName": "pageViews_REALTIME",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "eventTimestamp",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "7",
    "segmentPushType": "APPEND",
    "segmentAssignmentStrategy": "BalanceNumSegmentAssignmentStrategy",
    "replicasPerPartition": "2"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "invertedIndexColumns": ["userId", "pageType", "country"],
    "rangeIndexColumns": ["eventTimestamp", "durationMs"],
    "streamConfigs": {
      "streamType": "kafka",
      "stream.kafka.consumer.type": "lowlevel",
      "stream.kafka.topic.name": "events.clickstream.v1",
      "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
      "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
      "stream.kafka.zk.broker.url": "zookeeper:2181",
      "stream.kafka.broker.list": "kafka-broker:9092",
      "realtime.segment.flush.threshold.rows": "500000",
      "realtime.segment.flush.threshold.time": "6h",
      "realtime.segment.flush.threshold.segment.size": "250M"
    }
  }
}
```

📌 **Key Rules for Production Ingestion:**
1. **Use `lowlevel` consumer routing:** Ensures deterministic segment generation per partition and enables exactly-once processing semantics.
2. **Multi-condition segment flushing:** Combine row counts (`500000`), temporal limits (`6h`), and segment sizing (`250M`) to prevent creating microscopic segments that degrade scatter-gather efficiency.

---

### 🚀 3. Accelerating Aggregations with Star-Tree Indexing

Even with columnar layouts and SIMD-vectorized scans, queries computing `COUNT(*)`, `SUM(revenue)`, or `AVG(latency)` across billions of rows will eventually breach strict SLAs. Pinot addresses this without full materialization through the **Star-Tree Index**.

A Star-Tree index pre-aggregates specific metric columns across configurable dimension combinations directly inside the segment file during segment generation:

```json
"starTreeIndexConfigs": [
  {
    "dimensionSplitOrder": ["country", "deviceType", "pageType"],
    "skipStarNodeCreationForDimensions": [],
    "functionColumnPairs": [
      "COUNT(*)",
      "SUM__revenue",
      "AVG__durationMs"
    ],
    "maxLeafRecords": 10000
  }
]
```

When a query matches the defined dimensions and aggregation functions, the Pinot execution engine traverses the pre-aggregated tree in `O(log N)` time instead of scanning millions of leaf records. Unmatched queries automatically fall back to standard columnar segment scanning.

---

### 📌 Production Architecture Checklist

* [ ] **Tiered Storage**: Implement a hybrid table architecture combining real-time ingestion with offline historical backfills sourced from Parquet/Iceberg in object storage.
* [ ] **Memory Tuning**: Pin frequently filtered dimension dictionaries to direct off-heap memory via `MMAP` buffer allocations.
* [ ] **Dedup / Upsert Support**: For mutable data (such as delivery updates or status changes), configure Pinot's in-memory primary key upsert managers to bypass expensive batch joins.

---

### Level Up Your Real-Time Data Infrastructure

If you are designing low-latency architectures for real-time dashboards, user-facing telemetry, or automated fraud detection systems, having proven configs and production blueprints saves weeks of cluster tuning.

👉 Check out the full **[Production Apache Pinot Real-Time OLAP Engine](https://pallavipanda.gumroad.com/l/apache-pinot-realtime-olap-engine)** guide for end-to-end Terraform templates, Kafka ingestion patterns, Star-Tree tuning playbooks, and hybrid lakehouse operational runbooks.