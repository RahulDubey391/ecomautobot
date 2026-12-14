---
title: How to Build Low-Latency Streaming Lakehouses with Apache Hudi and CDC
published: true
tags: dataengineering, opensource, programming, devops
---

Ingesting high-volume Change Data Capture (CDC) streams into cloud object stores like Amazon S3, Google Cloud Storage, or Azure Data Lake Storage presents a classic storage paradox: columnar formats like Apache Parquet offer fast analytical scans, but they are fundamentally immutable.

Every time an upstream relational record updates or deletes, rewriting entire 128MB Parquet files creates massive write amplification, spikes compute spend, and pushes lakehouse freshness SLAs from seconds to hours.

To build a true real-time streaming lakehouse, you need an engine that handles record-level mutations natively. Here is how Apache Hudi solves this through its storage topology, Merge-on-Read (MoR) engine, and record-level indexing.

---

### ⚡ 1. The Anatomy of Hudi Storage: File Groups and File Slices

Hudi abstracts cloud storage into a clear hierarchical structure: **Table → Partition → File Group → File Slice**.

```
[Lakehouse Partition: region=us-east/year=2025/month=03]
 │
 ├── File Group: fg_a1b2c3d4-0001
 │    │
 │    ├── File Slice 1 (Compacted / Base Commit: 20250330100000)
 │    │    └── base_a1b2c3d4-0001_1-0-1_20250330100000.parquet
 │    │
 │    └── File Slice 2 (Active Ingestion / Delta Commit: 20250330100500)
 │         ├── base_a1b2c3d4-0001_1-0-1_20250330100000.parquet (Shared Base)
 │         ├── .fg_a1b2c3d4-0001_20250330100000.log.1_1-0-1 (Avro Log Block)
 │         └── .fg_a1b2c3d4-0001_20250330100000.log.2_1-0-2 (Avro Log Block: Inserts/Updates)
```

- **File Group (`HoodieFileGroup`)**: A unique identifier (`fileId`) mapped to a discrete subset of keys within a single partition.
- **File Slice (`HoodieFileSlice`)**: A point-in-time materialization of a File Group. In a Merge-on-Read (MoR) table, a file slice consists of a columnar Parquet **Base File** and one or more append-only **Delta Log Files** (`.log.*`).
- **Log Blocks**: Instead of rewriting Parquet files on every batch, streaming writes land in fast, append-only Avro log blocks:
  - `HoodieDataBlock`: Contains vectorized incoming updates and inserts.
  - `HoodieDeleteBlock`: Contains lightweight key-tombstones (`<RecordKey, OrderingVal>`) to purge deleted data without rewriting existing columns.

---

### 🛠️ 2. Configuring a Production Spark Streaming MoR Pipeline

When consuming real-time events from Kafka or Debezium, write into a Hudi Merge-on-Read table using Spark Structured Streaming. This ensures low-latency commits without generating tiny, fragmented Parquet files.

```scala
val cdcStream = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "broker:9092")
  .option("subscribe", "cdc.inventory.orders")
  .load()
  .selectExpr("CAST(value AS STRING) as json_payload")
  .select(from_json($"json_payload", orderSchema).as("data"))
  .select("data.*")

val hudiWriteQuery = cdcStream.writeStream
  .format("hudi")
  .option("hoodie.table.name", "orders_stream_lakehouse")
  .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
  .option("hoodie.datasource.write.operation", "upsert")
  .option("hoodie.datasource.write.recordkey.field", "order_id")
  .option("hoodie.datasource.write.precombine.field", "updated_at")
  .option("hoodie.datasource.write.partitionpath.field", "order_date")
  .option("hoodie.datasource.write.hive_style_partitioning", "true")
  // Indexing & Compaction Tuning
  .option("hoodie.index.type", "RECORD_INDEX")
  .option("hoodie.compact.inline", "false")
  .option("hoodie.compact.schedule.inline", "true")
  .option("hoodie.compact.inline.max.delta.commits", "5")
  .option("checkpointLocation", "s3://lakehouse-checkpoints/orders/")
  .outputMode("append")
  .start("s3://lakehouse-warehouse/orders/")
```

Key configuration takeaways:
- **`precombine.field`**: Guarantees deterministic out-of-order resolution by picking the record with the latest timestamp (`updated_at`).
- **`hoodie.compact.inline=false`**: Never run heavy compaction inside the streaming write thread; schedule delta commits and compact asynchronously.

---

### 📌 3. Tuning Indexing: Bloom Filters vs. Record-Level Index

The bottleneck of any CDC upsert engine is key location: *where does this updated key live?*

1. **Bloom Filter Index (Default)**: Compares record keys against Bloom filters stored in Parquet footers. While lightweight, high-volume updates across millions of files cause search overhead during partition scans.
2. **Record-Level Index (RLI)**: Introduced in modern Hudi versions, RLI maintains an internal metadata partition mapping `record_key -> (partition, fileId)`. Lookups drop from $O(N)$ Parquet header scans to microsecond point lookups, making it the ideal choice for streaming pipelines with random update distributions across partitions.

---

### 🚀 Take Your Streaming Lakehouse Further

Building an enterprise-grade lakehouse requires more than basic upserts—you need robust multi-engine concurrency (Spark, Flink, Trino), automated cleaner service orchestration, delta commit rollback handling, and fine-tuned schema evolution.

👉 Check out the full **[Production Apache Hudi & Stream Lakehouse Engine Playbook](https://pallavipanda.gumroad.com/l/apache-hudi-stream-lakehouse-engine)** for end-to-end architecture diagrams, production Flink and Spark job configs, and real-world deployment patterns.