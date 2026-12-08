---
title: Ditching Spark Clusters: Building Zero-Overhead Pipelines with Polars and DuckDB
published: true
tags: python, dataengineering, opensource, programming
---

For over a decade, engineering teams defaulted to distributed computing runtimes—chiefly Apache Spark—whenever operational datasets crossed single-node RAM limits. But this architectural default introduces compounding friction: JVM garbage collection stalls, Py4J serialization latency, shuffle partition skew, multi-minute cluster cold-starts, and complex cluster lifecycle orchestration.

Modern cloud hardware economics have fundamentally inverted this tradeoff. A single cloud instance (such as an AWS `r7i.16xlarge` with 64 vCPUs and 512 GiB of RAM) delivers memory and compute bandwidth that drastically outperforms network shuffles across 10Gbps or 25Gbps switches. 

By migrating from distributed compute runtimes to embedded, in-process columnar engines—specifically **Polars** and **DuckDB**—you eliminate the network boundary completely. Your pipelines run inside a single OS process using vectorized SIMD execution and direct memory-mapped I/O.

Here is how to combine both engines to build blazing-fast, serverless data lake pipelines.

---

### ⚡ Pattern 1: Zero-Copy Pointer Exchange via Arrow C Data Interface

You do not need to choose strictly between Polars and DuckDB. Polars excels at expressive dataframe manipulation and multithreaded expressions via Rust's Rayon, while DuckDB delivers state-of-the-art vectorised SQL, out-of-core sorting, and native Parquet/Delta lake pushdowns.

Instead of serializing data to disk or passing records through JSON/Python dictionaries, leverage the Arrow C Data Interface via PyCapsules to share memory between engines in nanoseconds with zero memory copies:

```python
import duckdb
import polars as pl

# 1. Expressive lazy data cleaning in Polars
lazy_df = (
    pl.scan_parquet("s3://warehouse/events/*.parquet")
    .filter(pl.col("event_status") == "COMPLETED")
    .with_columns(
        normalized_amount=pl.col("raw_amount") / 100.0,
        event_date=pl.col("timestamp").dt.date()
    )
)

# 2. Collect into Polars DataFrame
cleaned_df = lazy_df.collect()

# 3. Query Polars directly inside DuckDB via Arrow zero-copy
con = duckdb.connect()
query = """
    SELECT 
        event_date,
        approx_count_distinct(user_id) as daily_active_users,
        SUM(normalized_amount) as total_volume,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY normalized_amount) as p95_volume
    FROM cleaned_df
    GROUP BY event_date
    ORDER BY event_date DESC
"""

# DuckDB seamlessly registers 'cleaned_df' Arrow pointer
aggregated_result = con.execute(query).arrow()
final_df = pl.from_arrow(aggregated_result)
```

---

### 🛠️ Pattern 2: Serverless Delta Lake & S3 Querying with DuckDB

Instead of managing heavy compute workers to extract data from cloud object storage, run DuckDB embedded inside your orchestrator task (such as an AWS ECS task or Airflow worker). DuckDB automatically handles HTTP range requests to download only the Parquet metadata and columns required by your query:

```python
import duckdb

con = duckdb.connect()

# Configure credentials and object store extensions
con.execute("""
    INSTALL httpfs;
    LOAD httpfs;
    INSTALL delta;
    LOAD delta;
    
    SET s3_region='us-east-1';
    SET s3_url_style='vhost';
""")

# Read Delta transaction log and compute window metrics directly in-place
con.execute("""
    COPY (
        WITH raw_delta AS (
            SELECT 
                account_id,
                transaction_time,
                amount,
                ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY transaction_time DESC) as rn
            FROM delta_scan('s3://my-lakehouse/tables/transactions')
            WHERE transaction_time >= CURRENT_DATE - INTERVAL 30 DAY
        )
        SELECT account_id, transaction_time, amount
        FROM raw_delta
        WHERE rn = 1
    ) TO 's3://my-lakehouse/curated/latest_snapshots.parquet' 
    (FORMAT PARQUET, COMPRESSION ZSTD);
""")
```

---

### 🚀 Pattern 3: True Out-Of-Core Streaming with Polars

What happens when your dataset size exceeds physical RAM on your host? You still don't need a distributed Spark cluster. Polars provides a streaming execution engine that breaks queries into morsels that process incrementally without exhausting system memory:

```python
import polars as pl

# Streaming execution reads chunks into memory sequentially
q = (
    pl.scan_parquet("large_dataset/*.parquet")
    .filter(pl.col("metric_value") > 0)
    .group_by(["tenant_id", "category"])
    .agg([
        pl.col("metric_value").mean().alias("avg_metric"),
        pl.col("metric_value").max().alias("max_metric"),
        pl.len().alias("record_count")
    ])
    .sort("record_count", descending=True)
)

# Execute in streaming mode (spills to disk if RAM ceiling is reached)
q.sink_parquet(
    "output/aggregated_metrics.parquet",
    compression="zstd",
    maintain_order=False
)
```

---

### 📌 Modern Data Engineering Checklist

Before launching a distributed cluster for your next workload, run through this architectural check:

1. **Uncompressed working set < 1 TB?** A single modern multi-core instance running Polars/DuckDB will run faster and without network serialization bottlenecks.
2. **Network bottlenecks:** Eliminate Py4J bridges and driver-worker shuffle serialization using native Arrow memory representations.
3. **Simplicity:** Shift from complex orchestration dependencies to single container tasks that spin up in sub-second intervals.

👉 If you want complete end-to-end architectures, production deployment templates, and tuning guides, check out the complete **[Modern Polars & DuckDB Data Pipeline Playbook](https://pallavipanda.gumroad.com/l/polars-duckdb-fast-data-pipeline)** to rebuild your pipelines for speed and simplicity.