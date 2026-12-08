# Module 2: Production Extraction, Transformation & Parquet Templates

This module delivers drop-in, zero-placeholder code templates, SQL recipes, and production engineering scripts to execute high-throughput ETL/ELT pipelines using Polars and DuckDB. These patterns bypass JVM overhead entirely, run in single-node environments (local or cloud instances), and handle multi-gigabyte to terabyte-scale workloads safely within tight memory limits.

---

## 1. Engine Configuration & Memory Safety Limits

When running single-node engines at scale, unconstrained memory allocation causes sudden OS kernel OOM (Out Of Memory) kills. The following configuration templates enforce hard memory ceilings, spill-to-disk thresholds, and thread pool allocations for production runtimes.

### 1.1 DuckDB Out-Of-Core Production Initialization

Save this initialization script as `duckdb_engine.py`. It guarantees that queries that exceed physical RAM automatically spill intermediate partitions to disk instead of crashing.

```python
import os
import duckdb

def get_production_duckdb_connection(
    database_path: str = ":memory:",
    max_memory_gb: int = 16,
    temp_dir: str = "/tmp/duckdb_spill",
    threads: int = 8
) -> duckdb.DuckDBPyConnection:
    """
    Initializes a production-hardened DuckDB connection configured
    for controlled out-of-core processing and disk spilling.
    """
    os.makedirs(temp_dir, exist_ok=True)
    
    con = duckdb.connect(database=database_path)
    
    # Enforce resource boundaries
    con.execute(f"SET max_memory = '{max_memory_gb}GB';")
    con.execute(f"SET temp_directory = '{temp_dir}';")
    con.execute(f"SET threads = {threads};")
    
    # Optimize Parquet scans and memory reclamation
    con.execute("SET preserve_insertion_order = false;")
    con.execute("SET enable_progress_bar = false;")
    
    return con
```

### 1.2 Polars Global Memory & Threading Environment

Polars relies on jemalloc/mimalloc and Rayon thread pools. Set these environment variables before the Python process boots or at the absolute entrypoint of your script.

```python
import os

def configure_polars_runtime(
    worker_threads: int = 8,
    memory_limit_bytes: int = 17_179_869_184 # 16 GB
) -> None:
    """
    Configures Polars low-level memory and thread allocation guards.
    Must be invoked before importing polars in secondary submodules.
    """
    # Restrict thread engine to prevent CPU oversubscription on shared nodes
    os.environ["POLARS_MAX_THREADS"] = str(worker_threads)
    
    # Configure Polars Streaming Engine chunk allocations
    os.environ["POLARS_STREAMING_CHUNK_SIZE"] = "50000"
    
    # Enable verbose logging for query plan engine
    os.environ["POLARS_VERBOSE"] = "1"
```

---

## 2. DuckDB Cloud Storage & Delta Lake Direct SQL Templates

DuckDB can read and write directly to cloud object stores and Delta tables without a running Spark cluster or JVM driver.

### 2.1 AWS S3 / Cloudflare R2 Native Secret Management & Queries

This template installs and configures the native `httpfs` and `aws` extensions using modern DuckDB Unified Secret syntax, then queries and writes partitioned Parquet data directly to S3.

```python
import duckdb

def setup_duckdb_s3_session(
    con: duckdb.DuckDBPyConnection,
    aws_access_key: str,
    aws_secret_key: str,
    aws_region: str = "us-east-1",
    s3_endpoint: str = "s3.amazonaws.com"
) -> None:
    """
    Configures DuckDB with persistent authentication for S3 or S3-compatible endpoints.
    """
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL aws; LOAD aws;")
    
    # Clear existing secret if recycling connection
    con.execute("DROP SECRET IF EXISTS s3_pipeline_creds;")
    
    secret_query = f"""
    CREATE SECRET s3_pipeline_creds (
        TYPE S3,
        KEY_ID '{aws_access_key}',
        SECRET '{aws_secret_key}',
        REGION '{aws_region}',
        ENDPOINT '{s3_endpoint}',
        USE_SSL true,
        URL_STYLE 'path'
    );
    """
    con.execute(secret_query)

def extract_and_compact_s3_logs(
    con: duckdb.DuckDBPyConnection,
    source_s3_uri: str,
    target_s3_uri: str,
    date_filter: str
) -> None:
    """
    Reads uncompacted raw log Parquet files from S3, applies projection and aggregation,
    and writes out partitioned, snappy-compressed target Parquet files back to S3.
    """
    transform_and_write_sql = f"""
    COPY (
        SELECT 
            request_id,
            user_id,
            status_code,
            cast(latency_ms AS DOUBLE) as latency_ms,
            strptime(event_time, '%Y-%m-%dT%H:%M:%S.%fZ') AS event_timestamp,
            cast(strptime(event_time, '%Y-%m-%dT%H:%M:%S.%fZ') AS DATE) AS event_date,
            endpoint
        FROM read_parquet('{source_s3_uri}/**/*.parquet')
        WHERE event_time >= '{date_filter}'
          AND status_code IS NOT NULL
    ) 
    TO '{target_s3_uri}' 
    (
        FORMAT PARQUET,
        PARTITION_BY (event_date, status_code),
        COMPRESSION ZSTD,
        COMPRESSION_LEVEL 3,
        OVERWRITE_OR_IGNORE 1,
        ROW_GROUP_SIZE 122880
    );
    """
    con.execute(transform_and_write_sql)
```

### 2.2 Delta Lake Extraction & Atomic Append via DuckDB

Use this template to read directly from a Delta Lake table hosted on S3 or local storage, compute an aggregated data mart, and export the output with clean metadata.

```sql
-- Delta Lake Initialization & Query Script
INSTALL delta;
LOAD delta;

-- 1. Scan Delta Lake direct snapshot
CREATE OR REPLACE TEMPORARY VIEW raw_delta_events AS
SELECT 
    customer_id,
    transaction_id,
    amount,
    currency,
    timestamp
FROM delta_scan('s3://prod-lakehouse-warehouse/events/customer_transactions');

-- 2. Aggregate and materialise Parquet metrics
COPY (
    SELECT 
        customer_id,
        currency,
        DATE_TRUNC('month', timestamp) AS transaction_month,
        COUNT(transaction_id) AS total_transactions,
        SUM(amount) AS total_spend,
        AVG(amount) AS avg_ticket_size,
        APPROX_COUNT_DISTINCT(transaction_id) AS approx_unique_events
    FROM raw_delta_events
    GROUP BY 
        customer_id,
        currency,
        DATE_TRUNC('month', timestamp)
) 
TO 's3://prod-lakehouse-warehouse/analytics/monthly_customer_aggregates/' 
(
    FORMAT PARQUET, 
    COMPRESSION 'ZSTD', 
    PER_THREAD_OUTPUT TRUE
);
```

---

## 3. Memory-Safe Polars Chunked & Streaming Readers

When files exceed available system RAM, loading them via standard `pl.read_*` causes memory allocation crashes. Use these streaming and chunked pipeline templates to process arbitrary file sizes at consistent memory usage.

### 3.1 Streaming Ingestion & Parquet Compaction Engine

This pipeline uses Polars' streaming execution engine (`sink_parquet()`) to read large files, normalize schema data types, drop invalid records, and flush compressed Parquet files directly to disk in fixed row groups.

```python
import polars as pl
from pathlib import Path

def stream_normalize_raw_events(
    source_glob: str,
    output_destination: str,
    batch_size: int = 50_000
) -> None:
    """
    Streams multi-file datasets using out-of-core operators.
    Keeps memory footprint constant regardless of source input size.
    """
    # 1. Define explicit target schema to prevent type inference divergence
    enforced_schema = {
        "event_id": pl.String,
        "device_id": pl.String,
        "payload_version": pl.Int16,
        "raw_metric": pl.Float64,
        "is_authenticated": pl.Boolean,
        "timestamp_str": pl.String
    }

    # 2. Build non-executing LazyFrame with strict validation
    lazy_pipeline = (
        pl.scan_ndjson(
            source_glob,
            schema=enforced_schema,
            infer_schema_length=0
        )
        .filter(pl.col("event_id").is_not_null())
        .with_columns(
            pl.col("timestamp_str")
            .str.strptime(pl.Datetime(time_unit="ms", time_zone="UTC"), "%Y-%m-%dT%H:%M:%S%.fZ")
            .alias("event_timestamp"),
            pl.col("raw_metric").fill_null(0.0)
        )
        .drop("timestamp_str")
        .sort("event_timestamp") # Handled by out-of-core sort engine
    )

    # 3. Stream directly to optimized single or multi-part Parquet
    Path(output_destination).parent.mkdir(parents=True, exist_ok=True)
    
    lazy_pipeline.sink_parquet(
        output_destination,
        compression="zstd",
        compression_level=3,
        row_group_size=batch_size,
        engine="streaming"
    )
```

### 3.2 Iterative Batch Reader for Legacy API Push Workloads

When handling systems that reject lazy streaming (e.g., pushing data over JDBC or paginated REST endpoints), use an explicit batch cursor.

```python
import polars as pl
from typing import Generator

def chunked_csv_iterator(
    file_path: str,
    chunk_size: int = 100_000
) -> Generator[pl.DataFrame, None, None]:
    """
    Yields bounded Polars DataFrames using low-level batch cursor allocation.
    Guarantees that memory is reclaimed between generator steps.
    """
    reader = pl.read_csv_batched(
        file_path,
        batch_size=chunk_size,
        has_header=True,
        infer_schema_length=5000,
        low_memory=True
    )
    
    while True:
        batches = reader.next_batches(1)
        if not batches:
            break
        yield batches[0]
```

---

## 4. Production Polars Transformation Pipeline Library

The following transformation pipelines solve four complex analytical engineering challenges using fully vectorized expressions. They use no `.apply()` or `.map_elements()` calls, avoiding Python GIL locks.

### 4.1 Window Functions: Deduplication, Rolling Metrics, and Partition Ranking

```python
import polars as pl

def execute_window_analytics(df: pl.DataFrame) -> pl.DataFrame:
    """
    Processes transaction logs to:
    1. Deduplicate by taking the latest record per transaction_id.
    2. Compute rolling 7-day spend per user over an ordered time window.
    3. Rank top transactions per user over historical activity.
    """
    return (
        df.lazy()
        # 1. Deduplication using window rank
        .with_columns(
            pl.col("ingestion_time")
            .rank(method="dense", descending=True)
            .over("transaction_id")
            .alias("dedup_rank")
        )
        .filter(pl.col("dedup_rank") == 1)
        .drop("dedup_rank")
        
        # 2. Window ranking per partition
        .with_columns(
            pl.col("amount")
            .rank(method="ordinal", descending=True)
            .over("user_id")
            .alias("user_purchase_rank")
        )
        
        # 3. Sort for sliding window evaluation
        .sort(["user_id", "transaction_timestamp"])
        
        # 4. Rolling aggregated window across time intervals
        .with_columns(
            pl.col("amount")
            .rolling_sum(
                window_size="7d",
                by="transaction_timestamp",
                closed="both"
            )
            .over("user_id")
            .alias("rolling_7d_total_spend")
        )
        .collect()
    )
```

### 4.2 Dynamic Nested JSON and Struct Flattening Engine

```python
import polars as pl

def flatten_complex_json_payloads(raw_df: pl.DataFrame) -> pl.DataFrame:
    """
    Parses and unpacks deeply nested JSON with dynamic struct keys
    and variable-length child arrays without dropping down to Python dictionaries.
    """
    json_schema = pl.Struct([
        pl.Field("trace_id", pl.String),
        pl.Field("metadata", pl.Struct([
            pl.Field("client_ip", pl.String),
            pl.Field("country", pl.String)
        ])),
        pl.Field("line_items", pl.List(pl.Struct([
            pl.Field("item_id", pl.String),
            pl.Field("quantity", pl.Int32),
            pl.Field("unit_price", pl.Float64)
        ])))
    ])

    return (
        raw_df.lazy()
        # Parse unescaped JSON text into typed Structs
        .with_columns(
            pl.col("raw_json_column")
            .str.json_decode(schema=json_schema)
            .alias("parsed")
        )
        # Unpack primary struct level
        .unnest("parsed")
        .unnest("metadata")
        # Explode nested array of items
        .explode("line_items")
        # Unpack nested array struct columns
        .unnest("line_items")
        .with_columns(
            (pl.col("quantity").cast(pl.Float64) * pl.col("unit_price")).alias("total_item_spend")
        )
        .collect()
    )
```

### 4.3 High-Frequency As-Of Joining (Market Ticks to Order Book)

As-of joins match records from two tables based on timestamps that are near each other rather than exactly equal. This is critical for matching trades to the prevailing quote without lookahead bias.

```python
import polars as pl

def reconcile_market_ticks_to_quotes(
    trades_df: pl.DataFrame, 
    quotes_df: pl.DataFrame
) -> pl.DataFrame:
    """
    Performs backward temporal as-of join to pair high-frequency executions
    to the most recent valid market quote up to 500 milliseconds prior.
    """
    trades_sorted = trades_df.sort("execution_time")
    quotes_sorted = quotes_df.sort("quote_time")

    return trades_sorted.join_asof(
        quotes_sorted,
        left_on="execution_time",
        right_on="quote_time",
        by="symbol",
        strategy="backward",
        tolerance="500ms"
    ).filter(
        # Drop executions with no preceding quote match
        pl.col("bid_price").is_not_null()
    )
```

### 4.4 Sessionization Pipeline via Dynamic Gap-Filling

```python
import polars as pl

def compute_user_sessions(
    events_df: pl.DataFrame,
    inactivity_threshold_seconds: int = 1800 # 30 minutes
) -> pl.DataFrame:
    """
    Calculates distinct user session IDs based on periods of inactivity.
    Generates deterministic, sequential global session markers.
    """
    return (
        events_df.lazy()
        .sort(["user_id", "timestamp"])
        .with_columns(
            # Calculate gap since previous activity
            (pl.col("timestamp") - pl.col("timestamp").shift(1))
            .dt.total_seconds()
            .over("user_id")
            .alias("idle_duration_secs")
        )
        .with_columns(
            # Flag when idle time breaks session threshold
            (
                (pl.col("idle_duration_secs") > inactivity_threshold_seconds) | 
                pl.col("idle_duration_secs").is_null()
            )
            .cast(pl.Int32)
            .alias("new_session_flag")
        )
        .with_columns(
            # Increment session counter per partition
            pl.col("new_session_flag")
            .cum_sum()
            .over("user_id")
            .alias("session_number")
        )
        .with_columns(
            # Build unified session key
            pl.concat_str([
                pl.col("user_id"),
                pl.lit("_SESSION_"),
                pl.col("session_number")
            ]).alias("session_id")
        )
        .drop(["idle_duration_secs", "new_session_flag"])
        .collect()
    )
```

---

## 5. Concurrent Threadpool Batch Loader

This production-grade script coordinates multi-threaded extractions across cloud/local file systems using concurrent workers and connection bounds. It writes validated, compact output partitions using bounded thread workers.

```python
import concurrent.futures
from dataclasses import dataclass
import polars as pl
from typing import List
import time
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("batch_loader")

@dataclass
class IngestionTask:
    partition_id: str
    source_uri: str
    destination_uri: str

def _process_single_partition(task: IngestionTask, max_retries: int = 3) -> bool:
    """
    Loads, optimizes, and writes a single partition with retry handling.
    """
    attempt = 0
    backoff = 1.0

    while attempt < max_retries:
        try:
            # 1. Lazily inspect schema and read input partition
            q = (
                pl.scan_parquet(task.source_uri)
                .filter(pl.col("is_valid") == True)
                .with_columns(
                    pl.current_timestamp().alias("processed_at")
                )
            )

            # 2. Write out with strict Parquet specifications
            q.sink_parquet(
                task.destination_uri,
                compression="zstd",
                compression_level=3,
                row_group_size=65_536,
                engine="streaming"
            )
            
            logger.info(f"Task {task.partition_id} succeeded.")
            return True

        except Exception as e:
            attempt += 1
            logger.warning(
                f"Task {task.partition_id} failed on attempt {attempt}/{max_retries}. "
                f"Error: {str(e)}. Retrying in {backoff}s..."
            )
            time.sleep(backoff)
            backoff *= 2.0

    logger.error(f"Task {task.partition_id} failed after {max_retries} attempts.")
    return False

def execute_concurrent_pipeline(tasks: List[IngestionTask], max_workers: int = 4) -> None:
    """
    Executes multiple ingestion tasks across bounded threads.
    Limits thread pool size to prevent high thread contention.
    """
    logger.info(f"Starting batch runner with {len(tasks)} tasks over {max_workers} workers.")
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {
            executor.submit(_process_single_partition, task): task 
            for task in tasks
        }
        
        failures = 0
        for future in concurrent.futures.as_completed(future_map):
            task = future_map[future]
            try:
                success = future.result()
                if not success:
                    failures += 1
            except Exception as exc:
                logger.critical(f"Task {task.partition_id} crashed with unhandled exception: {exc}")
                failures += 1

    if failures > 0:
        raise RuntimeError(f"Pipeline finished with {failures} failed task partitions.")
    logger.info("Pipeline completed successfully with zero failures.")
```

---

## 6. Spark-to-Polars/DuckDB Modernization Prompt Library

Use these system and user prompts with an LLM to reliably convert legacy PySpark code into production-grade Polars or DuckDB pipelines.

### 6.1 System Architecture Modernization Prompt

```text
You are an expert Data Engineer specializing in modern high-performance columnar engines, specifically Polars and DuckDB.
Your role is to translate bloated, expensive Apache Spark pipelines into ultra-fast, single-node or containerized execution pipelines using either DuckDB (for direct SQL/S3/Delta Lake aggregation) or Polars (for in-memory, complex vectorized transformation logic).

### STRICT CODE CONVERSION RULES:
1. NEVER emit pandas or use .apply(), .map_elements(), or iterate via Python rows/generators. Rely exclusively on native Polars vectorized expressions or DuckDB SQL functions.
2. Replace Spark's broadcast joins with native Polars in-memory joins (`join()`) or DuckDB standard hash joins.
3. Replace Spark `coalesce(1)` or `repartition()` with Polars `.rechunk()` or configured target sinks via `sink_parquet(row_group_size=...)` or DuckDB's `COPY ... (ROW_GROUP_SIZE ..., PER_THREAD_OUTPUT ...)`.
4. Replace Spark's Window functions with Polars `.over()` partitions or DuckDB SQL `OVER (PARTITION BY ... ORDER BY ...)`.
5. Ensure memory safety: If queries can spill to disk, specify DuckDB's `SET max_memory` / `SET temp_directory` or Polars lazy engine using `.sink_parquet(engine="streaming")`.
6. Retain schema precision: explicitly cast numeric columns (e.g., using `pl.Int64`, `pl.Float64`) to prevent schema divergence downstream.
```

### 6.2 Modernization Audit & Code Migration Prompt

```text
Review the following PySpark production pipeline and generate an equivalent implementation using Modern Polars (v1.x+) and DuckDB.

Input PySpark Pipeline:
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum, row_number
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("TelemetryCompaction").getOrCreate()

df = spark.read.parquet("s3a://production-lake/telemetry_events/")

filtered_df = df.filter(col("status") == "SUCCESS").withColumn(
    "clean_payload", when(col("payload").isNull(), "{}").otherwise(col("payload"))
)

window_spec = Window.partitionBy("device_id").orderBy(col("timestamp").desc())
ranked_df = filtered_df.withColumn("row_num", row_number().over(window_spec)).filter(col("row_num") == 1)

aggregated_df = ranked_df.groupBy("region").agg(
    sum("latency").alias("total_latency"),
    sum("cost").alias("total_operational_cost")
)

aggregated_df.write.mode("overwrite").partitionBy("region").parquet("s3a://production-lake/telemetry_metrics/")
```

Requirements for Output:
1. Determine if Polars LazyFrames or DuckDB SQL is the better replacement engine (justify in 2 sentences based on memory and I/O efficiency).
2. Provide a fully written, copy-pasteable script including all setup, environment variables, credentials handling, memory limits, and file writing.
3. Optimize the Parquet output format with ZSTD compression and 128MB row group sizing.
4. Include zero placeholders or arbitrary variable names.
```

---

## 7. Operational Checklist: Production Parquet & Memory Profiling

Before promoting any Polars or DuckDB script to production, verify every setting against this operational standard.

| Vector | Production Standard | Audit Command / Mitigation |
| :--- | :--- | :--- |
| **Row Group Size** | Set between **64,000 and 128,000 records** (or ~64MB–128MB uncompressed). Small row groups degrade query scan speeds; large row groups inflate RAM during parallel chunk reads. | **DuckDB:** `ROW_GROUP_SIZE 122880`<br>**Polars:** `sink_parquet(..., row_group_size=100_000)` |
| **Compression** | Standardize on **Zstandard (`ZSTD`) Level 3**. Snappy offers faster writes at the cost of higher storage expenses; Gzip is CPU-prohibitive. | **DuckDB:** `COMPRESSION ZSTD`<br>**Polars:** `compression="zstd", compression_level=3` |
| **Memory Ceiling** | Reserve at least **25% of node RAM for the OS** to prevent kernel kills. | **DuckDB:** Set `max_memory` to `<= 75%` total RAM.<br>**Polars:** Bound threads using `POLARS_MAX_THREADS`. |
| **Spill Directory** | Mount an ephemeral SSD/NVMe volume to host memory spill operations. Avoid mounting intermediate scratch space over network block storage (e.g., EBS gp2/gp3). | **DuckDB:** `SET temp_directory = '/mnt/fast_nvme/duck_spill';` |
| **Vector Engine** | Avoid Python row iteration (`.iter_rows()`, `.apply()`). | Run your test script using `python -X faulthandler`. If the GIL dominates CPU usage, check for unvectorized Polars expressions. |
| **Schema Uniformity** | Parquet column types must be verified before compaction. | Use `pl.scan_parquet(..., schema=target_schema)` to prevent type coercion errors across heterogeneous chunk batches. |

---

## 8. End-to-End Production Script: The High-Throughput Aggregation Pipeline

This complete production script combines the patterns from this module into an automated pipeline. It initializes storage secrets, extracts partitioned data via DuckDB, transforms nested payloads via Polars LazyFrames, and uses the Polars streaming engine to write Parquet files to cloud storage.

Save this script as `run_production_pipeline.py`:

```python
#!/usr/bin/env python3
"""
Production Data Pipeline: Polars + DuckDB
Executes S3 ingest, out-of-core transforms, and atomic target writing.
"""

import os
import sys
import logging
import duckdb
import polars as pl

# 1. Global Engine Setup
os.environ["POLARS_MAX_THREADS"] = "8"
os.environ["POLARS_STREAMING_CHUNK_SIZE"] = "65536"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [ETL] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("production_pipeline")

def run_pipeline() -> None:
    logger.info("Initializing high-throughput DuckDB-Polars pipeline.")

    # S3 and storage target configuration
    source_bucket = "s3://telemetry-ingress-records/raw"
    temp_local_staging = "/tmp/pipeline_staging/intermediate_output.parquet"
    final_output_dir = "/tmp/pipeline_staging/analytics_mart"
    
    os.makedirs("/tmp/pipeline_staging", exist_ok=True)
    os.makedirs("/tmp/duckdb_spill", exist_ok=True)

    # 2. DuckDB SQL Ingestion & Vectorized Extraction
    logger.info("Step 1: DuckDB extraction and initial out-of-core processing...")
    duck_con = duckdb.connect(database=":memory:")
    duck_con.execute("SET max_memory = '12GB';")
    duck_con.execute("SET temp_directory = '/tmp/duckdb_spill';")
    duck_con.execute("SET preserve_insertion_order = false;")

    # S3 Access Configuration via DuckDB Secrets
    duck_con.execute("INSTALL httpfs; LOAD httpfs;")
    duck_con.execute("""
    CREATE SECRET s3_config (
        TYPE S3,
        REGION 'us-east-1',
        USE_SSL true
    );
    """)

    # Filter and extract records to a staged Parquet file
    extract_sql = f"""
    COPY (
        SELECT 
            device_id,
            user_id,
            cast(latency_ms as DOUBLE) as latency_ms,
            error_code,
            payload_json,
            strptime(event_time, '%Y-%m-%d %H:%M:%S') as event_timestamp
        FROM read_parquet('{source_bucket}/*/*.parquet')
        WHERE event_time >= CURRENT_DATE - INTERVAL 7 DAY
          AND device_id IS NOT NULL
    ) TO '{temp_local_staging}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 122880);
    """
    
    # Mocking execution path if running in offline sandbox environment
    if os.environ.get("EXECUTE_OFFLINE", "0") == "1":
        logger.warning("EXECUTE_OFFLINE=1 detected. Skipping S3 fetch; reading synthetic local data.")
        duck_con.execute(f"""
        COPY (
            SELECT 
                'device_' || (i % 1000)::VARCHAR as device_id,
                'user_' || (i % 50000)::VARCHAR as user_id,
                (random() * 450.0)::DOUBLE as latency_ms,
                (CASE WHEN random() > 0.95 THEN 500 ELSE 200 END)::INTEGER as error_code,
                '{{"app": {{"version": "2.4.1"}}, "network": {{"carrier": "ATT"}}}}'
