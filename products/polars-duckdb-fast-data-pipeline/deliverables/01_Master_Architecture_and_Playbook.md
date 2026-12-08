# Module 1: In-Process OLAP & Streaming Polars Architecture

## 1. The Architectural Paradigm Shift: In-Process vs. Distributed

For over a decade, data engineering defaulted to distributed computing runtimes—primarily Apache Spark—whenever data volumes exceeded single-node memory capacities. This operational default introduced massive architectural overhead: JVM garbage collection pauses, network serialization costs (SerDe via Kryo/Java), shuffle partition skew, cluster orchestration complexity (Kubernetes operators, YARN, standalone master/worker heartbeats), and multi-minute cluster cold-start times.

Modern hardware economics have made this paradigm obsolete for 95% of enterprise data workloads. A single off-the-shelf cloud instance (such as an AWS `r7i.16xlarge` with 64 vCPUs and 512 GiB of RAM, or an `r7iz` metal instance) provides compute and memory bandwidth that dwarfs distributed shuffles over a 10Gbps or 25Gbps network fabric. 

By shifting from distributed Spark runtimes to embedded, in-process columnar engines—specifically **Polars** and **DuckDB**—you eliminate the network boundary entirely. Computation occurs inside the application process space using direct memory-mapped access and vectorized execution.

```
Distributed Architecture (Spark)
[Driver] <--- Network/RPC ---> [Worker 1 JVM] <--- Shuffle Network ---> [Worker 2 JVM]
                                      |                                        |
                              (JNI / Py4J Bridge)                      (JNI / Py4J Bridge)
                                      |                                        |
                              [Python Executor]                        [Python Executor]

In-Process Architecture (Polars / DuckDB)
+---------------------------------------------------------------------------------------+
| Single Host OS Process (Python Runtime)                                               |
|                                                                                       |
|  PyCapsule / Arrow C Data Interface (Zero-Copy Pointer Exchange)                     |
|         ^                                                                             |
|         v                                                                             |
|  [Polars Engine: Rust Rayon Work-Stealing] <---> [DuckDB: Morsel-Driven Parallelism]  |
|         |                                                      |                      |
|  AVX2 / AVX-512 / NEON Native SIMD Execution     Direct Vectorized Execution Engine   |
|         +---------------------------+--------------------------+                      |
|                                     |                                                 |
|                        Unified Physical Memory Buffer                                 |
+---------------------------------------------------------------------------------------+
                                      |
                            mmap / S3 Object Store
```

### Distributed Spark vs. In-Process Engines: Architectural Decision Matrix

| Dimension | Apache Spark (Cluster) | Polars (In-Process) | DuckDB (In-Process) |
| :--- | :--- | :--- | :--- |
| **Primary Execution Model** | Distributed Tasks (JVM stages/tasks) | Multithreaded Work-Stealing (Rayon/Rust) | Morsel-Driven Parallelism (C++) |
| **Data Interchange** | Internal Row/UnsafeRow, Spark Vector | Apache Arrow Columnar | DuckDB Vectors / Apache Arrow |
| **Memory Overhead** | 2.5x–4.0x data size (JVM heap + off-heap) | 1.05x–1.2x data size | 1.02x–1.15x data size |
| **Scale Envelope** | 100 GB to Petabytes | 1 MB to ~5 TB (Out-of-Core/Streaming) | 1 MB to ~10 TB (Out-of-Core/Spill) |
| **Network Overhead** | Severe (Shuffle network partitioning) | Zero (Shared host memory / local IPC) | Zero (Shared host memory / local IPC) |
| **Cold Start Latency** | 2 to 7 minutes (Cluster provisioning) | < 5 milliseconds | < 10 milliseconds |
| **Cost Profile (1TB ETL)** | ~$28.00–$55.00 (E-MapReduce / Databricks) | ~$1.20–$3.50 (Single Spot EC2) | ~$1.10–$3.20 (Single Spot EC2) |

---

## 2. Low-Level Memory Topologies: Apache Arrow & Zero-Copy Primitives

Both Polars and DuckDB base their memory layouts on the **Apache Arrow Columnar Format** (and the Apache Arrow C Data Interface). Understanding this memory model is non-negotiable for writing memory-safe, deterministic, high-throughput pipelines.

### The Arrow Memory Layout

Arrow organizes columnar arrays into contiguous, 64-byte-aligned memory buffers:
1. **Validity Bitmap**: 1 bit per value, denoting null or non-null.
2. **Offsets Buffer**: 32-bit or 64-bit integers defining the start and end byte positions for variable-length items (strings, binary, lists).
3. **Data Values Buffer**: Contiguous bytes representing the actual data payload.

Because columns are represented as collections of physical pointers, slicing, filtering without re-allocation, and transferring data between Polars and DuckDB requires **zero deserialization**. The pointer array is passed through memory via the C Data Interface (`ArrowArray` and `ArrowSchema` structs).

```
Apache Arrow UTF-8 Column Memory Layout ("alpha", NULL, "omega")

1. Validity Bitmap (1 = Valid, 0 = Null)
+---+---+---+
| 1 | 0 | 1 |  --> Byte: 0b00000101 (0x05)
+---+---+---+

2. Offsets Buffer (Int32)
+---+---+---+----+
| 0 | 5 | 5 | 10 |  --> Values: 0, 5, 5 (for null), 10
+---+---+---+----+

3. Values Buffer (Contiguous bytes: 'a','l','p','h','a','o','m','e','g','a')
+---+---+---+---+---+---+---+---+---+---+
| a | l | p | h | a | o | m | e | g | a |
+---+---+---+---+---+---+---+---+---+---+
```

### The Arrow C Data Interface Exchange Protocol

When Polars exports an Arrow table to DuckDB, the execution flow operates via pointer transfers:
- Polars instantiates an unmanaged `ArrowArray` struct.
- Polars populates the memory addresses pointing to its internal buffers.
- Polars transfers ownership or creates a shared reference via a release callback function.
- DuckDB consumes the pointers directly into its physical operators without copying a single byte.

---

## 3. Engine Selection Framework: Polars vs. DuckDB

Do not treat Polars and DuckDB as direct competitors; treat them as specialized co-processors.

```
                           Workload Ingestion
                                   |
            Is the pipeline expressed as relational SQL or
                 complex Dataframe / Series operations?
                                   |
         +-------------------------+-------------------------+
         |                                                   |
   [ Relational SQL ]                              [ Dataframe / Series ]
         |                                                   |
   Does it require complex,                        Does it require complex windowing,
   multi-table joins, ASOF joins,                  expression-level parallel parsing,
   or arbitrary SQL dialect interop?               or array/nested struct mutation?
         |                                                   |
         v                                                   v
    Use DuckDB                                          Use Polars
         |                                                   |
         +-------------------------+-------------------------+
                                   |
                   Need Unified Analytical Processing?
                                   |
                                   v
             Hybrid In-Process: Polars Data Prep & Structuring
                                   +
                    DuckDB Window & Multi-Way Join Engine
                                   |
                    (Linked via Zero-Copy PyCapsule)
```

### Comparative Capabilities Matrix

| Architectural Feature | Polars Engine | DuckDB Engine | Optimal Strategy |
| :--- | :--- | :--- | :--- |
| **Primary Interface** | LazyFrame Expressions / Rust API | Declarative SQL / Relational API | Match the language of the source domain |
| **Streaming Engine** | Work-stealing pipeline (Chunk-based) | Morsel-driven parallel scheduler | Polars for row/expression heavy; DuckDB for aggregations |
| **Out-of-Core Spill** | Disk streaming on specific operators | Managed buffer pool with block swapping | DuckDB for joins/group-by > RAM |
| **Complex Joins** | Equi-joins, Cross, ASOF | Equi, Non-Equi, ASOF, Spatial, Range | DuckDB for arbitrary/inequality joins |
| **Nested Struct/List** | Native list comprehension, dynamic explode | Standard SQL unnest / struct access | Polars for deep hierarchical manipulations |
| **Direct Object Storage** | Native ObjectStore (Rust crate) | Built-in `httpfs` extension | DuckDB for wildcards across millions of keys |
| **Parquet Predicate Pushdown**| Parquet metadata statistics pruning | Zone map and row-group skipping | DuckDB pushes down across external catalogs |

---

## 4. Hardware Sizing & Vertical Scaling Economics

To size a single-node in-process worker, calculate target memory using this formula:

$$\text{Minimum System RAM} = (\text{Max Concurrent Scan Size} \times 1.5) + (\text{Largest Intermediate Hash Table} \times 2.0)$$

Use this reference sizing table for production single-node instances on AWS:

| Total Dataset Size | Uncompressed Raw Data | Recommended Instance Type | vCPU | System RAM | Local NVMe Scratch Space | Estimated Hourly Cost (Spot) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Up to 100 GB** | ~500 GB | `c6i.8xlarge` | 32 | 64 GiB | 300 GB EBS (gp3) | ~$0.51 / hr |
| **100 GB – 500 GB**| ~2.5 TB | `r6id.8xlarge` | 32 | 256 GiB | 1x 1.9 TB NVMe Direct | ~$0.98 / hr |
| **500 GB – 2 TB** | ~10 TB | `r6id.16xlarge` | 64 | 512 GiB | 2x 1.9 TB NVMe Direct | ~$1.96 / hr |
| **2 TB – 10 TB** | ~50 TB | `r7gd.16xlarge` | 64 | 512 GiB | 2x 3.8 TB NVMe Direct | ~$1.75 / hr |
| **10 TB+** | ~100 TB+ | Split to Parquet Partitions + DuckDB Scan | 128 | 1,024 GiB | Multiple NVMe Array (RAID 0) | ~$5.40 / hr |

---

## 5. Linux Kernel & OS Optimization Runbook

Running high-throughput Arrow workloads requires reconfiguring the Linux Virtual Memory (VM) subsystem to prevent premature termination via the Out-Of-Memory (OOM) killer and mitigate memory fragmentation.

Run the following shell script during host provisioning (or baking into an AMI/Dockerfile entrypoint):

```bash
#!/usr/bin/env bash
# ==============================================================================
# Linux OS Kernel Tuning for High-Throughput In-Process Arrow/DuckDB/Polars
# ==============================================================================
set -euo pipefail

if [[ $EUID -ne 0 ]]; then
   echo "[ERROR] This optimization script must be executed as root." 1>&2
   exit 1
fi

echo "[INFO] Configuring Virtual Memory Subsystem parameters..."

# 1. Prevent aggressive kernel memory overcommit killing the analytical process
# 0 = heuristic overcommit, 1 = always overcommit (dangerous), 2 = do not overcommit
sysctl -w vm.overcommit_memory=0

# 2. Control cache reclamation behavior: lower value prevents aggressive swapping
sysctl -w vm.swappiness=10

# 3. Increase max open file descriptors (DuckDB and Polars scan thousands of Parquet files)
sysctl -w fs.file-max=2097152

# Set user-level resource limits
cat << 'EOF' > /etc/security/limits.d/99-inprocess-analytics.conf
*    soft  nofile  1048576
*    hard  nofile  1048576
*    soft  nproc   unlimited
*    hard  nproc   unlimited
*    soft  memlock unlimited
*    hard  memlock unlimited
EOF

# 4. Configure Transparent Hugepages (THP)
# MADVISE prevents latency spikes while allowing engines using jemalloc/mimalloc to exploit huge pages
if test -f /sys/kernel/mm/transparent_hugepage/enabled; then
   echo madvise > /sys/kernel/mm/transparent_hugepage/enabled
   echo "[INFO] THP enabled mode set to 'madvise'."
fi

if test -f /sys/kernel/mm/transparent_hugepage/defrag; then
   echo madvise > /sys/kernel/mm/transparent_hugepage/defrag
   echo "[INFO] THP defrag mode set to 'madvise'."
fi

# 5. Set NVMe disk scheduler to 'none' to bypass kernel queuing overhead for high IOPS
for nvme_disk in /sys/block/nvme*n1/queue/scheduler; do
    if [ -f "$nvme_disk" ]; then
        echo none > "$nvme_disk"
        echo "[INFO] Configured scheduler 'none' for $nvme_disk"
    fi
done

echo "[SUCCESS] Kernel parameters applied successfully."
```

---

## 6. Production Implementation: Out-of-Core Streaming Polars Pipeline

This pipeline implements a production-grade, out-of-core transformation reading Parquet data from an AWS S3 bucket, applying aggregations, and streaming chunked output back to disk.

```python
"""
Module: production_polars_streaming.py
Description: Production pipeline using Polars Out-Of-Core streaming engine over S3-hosted Parquet.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Final
import polars as pl

# -----------------------------------------------------------------------------
# Configuration and Logging
# -----------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(threadName)s) %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger: Final[logging.Logger] = logging.getLogger("PolarsETL")

# Configure environment limits to prevent system instability
os.environ["POLARS_MAX_THREADS"] = str(os.cpu_count() or 16)
os.environ["POLARS_VERBOSE"] = "1"  # Emits detailed engine execution traces

# Cloud storage configurations
S3_ENDPOINT_URL: Final[str] = os.getenv("AWS_ENDPOINT_URL", "https://s3.us-east-1.amazonaws.com")
SOURCE_BUCKET: Final[str] = "s3://production-analytics-warehouse-us-east-1/telemetry"
TARGET_OUTPUT_PATH: Final[str] = "/mnt/nvme/processed/telemetry_rollup"

# S3 storage options dictionary for Rust ObjectStore integration
STORAGE_OPTIONS: Final[dict[str, str]] = {
    "aws_access_key_id": os.environ["AWS_ACCESS_KEY_ID"],
    "aws_secret_access_key": os.environ["AWS_SECRET_ACCESS_KEY"],
    "aws_region": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    "endpoint_url": S3_ENDPOINT_URL,
}


def build_pipeline_plan(source_uri: str) -> pl.LazyFrame:
    """
    Constructs the unexecuted LazyFrame query graph.
    Demonstrates predicate pushdown, projection pushdown, and expressions.
    """
    logger.info("Building query logical plan...")
    
    # Define source schema explicitly to prevent inference passes over S3
    expected_schema: Final[pl.Schema] = pl.Schema(
        {
            "device_id": pl.Utf8,
            "timestamp": pl.Datetime(time_unit="ms"),
            "region": pl.Categorical,
            "error_code": pl.Int32,
            "cpu_utilization": pl.Float32,
            "memory_utilization": pl.Float32,
            "payload_size_bytes": pl.Int64,
        }
    )

    lazy_df = pl.scan_parquet(
        source_uri,
        storage_options=STORAGE_OPTIONS,
        schema=expected_schema,
        parallel="prefiltered",
        rechunk=False,
        low_memory=True,
        cache=False,
    )

    # Transform Plan: Predicate Pushdown + Projected Expression Derivations
    transformed_lazy = (
        lazy_df.filter(
            (pl.col("timestamp") >= pl.datetime(2024, 1, 1))
            & (pl.col("cpu_utilization") <= 1.0)
            & (pl.col("cpu_utilization") >= 0.0)
            & (pl.col("device_id").is_not_null())
        )
        .with_columns(
            [
                (pl.col("cpu_utilization") * 100.0).cast(pl.UInt8).alias("cpu_percent"),
                (pl.col("memory_utilization") * 100.0).cast(pl.UInt8).alias("memory_percent"),
                pl.col("timestamp").dt.truncate("1h").alias("time_bucket"),
            ]
        )
        .group_by(["time_bucket", "region", "error_code"])
        .agg(
            [
                pl.len().alias("event_count"),
                pl.col("device_id").n_unique().alias("unique_reporting_devices"),
                pl.col("cpu_percent").mean().alias("avg_cpu_percent"),
                pl.col("memory_percent").max().alias("max_memory_percent"),
                pl.col("payload_size_bytes").sum().alias("total_payload_bytes"),
            ]
        )
        .sort(["time_bucket", "region"])
    )

    return transformed_lazy


def execute_streaming_write(lazy_plan: pl.LazyFrame, destination_dir: str) -> None:
    """
    Executes the streaming physical plan, spilling intermediate data to NVMe scratch disks.
    """
    os.makedirs(destination_dir, exist_ok=True)
    destination_file = os.path.join(destination_dir, "aggregated_telemetry.parquet")
    
    logger.info("Executing plan using out-of-core streaming engine...")
    
    # Instruct Polars to execute graph via the streaming engine
    try:
        lazy_plan.sink_parquet(
            destination_file,
            compression="zstd",
            compression_level=6,
            statistics=True,
            maintain_order=False,
            slice=None,
        )
        logger.info("Streaming pipeline completed successfully. Output: %s", destination_file)
    except pl.PolarsError as err:
        logger.error("Polars execution failed: %s", str(err), exc_info=True)
        raise SystemExit(1) from err


def main() -> None:
    logger.info("Initializing in-process Polars streaming job...")
    source_path = f"{SOURCE_BUCKET}/*/*/*.parquet"
    plan = build_pipeline_plan(source_path)
    execute_streaming_write(plan, TARGET_OUTPUT_PATH)


if __name__ == "__main__":
    main()
```

---

## 7. Production Implementation: DuckDB Engine over Object Store & Local Spill

DuckDB manages memory via an internal buffer manager that limits host memory usage to a specified ceiling, spilling intermediate hash aggregation and sort tables to an explicit NVMe-backed local scratch directory.

```python
"""
Module: production_duckdb_spill.py
Description: Production pipeline for processing massive analytical queries via DuckDB
with explicit memory ceilings, fast NVMe spills, and direct S3 reads.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Final
import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (DuckDBMaster) %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger: Final[logging.Logger] = logging.getLogger("DuckDBPipeline")

# Target scratch storage path on host NVMe volume
SCRATCH_STORAGE_DIR: Final[str] = "/mnt/nvme/duckdb_temp"
DATABASE_PERSIST_PATH: Final[str] = "/mnt/nvme/duckdb_temp/analytics.duckdb"
OUTPUT_PARQUET_TARGET: Final[str] = "/mnt/nvme/processed/enterprise_metric_cube.parquet"

# Strict memory envelope configuration (e.g., for a 64 GiB host, ceiling at 48 GiB)
MAX_MEMORY_CEILING: Final[str] = "48GB"
CPU_THREAD_LIMIT: Final[int] = os.cpu_count() or 16


def configure_duckdb_context() -> duckdb.DuckDBPyConnection:
    """
    Initializes a managed DuckDB instance with deterministic memory, thread limits, 
    and direct S3 acceleration via the httpfs extension.
    """
    logger.info("Configuring DuckDB embedded context...")
    os.makedirs(SCRATCH_STORAGE_DIR, exist_ok=True)

    con: duckdb.DuckDBPyConnection = duckdb.connect(database=DATABASE_PERSIST_PATH)

    # Set base execution parameters
    con.execute(f"SET threads = {CPU_THREAD_LIMIT};")
    con.execute(f"SET max_memory = '{MAX_MEMORY_CEILING}';")
    con.execute(f"SET temp_directory = '{SCRATCH_STORAGE_DIR}';")
    con.execute("SET preserve_insertion_order = false;")
    
    # Configure S3 integration
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")
    
    aws_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
    con.execute(f"SET s3_region = '{aws_region}';")
    con.execute(f"SET s3_access_key_id = '{os.environ['AWS_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key = '{os.environ['AWS_SECRET_ACCESS_KEY']}';")
    
    # Enable aggressive Parquet prefetching over Object Store
    con.execute("SET enable_object_cache = true;")
    
    logger.info("DuckDB context initialized with memory limit %s", MAX_MEMORY_CEILING)
    return con


def run_complex_analytical_cube(con: duckdb.DuckDBPyConnection) -> None:
    """
    Executes a high-cardinality multi-way join, non-equi window aggregation,
    and sorts data that exceeds system RAM, forcing controlled disk spills.
    """
    query: Final[str] = f"""
    COPY (
        WITH base_transactions AS (
            SELECT 
                txn_id,
                user_id,
                amount_cents,
                currency,
                txn_timestamp,
                status
            FROM read_parquet(
                's3://production-analytics-warehouse-us-east-1/transactions/*/*/*.parquet',
                hive_partitioning = true
            )
            WHERE txn_timestamp >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
        ),
        user_profiles AS (
            SELECT 
                user_id,
                risk_tier,
                registered_country
            FROM read_parquet(
                's3://production-analytics-warehouse-us-east-1/profiles/*.parquet'
            )
        )
        SELECT 
            t.txn_id,
            t.user_id,
            u.risk_tier,
            u.registered_country,
            t.currency,
            t.amount_cents,
            t.txn_timestamp,
            -- Window function that creates high-memory partition states
            AVG(t.amount_cents) OVER(
                PARTITION BY t.user_id 
                ORDER BY t.txn_timestamp 
                RANGE BETWEEN INTERVAL 30 DAYS PRECEDING AND CURRENT ROW
            ) AS rolling_30d_avg_cents,
            COUNT(t.txn_id) OVER(
                PARTITION BY t.user_id 
                ORDER BY t.txn_timestamp 
                RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND CURRENT ROW
            ) AS rolling_7d_txn_count
        FROM base_transactions t
        INNER JOIN user_profiles u ON t.user_id = u.user_id
        WHERE t.status = 'SETTLED'
        ORDER BY t.txn_timestamp DESC, t.amount_cents DESC
    ) TO '{OUTPUT_PARQUET_TARGET}' (
        FORMAT PARQUET, 
        COMPRESSION ZSTD, 
        ROW_GROUP_SIZE 122880
    );
    """
    
    logger.info("Executing analytical query with out-of-core spill-to-disk guarantees...")
    con.execute(query)
    logger.info("Query successfully finalized. Output generated at: %s", OUTPUT_PARQUET_TARGET)


def main() -> None:
    con = configure_duckdb_context()
    try:
        run_complex_analytical_cube(con)
    finally:
        con.close()
        logger.info("DuckDB embedded session closed.")


if __name__ == "__main__":
    main()
```

---

## 8. The Zero-Copy Hybrid Bridge: Polars and DuckDB Interchange

The true power of modern in-process OLAP lies in **dynamic engine chaining**. In this pattern:
1. **DuckDB** accesses millions of partitioned remote files over S3, executes predicate pushdowns, and computes analytical SQL joins.
2. The result passes via pointer exchange (**zero-copy Arrow PyCapsule protocol**) directly into a **Polars** LazyFrame.
3. **Polars** applies complex string mutations, dynamic unnesting, or vectorized transforms.
4. Output is materialized without duplicate allocations in RAM.

```python
"""
Module: zero_copy_hybrid_bridge.py
Description: Demonstrates bidirectional zero-copy Arrow memory handoff between DuckDB and Polars.
"""

from __future__ import annotations

import logging
import sys
from typing import Final
import duckdb
import polars as pl
import pyarrow as pa

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger: Final[logging.Logger] = logging.getLogger("HybridBridge")


def generate_source_data(con: duckdb.DuckDBPyConnection) -> None:
    """Seeds in-memory relation within DuckDB to simulate external extraction."""
    logger.info("Populating DuckDB initial relations in memory...")
    con.execute("""
        CREATE TABLE raw_sensor_events AS 
        SELECT 
            uuid()::VARCHAR AS event_id,
            (random() * 1000)::INT AS sensor_id,
            (random() * 50.0)::FLOAT AS metric_reading,
            CURRENT_TIMESTAMP - INTERVAL ((random() * 10000)::INT) SECOND AS recorded_at,
            ['SYS_OK', 'ALERT_HIGH', 'WARN_LOW'][(floor(random() * 3) + 1)::INT] AS flag
        FROM range(5000000);
    """)


def execute_zero_copy_chain() -> None:
    """
    Executes relational query in DuckDB, passes data to Polars via Arrow memory,
    executes expression tree in Polars, and queries it back in DuckDB.
    """
    con = duckdb.connect(database=":memory:")
    generate_source_data(con)

    logger.info("Querying DuckDB and exporting via Arrow RecordBatchReader...")
    
    # 1. Execute SQL aggregation in DuckDB and obtain an Arrow Stream RecordBatchReader
    duckdb_cursor = con.cursor()
    arrow_reader: pa.RecordBatchReader = duckdb_cursor.execute("""
        SELECT 
            sensor_id,
            flag,
            AVG(metric_reading) AS avg_reading,
            COUNT(event_id) AS total_events,
            MIN(recorded_at) AS first_seen,
            MAX(recorded_at) AS last_seen
        FROM raw_sensor_events
        GROUP BY sensor_id, flag
    """).fetch_record_batch()

    # 2. Ingest into Polars via PyArrow pointer translation (Zero-Copy)
    logger.info("Passing DuckDB Arrow buffers to Polars LazyFrame (Zero-Copy)...")
    polars_lazy = (
        pl.scan_pyarrow_dataset(arrow_reader)
        .filter(pl.col("total_events") > 100)
        .with_columns(
            [
                (pl.col("last_seen") - pl.col("first_seen")).dt.total_seconds().alias("active_duration_seconds"),
                (pl.col("avg_reading") * 1.05).round(2).alias("projected_reading"),
                pl.concat_str(
                    [pl.col("sensor_id").cast(pl.Utf8), pl.col("flag")],
                    separator="_"
                ).alias("lookup_key")
            ]
        )
    )

    # 3. Materialize Polars transformations into an Arrow Table
    logger.info("Materializing Polars plan into physical Arrow Table...")
    polars_arrow_table: pa.Table = polars_lazy.collect().to_arrow()

    # 4. Mount the Polars Arrow Table back into DuckDB for final processing
    logger.info("Mounting Polars Arrow Table back into DuckDB context...")
    con.register("polars_arrow_view", polars_arrow_table)

    # 5. Run final analytical assertions inside DuckDB over the Polars memory space
    final_output = con.execute("""
        SELECT 
            lookup_key,
            avg_reading,
            projected_reading,
            active_duration_seconds
        FROM pol
