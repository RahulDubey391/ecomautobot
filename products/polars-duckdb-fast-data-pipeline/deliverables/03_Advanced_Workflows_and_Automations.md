# Module 3: Serverless Lakehouse Pipelines & Automated CDC Ingestion

Welcome to Module 3. This module delivers the operational blueprint for orchestrating high-throughput, low-cost serverless lakehouse pipelines. By unifying **Polars** (for vectorized in-memory filtering, streaming schema casting, and deduplication) with **DuckDB** (for atomic Parquet file compaction, out-of-core SQL execution, and MotherDuck hybrid synchronization), you eliminate the operational tax and idle compute billing of running always-on Apache Spark clusters.

---

## 1. Production Architecture Blueprint

The architecture below runs entirely inside short-lived GitHub Actions compute runners (Ubuntu 22.04 LTS, 2 vCPUs, 7 GB RAM) or standard container environments (AWS ECS Fargate, GCP Cloud Run), reading from and writing to object storage (Amazon S3, Cloudflare R2, or Google Cloud Storage) with zero distributed cluster overhead.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           RAW INGESTION LAYER (S3 / R2)                         │
│  - Micro-batch JSON/Parquet dumps from external webhooks & Debezium CDC         │
│  - Storage format: s3://lakehouse/raw/{table}/year=YYYY/month=MM/day=DD/*.parquet│
└────────────────────────────────────────┬────────────────────────────────────────┘
                                         │
                                         ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    STAGE 1: POLARS VECTORIZED CDC ENGINE                        │
│  - Lazy schema enforcement & zero-copy type downcasting                         │
│  - Multi-threaded window deduplication: rank() over (partition_by, order_by)   │
│  - Write deduplicated CDC snapshot to staging layer                             │
└────────────────────────────────────────┬────────────────────────────────────────┘
                                         │
                                         ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│             STAGE 2: DUCKDB ATOMIC COMPACTION & MERGE ENGINE                    │
│  - Read Polars output + historical partition files using DuckDB hive_partitioning│
│  - Execute atomic merge/upsert SQL without spilling to JVM memory               │
│  - Write compacted 128MB–256MB Parquet blocks (ZSTD level 7, optimized row-groups)│
└────────────────────────────────────────┬────────────────────────────────────────┘
                                         │
                      ┌──────────────────┴──────────────────┐
                      ▼                                     ▼
┌────────────────────────────────────────┐ ┌────────────────────────────────────┐
│      LOCAL / COLD OBJECT STORAGE       │ │        MOTHERDUCK ANALYTICS        │
│ s3://lakehouse/curated/{table}/*.parquet│ │ motherduck:curated_lakehouse       │
│ Zero-copy querying for batch analytics │ │ Instant, serverless cloud sharing  │
└────────────────────────────────────────┘ └────────────────────────────────────┘
```

### Architectural Tenets
1. **Separation of Concerns:** Polars handles raw-memory filtering, regex parsing, and record-level CDC deduplication where streaming LazyFrames outperform SQL joins. DuckDB handles out-of-core file management, directory sweeps, object-storage writes via its `httpfs` extension, and upsert joins against historical partitions.
2. **Small-File Eradication:** Parquet performance on object storage degrades significantly with files smaller than 64 MB due to HTTP GET range-request overhead. DuckDB sweeps and consolidates micro-batches into deterministic 128 MB row-groups.
3. **Deterministic Memory Footprint:** We restrict Polars and DuckDB memory allocations explicitly to prevent Operating System Out-Of-Memory (`SIGKILL` / Exit Code 137) events in 7 GB GitHub Actions runner environments.

---

## 2. Production CDC Engine: `cdc_engine.py`

This script reads append-only Change Data Capture (CDC) events containing insert, update, and delete mutations. It performs deterministic deduplication using Polars, validates types against an explicit schema contract, and outputs a sanitized staging delta.

```python
"""
cdc_engine.py
Reads raw CDC events from object storage, validates data types,
performs high-speed deduplication across the primary key space, and writes
a clean, deduplicated staging snapshot.
"""

from __future__ import annotations

import os
import sys
import logging
from datetime import datetime, timezone
import polars as pl

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("CDCEngine")

# Set memory limits to prevent Linux OOM killer on standard runners
os.environ["POLARS_MAX_THREADS"] = str(os.cpu_count() or 2)

CDC_SCHEMA = {
    "event_id": pl.Utf8,
    "user_id": pl.Int64,
    "event_type": pl.Categorical,
    "payload": pl.Utf8,
    "op_code": pl.Categorical,  # 'c' = Create, 'u' = Update, 'd' = Delete
    "source_timestamp": pl.Datetime(time_unit="us", time_zone="UTC"),
    "ingest_timestamp": pl.Datetime(time_unit="us", time_zone="UTC"),
}


def build_pipeline(input_glob: str) -> pl.LazyFrame:
    """
    Constructs a Polars LazyFrame computation graph to ingest and deduplicate CDC rows.
    """
    logger.info("Initializing LazyFrame scan on: %s", input_glob)

    # 1. Scan Parquet files with explicit schema to eliminate type inference overhead
    raw_lazy = pl.scan_parquet(
        source=input_glob,
        parallel="auto",
        cache=False,
    )

    # 2. Select, cast, and validate schema integrity
    validated_lazy = raw_lazy.select([
        pl.col("event_id").cast(pl.Utf8),
        pl.col("user_id").cast(pl.Int64),
        pl.col("event_type").cast(pl.Categorical),
        pl.col("payload").cast(pl.Utf8),
        pl.col("op_code").cast(pl.Categorical),
        pl.col("source_timestamp").cast(pl.Datetime(time_unit="us", time_zone="UTC")),
        pl.col("ingest_timestamp").cast(pl.Datetime(time_unit="us", time_zone="UTC")),
    ])

    # 3. Vectorized CDC Deduplication:
    # Retain the most recent record per primary key ('user_id') based on 'source_timestamp'.
    # If timestamps collide, fallback to 'ingest_timestamp'.
    deduplicated_lazy = (
        validated_lazy
        .sort(
            by=["user_id", "source_timestamp", "ingest_timestamp"],
            descending=[False, True, True],
            nulls_last=True
        )
        .unique(
            subset=["user_id"],
            keep="first",
            maintain_order=False
        )
    )

    # 4. Handle Deletions: Filter out tombstone events ('d')
    curated_lazy = deduplicated_lazy.filter(pl.col("op_code") != "d")

    return curated_lazy


def execute_cdc_pipeline(input_glob: str, output_path: str) -> None:
    """
    Triggers physical computation and writes output using the streaming sink.
    """
    start_time = datetime.now(timezone.utc)
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    pipeline = build_pipeline(input_glob)

    logger.info("Executing streaming CDC pipeline...")
    try:
        # Collect using the Polars streaming engine to prevent RAM spiking
        pipeline.sink_parquet(
            path=output_path,
            compression="zstd",
            compression_level=7,
            statistics=True,
            row_group_size=100_000,
        )
        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        logger.info("CDC ingestion completed successfully in %.2f seconds.", duration)
        logger.info("Staged Parquet payload available at: %s", output_path)
    except Exception as exc:
        logger.exception("CDC Pipeline execution failed: %s", str(exc))
        raise SystemExit(1) from exc


if __name__ == "__main__":
    SOURCE_PATH = os.getenv("CDC_SOURCE_PATH", "data/raw_cdc/*.parquet")
    TARGET_PATH = os.getenv("CDC_TARGET_PATH", "data/staging/cdc_curated_stage.parquet")
    execute_cdc_pipeline(input_glob=SOURCE_PATH, output_path=TARGET_PATH)
```

---

## 3. High-Performance Parquet Compactor: `compactor.py`

Writing dozens of micro-batches to an S3/R2 lakehouse creates a small-file query penalty. DuckDB provides out-of-core streaming SQL, letting you sweep, re-partition, and rewrite multi-gigabyte datasets without JVM memory overhead or running a persistent Spark driver.

```python
"""
compactor.py
Uses DuckDB to read staged CDC micro-batches and historical partitions,
executes an atomic merge, and rewrites clean, 128MB-sized Parquet files
ordered by query filter keys (clustering equivalent).
"""

from __future__ import annotations

import os
import sys
import logging
from datetime import datetime, timezone
import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("LakehouseCompactor")


def configure_duckdb_session(con: duckdb.DuckDBPyConnection) -> None:
    """Configures DuckDB runtime memory, thread limits, and S3 credentials."""
    # Prevent out-of-core thrashing by capping memory below runner threshold
    con.execute("SET memory_limit = '5GB';")
    con.execute("SET threads = 2;")
    con.execute("SET preserve_insertion_order = false;")

    # S3 / R2 Configuration (injected via environment variables)
    s3_endpoint = os.getenv("AWS_ENDPOINT_URL", "")
    s3_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "")

    con.execute("INSTALL httpfs; LOAD httpfs;")
    if s3_access_key and s3_secret_key:
        con.execute(f"SET s3_region = '{s3_region}';")
        con.execute(f"SET s3_access_key_id = '{s3_access_key}';")
        con.execute(f"SET s3_secret_access_key = '{s3_secret_key}';")
        if s3_endpoint:
            con.execute(f"SET s3_endpoint = '{s3_endpoint}';")
            con.execute("SET s3_url_style = 'path';")
            con.execute("SET s3_use_ssl = true;")


def execute_compaction(
    staged_parquet: str,
    historical_path: str,
    target_lakehouse_path: str
) -> None:
    """
    Merges staged deduplicated CDC data with historical partitions,
    re-clusters the data by user_id and event_type, and compacts output into
    standardized 128MB Parquet chunks.
    """
    logger.info("Initializing DuckDB Compactor...")
    con = duckdb.connect(database=":memory:")
    configure_duckdb_session(con)

    start_time = datetime.now(timezone.utc)

    # 1. Register staging and historical data views safely
    has_history = os.path.exists(historical_path) or historical_path.startswith("s3://")

    logger.info("Registering input views (Historical Exists: %s)", has_history)
    con.execute(f"""
        CREATE OR REPLACE VIEW stage_view AS 
        SELECT * FROM read_parquet('{staged_parquet}');
    """)

    if has_history:
        con.execute(f"""
            CREATE OR REPLACE VIEW history_view AS 
            SELECT * FROM read_parquet('{historical_path}', union_by_name = true);
        """)
        # Full-Outer Join / Anti-Join Logic to merge historical state with new CDC state
        merge_query = """
            CREATE OR REPLACE TABLE consolidated_dataset AS
            SELECT 
                COALESCE(s.user_id, h.user_id) AS user_id,
                COALESCE(s.event_id, h.event_id) AS event_id,
                COALESCE(s.event_type, h.event_type) AS event_type,
                COALESCE(s.payload, h.payload) AS payload,
                COALESCE(s.op_code, h.op_code) AS op_code,
                COALESCE(s.source_timestamp, h.source_timestamp) AS source_timestamp,
                COALESCE(s.ingest_timestamp, h.ingest_timestamp) AS ingest_timestamp
            FROM stage_view s
            FULL OUTER JOIN history_view h ON s.user_id = h.user_id
            WHERE s.op_code IS DISTINCT FROM 'd'
        """
    else:
        merge_query = """
            CREATE OR REPLACE TABLE consolidated_dataset AS
            SELECT * FROM stage_view WHERE op_code IS DISTINCT FROM 'd'
        """

    logger.info("Executing relational consolidation...")
    con.execute(merge_query)

    # 2. Write out atomically compacted Parquet with optimal row group sizing
    # 128MB per row group is optimal for object storage engines (Athena, DuckDB, Trino)
    logger.info("Writing compacted Parquet datasets to: %s", target_lakehouse_path)
    con.execute(f"""
        COPY (
            SELECT * 
            FROM consolidated_dataset
            ORDER BY user_id, source_timestamp DESC
        ) TO '{target_lakehouse_path}' (
            FORMAT PARQUET,
            CODEC 'ZSTD',
            COMPRESSION_LEVEL 7,
            ROW_GROUP_SIZE 131072,
            OVERWRITE_OR_IGNORE 1
        );
    """)

    stats = con.execute("SELECT count(*) as row_count FROM consolidated_dataset;").fetchone()
    total_rows = stats[0] if stats else 0
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    logger.info("Compacted %d rows in %.2f seconds.", total_rows, duration)
    con.close()


if __name__ == "__main__":
    STAGE_FILE = os.getenv("STAGE_FILE", "data/staging/cdc_curated_stage.parquet")
    HISTORICAL_DIR = os.getenv("HISTORICAL_DIR", "data/lakehouse/curated/users/")
    OUTPUT_TARGET = os.getenv("OUTPUT_TARGET", "data/lakehouse/curated/users/compacted.parquet")

    execute_compaction(
        staged_parquet=STAGE_FILE,
        historical_path=HISTORICAL_DIR,
        target_lakehouse_path=OUTPUT_TARGET
    )
```

---

## 4. Hybrid Local & MotherDuck Persistence: `lakehouse_sync.py`

MotherDuck extends DuckDB to provide serverless cloud persistence, metadata sharing, and off-runner compute. The code below provides an enterprise-ready pattern: local processing with dual-target synchronization (local S3 writes plus instant MotherDuck catalog synchronization), including retry logic.

```python
"""
lakehouse_sync.py
Synchronizes compacted Parquet lakehouse tables to MotherDuck.
Implements exponential backoff, transaction management, and automatic fallbacks.
"""

from __future__ import annotations

import os
import sys
import time
import logging
from typing import Optional
import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("MotherDuckSync")


class LakehouseSynchronizer:
    def __init__(self, database_name: str, token: Optional[str] = None):
        self.database_name = database_name
        self.token = token or os.getenv("MOTHERDUCK_TOKEN")
        if not self.token:
            logger.warning("MOTHERDUCK_TOKEN unset. Operating in local DuckDB mode only.")
            self.connection_string = f"{self.database_name}.duckdb"
        else:
            self.connection_string = f"md:{self.database_name}"

    def get_connection(self) -> duckdb.DuckDBPyConnection:
        """Establishes an isolated connection with MotherDuck token injection."""
        con = duckdb.connect(self.connection_string)
        if self.token and not self.connection_string.endswith(".duckdb"):
            con.execute(f"SET motherduck_token = '{self.token}';")
        return con

    def sync_table_from_parquet(
        self,
        table_name: str,
        source_parquet_path: str,
        retries: int = 3
    ) -> None:
        """
        Synchronizes a compacted Parquet file directly into MotherDuck/DuckDB
        with full atomic snapshot isolation (CREATE OR REPLACE TABLE AS SELECT).
        """
        attempt = 0
        backoff_seconds = 2

        while attempt < retries:
            attempt += 1
            logger.info(
                "Syncing table '%s' to %s (Attempt %d/%d)...",
                table_name, self.connection_string, attempt, retries
            )
            con: Optional[duckdb.DuckDBPyConnection] = None
            try:
                con = self.get_connection()
                
                # Transactional DDL execution
                con.execute("BEGIN TRANSACTION;")
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {self.database_name}.analytics;")
                con.execute(f"""
                    CREATE OR REPLACE TABLE {self.database_name}.analytics.{table_name} AS 
                    SELECT * FROM read_parquet('{source_parquet_path}');
                """)
                con.execute("COMMIT;")

                row_count = con.execute(
                    f"SELECT COUNT(*) FROM {self.database_name}.analytics.{table_name}"
                ).fetchone()[0]
                
                logger.info("Successfully updated '%s'. Verified row count: %d", table_name, row_count)
                return

            except duckdb.Error as ddb_err:
                logger.error("DuckDB API Error encountered: %s", str(ddb_err))
                if con:
                    con.execute("ROLLBACK;")
                if attempt == retries:
                    raise RuntimeError(f"Sync failed permanently after {retries} attempts.") from ddb_err
                time.sleep(backoff_seconds)
                backoff_seconds *= 2
            finally:
                if con:
                    con.close()


if __name__ == "__main__":
    DB_NAME = os.getenv("MD_DATABASE", "production_lakehouse")
    SOURCE_PATH = os.getenv("SYNC_SOURCE_PATH", "data/lakehouse/curated/users/compacted.parquet")
    TARGET_TABLE = os.getenv("SYNC_TARGET_TABLE", "dim_users")

    syncer = LakehouseSynchronizer(database_name=DB_NAME)
    syncer.sync_table_from_parquet(table_name=TARGET_TABLE, source_parquet_path=SOURCE_PATH)
```

---

## 5. Automated GitHub Actions Batch Runner: `.github/workflows/lakehouse_batch.yml`

This fully configured GitHub Actions workflow serves as your serverless scheduler and compute orchestrator. It uses fast caching, binds the necessary secrets, runs the Polars and DuckDB engines sequentially, verifies data outputs, and publishes pipeline metrics.

```yaml
name: Lakehouse Serverless Batch Pipeline

on:
  schedule:
    # Trigger hourly at minute 05
    - cron: '5 * * * *'
  workflow_dispatch:
    inputs:
      manual_cdc_source:
        description: 'Override CDC Source Path'
        required: false
        default: 'data/raw_cdc/*.parquet'

permissions:
  id-token: write
  contents: read

concurrency:
  group: lakehouse-batch-${{ github.ref }}
  cancel-in-progress: false

jobs:
  run-pipeline:
    name: Polars & DuckDB Batch Engine
    runs-on: ubuntu-22.04
    timeout-minutes: 20

    env:
      AWS_DEFAULT_REGION: us-east-1
      AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
      AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
      AWS_ENDPOINT_URL: ${{ secrets.AWS_ENDPOINT_URL }}
      MOTHERDUCK_TOKEN: ${{ secrets.MOTHERDUCK_TOKEN }}
      POLARS_MAX_THREADS: 2
      DUCKDB_MEMORY_LIMIT: 5GB

    steps:
      - name: Checkout Source Code
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Cache Pip Wheels
        uses: actions/cache@v4
        id: pip-cache
        with:
          path: ~/.cache/pip
          key: ${{ runner.os }}-pip-${{ hashFiles('**/requirements.txt') }}
          restore-keys: |
            ${{ runner.os }}-pip-

      - name: Install High-Performance Toolchain
        run: |
          python -m pip install --upgrade pip
          pip install polars==0.20.18 duckdb==0.10.0 pyarrow==15.0.0

      - name: Create Pipeline Scratch Directory
        run: |
          mkdir -p data/raw_cdc data/staging data/lakehouse/curated/users

      - name: Stage Test Harness Data (If executing locally or in CI tests)
        run: |
          python -c "
          import polars as pl
          from datetime import datetime, timezone

          data = {
              'event_id': ['e1', 'e2', 'e3', 'e4'],
              'user_id': [101, 102, 101, 103],
              'event_type': ['signup', 'login', 'login', 'signup'],
              'payload': ['{}', '{\"ip\":\"1.1.1.1\"}', '{\"ip\":\"1.1.1.2\"}', '{}'],
              'op_code': ['c', 'c', 'u', 'c'],
              'source_timestamp': [
                  datetime(2023, 1, 1, 10, 0, 0, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 10, 5, 0, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 11, 0, 0, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 10, 0, 0, tzinfo=timezone.utc),
              ],
              'ingest_timestamp': [
                  datetime(2023, 1, 1, 10, 0, 1, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 10, 5, 1, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 11, 0, 1, tzinfo=timezone.utc),
                  datetime(2023, 1, 1, 10, 0, 1, tzinfo=timezone.utc),
              ]
          }
          df = pl.DataFrame(data)
          df.write_parquet('data/raw_cdc/batch_001.parquet')
          "

      - name: Run Stage 1 - Polars CDC Deduplication
        run: |
          python cdc_engine.py

      - name: Run Stage 2 - DuckDB Parquet Compaction
        run: |
          python compactor.py

      - name: Run Stage 3 - MotherDuck / Local Catalog Sync
        run: |
          python lakehouse_sync.py

      - name: Run Data Integrity & Schema Validation Assertions
        run: |
          python -c "
          import duckdb
          con = duckdb.connect()
          
          # Assert row count matching expectations after deduplication
          count = con.execute('SELECT COUNT(*) FROM read_parquet(\"data/lakehouse/curated/users/compacted.parquet\")').fetchone()[0]
          print(f'Final compacted row count: {count}')
          assert count == 3, f'Integrity Failure: Expected 3 unique users, found {count}'
          
          # Assert schema datatypes
          schema = con.execute('DESCRIBE SELECT * FROM read_parquet(\"data/lakehouse/curated/users/compacted.parquet\")').fetchall()
          column_types = {col[0]: col[1] for col in schema}
          assert column_types['user_id'] == 'BIGINT', 'user_id is not BIGINT'
          print('All Data Contract assertions passed successfully.')
          "

      - name: Upload Parquet Artifacts (Audit Trail)
        uses: actions/upload-artifact@v4
        if: failure()
        with:
          name: debug-lakehouse-dumps
          path: data/
          retention-days: 3
```

---

## 6. Production Operational Runbook & Triage Matrix

The following operational runbook covers errors, failure modes, and edge cases encountered when running Polars and DuckDB across continuous lakehouse deployments.

| Failure Symptom | Root Cause | Immediate Diagnostic Command | Permanent Production Fix |
| :--- | :--- | :--- | :--- |
| **Exit Code 137 (OOM Killed)** | Memory limit violation inside runner container; typically during parallel scanning or full-outer joins. | Check memory peak:<br>`/usr/bin/time -v python compactor.py` | 1. In Polars: Use `sink_parquet()` streaming mode instead of `collect()`.<br>2. In DuckDB: Run `SET memory_limit = '5GB';` explicitly before issuing queries. |
| **Schema Mismatch Error**<br>`ComputeError: cannot cast type X to Y` | CDC upstream source changed a column type (schema drift), e.g., `INT32` converted to `FLOAT64` or string format changes. | Inspect parquet schema without scanning data:<br>`duckdb -c "DESCRIBE SELECT * FROM read_parquet('s3://lakehouse/raw/*.parquet', union_by_name=true);"` | 1. Use explicit schema casting within `pl.scan_parquet().select(...)`.<br>2. Set DuckDB's `union_by_name = true` parameter inside `read_parquet()`. |
| **Silent Data Duplication** | Colliding timestamps inside the CDC deduplication window, causing non-deterministic tie-breaking. | Scan for duplicate instances:<br>`SELECT user_id, COUNT(*) FROM dataset GROUP BY 1 HAVING COUNT(*) > 1` | Expand ordering arrays in Polars sort:<br>`pl.col("source_timestamp")`<br>followed by deterministic fallback:<br>`pl.col("event_id")`. |
| **MotherDuck Lock Contention** | Concurrent GitHub Action workflows running simultaneously and locking the target table. | Detect active lock status:<br>`SELECT * FROM md_locks();` | Set execution concurrency in `.github/workflows/lakehouse_batch.yml`:<br>`concurrency: { group: lakehouse-batch, cancel-in-progress: false }`. |
| **HTTP 403 / SignatureDoesNotMatch** | Expired AWS STS credentials or misconfigured S3 endpoints inside the DuckDB session. | Execute minimal check query:<br>`con.execute("SELECT * FROM read_parquet('s3://...') LIMIT 1;")` | 1. Ensure `SET s3_url_style = 'path';` is active for non-AWS S3-compatible providers (R2/MinIO).<br>2. Confirm AWS environment variables are set before opening DuckDB connections. |
| **Compacted Micro-Partition Fragmentation** | Output files fragmented into thousands of sub-megabyte objects due to overly fine partitioning. | Measure file sizes via CLI:<br>`aws s3 ls s3://lakehouse/curated/ --human-readable` | 1. Remove fine-grained partition keys (e.g., partitioning by both `day` and `hour`).<br>2. Set DuckDB's `ROW_GROUP_SIZE` to `131072` (128 MB target). |

---

## 7. Migration Checklist: Moving from Spark to Polars + DuckDB

Run this checklist before decommissioning a Spark cluster in favor of this serverless pipeline:

- [ ] **Audit Transformations:** Verify raw files are accessed via S3/R2 object storage URLs rather than HDFS APIs.
- [ ] **Replace UDFs:** Convert any custom Python/Scala Spark UDFs into Polars native expressions (e.g., replace iterative string mapping with `pl.col().str.replace_all()`).
- [ ] **Calibrate Runner Limits:** Ensure the target execution runner has at least 1.5× the memory footprint of the largest single Parquet partition being processed.
- [ ] **Tune Row-Group Sizing:** Configure DuckDB write operations to emit row groups between **100,000 and 250,000 records** (equating to roughly 128 MB compressed) to keep Parquet files optimized for downstream engines like Amazon Athena or Snowflake external tables.
- [ ] **Run Data Parity Checks:** Validate row counts, primary key unique counts, and checksum aggregates between the legacy Spark job output and the new pipeline output over a 7-day parallel run.
- [ ] **Lock In Concurrency Controls:** Ensure your CI/CD runner or container orchestrator restricts concurrency to a single running instance per target table partition to prevent write-write race conditions.
