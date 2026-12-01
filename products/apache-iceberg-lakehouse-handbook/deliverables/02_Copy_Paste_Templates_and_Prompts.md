# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module provides fully realized, production-hardened configurations, templates, Docker stacks, and operational migration scripts for Apache Iceberg. Every template in this section is designed to be copied directly into your infrastructure repositories, CI/CD pipelines, or runtime environments without architectural modification.

---

## 1. Local Lakehouse Sandbox: Docker Compose Stack

The following `docker-compose.yml` provisions an isolated ACID lakehouse environment containing:
- **MinIO**: S3-compatible object storage with pre-created warehouse buckets.
- **Project Nessie**: Transactional, Git-like Iceberg REST-compatible catalog running on port `19120`.
- **Apache Spark 3.5.1**: Standalone PySpark environment with Apache Iceberg Spark Runtime, Nessie client extensions, AWS SDKs, and S3 FileIO dependencies pre-installed.
- **MinIO Provisioner**: Ephemeral initialization container to configure storage buckets and access policies.

```yaml
version: "3.8"

networks:
  lakehouse-net:
    driver: bridge

volumes:
  minio_data:
  spark_warehouse:

services:
  minio:
    image: minio/minio:RELEASE.2024-05-10T01-41-38Z
    container_name: lakehouse-minio
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password123
    ports:
      - "9000:9000"
      - "9001:9001"
    networks:
      - lakehouse-net
    volumes:
      - minio_data:/data
    command: server /data --console-address ":9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 5s
      timeout: 5s
      retries: 5

  minio-init:
    image: minio/mc:RELEASE.2024-05-09T17-04-24Z
    container_name: lakehouse-minio-init
    depends_on:
      minio:
        condition: service_healthy
    networks:
      - lakehouse-net
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://minio:9000 admin password123;
      /usr/bin/mc mb --ignore-existing local/lakehouse;
      /usr/bin/mc anonymous set public local/lakehouse;
      exit 0;
      "

  catalog:
    image: projectnessie/nessie:0.82.0
    container_name: lakehouse-catalog
    ports:
      - "19120:19120"
    networks:
      - lakehouse-net
    environment:
      - QUARKUS_HTTP_PORT=19120
      - NESSIE_VERSION_STORE_TYPE=IN_MEMORY
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:19120/api/v2/config || exit 1"]
      interval: 5s
      timeout: 5s
      retries: 5

  spark-iceberg:
    image: tabulario/spark-iceberg:3.5.1_1.5.0
    container_name: lakehouse-spark
    depends_on:
      catalog:
        condition: service_healthy
      minio:
        condition: service_healthy
    networks:
      - lakehouse-net
    environment:
      - SPARK_CLASSPATH=/opt/spark/jars/*
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password123
      - AWS_REGION=us-east-1
    ports:
      - "8888:8888"
      - "8080:8080"
      - "4040:4040"
    volumes:
      - spark_warehouse:/home/iceberg/warehouse
    entrypoint: >
      /bin/sh -c "
      jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --NotebookApp.token='' --NotebookApp.password=''
      "
```

To run this stack:
```bash
docker compose up -d
```
Access the Jupyter interface at `http://localhost:8888`, MinIO Console at `http://localhost:9001` (Credentials: `admin`/`password123`), and Nessie API at `http://localhost:19120/api/v2/config`.

---

## 2. Production PySpark Session Configuration Templates

Below are four enterprise catalog configurations for PySpark sessions using the Iceberg 1.4.x - 1.5.x engine.

### Configuration Matrix Overview

| Target Catalog System | Catalog Implementation Class | Required Bundles / Artifacts |
| :--- | :--- | :--- |
| **Nessie Catalog (REST)** | `org.apache.iceberg.spark.SparkCatalog` | `iceberg-spark-runtime-3.5_2.12`, `nessie-spark-extensions-3.5_2.12` |
| **AWS Glue Catalog** | `org.apache.iceberg.spark.SparkCatalog` | `iceberg-spark-runtime-3.5_2.12`, `iceberg-aws-bundle` |
| **Iceberg REST Catalog** | `org.apache.iceberg.spark.SparkCatalog` | `iceberg-spark-runtime-3.5_2.12`, `iceberg-aws-bundle` |
| **Hive Metastore (HMS)** | `org.apache.iceberg.spark.SparkCatalog` | `iceberg-spark-runtime-3.5_2.12`, `hive-metastore` |

---

### Profile 1: Nessie REST Catalog + MinIO / S3

Use this pattern for environments requiring zero-copy branching, tag-based releases, and multi-table ACID transactions.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-Nessie-Local") \
    .master("local[*]") \
    .config("spark.jars.packages", 
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,"
            "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.82.0,"
            "org.apache.iceberg:iceberg-aws-bundle:1.5.0") \
    .config("spark.sql.extensions", 
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions") \
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.nessie.uri", "http://catalog:19120/api/v2") \
    .config("spark.sql.catalog.nessie.ref", "main") \
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog") \
    .config("spark.sql.catalog.nessie.warehouse", "s3://lakehouse/warehouse") \
    .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.nessie.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.nessie.s3.path-style-access", "true") \
    .config("spark.sql.defaultCatalog", "nessie") \
    .getOrCreate()
```

---

### Profile 2: AWS Glue Catalog + Amazon S3 + S3FileIO

This profile is hardened for Amazon EMR, EKS, and EC2 Spark deployments utilizing AWS IAM authentication.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-Production-Glue") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
    .config("spark.sql.catalog.glue_catalog.warehouse", "s3://production-enterprise-lakehouse-data/warehouse/") \
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.glue_catalog.s3.sse.type", "kms") \
    .config("spark.sql.catalog.glue_catalog.s3.sse.key", "arn:aws:kms:us-east-1:123456789012:key/lakehouse-storage-key") \
    .config("spark.sql.catalog.glue_catalog.glue.skip-archive", "true") \
    .config("spark.sql.catalog.glue_catalog.client.assume-role.arn", "arn:aws:iam::123456789012:role/SparkLakehouseAccessRole") \
    .config("spark.sql.catalog.glue_catalog.client.assume-role.region", "us-east-1") \
    .config("spark.sql.defaultCatalog", "glue_catalog") \
    .config("spark.sql.iceberg.check-nullability", "true") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()
```

---

### Profile 3: Pure Iceberg REST Catalog (Polaris, Unity, Tabular)

Standardized setup for vendor-neutral REST catalog implementations that conform to the OpenAPI Apache Iceberg Catalog Specification.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-REST-Enterprise") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.rest_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.rest_catalog.type", "rest") \
    .config("spark.sql.catalog.rest_catalog.uri", "https://catalog.lakehouse.internal/v1") \
    .config("spark.sql.catalog.rest_catalog.credential", "oauth_client_id:oauth_client_secret") \
    .config("spark.sql.catalog.rest_catalog.oauth2-server-uri", "https://auth.lakehouse.internal/oauth/token") \
    .config("spark.sql.catalog.rest_catalog.scope", "lakehouse_read_write") \
    .config("spark.sql.catalog.rest_catalog.warehouse", "s3://enterprise-lakehouse-storage/") \
    .config("spark.sql.catalog.rest_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.defaultCatalog", "rest_catalog") \
    .getOrCreate()
```

---

### Profile 4: Enterprise Hive Metastore (HMS) Legacy Integration

For migrating existing Hive environments to Iceberg without dismantling the metadata persistence layer.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg-HMS-Integration") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.hive_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.hive_catalog.type", "hive") \
    .config("spark.sql.catalog.hive_catalog.uri", "thrift://metastore.internal.corp:9083") \
    .config("spark.sql.catalog.hive_catalog.warehouse", "hdfs://nameservice1/user/hive/warehouse") \
    .config("spark.sql.catalog.hive_catalog.hive.client.pool-size", "20") \
    .config("spark.sql.defaultCatalog", "hive_catalog") \
    .getOrCreate()
```

---

## 3. Standardized Iceberg Table Property Definitions

### Exhaustive Table Property Reference

| Property Name | Allowed Values | Default Value | Target Operational Profile | Architectural Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `format-version` | `1`, `2` | `2` | All Profiles | Version 2 enables row-level updates/deletes with positional & equality deletes. |
| `write.format.default` | `parquet`, `orc`, `avro` | `parquet` | All Profiles | Storage file format for primary data writes. |
| `write.parquet.compression-codec` | `zstd`, `snappy`, `gzip` | `zstd` | All Profiles | Zstandard balances higher compression ratio with low decompression CPU cycles. |
| `write.parquet.compression-level` | `1` to `22` | `7` | Batch Optimized | Tuning ZSTD compression level (6-9 is optimal for storage cost vs. ingest CPU). |
| `write.target-file-size-bytes` | Long (Bytes) | `536870912` (512MB) | Read Optimized | Sets the ideal file size for parquet writers. |
| `write.delete.mode` | `copy-on-write`, `merge-on-read` | `merge-on-read` | CDC / Streaming | Determines if row writes rewrite data files or append delete files. |
| `write.update.mode` | `copy-on-write`, `merge-on-read` | `merge-on-read` | CDC / Streaming | Governs row update mechanics. |
| `write.merge.mode` | `copy-on-write`, `merge-on-read` | `merge-on-read` | CDC / Streaming | Determines `MERGE INTO` commit logic. |
| `write.parquet.row-group-size-bytes` | Long (Bytes) | `134217728` (128MB) | Analytical Reads | Sizing of Parquet Row Groups for optimized predicate pushdown. |
| `write.parquet.page-size-bytes` | Long (Bytes) | `1048576` (1MB) | Analytical Reads | Page granularity for fine-grained dictionary and bloom filter evaluation. |
| `write.parquet.bloom-filter-enabled.column.*` | `true`, `false` | `false` | Read Optimized | Enables column-level Parquet bloom filters for high-cardinality lookups. |
| `history.expire.max-snapshot-age-ms` | Long (Milliseconds) | `432000000` (5 days) | Retention | Window of available time-travel queries before snapshots become eligible for purge. |
| `history.expire.min-snapshots-to-keep` | Integer | `10` | Retention | Protects against excessive pruning on high-frequency commit tables. |
| `write.object-storage.enabled` | `true`, `false` | `true` | Object Storage Scale | Generates deterministic hash entropy prefixes in S3/GCS paths to avoid I/O throttle. |

---

### Profile SQL Templates

#### A. High-Throughput Streaming & Ingestion (Optimized for Fast Appends)
```sql
CREATE TABLE rest_catalog.telemetry.iot_sensor_stream (
    device_id STRING NOT NULL,
    metric_timestamp TIMESTAMP NOT NULL,
    temperature DOUBLE,
    pressure DOUBLE,
    status_code STRING
)
USING iceberg
PARTITIONED BY (days(metric_timestamp), bucket(16, device_id))
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.target-file-size-bytes' = '134217728', -- 128 MB smaller target for low latency
    'write.distribution-mode' = 'hash',
    'commit.retry.num-retries' = '10',
    'commit.retry.min-wait-ms' = '100',
    'commit.retry.max-wait-ms' = '5000',
    'history.expire.max-snapshot-age-ms' = '86400000', -- 1 Day retention
    'history.expire.min-snapshots-to-keep' = '24',
    'write.object-storage.enabled' = 'true'
);
```

#### B. Read-Heavy Analytical Consumption (Optimized for BI & Ad-Hoc SQL)
```sql
CREATE TABLE rest_catalog.analytics.fct_enterprise_orders (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_timestamp TIMESTAMP NOT NULL,
    order_amount DECIMAL(18, 4),
    region STRING,
    order_status STRING
)
USING iceberg
PARTITIONED BY (months(order_timestamp), region)
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7',
    'write.target-file-size-bytes' = '536870912', -- 512 MB file target
    'write.parquet.row-group-size-bytes' = '134217728', -- 128 MB row groups
    'write.parquet.page-size-bytes' = '1048576', -- 1 MB pages
    'write.parquet.bloom-filter-enabled.column.order_id' = 'true',
    'write.parquet.bloom-filter-enabled.column.customer_id' = 'true',
    'read.split.target-size' = '134217728',
    'read.split.planning-lookback' = '10'
);
```

#### C. Change Data Capture (CDC) / Merge-on-Read Optimized
```sql
CREATE TABLE rest_catalog.operational.accounts_cdc (
    account_id STRING NOT NULL,
    account_owner STRING,
    balance DECIMAL(18, 2),
    last_modified TIMESTAMP NOT NULL,
    op_type STRING
)
USING iceberg
PARTITIONED BY (bucket(32, account_id))
TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read',
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '4',
    'write.object-storage.enabled' = 'true'
);
```

---

## 4. Partition Evolution & In-Place Migration Scripts

### Script 1: Partition Spec Evolution without Data Rewriting

Demonstrates how to evolve a table schema from a coarse daily partition to an hourly partition, followed by bucket partitioning alterations—all executed as pure metadata updates.

```python
"""
Filename: partition_evolution.py
Description: Evolves Iceberg partition specs in-place via Spark SQL DDL.
             Zero rewriting of existing underlying Parquet files is incurred.
"""

from pyspark.sql import SparkSession
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("PartitionEvolution")

def get_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("Iceberg-Partition-Evolution-Manager") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

def evolve_partition_spec(spark: SparkSession, table_identifier: str):
    logger.info(f"Checking metadata for target table: {table_identifier}")

    # Inspect the partition layout before change
    logger.info("Current metadata partition spec details:")
    spark.sql(f"SELECT * FROM {table_identifier}.partitions").show(5, truncate=False)

    # 1. Evolve Daily partitioning to Hourly partitioning
    # Iceberg will write data to new spec without restructuring historical partition paths.
    logger.info("Executing partition evolution: Altering partition field to hours(event_time)...")
    spark.sql(f"ALTER TABLE {table_identifier} ADD PARTITION FIELD hours(event_time)")
    spark.sql(f"ALTER TABLE {table_identifier} DROP PARTITION FIELD days(event_time)")

    # 2. Add high-cardinality identity bucket partition for improved distribution
    logger.info("Executing partition evolution: Adding bucket(8, tenant_id)...")
    spark.sql(f"ALTER TABLE {table_identifier} ADD PARTITION FIELD bucket(8, tenant_id)")

    # Output verified spec configuration
    logger.info("Partition spec successfully upgraded. Inspecting snapshot lineage:")
    spark.sql(f"SELECT snapshot_id, parent_id, operation, summary['total-records'] FROM {table_identifier}.snapshots").show(truncate=False)

if __name__ == "__main__":
    spark_session = get_spark_session()
    TARGET_TABLE = "rest_catalog.default.user_activity_events"
    
    # Bootstrap baseline table if not exists
    spark_session.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            tenant_id STRING,
            event_id STRING,
            event_time TIMESTAMP,
            payload STRING
        )
        USING iceberg
        PARTITIONED BY (days(event_time))
        TBLPROPERTIES ('format-version' = '2')
    """)
    
    evolve_partition_spec(spark_session, TARGET_TABLE)
    spark_session.stop()
```

---

### Script 2: Zero-Copy In-Place Migration from Raw Parquet Directory to Iceberg

Migrates legacy Hive or S3-backed Parquet directories into an Iceberg table using the system snapshot/migrate stored procedure.

```python
"""
Filename: migrate_parquet_to_iceberg.py
Description: Executes an in-place migration of an external Parquet directory 
             into a formal Iceberg table using CALL system.snapshot().
"""

import sys
from pyspark.sql import SparkSession
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ParquetMigration")

def run_migration():
    spark = SparkSession.builder \
        .appName("InPlace-Parquet-To-Iceberg-Migration") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

    source_parquet_path = "s3://lakehouse/legacy_data/web_clicks_parquet"
    target_iceberg_table = "rest_catalog.migration.web_clicks_iceberg"
    
    logger.info(f"Starting in-place zero-copy snapshot from: {source_parquet_path}")

    # Step 1: Create an external temporary Hive/Spark staging pointer to the raw Parquet path
    spark.sql("CREATE NAMESPACE IF NOT EXISTS rest_catalog.migration")
    spark.sql("DROP TABLE IF EXISTS rest_catalog.migration.raw_staging_parquet")
    
    spark.sql(f"""
        CREATE TABLE rest_catalog.migration.raw_staging_parquet
        USING parquet
        LOCATION '{source_parquet_path}'
    """)
    logger.info("Staging reference table successfully registered.")

    # Step 2: Invoke the Iceberg snapshot stored procedure.
    # Snapshot preserves existing files without data movements and creates Iceberg metadata files.
    logger.info(f"Executing snapshot procedure to initialize {target_iceberg_table}...")
    
    snapshot_query = f"""
        CALL rest_catalog.system.snapshot(
            source_table => 'rest_catalog.migration.raw_staging_parquet',
            table => '{target_iceberg_table}'
        )
    """
    result = spark.sql(snapshot_query).collect()
    logger.info(f"Snapshot Complete. Imported {result[0]['imported_files_count']} data files.")

    # Step 3: Upgrade table to Version 2 and set default performance properties
    logger.info("Migrating properties to Iceberg Spec v2...")
    spark.sql(f"""
        ALTER TABLE {target_iceberg_table} SET TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.object-storage.enabled' = 'true'
        )
    """)

    # Validation
    logger.info("Migration Validation (Row Count & Metadata):")
    spark.sql(f"SELECT COUNT(*) as migrated_rows FROM {target_iceberg_table}").show()
    spark.sql(f"SELECT file_path, file_size_in_bytes, record_count FROM {target_iceberg_table}.files LIMIT 5").show(truncate=False)

    spark.stop()

if __name__ == "__main__":
    run_migration()
```

---

## 5. Production Maintenance Runbook & Automated Maintenance Script

To prevent performance degradation caused by small files, dangling metadata, and dead snapshots, the following maintenance suite must be run on an automated schedule (e.g., via Airflow, Databricks Jobs, or Kubernetes CronJobs).

### Automated Production Maintenance Script

```python
"""
Filename: iceberg_table_maintenance.py
Description: Full-suite production table maintenance implementing:
             1. Bin-pack or Sort compaction (Data File rewrite)
             2. Positional and equality delete file compaction
             3. Manifest rewriting
             4. Snapshot expiration
             5. Orphan file removal (hard garbage collection)
"""

from pyspark.sql import SparkSession
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("IcebergMaintenance")

def execute_maintenance(spark: SparkSession, table_name: str, retention_days: int = 5):
    retention_ms = retention_days * 86400000
    
    logger.info(f"--- Starting Automated Maintenance for: {table_name} ---")

    # 1. Compact Data Files using rewrite_data_files
    # Bin-packs small files into 512 MB target sizes, applying filters to select files < 128 MB.
    logger.info("Step 1: Rewriting data files via Bin-Pack Strategy...")
    spark.sql(f"""
        CALL rest_catalog.system.rewrite_data_files(
            table => '{table_name}',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '536870912',
                'min-file-size-bytes', '104857600',
                'max-file-group-size-bytes', '10737418240'
            )
        )
    """).show(truncate=False)

    # 2. Rewrite Manifest Files
    # Optimizes manifest list pointers and speeds up query metadata planning.
    logger.info("Step 2: Rewriting table manifests...")
    spark.sql(f"""
        CALL rest_catalog.system.rewrite_manifests(
            table => '{table_name}'
        )
    """).show(truncate=False)

    # 3. Compact Delete Files (v2 Spec Only)
    # Merges positional delete files to reduce read-side overhead.
    logger.info("Step 3: Rewriting delete files...")
    spark.sql(f"""
        CALL rest_catalog.system.rewrite_position_delete_files(
            table => '{table_name}',
            options => map(
                'target-file-size-bytes', '67108864'
            )
        )
    """).show(truncate=False)

    # 4. Expire Historical Snapshots
    # Prunes physical tracking references for transactions older than retention window.
    logger.info(f"Step 4: Expiring snapshots older than {retention_days} days...")
    spark.sql(f"""
        CALL rest_catalog.system.expire_snapshots(
            table => '{table_name}',
            older_than => TIMESTAMP '{retention_days} days ago',
            retain_last => 10
        )
    """).show(truncate=False)

    # 5. Remove Orphan Files from Underlying Storage
    # Physically deletes non-referenced storage objects created by interrupted writes.
    logger.info("Step 5: Purging unreferenced orphan storage files...")
    spark.sql(f"""
        CALL rest_catalog.system.remove_orphan_files(
            table => '{table_name}',
            older_than => TIMESTAMP '3 days ago'
        )
    """).show(truncate=False)

    logger.info(f"--- Maintenance operations completed successfully for: {table_name} ---")

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("Iceberg-Scheduled-Maintenance-Engine") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

    target_tables = [
        "rest_catalog.operational.accounts_cdc",
