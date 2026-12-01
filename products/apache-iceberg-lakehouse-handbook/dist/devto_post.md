---
title: Architecting Apache Iceberg with PySpark: Metadata Pruning and Compaction
published: true
tags: python, opensource, devops, programming
---

Anyone who has operated a large-scale data lake on AWS S3 or Google Cloud Storage knows the latency profile of the traditional Hive layout. When an analytical table scales past millions of objects partitioned by date or region, query engines spend up to 70% of total query wall-time just issuing HTTP `LIST` requests against object store prefixes.

Traditional Hive Metastore architectures scale query planning latency at $O(N)$ with the number of files. Beyond the network overhead, you face eventual consistency anomalies and partition-pruning limitations. Apache Iceberg solves this by decoupling table state from file-system path layouts, replacing directory scans with a deterministic, immutable metadata tree evaluated during query compilation.

Here is how that metadata tree functions under the hood and how to configure PySpark to manage it in production.

### The Iceberg Metadata Hierarchy

Instead of querying object prefixes, Iceberg evaluates a 4-tier tree:

1. **Catalog Pointer**: The catalog (REST, Nessie, DynamoDB, or Glue) holds an atomic reference pointing to the current table metadata file (`vN.metadata.json`).
2. **Table Metadata File**: Defines table schemas, partition specs, snapshot logs, and the pointer to the active snapshot.
3. **Manifest List (`snap-*.avro`)**: Represents a specific snapshot. It indexes individual manifest files along with partition field ranges and summary statistics.
4. **Manifest Files (`*.avro`)**: Directly reference underlying data files (`.parquet`) along with column-level min/max bounds, null counts, and positional delete files.

Because the manifest list stores lower and upper bounds for partition and sort columns, query engines prune entire manifests before even reading file paths, reducing planning time from minutes to milliseconds.

### Configuring Production PySpark for Iceberg

To bootstrap a production PySpark runtime with native Iceberg support, configure Spark extensions and a catalog implementation inside your session initialization:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("IcebergLakehouseCore")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.prod_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.prod_catalog.type", "rest")
    .config("spark.sql.catalog.prod_catalog.uri", "https://catalog.lakehouse.internal/v1")
    .config("spark.sql.catalog.prod_catalog.warehouse", "s3a://production-lakehouse-warehouse/")
    .config("spark.sql.defaultCatalog", "prod_catalog")
    .getOrCreate())
```

With this configuration active, write operations automatically commit snapshots using optimistic concurrency control (OCC). If two jobs commit simultaneously, Iceberg evaluates whether the files written conflict with changes in the intervening snapshot. If they touch disjoint partitions or data bounds, the transaction automatically retries and commits without failing.

### Preventing Small-File Bloat: Automated Compaction

High-frequency streaming inserts (e.g., Kafka to Iceberg) quickly generate the "small file problem," flooding manifest lists with thousands of 2MB Parquet files. This degrades reader throughput and expands metadata memory requirements.

To remediate this, implement an off-peak maintenance job executing Iceberg's built-in compaction procedures via Spark SQL:

```sql
-- Bin-pack small data files into target 512 MB files
CALL prod_catalog.system.rewrite_data_files(
  table => 'events.clickstream',
  strategy => 'binpack',
  options => map(
    'target-file-size-bytes', '536870912', -- 512 MB
    'min-file-size-bytes', '134217728',    -- 128 MB
    'max-file-group-size-bytes', '10737418240' -- 10 GB per batch
  )
);

-- Consolidate manifest files to keep query planning sub-second
CALL prod_catalog.system.rewrite_manifests(
  table => 'events.clickstream',
  use_caching => true
);
```

Unlike traditional `OPTIMIZE` commands in older engines, `rewrite_data_files` is non-blocking: concurrent writes continue hitting the table while bin-packing runs. Once compaction finishes, a single atomic swap replaces the old data file references in the manifest tree with the compacted versions.

### Deepen Your Lakehouse Engineering Skills

Operating an open lakehouse in production requires more than simple table creation—it demands strict concurrency modeling, copy-on-write vs. merge-on-read trade-off analysis, snapshot lifecycle management, and catalog governance.

If you want the complete set of enterprise blueprints, check out [The Apache Iceberg & Lakehouse Architecture Handbook](https://rahuldubey15.gumroad.com/l/apache-iceberg-lakehouse-handbook) ($27).

The handbook covers:
- Production PySpark code recipes for merge-on-read and copy-on-write mutation pipelines
- Nessie catalog patterns for Git-style zero-copy branching and tag-based releases
- Automated snapshot expiration, orphan file cleanup, and manifest restructuring schedules
- ACID transaction internals, snapshot isolation guarantees, and failure-recovery runbooks