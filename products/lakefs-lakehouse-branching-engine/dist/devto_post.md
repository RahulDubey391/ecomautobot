---
title: Zero-Copy Data Branching: Implementing Git Workflows on LakeFS
published: true
tags: dataengineering, devops, python, opensource
---

In application development, nobody merges unreviewed, unvalidated pull requests directly into production. Yet in data engineering, batch jobs and streaming workers frequently write directly into active S3 prefixes. When an upstream schema drifts, a job fails halfway through, or dirty data lands in the lakehouse, downstream analytics and ML models break immediately.

Traditional mitigations—like staging buckets, table swapping, or bulk prefix copies—waste compute, duplicate terabytes of object storage, and complicate permissions. 

Implementing Git-for-data semantics using **LakeFS** allows teams to create isolated, zero-copy branches of their data lake, execute ETL runs, enforce automated pre-merge validation gates, and achieve atomic rollbacks.

---

### 🛠️ 1. Understanding Graveler: Zero-Copy Isolation

LakeFS acts as a versioned control plane over object storage (S3, GCS, MinIO). Rather than copying physical Parquet or Iceberg data files, LakeFS manages an immutable metadata layer via its storage engine, **Graveler**.

Graveler splits metadata into **Ranges** (sorted, immutable key-value ranges of object pointers) and **Meta-Ranges** (collections of ranges representing a specific commit or branch state). 

When you branch from `main` to `feature-etl`, LakeFS creates a new pointer to the existing Meta-Range without duplicating a single byte of underlying data:

```bash
# Create an isolated staging branch instantly from main
lakectl branch create lakefs://lakehouse/feature-etl \
  --source lakefs://lakehouse/main
```

Any data written to `lakefs://lakehouse/feature-etl` exists only in staging or as delta ranges on that specific branch until an explicit merge commit occurs.

---

### ⚡ 2. Spark & Iceberg Integration Pattern

To write to an isolated LakeFS branch, configure your Spark session to route requests through the LakeFS S3A gateway. LakeFS translates standard S3 API calls to the correct metadata pointer.

Here is a production-grade PySpark configuration targeting an isolated branch:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LakeFS-Isolated-ETL") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.endpoint", "https://lakefs.internal.infra:8000") \
    .config("spark.hadoop.fs.s3a.access.key", "AKIAIOSFODNN7EXAMPLE") \
    .config("spark.hadoop.fs.s3a.secret.key", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

# Read production data from main
raw_df = spark.read.parquet("s3a://lakehouse/main/bronze/events/")

# Transform
clean_df = raw_df.filter("user_id IS NOT NULL").dropDuplicates(["event_id"])

# Write isolated output directly to feature-etl branch
clean_df.write \
    .mode("overwrite") \
    .parquet("s3a://lakehouse/feature-etl/silver/events/")
```

Downstream consumers querying `s3a://lakehouse/main/silver/events/` continue to see stable data. The transformation job can fail, restart, or write invalid rows without contaminating production.

---

### 🚀 3. Automated Pre-Merge Quality Gates

Just like GitHub Actions validate code via CI before merging to main, LakeFS **Actions** run webhooks during lifecycle hooks (`pre-commit`, `pre-merge`, `post-merge`).

To prevent corrupted tables from reaching `main`, define an action file in your repository under `_lakefs_actions/quality_gate.yaml`:

```yaml
name: Quality Validation Gate
on:
  pre-merge:
    branches:
      - main
hooks:
  - id: validate_schema_and_nulls
    type: webhook
    properties:
      url: "http://data-quality-worker.internal.infra/validate"
      timeout: 120s
      headers:
        Authorization: "Bearer ${SECRET_TOKEN}"
```

When a merge request is initiated, LakeFS pauses the operation and dispatches branch details to the webhook worker. The worker runs assertions (using tools like Great Expectations, Soda, or DuckDB):

```python
# Webhook receiver validating branch integrity
from fastapi import FastAPI, HTTPException
import duckdb

app = FastAPI()

@app.post("/validate")
def run_checks(payload: dict):
    branch = payload["source_ref"]
    
    # Connect to the unmerged branch via DuckDB HTTPFS
    con = duckdb.connect()
    con.execute("""
        INSTALL httpfs; LOAD httpfs;
        SET s3_endpoint='lakefs.internal.infra:8000';
        SET s3_use_ssl=false;
    """)
    
    null_count = con.execute(f"""
        SELECT count(*)
        FROM read_parquet('s3://lakehouse/{branch}/silver/events/*.parquet')
        WHERE user_id IS NULL;
    """).fetchone()[0]
    
    if null_count > 0:
        raise HTTPException(status_code=400, detail=f"Merge blocked: {null_count} null IDs found")
        
    return {"status": "passed"}
```

If validation passes, the branch merges atomically into `main` with zero storage copy overhead. If validation fails, the merge is rejected and `main` remains untouched.

---

### 📌 Summary

Decoupling data state from the raw storage bucket brings deterministic reliability to lakehouse architectures. Zero-copy branching gives teams safe sandbox environments for multi-table ETL runs, while automated hooks stop bad data at the door.

👉 If you want complete blueprints, production configurations, and deployment patterns for setting this up across S3, Iceberg, and Delta Lake, check out the full [Production LakeFS & Lakehouse Data Branching Engine](https://pallavipanda.gumroad.com/l/lakefs-lakehouse-branching-engine).