# Module 3: Multi-Format Table Bridging, AI Model Registry & Compaction Pipelines

---

## 1. Universal Format (UniForm) Engine & Iceberg Bridging

Delta Lake Universal Format (UniForm) enables Delta tables to be read as Apache Iceberg without duplicating data files. UniForm automatically translates Delta transaction logs into Iceberg metadata (`metadata.json`, manifest lists, and manifests) while reusing the underlying Parquet data files.

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Storage Layer (AWS S3)                          │
│                                                                        │
│   ┌───────────────────────────┐      ┌─────────────────────────────┐   │
│   │    _delta_log/            │      │    metadata/                │   │
│   │    000000.json            │      │    v1.metadata.json         │   │
│   │    000001.json            │      │    snap-xxx.avro (manifest) │   │
│   └─────────────┬─────────────┘      └──────────────┬──────────────┘   │
│                 │                                   │                  │
│                 ▼                                   ▼                  │
│        Delta Lake Readers                  Apache Iceberg Readers      │
│     (Spark, Databricks Engine)            (Trino, Snowflake, DuckDB)   │
│                 │                                   │                  │
│                 └───────────────┬───────────────────┘                  │
│                                 ▼                                      │
│                  Shared Parquet Data Files                             │
│                  part-0000-c000.snappy.parquet                         │
│                  part-0001-c000.snappy.parquet                         │
└────────────────────────────────────────────────────────────────────────┘
```

### 1.1 UniForm Delta Lake Table Definition

Execute the following DDL using Spark SQL connected to Unity Catalog OSS to create a table with real-time Iceberg metadata generation:

```sql
CREATE TABLE lakehouse.telemetry.device_metrics (
    device_id STRING NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    metric_name STRING NOT NULL,
    metric_value DOUBLE,
    status STRING,
    ingestion_date DATE
)
USING DELTA
PARTITIONED BY (ingestion_date)
LOCATION 's3a://lakehouse-data-bucket-prod/telemetry/device_metrics'
TBLPROPERTIES (
    'delta.universalFormat.enabledFormats' = 'iceberg',
    'delta.minReaderVersion' = '2',
    'delta.minWriterVersion' = '7',
    'delta.columnMapping.mode' = 'name',
    'delta.universalFormat.iceberg.compatVersion' = '2'
);
```

### 1.2 Spark Session Configuration for Iceberg Conversion

Run PySpark jobs with metadata generation configurations enabled:

```python
# spark_uniform_ingest.py
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, current_timestamp, rand, when

def build_uniform_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.lakehouse", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.lakehouse.uri", "http://unity-catalog-server:8080")
        .config("spark.sql.catalog.lakehouse.token", "uc_admin_secret_token_128947")
        .config("spark.databricks.delta.checkpoint.compact.enabled", "true")
        .config("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")
        .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore")
        .getOrCreate()
    )

def main():
    spark = build_uniform_spark_session("UniFormIngestionEngine")
    
    # Synthetic batch ingest simulating edge devices
    df = (
        spark.range(0, 50000)
        .withColumnRenamed("id", "device_numeric_id")
        .selectExpr(
            "concat('dev-', lpad(device_numeric_id, 8, '0')) as device_id",
            "current_timestamp() as timestamp",
            "case when rand() > 0.5 then 'CPU_TEMP' else 'VOLTAGE' end as metric_name",
            "round(rand() * 100, 2) as metric_value",
            "case when rand() > 0.05 then 'HEALTHY' else 'WARNING' end as status",
            "current_date() as ingestion_date"
        )
    )

    df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("lakehouse.telemetry.device_metrics")

    print("Ingestion complete. Delta commits and Iceberg manifests generated.")
    spark.stop()

if __name__ == "__main__":
    main()
```

### 1.3 External Reader Integration: DuckDB Querying Iceberg Metadata

DuckDB reads the generated Iceberg metadata directly without invoking Spark or Delta engines:

```python
# duckdb_iceberg_reader.py
import duckdb

def query_uniform_iceberg():
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    
    # AWS Credentials Configuration for DuckDB
    con.execute("""
        SET s3_region='us-east-1';
        SET s3_access_key_id='AKIAEXAMPLEKEYID123';
        SET s3_secret_access_key='wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY';
        SET s3_use_ssl=true;
    """)

    # Query the latest generated Iceberg metadata entry file directly from S3
    query = """
        SELECT 
            device_id,
            metric_name,
            AVG(metric_value) as avg_value,
            COUNT(*) as record_count
        FROM iceberg_scan(
            's3://lakehouse-data-bucket-prod/telemetry/device_metrics/metadata/v1.metadata.json'
        )
        WHERE status = 'WARNING'
        GROUP BY device_id, metric_name
        ORDER BY avg_value DESC
        LIMIT 10;
    """
    
    result = con.execute(query).df()
    print("DuckDB Query Results Over UniForm Iceberg Engine:")
    print(result.to_string(index=False))

if __name__ == "__main__":
    query_uniform_iceberg()
```

---

## 2. Automated Maintenance Pipelines: Compaction, Vacuum, and Retention

Failure to manage Delta transaction logs and small files results in I/O degradation. The operational lifecycle requires bin-packing micro-partitions, cleaning up orphaned files, and pruning expired historical snapshots.

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                           Table Lifecycle Pipeline                               │
│                                                                                  │
│   Streaming Ingest       Micro-batches create thousands of small files           │
│         │                (e.g., 5MB - 15MB each)                                 │
│         ▼                                                                        │
│   Bin-Pack Compaction    OPTIMIZE clusters files into target sizes               │
│         │                (e.g., 128MB - 512MB)                                   │
│         ▼                                                                        │
│   Snapshot Retention     Retains transactional history for point-in-time travel  │
│         │                (Default: 7 Days)                                       │
│         ▼                                                                        │
│   Storage Pruning        VACUUM eliminates physically dereferenced data files    │
│                          from S3/ADLS storage                                    │
└──────────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Production Maintenance Engine (PySpark)

This script automates `OPTIMIZE` (bin-packing and Z-Ordering) and `VACUUM` across schemas registered in the Unity Catalog.

```python
# lakehouse_maintenance_engine.py
import argparse
import logging
from typing import List
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("LakehouseMaintenanceEngine")

class TableMaintenanceJob:
    def __init__(self, spark: SparkSession, catalog_name: str, schema_name: str):
        self.spark = spark
        self.catalog = catalog_name
        self.schema = schema_name

    def list_target_tables(self) -> List[str]:
        query = f"SHOW TABLES IN {self.catalog}.{self.schema}"
        rows = self.spark.sql(query).collect()
        return [row.tableName for row in rows if not row.isTemporary]

    def optimize_table(self, table_name: str, zorder_col: str = None):
        full_table_identifier = f"{self.catalog}.{self.schema}.{table_name}"
        logger.info(f"Starting OPTIMIZE on {full_table_identifier}")
        
        try:
            delta_table = DeltaTable.forName(self.spark, full_table_identifier)
            optimize_builder = delta_table.optimize()
            
            if zorder_col:
                logger.info(f"Applying Z-ORDER BY ({zorder_col}) on {full_table_identifier}")
                optimize_builder.executeZOrderBy(zorder_col)
            else:
                logger.info(f"Applying Bin-Pack Compaction on {full_table_identifier}")
                optimize_builder.executeCompaction()
                
            logger.info(f"Successfully compacted {full_table_identifier}")
        except Exception as e:
            logger.error(f"Compaction failed for {full_table_identifier}: {str(e)}")
            raise e

    def prune_snapshots(self, table_name: str, retention_hours: int = 168):
        full_table_identifier = f"{self.catalog}.{self.schema}.{table_name}"
        logger.info(f"Running VACUUM on {full_table_identifier} with retention {retention_hours}h")
        
        try:
            delta_table = DeltaTable.forName(self.spark, full_table_identifier)
            delta_table.vacuum(retentionHours=retention_hours)
            logger.info(f"Successfully pruned old snapshots for {full_table_identifier}")
        except Exception as e:
            logger.error(f"VACUUM failed for {full_table_identifier}: {str(e)}")
            raise e

def main():
    parser = argparse.ArgumentParser(description="Lakehouse Table Maintenance Engine")
    parser.add_argument("--catalog", required=True, help="Unity Catalog name")
    parser.add_argument("--schema", required=True, help="Database/Schema name")
    parser.add_argument("--retention-hours", type=int, default=168, help="VACUUM retention period")
    parser.add_argument("--zorder-columns", type=str, default="", help="Comma-separated 'table:col' mappings")
    args = parser.parse_args()

    zorder_dict = {}
    if args.zorder_columns:
        for mapping in args.zorder_columns.split(";"):
            t, col = mapping.split(":")
            zorder_dict[t.strip()] = col.strip()

    spark = (
        SparkSession.builder
        .appName("Lakehouse-Storage-Maintenance")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        .config(f"spark.sql.catalog.{args.catalog}", "io.unitycatalog.spark.UCSingleCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.uri", "http://unity-catalog-server:8080")
        .config(f"spark.sql.catalog.{args.catalog}.token", "uc_admin_secret_token_128947")
        .config("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "true")
        .getOrCreate()
    )

    engine = TableMaintenanceJob(spark, args.catalog, args.schema)
    tables = engine.list_target_tables()
    
    logger.info(f"Discovered tables for optimization: {tables}")
    for tbl in tables:
        zcol = zorder_dict.get(tbl, None)
        engine.optimize_table(tbl, zorder_col=zcol)
        engine.prune_snapshots(tbl, retention_hours=args.retention_hours)

    spark.stop()

if __name__ == "__main__":
    main()
```

### 2.2 Airflow Production Maintenance DAG

Save this schedule directly to your Airflow environment to run nightly storage hygiene pipelines.

```python
# airflow_dags/lakehouse_maintenance_dag.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email': ['lakehouse-alerts@corp.internal'],
    'retries': 2,
    'retry_delay': timedelta(minutes=15),
}

with DAG(
    dag_id='lakehouse_nightly_compaction_vacuum',
    default_args=default_args,
    description='Automated Delta/Iceberg Table Compaction & Vacuuming Engine',
    schedule_interval='0 2 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['lakehouse', 'compaction', 'vacuum', 'unity-catalog']
) as dag:

    start_node = EmptyOperator(task_id='start_maintenance')

    submit_telemetry_compaction = SparkSubmitOperator(
        task_id='compact_telemetry_schema',
        application='/opt/lakehouse/jobs/lakehouse_maintenance_engine.py',
        conn_id='spark_k8s_cluster',
        conf={
            'spark.executor.instances': '4',
            'spark.executor.cores': '4',
            'spark.executor.memory': '16g',
            'spark.driver.memory': '8g',
        },
        application_args=[
            '--catalog', 'lakehouse',
            '--schema', 'telemetry',
            '--retention-hours', '168',
            '--zorder-columns', 'device_metrics:device_id'
        ]
    )

    submit_finance_compaction = SparkSubmitOperator(
        task_id='compact_finance_schema',
        application='/opt/lakehouse/jobs/lakehouse_maintenance_engine.py',
        conn_id='spark_k8s_cluster',
        conf={
            'spark.executor.instances': '4',
            'spark.executor.cores': '4',
            'spark.executor.memory': '16g',
            'spark.driver.memory': '8g',
        },
        application_args=[
            '--catalog', 'lakehouse',
            '--schema', 'finance',
            '--retention-hours', '720',
            '--zorder-columns', 'ledger_entries:account_id'
        ]
    )

    end_node = EmptyOperator(task_id='end_maintenance')

    start_node >> [submit_telemetry_compaction, submit_finance_compaction] >> end_node
```

---

## 3. Unity Catalog Volumes for Multimodal AI Workflows

Unity Catalog Volumes govern unstructured and semi-structured assets (e.g., images, audio files, LLM embeddings, model checkpoints) alongside structured tables. Volumes inherit identical role-based access controls and identity assertions.

| Attribute | Managed Volume | External Volume |
| :--- | :--- | :--- |
| **Data Storage Engine** | Default UC root storage (S3/ADLS/GCS) | Pre-configured customer S3 bucket / prefix |
| **Lifecycle Binding** | Dropping Volume physically purges files | Dropping Volume preserves underlying storage objects |
| **Governance Scope** | Absolute enforcement via UC Authorization API | Pointed storage allows cloud IAM break-glass access |
| **Recommended Use Case**| Ephemeral ML artifacts, generated embeddings | Primary training inputs, source media repositories |

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Unity Catalog Volumes                           │
│                                                                        │
│   Unified Namespace: /Volumes/<catalog>/<schema>/<volume_name>/        │
│                                                                        │
│     Managed Volume                          External Volume            │
│     (UC-Managed Lifecycle)                  (Cloud Storage-Managed)    │
│     ┌────────────────────────┐              ┌────────────────────────┐ │
│     │ s3://uc-managed/       │              │ s3://client-ml-data/   │ │
│     │   checkpoints/         │              │   source-raw-audio/    │ │
│     │   weights.bin          │              │   training_set_v1/     │ │
│     └────────────────────────┘              └────────────────────────┘ │
│                  │                                       │             │
│                  └───────────────────┬───────────────────┘             │
│                                      ▼                                 │
│                         Unity Catalog Governance                       │
│                     (Vended Credentials & POSIX paths)                 │
└────────────────────────────────────────────────────────────────────────┘
```

### 3.1 Provisioning Unity Catalog Volumes via SQL and REST API

#### Create Storage Credentials and External Volumes (Spark SQL / REST)

```sql
-- Step 1: Establish Storage Credential via Open-Source Unity Catalog
CREATE STORAGE CREDENTIAL s3_ml_lakehouse_credential
ENVIRONMENT (
    aws_iam_role_arn = 'arn:aws:iam::123456789012:role/UnityCatalogLakehouseRole'
);

-- Step 2: Establish the External Location for AI assets
CREATE EXTERNAL LOCATION vision_training_ext_location
URL 's3a://lakehouse-ai-assets-prod/vision_models/'
WITH (STORAGE CREDENTIAL s3_ml_lakehouse_credential);

-- Step 3: Create the Volumes inside the governance catalog
CREATE SCHEMA IF NOT EXISTS lakehouse.computer_vision;

CREATE EXTERNAL VOLUME lakehouse.computer_vision.training_images
LOCATION 's3a://lakehouse-ai-assets-prod/vision_models/training_images/';

CREATE VOLUME lakehouse.computer_vision.model_artifacts;
```

### 3.2 Multimodal Ingestion and Feature Registration Pipeline

The following Python script uses the official Unity Catalog REST API and SDK to stage multimodal audio/vision assets, read them with `fsspec`, and persist tracked models to MLflow backed by Unity Catalog.

```python
# multimodal_ai_pipeline.py
import os
import json
import requests
import mlflow
import mlflow.pyfunc
from PIL import Image
import torch
import torchvision.transforms as transforms

UC_BASE_URL = "http://unity-catalog-server:8080"
UC_TOKEN = "uc_admin_secret_token_128947"
HEADERS = {
    "Authorization": f"Bearer {UC_TOKEN}",
    "Content-Type": "application/json"
}

def create_volume_via_rest(catalog: str, schema: str, name: str, volume_type: str = "MANAGED"):
    url = f"{UC_BASE_URL}/api/2.1/unity-catalog/volumes"
    payload = {
        "catalog_name": catalog,
        "schema_name": schema,
        "name": name,
        "volume_type": volume_type
    }
    resp = requests.post(url, headers=HEADERS, json=payload)
    if resp.status_code in [200, 201]:
        print(f"Volume {name} created successfully.")
    elif resp.status_code == 409:
        print(f"Volume {name} already exists.")
    else:
        raise RuntimeError(f"Failed to create volume: {resp.text}")

class SyntheticVisionModel(torch.nn.Module):
    def __init__(self):
        super(SyntheticVisionModel, self).__init__()
        self.conv = torch.nn.Conv2d(3, 16, kernel_size=3, stride=1, padding=1)
        self.fc = torch.nn.Linear(16 * 64 * 64, 2)

    def forward(self, x):
        return self.fc(torch.flatten(self.conv(x), 1))

class ImageClassifierWrapper(mlflow.pyfunc.PythonModel):
    def load_context(self, context):
        import torch
        self.model = SyntheticVisionModel()
        state_dict = torch.load(context.artifacts["weights"], map_location="cpu")
        self.model.load_state_dict(state_dict)
        self.model.eval()

    def predict(self, context, model_input):
        return {"predictions": "class_normal"}

def run_ml_pipeline():
    create_volume_via_rest("lakehouse", "computer_vision", "model_artifacts")
    
    # 1. Simulate Image Tensor and Save to Disk
    local_img_path = "/tmp/sample_tensor.png"
    img = Image.new("RGB", (64, 64), color=(73, 109, 137))
    img.save(local_img_path)

    # 2. Train and Serialize Synthetic Model
    model = SyntheticVisionModel()
    weights_path = "/tmp/vision_weights.pt"
    torch.save(model.state_dict(), weights_path)

    # 3. Configure MLflow to register model against Unity Catalog
    mlflow.set_tracking_uri("http://mlflow-server:5000")
    mlflow.set_registry_uri("uc:lakehouse.computer_vision")
    
    with mlflow.start_run(run_name="vision_detection_v1") as run:
        mlflow.log_param("backbone", "SyntheticConv")
        mlflow.log_metric("validation_acc", 0.942)
        
        # Log local artifact targeting the UC Model Volume path
        mlflow.pyfunc.log_model(
            artifact_path="model",
            python_model=ImageClassifierWrapper(),
            artifacts={"weights": weights_path},
            registered_model_name="lakehouse.computer_vision.defect_classifier"
        )
        print(f"Model successfully logged and registered in UC. Run ID: {run.info.run_id}")

if __name__ == "__main__":
    run_ml_pipeline()
```

---

## 4. Enterprise Audit Log Analytics & Security Intelligence

Unity Catalog OSS outputs standardized access and operational audit records. This log event stream captures runtime identity authorization, table discovery, data-access API calls, and policy denials.

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Audit Intelligence Pipeline                     │
│                                                                        │
│   Unity Catalog Engines  ───► Audit Log Sink (JSON File/Event Hub)    │
│                                           │                            │
│                                           ▼                            │
│                               Spark Streaming Ingestion                │
│                                           │                            │
│                                           ▼                            │
│                         Partitioned Audit Delta Table                  │
│                     lakehouse.system_governance.access_audit_logs      │
│                                           │                            │
│               ┌───────────────────────────┴────────────────────────────┐
│               ▼                                                        ▼
│     Security Alert Queries                                   Compliance Dashboard
│  - Mass File Extraction (Exfiltration)                     - Aggregated Logins
│  - Unauthorized Access (Privilege Failures)                - Data Access Trails
└────────────────────────────────────────────────────────────────────────┘
```

### 4.1 Production Audit Log Ingest Pipeline (PySpark Structured Streaming)

```python
# ingest_uc_audit_logs.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, to_date
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    IntegerType, LongType, MapType
)

def start_audit_log_stream():
    spark = (
        SparkSession.builder
        .appName("UnityCatalog-Audit-Log-Engine")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.lakehouse", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.lakehouse.uri", "http://unity-catalog-server:8080")
        .config("spark.sql.catalog.lakehouse.token", "uc_admin_secret_token_128947")
        .getOrCreate()
    )

    # UC Event Stream Schema
    audit_schema = StructType([
        StructField("eventId", StringType(), False),
        StructField("eventTime", LongType(), False),
        StructField("action", StringType(), False),
        StructField("entityType", StringType(), False),
        StructField("entityId", StringType(), False),
        StructField("principal", StringType(), False),
        StructField("clientIpAddress", StringType(), True),
        StructField("userAgent", StringType(), True),
        StructField("responseStatusCode", IntegerType(), False),
        StructField("errorMessage", StringType(), True),
        StructField("requestParams", MapType(StringType(), StringType()), True)
    ])

    raw_stream = (
        spark.readStream
        .format("json")
        .schema(audit_schema)
        .option("maxFilesPerTrigger", 50)
        .load("s3a://lakehouse-audit-logs-sink/events/")
    )

    enriched_stream = (
        raw_stream
        .withColumn("timestamp", to_timestamp(col("eventTime") / 1000))
        .withColumn("event_date", to_date(to_timestamp(col("eventTime") / 1000)))
        .select(
            col("eventId").alias("event_id"),
            col("timestamp"),
            col("event_date"),
            col("action"),
            col("principal"),
            col("entityType").alias("entity_type"),
            col("entityId").alias("entity_identifier"),
            col("responseStatusCode").alias("status_code"),
            col("clientIpAddress").alias("client_ip"),
            col("userAgent").alias("user_agent"),
            col("errorMessage").alias("error_message"),
            col("requestParams").alias("request_parameters")
        )
    )

    checkpoint_dir = "s3a://lakehouse-audit-logs-sink/checkpoints/access_audit_logs"
    
    query = (
        enriched_stream.writeStream
        .format("delta")
        .partitionBy("event_date")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .toTable("lakehouse.system_governance.access_audit_logs")
    )

    query.awaitTermination()

if __name__ == "__main__":
    start_audit_log_stream()
```

### 4.2 Security Analytics Engine: Anomaly Detection Queries

Execute these production SQL queries inside Unity Catalog OSS or via connected query federators (Trino, Athena, Spark SQL) to detect anomalous access patterns and data exfiltration vectors.

#### A. Unauthorized Privilege Escalation & Failure Velocity Detection
Detects principals experiencing excessive RBAC denial events within a sliding hourly window:

```sql
SELECT
    date_trunc('hour', timestamp) AS window_start,
    principal,
    client_ip,
    COUNT(*) AS total_failed_attempts,
    collect_set(entity_identifier) AS accessed_targets
FROM lakehouse.system_governance.access_audit_logs
WHERE status_code IN (401, 403)
  AND event_date >= current_date() - INTERVAL 3 DAYS
GROUP BY 
    date_trunc('hour', timestamp),
    principal,
    client_ip
HAVING COUNT(*) >= 10
ORDER BY total_failed_attempts DESC;
```

#### B. Mass Multimodal Volume Access (Data Exfiltration Vector)
Surfaces unusual read volume actions on AI models or raw inputs exceeding baseline usage:

```sql
WITH VolumeAccessMetrics AS (
    SELECT
        principal,
        entity_identifier,
        client_ip,
        COUNT(event_id) as total_read_operations,
        MIN(timestamp) as first_read_at,
        MAX(timestamp) as last_read_at
    FROM lakehouse.system_governance.access_audit_logs
    WHERE entity_type = 'VOLUME'
      AND action IN ('READ_VOLUME', 'GENERATE_PRESIGNED_URL')
      AND timestamp >= current_timestamp() - INTERVAL 12 HOURS
    GROUP BY 
        principal,
        entity_identifier,
        client_ip
)
SELECT 
    principal,
    entity_identifier,
    client_ip,
    total_read_operations,
    round((unix_timestamp(last_read_at) - unix_timestamp(first_read_at)) / 60, 2) as duration_minutes
FROM VolumeAccessMetrics
WHERE total_read_operations > 200
ORDER BY total_read_operations DESC;
```

#### C. Compromised Token/Credential Usage from Anomalous Networks
Flags identity activity across multiple unique remote IP subnets within a 2-hour window:

```sql
SELECT
    principal,
    COUNT(DISTINCT client_ip) as distinct_ip_count,
    collect_set(client_ip) as detected_ips,
    collect_set(user_agent) as detected_user_agents
FROM lake
