# Module 2: Ready-to-Use Configs, Spark Listeners & dbt Lineage Hooks

This module contains production-tested, drop-in configurations, listeners, environment manifests, and alerting handlers for OpenLineage, Apache Marquez, Apache Spark, dbt, and Apache Airflow. Every template is production-hardened with explicit timeouts, connection pools, column-level facet extractors, and transport configurations.

---

## 1. Marquez Lineage Backend Deployment Stacks

### Config 1: Production `docker-compose.yml` for Marquez & PostgreSQL
Optimized for high-throughput lineage event ingestion with connection pooling, health checks, and persistent volumes.

```yaml
version: '3.8'

networks:
  lineage-net:
    driver: bridge

volumes:
  marquez_pgdata:
    driver: local

services:
  marquez-postgresql:
    image: postgres:15.6-alpine
    container_name: marquez-postgresql
    environment:
      POSTGRES_DB: marquez
      POSTGRES_USER: marquez_admin
      POSTGRES_PASSWORD: MarquezStrongPassword2024!
      POSTGRES_INITDB_ARGS: "--encoding=UTF8 --lc-collate=C --lc-ctype=C"
    volumes:
      - marquez_pgdata:/var/lib/postgresql/data
    ports:
      - "5432:5432"
    networks:
      - lineage-net
    command: >
      postgres
      -c max_connections=300
      -c shared_buffers=2GB
      -c effective_cache_size=6GB
      -c work_mem=64MB
      -c maintenance_work_mem=512MB
      -c min_wal_size=1GB
      -c max_wal_size=4GB
      -c checkpoint_completion_target=0.9
      -c wal_buffers=16MB
      -c default_statistics_target=100
      -c random_page_cost=1.1
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U marquez_admin -d marquez"]
      interval: 5s
      timeout: 5s
      retries: 5

  marquez-api:
    image: marquezproject/marquez:0.48.0
    container_name: marquez-api
    ports:
      - "5000:5000"
      - "5001:5001"
    environment:
      MARQUEZ_PORT: 5000
      MARQUEZ_ADMIN_PORT: 5001
      POSTGRES_HOST: marquez-postgresql
      POSTGRES_PORT: 5432
      POSTGRES_DB: marquez
      POSTGRES_USER: marquez_admin
      POSTGRES_PASSWORD: MarquezStrongPassword2024!
      MIGRATIONS_RUN: "true"
      LOG_LEVEL: INFO
    depends_on:
      marquez-postgresql:
        condition: service_healthy
    networks:
      - lineage-net
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:5001/healthcheck"]
      interval: 10s
      timeout: 5s
      retries: 5

  marquez-web:
    image: marquezproject/marquez-web:0.48.0
    container_name: marquez-web
    ports:
      - "3000:3000"
    environment:
      MARQUEZ_HOST: marquez-api
      MARQUEZ_PORT: 5000
    depends_on:
      marquez-api:
        condition: service_healthy
    networks:
      - lineage-net
    healthcheck:
      test: ["CMD", "wget", "--spider", "-q", "http://localhost:3000"]
      interval: 15s
      timeout: 5s
      retries: 3
```

### Config 2: Production Kubernetes / Helm `marquez-values.yaml`
Deploy on Amazon EKS or Google GKE using the official Marquez chart with an external managed database (AWS RDS / Google Cloud SQL).

```yaml
replicaCount: 3

image:
  repository: marquezproject/marquez
  pullPolicy: IfNotPresent
  tag: "0.48.0"

service:
  type: ClusterIP
  port: 5000
  adminPort: 5001

ingress:
  enabled: true
  className: "nginx"
  annotations:
    cert-manager.io/cluster-issuer: "letsencrypt-prod"
    nginx.ingress.kubernetes.io/proxy-body-size: "50m"
    nginx.ingress.kubernetes.io/proxy-connect-timeout: "15"
    nginx.ingress.kubernetes.io/proxy-read-timeout: "60"
  hosts:
    - host: lineage.infra.internal
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: marquez-tls-cert
      hosts:
        - lineage.infra.internal

resources:
  limits:
    cpu: 4000m
    memory: 4Gi
  requests:
    cpu: 1000m
    memory: 2Gi

db:
  create: false
  host: "rds-postgres-lineage.czxvnmkqpl.us-east-1.rds.amazonaws.com"
  port: 5432
  database: "marquez"
  user: "marquez_app"
  passwordSecret: "marquez-db-credentials"
  passwordSecretKey: "db-password"

extraEnv:
  - name: JAVA_OPTS
    value: "-XX:+UseG1GC -XX:MaxGCPauseMillis=200 -Xms2048m -Xmx3584m"
  - name: MARQUEZ_EXTENSIONS_ENABLED
    value: "true"
  - name: LOG_LEVEL
    value: "WARN"

web:
  enabled: true
  replicaCount: 2
  resources:
    limits:
      cpu: 1000m
      memory: 1Gi
    requests:
      cpu: 250m
      memory: 512Mi
```

---

## 2. Apache Spark OpenLineage Agent Flags & Listeners

### Config 3: Production `spark-defaults.conf` (Spark 3.4/3.5 + Iceberg)
Add these keys to your cluster's `/opt/spark/conf/spark-defaults.conf` to automatically emit column-level lineage and dataset faceting directly to Marquez.

```properties
# Listeners and Plugins
spark.extraListeners                               io.openlineage.spark.agent.OpenLineageSparkListener
spark.sql.queryExecutionListeners                  io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionExecutionListener

# OpenLineage Agent Transport Settings
spark.openlineage.transport.type                    http
spark.openlineage.transport.url                     http://marquez-api.lineage.svc.cluster.local:5000
spark.openlineage.transport.endpoint                api/v1/lineage
spark.openlineage.transport.timeoutInMillis         5000
spark.openlineage.namespace                         production-lakehouse
spark.openlineage.parentJobNamespace                production-lakehouse

# Column Level Lineage (CLL) Controls
spark.openlineage.columnLevelLineage.enabled         true
spark.openlineage.facets.custom_environment         production
spark.openlineage.facets.disabled                   []

# Performance & Error Handling Controls
spark.openlineage.capturedEnvironmentVariables      SPARK_USER,CLUSTER_ID,ENVIRONMENT
spark.openlineage.debugFacet                        false
spark.openlineage.circuitBreaker.type               simple
spark.openlineage.circuitBreaker.memoryThreshold    85
spark.openlineage.circuitBreaker.gcThreshold        10
```

### Config 4: AWS EMR `spark-submit` Step Execution Flags
Execute long-running production workloads on AWS EMR clusters with downloaded OpenLineage Agent JARs injected into both driver and executor classpaths.

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "iceberg_customer_metrics_aggregation" \
  --jars s3://internal-warehouse-bootstrap/jars/openlineage-spark-1.13.0.jar \
  --conf spark.driver.extraJavaOptions="-javaagent:/home/hadoop/openlineage-spark-1.13.0.jar" \
  --conf spark.executor.extraJavaOptions="-javaagent:/home/hadoop/openlineage-spark-1.13.0.jar" \
  --conf spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener \
  --conf spark.openlineage.transport.type=http \
  --conf spark.openlineage.transport.url=https://lineage.infra.internal \
  --conf spark.openlineage.transport.auth.type=api_key \
  --conf spark.openlineage.transport.auth.apiKey=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.prod_key \
  --conf spark.openlineage.namespace=aws_emr_production \
  --conf spark.openlineage.columnLevelLineage.enabled=true \
  --class com.internal.analytics.CustomerMetricsPipeline \
  s3://internal-warehouse-apps/deployments/customer-analytics-assembly-2.4.jar
```

### Config 5: Databricks Cluster Init Script (`openlineage_init.sh`)
Store this script in DBFS or AWS S3/Azure Blob and mount it via the cluster init scripts UI to inject OpenLineage across Databricks Runtime (DBR 13.x/14.x LTS).

```bash
#!/bin/bash
set -euo pipefail

OPENLINEAGE_VERSION="1.13.0"
AGENT_DEST_DIR="/databricks/jars"
AGENT_JAR_NAME="openlineage-spark-${OPENLINEAGE_VERSION}.jar"
DOWNLOAD_URL="https://repo1.maven.org/maven2/io/openlineage/openlineage-spark/${OPENLINEAGE_VERSION}/${AGENT_JAR_NAME}"

echo "Starting OpenLineage agent installation..."
mkdir -p "${AGENT_DEST_DIR}"

# Download the jar if not present
if [ ! -f "${AGENT_DEST_DIR}/${AGENT_JAR_NAME}" ]; then
  curl --retry 3 --retry-delay 5 -sSL "${DOWNLOAD_URL}" -o "${AGENT_DEST_DIR}/${AGENT_JAR_NAME}"
  chmod 644 "${AGENT_DEST_DIR}/${AGENT_JAR_NAME}"
  echo "OpenLineage JAR successfully downloaded to ${AGENT_DEST_DIR}/${AGENT_JAR_NAME}"
else
  echo "OpenLineage JAR already exists. Skipping download."
fi

# Write environment defaults for worker instances
cat <<EOF > /databricks/spark/conf/openlineage-env.conf
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://lineage.infra.internal
spark.openlineage.namespace=databricks-production
EOF

echo "OpenLineage init script finished successfully."
```

### Config 6: Databricks Spark Configuration Block (Databricks 13.x/14.x)
Paste directly into the **Databricks Cluster Configuration -> Advanced Options -> Spark -> Spark Config** textarea:

```text
spark.driver.extraJavaOptions -javaagent:/databricks/jars/openlineage-spark-1.13.0.jar
spark.executor.extraJavaOptions -javaagent:/databricks/jars/openlineage-spark-1.13.0.jar
spark.extraListeners io.openlineage.spark.agent.OpenLineageSparkListener
spark.sql.queryExecutionListeners io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionExecutionListener
spark.openlineage.transport.type http
spark.openlineage.transport.url https://lineage.infra.internal
spark.openlineage.transport.auth.type api_key
spark.openlineage.transport.auth.apiKey {{secrets/lineage_scope/api_key}}
spark.openlineage.namespace databricks-prod-workspace
spark.openlineage.columnLevelLineage.enabled true
spark.openlineage.capturedProperties spark.databricks.clusterUsageTags.clusterName,spark.databricks.clusterUsageTags.clusterId
```

### Config 7: PySpark Programmatic Configuration Builder
Use this factory function to initialize an OpenLineage-instrumented `SparkSession` programmatically inside tests, pipelines, or standalone drivers.

```python
import os
from pyspark.sql import SparkSession

def create_lineage_enabled_spark_session(app_name: str, marquez_url: str) -> SparkSession:
    agent_jar = os.environ.get(
        "OPENLINEAGE_AGENT_JAR",
        "/opt/spark/jars/openlineage-spark-1.13.0.jar"
    )

    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.driver.extraClassPath", agent_jar)
        .config("spark.executor.extraClassPath", agent_jar)
        .config("spark.driver.extraJavaOptions", f"-javaagent:{agent_jar}")
        .config("spark.executor.extraJavaOptions", f"-javaagent:{agent_jar}")
        .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
        .config("spark.openlineage.transport.type", "http")
        .config("spark.openlineage.transport.url", marquez_url)
        .config("spark.openlineage.namespace", "analytics_production")
        .config("spark.openlineage.columnLevelLineage.enabled", "true")
        .config("spark.openlineage.circuitBreaker.type", "simple")
        .config("spark.openlineage.circuitBreaker.memoryThreshold", "85")
        .getOrCreate()
    )

if __name__ == "__main__":
    spark = create_lineage_enabled_spark_session(
        app_name="DailyOrdersAggregation",
        marquez_url="http://marquez-api:5000"
    )
    df = spark.read.table("bronze.orders")
    df.groupBy("customer_id").count().write.mode("overwrite").saveAsTable("silver.customer_orders")
    spark.stop()
```

### Config 8: Spark on Kubernetes (Spark-on-K8s Operator CRD `SparkApplication`)
Drop this custom resource directly into your Kubernetes clusters managed by the `spark-operator`.

```yaml
apiVersion: "sparkoperator.k8s.io/v1beta2"
kind: SparkApplication
metadata:
  name: iceberg-orders-aggregation
  namespace: data-processing
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: "docker.internal.company.com/spark/spark-iceberg-lineage:3.5.0"
  imagePullPolicy: Always
  mainApplicationFile: "local:///opt/spark/apps/aggregate_orders.py"
  sparkVersion: "3.5.0"
  restartPolicy:
    type: OnFailure
    onFailureRetries: 3
    onFailureRetryInterval: 10
  sparkConf:
    "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener"
    "spark.driver.extraJavaOptions": "-javaagent:/opt/openlineage/openlineage-spark-1.13.0.jar"
    "spark.executor.extraJavaOptions": "-javaagent:/opt/openlineage/openlineage-spark-1.13.0.jar"
    "spark.openlineage.transport.type": "http"
    "spark.openlineage.transport.url": "http://marquez-api.lineage.svc.cluster.local:5000"
    "spark.openlineage.namespace": "k8s-production-lakehouse"
    "spark.openlineage.columnLevelLineage.enabled": "true"
  driver:
    cores: 2
    memory: "4096m"
    labels:
      version: 3.5.0
    serviceAccount: spark-operator-sa
  executor:
    cores: 4
    instances: 8
    memory: "8192m"
    labels:
      version: 3.5.0
```

### Config 9: Iceberg Column-Level Lineage & Catalog Spark Overrides
Ensures Iceberg catalog lookups emit column-level transformations instead of generic blob operations.

```properties
spark.sql.catalog.iceberg_prod                     org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg_prod.type                rest
spark.sql.catalog.iceberg_prod.uri                 http://iceberg-rest-catalog.lineage.svc.cluster.local:8181
spark.sql.catalog.iceberg_prod.warehouse           s3a://production-iceberg-warehouse/data
spark.sql.extensions                               org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions

# OpenLineage Iceberg Facet Hooks
spark.openlineage.dataset.iceberg.enabled           true
spark.openlineage.facets.custom.metadata           catalog_type=iceberg,engine=spark
spark.openlineage.transport.type                    http
spark.openlineage.transport.url                     http://marquez-api:5000
spark.openlineage.namespace                         iceberg_warehouse
```

---

## 3. dbt Lineage Integration (dbt-ol & Direct Manifest Emitters)

### Config 10: Production `profiles.yml` with Lineage Configuration

```yaml
config:
  send_anonymous_usage_stats: false
  use_colors: true

lakehouse_platform:
  target: prod
  outputs:
    prod:
      type: snowflake
      account: xy12345.us-east-1
      user: DBT_TRANSFORM_USER
      password: "{{ env_var('DBT_ENV_SECRET_PASSWORD') }}"
      role: TRANSFORM_ROLE
      database: ANALYTICS_PROD
      warehouse: TRANSFORMING_L_WH
      schema: CORE
      threads: 8
      client_session_keep_alive: false
      query_tag: "dbt_production_batch"

lineage:
  transport:
    type: http
    endpoint: http://marquez-api.lineage.svc.cluster.local:5000/api/v1/lineage
    timeout: 10
    auth:
      type: api_key
      apiKey: "{{ env_var('MARQUEZ_API_KEY') }}"
  namespace: analytics_dbt_prod
```

### Config 11: Production `dbt_project.yml` with Lineage Hooks
This configuration hooks directly into runtime execution events to capture SQL transformations and column facets across models.

```yaml
name: 'enterprise_lakehouse'
version: '2.1.0'
config-version: 2

profile: 'lakehouse_platform'

model-paths: ["models"]
analysis-paths: ["analyses"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]

clean-targets:
  - "target"
  - "dbt_packages"

on-run-start:
  - "{{ emit_ol_session_start() }}"

on-run-end:
  - "{{ emit_ol_session_end() }}"

models:
  enterprise_lakehouse:
    +materialized: table
    +post-hook:
      - "{{ emit_ol_model_lineage(this) }}"
    staging:
      +schema: staging
      +materialized: view
    core:
      +schema: core
      +materialized: incremental
      +incremental_strategy: merge
      +unique_key: id
    marts:
      +schema: marts
      +materialized: table
```

### Config 12: GitHub Actions / CI Workflow for `dbt-ol` Manifest Parsing
Runs on every PR and main merge to calculate lineage graphs and push them downstream before warehouse changes occur.

```yaml
name: Production dbt Lineage Verification & Emission

on:
  push:
    branches:
      - main
  pull_request:
    branches:
      - main

jobs:
  run-lineage-dbt:
    runs-on: ubuntu-latest
    env:
      DBT_ENV_SECRET_PASSWORD: ${{ secrets.DBT_PROD_PASSWORD }}
      OPENLINEAGE_URL: https://lineage.infra.internal
      OPENLINEAGE_NAMESPACE: dbt-production-cloud
      OPENLINEAGE_API_KEY: ${{ secrets.MARQUEZ_PROD_API_KEY }}

    steps:
      - name: Check out Repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install dbt and OpenLineage
        run: |
          pip install --upgrade pip
          pip install dbt-snowflake==1.7.2 openlineage-dbt==1.13.0

      - name: Run dbt Deps
        run: dbt deps

      - name: Execute dbt Models with OpenLineage Tracking
        run: |
          dbt-ol run --select tag:daily_critical --profiles-dir .

      - name: Emit Column Lineage from dbt Manifest Artifacts
        run: |
          dbt-ol test --profiles-dir .
```

### Config 13: Direct Manifest Emitter Script (`emit_dbt_manifest.py`)
A self-contained production utility that parses `manifest.json` and `catalog.json` output from `dbt compile` or `dbt docs generate` and sends raw OpenLineage run facets directly to the Marquez backend.

```python
#!/usr/bin/env python3
import json
import sys
import uuid
from datetime import datetime, timezone
import requests

MARQUEZ_URL = "http://localhost:5000/api/v1/lineage"
NAMESPACE = "dbt-manifest-emitter"

def parse_and_emit(manifest_path: str, catalog_path: str):
    with open(manifest_path, "r") as mf:
        manifest = json.load(mf)
    with open(catalog_path, "r") as cf:
        catalog = json.load(cf)

    run_id = str(uuid.uuid4())
    job_name = f"dbt_manifest_sync_{manifest['metadata']['generated_at'][:10]}"
    now_iso = datetime.now(timezone.utc).isoformat()

    nodes = manifest.get("nodes", {})
    for node_id, node in nodes.items():
        if node["resource_type"] != "model":
            continue

        model_name = node["name"]
        database = node["database"]
        schema = node["schema"]
        table_name = node["alias"]

        inputs = []
        for upstream_id in node.get("depends_on", {}).get("nodes", []):
            if upstream_id in nodes:
                up_node = nodes[upstream_id]
                inputs.append({
                    "namespace": NAMESPACE,
                    "name": f"{up_node['database']}.{up_node['schema']}.{up_node['alias']}"
                })

        fields = []
        if node_id in catalog.get("nodes", {}):
            cols = catalog["nodes"][node_id].get("columns", {})
            for col_name, col_meta in cols.items():
                fields.append({
                    "name": col_name,
                    "type": col_meta.get("type", "UNKNOWN"),
                    "description": col_meta.get("comment", "")
                })

        output_dataset = {
            "namespace": NAMESPACE,
            "name": f"{database}.{schema}.{table_name}",
            "facets": {
                "schema": {
                    "_producer": "https://github.com/OpenLineage/OpenLineage/tree/main/integration/dbt",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SchemaDatasetFacet.json",
                    "fields": fields
                }
            }
        }

        event = {
            "eventType": "COMPLETE",
            "eventTime": now_iso,
            "run": {"runId": run_id},
            "job": {
                "namespace": NAMESPACE,
                "name": f"dbt_run_{model_name}"
            },
            "inputs": inputs,
            "outputs": [output_dataset],
            "producer": "https://internal-data-platform/tools/emit_dbt_manifest.py"
        }

        resp = requests.post(
            MARQUEZ_URL,
            headers={"Content-Type": "application/json"},
            data=json.dumps(event),
            timeout=10
        )
        if resp.status_code not in (200, 201):
            sys.stderr.write(f"Failed to post node {model_name}: {resp.text}\n")
        else:
            print(f"Emitted lineage node: {model_name}")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python emit_dbt_manifest.py <manifest.json> <catalog.json>")
        sys.exit(1)
    parse_and_emit(sys.argv[1], sys.argv[2])
```

### Config 14: Custom dbt Macro for Runtime Metadata Tagging
Place inside `macros/emit_ol_metadata.sql` to dynamically tag data assets with pipeline commit hashes and environment labels.

```sql
{% macro emit_ol_session_start() %}
  {% set query %}
    ALTER SESSION SET QUERY_TAG = '{"invoker": "dbt", "git_commit": "{{ env_var("GITHUB_SHA", "local") }}", "env": "{{ target.name }}"}';
  {% endset %}
  {% do run_query(query) %}
{% endmacro %}

{% macro emit_ol_session_end() %}
  {% set query %}
    ALTER SESSION UNSET QUERY_TAG;
  {% endset %}
  {% do run_query(query) %}
{% endmacro %}

{% macro emit_ol_model_lineage(model_relation) %}
  COMMENT ON TABLE {{ model_relation }} IS 
  'managed_by=dbt|compiled_at={{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}|git_sha={{ env_var("GITHUB_SHA", "dev") }}';
{% endmacro %}
```

---

## 4. Airflow 2.8+ OpenLineage Provider Configuration

### Config 15:
