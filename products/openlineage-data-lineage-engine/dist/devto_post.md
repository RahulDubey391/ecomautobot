---
title: How to Track Production Column-Level Data Lineage Across Airflow, Spark, and dbt
published: true
tags: dataengineering, python, devops, opensource
---

Silent schema migrations and upstream pipeline changes break production analytics every single week. A team updates an upstream PySpark transform, renames a column in an Apache Iceberg table, and three hours later, the downstream executive dbt dashboard crashes with zero context on what changed or where.

Table-level metadata tells you *that* a table was touched, but it cannot tell you which specific column transformation caused downstream models to fail. To resolve breakage before it hits downstream consumers, you need automated, operational **Column-Level Lineage (CLL)** emitted directly from your compute engines.

Here is how to set up an end-to-end lineage engine using OpenLineage standards across your data stack.

---

### ⚡ 1. The Dual-Backend Ingestion Pattern

A common mistake when rolling out OpenLineage is pointing compute clusters directly to Marquez. When large backfills spin up hundreds of concurrent Spark tasks and Airflow DAGs, raw HTTP POST events can easily overwhelm Marquez's transactional metadata store.

A robust production architecture places an ingestion proxy and buffer between your compute engines and storage backends. This decouples event collection from downstream query workloads and routes payloads to specialized engines:

1. **Apache Marquez:** Acts as the stateful registry for job run states, dataset versions, and operational metrics.
2. **OpenSearch / Elasticsearch:** Indexes the deep JSON schema facets and column lineage graph for low-latency blast-radius queries and compliance audits.

```
PRODUCERS (Spark, dbt, Airflow)
         │  (HTTP / POST OpenLineage JSON)
         ▼
   [ Ingress Gateway / Envoy (Rate Limiting & Auth) ]
         │
         ├──► [ Apache Marquez ] (Job & Dataset State Engine)
         └──► [ OpenSearch / ES ] (Column Lineage & Graph Impact Index)
```

---

### 🛠️ 2. Emitting Column-Level Lineage from Apache Spark 3.4+

Spark SQL execution plans contain the exact logical nodes needed to derive column-level transformations. By attaching the `OpenLineageSparkListener`, Spark captures inputs, outputs, and column-level mapping facets during runtime without code-level changes to your jobs.

Configure your Spark environment (`spark-defaults.conf` or `SparkSubmitOperator` in Airflow) with the following options:

```properties
# Register OpenLineage listener extensions
spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener
spark.sql.queryExecutionListeners=io.openlineage.spark.agent.lifecycle.SparkSQLExecutionListener

# OpenLineage configuration
spark.openlineage.transport.type=http
spark.openlineage.transport.url=http://lineage-gateway.internal.net:5000
spark.openlineage.namespace=production-lakehouse
spark.openlineage.facets.columnLineage.disabled=false

# Optimize payload size by pruning verbose physical plan facets
spark.openlineage.facets.spark_logicalPlan.disabled=true
```

When a Spark job executes a transformation such as `SELECT id, UPPER(customer_email) AS email FROM raw_users`, OpenLineage attaches the `columnLineage` facet directly to the run state payload:

```json
{
  "run": { "runId": "8a93a12b-2f64-4bf8-bb9a-41bf16bdf69a" },
  "job": { "namespace": "production-lakehouse", "name": "clean_users_job" },
  "outputs": [{
    "namespace": "iceberg-warehouse",
    "name": "curated.users",
    "facets": {
      "columnLineage": {
        "fields": {
          "email": {
            "inputFields": [
              { "namespace": "iceberg-warehouse", "name": "raw.users", "field": "customer_email" }
            ],
            "transformationType": "INDIRECT",
            "transformationDescription": "UPPER"
          }
        }
      }
    }
  }]
}
```

---

### 📌 3. Wiring Airflow and dbt Core into the Ingestion Engine

Airflow 2.7+ natively integrates OpenLineage via the `apache-airflow-providers-openlineage` package. It captures DAG run lifecycles and combines task dependencies with underlying compute engine events.

In your `airflow.cfg` (or environment variables):

```ini
[openlineage]
transport = {"type": "http", "url": "http://lineage-gateway.internal.net:5000"}
namespace = airflow-scheduler-prod
extractors = airflow.providers.openlineage.extractors.bash.BashExtractor;
             airflow.providers.openlineage.extractors.python.PythonExtractor
```

For dbt transformations, run the `dbt-ol` wrapper in your production CI/CD or orchestrator runner:

```bash
# Install the adapter
pip install openlineage-dbt

# Run dbt through the lineage collector wrapper
dbt-ol run --profiles-dir ./profiles --project-dir ./analytics_models
```

The wrapper parses your `manifest.json` and compiled SQL queries, generating dataset facets that link dbt models directly to the tables read and written by Spark jobs.

---

### 🚀 Production Operational Checklist

Before enforcing lineage checks on production merges, ensure your deployment covers these prerequisites:

* [ ] **Consistent Naming Namespaces:** Ensure Spark catalog configs, dbt sources, and Airflow schemas share identical namespace naming (e.g., `iceberg-warehouse`).
* [ ] **Payload Sanitization:** Use proxy rules to drop raw SQL execution strings from OpenLineage facets if they contain sensitive inline literals.
* [ ] **Downstream Graph Traversal:** Index the emitted JSON column facets into a graph structure or search engine to evaluate upstream breaking changes before migrations.

👉 If you want a complete, battle-tested deployment setup—including production Helm charts, Envoy rate-limiting filters, custom facets, and automated impact analysis scripts across Spark, dbt, and Marquez—check out the [Production OpenLineage & Automated Data Lineage Engine](https://pallavipanda.gumroad.com/l/openlineage-data-lineage-engine).