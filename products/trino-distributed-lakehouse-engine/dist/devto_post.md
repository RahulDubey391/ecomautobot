---
title: Architecting Sub-Second Federated SQL Across Iceberg and PostgreSQL with Trino
published: true
tags: dataengineering, opensource, devops, programming
---

Data architectures frequently fracture across operational OLTP systems and analytical lakehouses. When business intelligence tools, data scientists, and ad-hoc analysts need to join transactional data from PostgreSQL or MySQL with historical petabyte-scale records in Apache Iceberg, the default approach is often brittle: building heavyweight batch ETL pipelines just to sync dimensional tables.

The alternative is **distributed query federation**—decoupling compute from storage entirely. Trino provides an open-source distributed SQL query engine designed to execute sub-second federated queries across heterogeneous backends without moving data or triggering vendor lock-in.

Here is how to configure a production-grade federated topology, leverage Cost-Based Optimization (CBO), and safeguard worker nodes against memory exhaustion.

---

### ⚡ 1. The Decoupled Compute Architecture

In Trino, compute nodes are stateless. The Coordinator accepts incoming SQL statements, parses the AST (Abstract Syntax Tree), generates distributed physical plans using table metadata, and schedules split tasks across worker nodes.

```
+-------------------------------------------------------------+
|                      CLIENT APPLICATION                     |
|           (BI Tools, Dagster, PyTrino, Trino CLI, dbt)      |
+-------------------------------------------------------------+
                              | HTTPS / JDBC :8443
                              v
+-------------------------------------------------------------+
|                     TRINO COORDINATOR                       |
|  +---------------------+  +-------------------------------+  |
|  | Planner / CBO Engine|  | Dynamic Catalog Engine Cache  |  |
|  +---------------------+  +-------------------------------+  |
+-------------------------------------------------------------+
          | RPC                        | RPC
          v                            v
+--------------------+       +--------------------+
|   TRINO WORKER 1   |       |   TRINO WORKER 2   |
| [Driver Pipeline]  |       | [Driver Pipeline]  |
+--------------------+       +--------------------+
```

Because storage layers remain completely external, your catalog definitions dictate connectivity.

---

### 🛠️ 2. Production Catalog Configuration

To achieve high-throughput queries across an Iceberg REST catalog and an operational PostgreSQL instance, configure isolated catalog files inside `/etc/trino/catalog/`.

#### `etc/trino/catalog/lakehouse.properties`
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://catalog.lakehouse.internal:8181
iceberg.rest-catalog.warehouse=s3://analytics-lakehouse/data
hive.s3.endpoint=https://s3.us-east-1.amazonaws.com
hive.s3.path-style-access=true
hive.s3.ssl.enabled=true
iceberg.max-partitions-per-writer=250
iceberg.dynamic-filtering.wait-timeout=2s
```

#### `etc/trino/catalog/operational.properties`
```properties
connector.name=postgresql
connection-url=jdbc:postgresql://db-primary.internal:5432/production
connection-user=trino_readonly
connection-password=secure_credentials_vault
postgresql.experimental.enable-dynamic-filtering=true
```

With these catalogs mounted, you can execute zero-ETL cross-system joins instantly:

```sql
SELECT 
    u.customer_segment,
    COUNT(o.order_id) AS total_lakehouse_orders,
    SUM(o.net_amount) AS total_revenue
FROM lakehouse.sales.fact_orders o
JOIN operational.public.dim_customers u
    ON o.customer_id = u.id
WHERE o.order_date >= CURRENT_DATE - INTERVAL '30' DAY
GROUP BY 1;
```

---

### 📌 3. Tuning Memory & Dynamic Filtering

A common issue with federated queries is out-of-memory (OOM) errors caused by large broadcast joins overloading single worker nodes.

1. **Dynamic Filtering:** Ensure `dynamic-filtering.wait-timeout` is configured. Trino will collect distinct join keys from the smaller PostgreSQL build table and push those down to the Iceberg storage layer as partition and column filters, pruning irrelevant Parquet files before data hits the network.
2. **Buffer and Memory Tuning:** Configure `etc/trino/config.properties` for production resilience:

```properties
query.max-memory=2TB
query.max-memory-per-node=48GB
query.max-total-memory-per-node=56GB

# Enable spill-to-disk for memory-intensive hash joins and aggregations
spill-enabled=true
spiller-spill-path=/var/trino/spill
max-spill-per-node=250GB
query-max-spill-per-node=100GB
```

---

### 🚀 Production Deployment Checklist

- [ ] **Co-locate compute near object storage:** Keep Trino workers in the same cloud region and subnets as your S3/GCS buckets to minimize network egress and cross-AZ latency.
- [ ] **Collect CBO statistics regularly:** Run `ANALYZE lakehouse.sales.fact_orders;` so the Cost-Based Optimizer correctly identifies join orders (smaller build side vs. larger probe side).
- [ ] **Use connection pooling on OLTP connectors:** Limit concurrent queries against relational databases to avoid exhausting database connection pools.
- [ ] **Separate Coordinator from Workers:** In production, never assign task-processing drivers to the coordinator node.

---

👉 If you want complete end-to-end Helm charts, hardened JVM configurations, and step-by-step federated query playbooks, explore the [Production Trino & Federated Lakehouse Architecture Engine](https://pallavipanda.gumroad.com/l/trino-distributed-lakehouse-engine).