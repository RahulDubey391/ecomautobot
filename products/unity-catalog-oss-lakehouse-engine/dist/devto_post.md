---
title: Governing Multi-Engine Iceberg and Delta Lakehouses with OSS Unity Catalog
published: true
tags: dataengineering, opensource, devops, python
---

Modern lakehouse architectures rarely rely on a single execution runtime. Your data team might run **Apache Spark** for high-volume distributed ETL, **Trino** for ad-hoc business intelligence, and **DuckDB** for fast local experimentation or lightweight microservices. 

However, operating across multiple engines on open table formats like **Delta Lake** and **Apache Iceberg** exposes a major structural flaw: **governance fragmentation**.

Traditionally, securing these tables requires configuring separate permissions across Spark session configs, Trino access control policies, and cloud IAM roles. If you hand out raw cloud storage credentials directly to query engines, users can bypass table controls entirely by inspecting data files directly on object storage.

Open-source **Unity Catalog (UC)** provides a solution: a vendor-neutral, zero-trust control plane that handles cataloging, RBAC enforcement, and **short-lived credential vending** across engines.

---

### 🛠️ 1. The Decoupled Architecture

Instead of letting compute engines authenticate directly with persistent S3, ADLS, or GCS credentials, Unity Catalog intercepts metadata queries and manages data access through a standardized REST protocol:

```
+-------------------------------------------------------------+
|                       Compute Layer                         |
|    +---------------+   +------------+   +---------------+   |
|    | Apache Spark  |   |   Trino    |   |    DuckDB     |   |
|    +-------+-------+   +-----+------+   +-------+-------+   |
+------------|-----------------|------------------|-----------+
             |                 |                  |            
             | REST (Bearer)   | REST (Bearer)    | REST (Bearer) 
             v                 v                  v            
+-------------------------------------------------------------+
|                  OSS Unity Catalog Server                   |
|  - JAX-RS REST Interface                                    |
|  - Centralized RBAC Evaluation Engine                       |
|  - Credential Vending & STS Token Generator                 |
+------------------------------+------------------------------+
                               | Temporary Cloud Tokens
                               v
                  +-------------------------+
                  | Cloud Storage (S3/GCS)  |
                  +-------------------------+
```

By decoupling table definitions from underlying storage credentials, compute runtimes only obtain ephemeral, down-scoped tokens for the specific table paths authorized for the caller.

---

### ⚡ 2. Configuring Spark for Multi-Format Unity Catalog Access

To connect Apache Spark to an OSS Unity Catalog instance with support for both Delta Lake and Iceberg tables, configure your Spark session to route catalog interactions to the UC REST server:

```scala
val spark = SparkSession.builder()
  .appName("UnityCatalogIntegration")
  .master("local[*]")
  // Enable Delta Lake Extensions
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  // Register Unity Catalog Implementation
  .config("spark.sql.catalog.unity", "io.unitycatalog.spark.UCSingleCatalog")
  .config("spark.sql.catalog.unity.uri", "http://localhost:8080/api/1.0/unity-control")
  .config("spark.sql.catalog.unity.token", sys.env("UC_BEARER_TOKEN"))
  .getOrCreate()

// Query a governed table across schemas
spark.sql("""
  SELECT customer_id, SUM(order_total) AS total_spend
  FROM unity.sales_gold.customer_transactions
  GROUP BY customer_id
""").show()
```

---

### 📌 3. Setting Up Ephemeral Credential Vending

The linchpin of secure multi-engine governance is **credential vending**. The query engine should never store long-lived cloud keys. When Trino or Spark accesses a table via Unity Catalog, the catalog verifies privileges against its internal authorizer and uses cloud STS to vend a time-bound session credential.

In Unity Catalog's storage configuration, associate cloud storage credentials to root catalog storage locations:

```json
{
  "storage_credential": {
    "name": "prod_s3_read_credential",
    "aws_iam_role": {
      "role_arn": "arn:aws:iam::123456789012:role/uc-ephemeral-reader-role"
    },
    "comment": "Storage credential for sales gold catalog"
  }
}
```

When a client submits `GET /api/1.0/unity-control/tables/{full_name}`, the control plane responds with the Iceberg or Delta metadata pointer alongside temporary session keys:

```json
{
  "table_id": "d72b5c5e-85a9-4b68-b7eb-66db002c9183",
  "storage_location": "s3://lakehouse-gold/sales/customer_transactions/",
  "aws_temp_credentials": {
    "access_key_id": "ASIA...",
    "secret_access_key": "...",
    "session_token": "IQoJb3JpZ2luX2VjE...",
    "expiration_time": 1718820000000
  }
}
```

The client engine reads directly from object storage without ever needing cluster-wide, uninhibited S3 permissions.

---

### 🚀 Production Checklist for Open Metadata Systems

Before launching OSS Unity Catalog across production Spark and Trino clusters:

1. **Enforce Identity Propagation:** Pass user identities using standardized OAuth2/OIDC bearer tokens so audit trails capture individual analyst identities rather than generic compute cluster roles.
2. **Isolate Catalog Namespaces:** Map business domains to three-level namespaces (`catalog.schema.table`) and grant permissions at the schema tier to minimize policy bloat.
3. **Audit Token TTLs:** Set credential vending expiration windows to match typical query duration (e.g., 15 to 60 minutes) to prevent token exfiltration.

---

👉 If you want complete production deployment architectures, Docker Compose test harnesses, Trino configurations, and Terraform modules for deploying a zero-trust lakehouse control plane, check out the **[Production Unity Catalog OSS Lakehouse Engine Playbook](https://pallavipanda.gumroad.com/l/unity-catalog-oss-lakehouse-engine)**.