# Production Apache Polaris & Iceberg Catalog Implementation Engine

This starter kit deploys an enterprise-grade Apache Iceberg REST Catalog using **Apache Polaris**, backs it with S3-compatible storage (**MinIO**), and executes data writes and analytics using **PyIceberg** and **DuckDB**.

## Architecture Overview
- **Apache Polaris**: Open source Iceberg REST catalog providing unified security, multi-engine interoperability, and catalog RBAC.
- **Storage Layer**: MinIO acting as the cloud-neutral S3 object store.
- **Data Engine**: PyIceberg for commit arbitration and partition management.
- **Zero Vendor Lock-in Query**: DuckDB querying Iceberg tables directly via standard catalog metadata without external proprietary wrappers.

---

## Prerequisites
- **Docker** and **Docker Compose**
- **Python 3.10+**

---

## Quickstart

### 1. Boot Polaris and MinIO Infrastructure
Start MinIO and Apache Polaris Catalog:
```bash
docker compose up -d
```
Wait a few moments until both containers report healthy.
- Polaris REST Catalog: `http://localhost:8181`
- MinIO Console: `http://localhost:9001` (User: `admin`, Password: `password123`)

### 2. Configure Local Environment
Copy the environment template and install Python dependencies:
```bash
cp .env.example .env
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Bootstrap the Polaris Catalog & Storage
Run the initialization script. This authenticates via OAuth2, verifies MinIO storage buckets, and provisions the `prod_lakehouse` Polaris catalog with internal storage credentials:
```bash
python scripts/init_polaris.py
```

### 4. Execute Iceberg Table Lifecycle & Analytics
Run the end-to-end Iceberg commit and query workflow:
```bash
python src/iceberg_engine.py
```

This pipeline will:
1. Connect securely to Polaris using Iceberg REST spec tokens.
2. Create the `telemetry` namespace.
3. Create the `telemetry.device_metrics` Iceberg table.
4. Commit PyArrow tabular batches to S3/MinIO.
5. Execute a zero-copy SQL aggregation directly through DuckDB.
