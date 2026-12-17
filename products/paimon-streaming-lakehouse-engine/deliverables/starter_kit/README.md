# Production Apache Paimon Streaming Lakehouse Engine Starter Kit

Architect low-latency streaming lakehouses with Apache Paimon, Flink CDC, LSM-tree storage, and Trino query acceleration.

## Architecture Overview

- **Storage**: MinIO (S3-compatible) serving as the lakehouse object store (`s3://lakehouse/paimon`).
- **Compute Engine (Stream/CDC)**: Apache Flink (v1.18.1) performing continuous checkpointed ingestion with LSM-tree bucket layout and changelog generation (`lookup` mode).
- **Query Accelerator**: Trino (v438) running the native Apache Paimon connector for sub-second analytical queries directly over LSM primary key tables.

```
  [CDC Stream / Events] 
           │
           ▼
    Apache Flink ────(Streaming Write / LSM Flush)────►  MinIO (S3: Lakehouse)
           ▲                                                     ▲
           │ (Continuous Compaction)                             │
           └─────────────────────────────────────────────────────┘
                                                                 ▲
                                                                 │ (Native Reads)
                                                           Trino Coordinator
```

## Prerequisites

- Docker & Docker Compose v2.20+
- Python 3.9+
- `curl` / `nc`

## Quickstart

### 1. Boot Infrastructure
Start MinIO, Flink, and Trino:
```bash
docker compose up -d
```
Check services:
- Flink Dashboard: [http://localhost:8081](http://localhost:8081)
- MinIO Console: [http://localhost:9001](http://localhost:9001) (User: `admin`, Pass: `adminpassword`)
- Trino Coordinator: [http://localhost:8080](http://localhost:8080)

### 2. Install Python Dependencies
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Deploy Paimon DDL via Flink SQL Client
Submit the DDL to create the Paimon catalog and LSM primary key tables:
```bash
docker exec -it paimon-flink-jobmanager ./bin/sql-client.sh -f /opt/flink/sql/01_paimon_lsm_ddl.sql
```

### 4. Run Lakehouse Verification
Run the Python driver to inspect storage layout, simulate CDC stream arrivals, and view metadata:
```bash
python src/lakehouse_engine.py
```

### 5. Query Accelerations via Trino
Connect to Trino using the CLI or Python driver to query Paimon tables:
```bash
docker exec -it paimon-trino trino --catalog paimon --schema ecomm_lakehouse --execute "SHOW TABLES;"
```

Query snapshots and storage statistics:
```bash
docker exec -it paimon-trino trino --catalog paimon --schema ecomm_lakehouse --execute "SELECT * FROM \"orders_lsm\$snapshots\";"
```

## Key Architectural Patterns

1. **Fixed-Bucket LSM Layout (`'bucket' = '2'`)**: Ensures predictable write parallelisms and deterministic bucket key hashing.
2. **Lookup Changelog Producer (`'changelog-producer' = 'lookup'`)**: Avoids costly normalized full-table scans when generating changelog records for downstream stream consumers.
3. **Partial-Update Merge Engine**: Consolidates fragmented CDC streams (e.g., identity updates vs. transaction totals) into unified customer profiles without requiring an external join pipeline.
