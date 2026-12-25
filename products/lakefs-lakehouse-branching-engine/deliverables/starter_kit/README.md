# Production LakeFS & Lakehouse Data Branching Engine Starter Kit

This starter kit provides a production-grade, reproducible Git-for-data architecture using **LakeFS** and **MinIO** (S3-compatible object storage) combined with **DuckDB** and **PyArrow** for zero-copy data branching, automated pre-merge validation gates, and instantaneous rollback pipelines.

---

## Architecture Overview

- **Object Storage**: Local MinIO instance simulating AWS S3 (`s3://lakehouse-data`).
- **Metadata & Versioning**: LakeFS server maintaining branch pointers, commits, and zero-copy copy-on-write clones.
- **Data Engine**: DuckDB with native Parquet/S3 support simulating Lakehouse read/write workloads.
- **Quality Gates**: Pre-merge assertions (schema drift checks, null ratios, uniqueness constraints) executed directly against ephemeral feature branches prior to atomic merging.
- **Rollback Engine**: Instantaneous revert mechanism to roll back `main` branch to prior commit digests without rewrites.

---

## Prerequisites

- Docker & Docker Compose v2+
- Python 3.10+
- `curl` (for health verification)

---

## Quickstart

### 1. Launch LakeFS and MinIO Containers

```bash
docker compose up -d
```

Verify LakeFS UI is available at `http://localhost:8000` and MinIO Console at `http://localhost:9001`.

### 2. Configure Python Environment

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 3. Run the End-to-End Branching & Rollback Pipeline

```bash
python src/pipeline.py
```

### What the Pipeline Exercises:
1. **Repository Setup**: Creates `lakehouse-repo` pointing to `s3://lakehouse-data` with initial commit on `main`.
2. **Zero-Copy Branching**: Creates an isolated branch `feature/revenue-v2` without duplicating underlying data bytes.
3. **Staged Mutation**: Writes new revenue metrics in Parquet format exclusively into the feature branch.
4. **Pre-Merge Quality Gate**: DuckDB inspects branch data (`lakefs://...`) for nulls, row count invariants, and price anomalies.
5. **Atomic Merge**: Merges feature branch into `main` after passing quality gate.
6. **Incident Simulation & Rollback**: Simulates a corrupted batch committed to `main`, triggers anomaly detection, and instantly restores `main` to the pre-incident commit hash.