# Production LanceDB & Multimodal Lakehouse Architecture Starter Kit

This starter kit provides a production-grade blueprint for running a multimodal vector lakehouse with **LanceDB**, the **Lance** columnar data format, and **S3-compatible object storage** (via local MinIO).

## Architecture Overview
- **Storage Engine**: Lance columnar format with random-access vector indexing (IVF-PQ) and zero-copy reads.
- **Object Store Backend**: Local S3-compatible MinIO instance for true lakehouse separation of compute and storage.
- **Multimodal Ingestion Pipeline**: Ingestion of text documents and synthetic image vector embeddings with Apache Arrow and LanceDB.
- **Hybrid Querying**: Combined vector ANN (Approximate Nearest Neighbor) similarity and scalar metadata filtering in a single execution plan.

---

## Prerequisites
- **Docker** and **Docker Compose**
- **Python 3.10+**

---

## Quickstart

### 1. Launch MinIO Object Storage
Start the local S3-compatible storage cluster and bucket provisioner:
```bash
docker compose up -d
```
Verify MinIO is healthy at `http://localhost:9001` (Credentials: `minioadmin` / `minioadmin`).

### 2. Configure Local Environment
Copy the environment template:
```bash
cp .env.example .env
```

Install the Python dependencies:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run Ingestion and Indexing Pipeline
Ingest a multimodal dataset (text representations + multi-dimensional visual feature vectors) directly into LanceDB backed by MinIO S3:
```bash
python src/ingest_pipeline.py
```

### 4. Execute Hybrid Vector & Scalar Searches
Run multimodal retrieval with IVF-PQ accelerated nearest-neighbor search alongside predicate pushdowns:
```bash
python src/query_lakehouse.py
```

### 5. Inspect Dataset & Storage Compaction
Run maintenance routines to inspect storage metrics and compact Lance fragments:
```bash
python src/compact_and_inspect.py
```
