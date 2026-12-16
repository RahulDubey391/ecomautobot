# Production Ray Distributed AI & Batch Data Engine

This starter kit provides an end-to-end local production architecture for distributed data processing, batch LLM inference, and zero-downtime model serving using Ray.

## Architecture Overview

- **Ray Head & Worker Cluster**: Multi-container Ray cluster deployed via Docker Compose with GCS storage, dashboard monitoring, and dynamic worker autoscaling semantics.
- **Ray Data Distributed Batch Engine (`src/batch_inference.py`)**: High-throughput out-of-core batch inference pipeline using actor pools, zero-copy Arrow memory sharing, and dynamic batching.
- **Ray Data Streaming Pipeline (`src/pipeline_streaming.py`)**: Memory-bounded streaming ETL pipeline with chunking, windowing, and Parquet sink integration.
- **Zero-Downtime Ray Serve (`src/serve_app.py`)**: Composed multi-deployment Ray Serve graph with dynamic replica autoscaling, health probes, and FastAPI routing.

---

## Prerequisites

- Python 3.10 or 3.11
- Docker & Docker Compose (v2.20+)
- 4GB+ RAM available for Ray shared memory (`/dev/shm`)

---

## Quickstart (Local Python)

1. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

2. **Run Streaming Ray Data ETL Pipeline:**
   ```bash
   python src/pipeline_streaming.py
   ```

3. **Run Distributed Batch LLM Inference Pipeline:**
   ```bash
   python src/batch_inference.py
   ```

4. **Start and Test Ray Serve Locally:**
   ```bash
   # Start the Ray Serve application
   serve run src.serve_app:entrypoint
   ```
   In a separate terminal, test the deployed endpoints:
   ```bash
   curl -X POST http://localhost:8000/predict \
     -H "Content-Type: application/json" \
     -d '{"text": "Deploying Ray clusters on Kubernetes with zero-downtime."}'

   curl http://localhost:8000/healthz
   ```

---

## Quickstart (Distributed Cluster with Docker Compose)

1. **Launch the Ray Head and Worker Nodes:**
   ```bash
   docker compose up -d
   ```

2. **Inspect Cluster State & Dashboard:**
   - Open your browser to `http://localhost:8265` to monitor CPU/Memory utilization, actors, and Ray Serve deployments.

3. **Submit a Batch Job to the Running Cluster:**
   ```bash
   docker compose exec ray-head python /app/src/batch_inference.py
   ```

4. **Query the Containerized Ray Serve API:**
   ```bash
   curl -X POST http://localhost:8000/predict \
     -H "Content-Type: application/json" \
     -d '{"text": "Streaming out-of-core embeddings pipeline."}'
   ```

5. **Tear Down:**
   ```bash
   docker compose down
   ```
