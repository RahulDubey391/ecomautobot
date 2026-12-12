# Production Real-Time Feature Store & ML Data Platform

This starter kit implements an enterprise-grade feature store architecture combining:
- **Offline Lakehouse Store**: Point-in-time (AS-OF) joins over versioned parquet lakehouse datasets to eliminate training-serving skew and data leakage.
- **Online Real-Time Store**: High-throughput, sub-millisecond feature serving powered by Redis.
- **Feast Orchestration**: Unified entity modeling, feature definitions, and automated materialization.

---

## Architecture Overview

```
  +-------------------------------------------------------------+
  |                      Feast Feature Store                     |
  +-------------------------------------------------------------+
            |                                          |
            v (Offline Lakehouse / Parquet)            v (Online In-Memory / Redis)
  +-----------------------+                  +------------------------+
  | Lakehouse Parquet     |                  | Redis Key-Value Store  |
  | (Historical Features) |                  | (Low-Latency Serving)  |
  +-----------------------+                  +------------------------+
            |                                          |
            v (AS-OF Point-in-Time Join)               v (< 5ms Vector Fetch)
  +-----------------------+                  +------------------------+
  | Training Set Export   |                  | Real-Time Model Server |
  | (Zero Data Leakage)   |                  | (Inference Endpoint)   |
  +-----------------------+                  +------------------------+
```

## Prerequisites

- Docker & Docker Compose
- Python 3.10 or 3.11

## Quickstart

### 1. Launch Redis Online Store
```bash
docker compose up -d
```

### 2. Set Up Virtual Environment & Dependencies
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Run the End-to-End Pipeline
Run the unified workflow demonstration:
```bash
python src/run_platform.py
```

This will:
1. Synthesize versioned offline feature tables (`data/user_features.parquet`) representing a Lakehouse table.
2. Execute a point-in-time (AS-OF) historical join against observation labels to demonstrate zero data leakage.
3. Materialize the latest feature states from the offline store into Redis.
4. Query the online Redis store with realistic entity keys and measure p95/p99 latency.