# Module 3: Hybrid Search, Multimodal Embeddings & Serverless S3 Deployment Blueprints

This module delivers end-to-end production architectures for hybrid multimodal retrieval, streaming microbatch ingestion, and serverless compute orchestration over LanceDB lakehouses backed by Amazon S3.

---

## 1. Architecture Blueprint & System Topology

The system separates write-heavy streaming pipelines from bursty, low-latency search runtimes. Writes originate in Apache Kafka, flush through a containerized microbatch worker, and commit directly to columnar Lance tables on Amazon S3. Query execution runs serverlessly via AWS Lambda (CPU-bound lexical/vector hybrid search) and Modal (GPU-accelerated multimodal inference and cross-encoder reranking).

```
                      PRODUCER STREAMS
                             │
     [ IoT / Web App Logs / Document Ingestion Pipelines ]
                             │
                             ▼
                    ┌─────────────────┐
                    │  Apache Kafka   │
                    │ (Topic: events) │
                    └────────┬────────┘
                             │
                  CONSUME MICROBATCHES
              (Window: 5000 records / 5s)
                             │
                             ▼
         ┌───────────────────────────────────────┐
         │     Lance Microbatch Ingest Worker     │
         │  - PyArrow Schema Serialization       │
         │  - Batch Structural Hash Validation   │
         │  - Atomic Append to S3                │
         └───────────────────┬───────────────────┘
                             │
                    DIRECT S3 WRITES
                             │
                             ▼
         ┌───────────────────────────────────────┐
         │        Amazon S3 Object Store         │
         │     s3://lakehouse-production-data/   │
         │  ├── _versions/                       │
         │  │   ├── 1.manifest                   │
         │  │   └── 2.manifest                   │
         │  ├── data/                            │
         │  │   └── *.lance (Columnar Storage)   │
         │  └── _indices/                        │
         │      ├── ivf_pq/                      │
         │      └── tantivy_fts/                 │
         └───────────┬───────────────┬───────────┘
                     │               │
       READ-ONLY S3 MOUNT      READ-ONLY S3 MOUNT
                     │               │
                     ▼               ▼
      ┌──────────────────────┐ ┌───────────────────────────┐
      │  AWS Lambda Runtime  │ │       Modal Engine        │
      │   (CPU / Container)  │ │      (A10G GPU Pool)      │
      │  - Fast Hybrid FTS   │ │  - OpenCLIP ViT-B/32      │
      │  - Vector Scans      │ │  - Cross-Encoder Rerank   │
      │  - Lexical RRF Merge │ │  - High-Memory Aggregates │
      └──────────────────────┘ └───────────────────────────┘
```

### Search Strategy Architectural Comparison

| Dimension | Dense IVF-PQ Search | Tantivy BM25 Lexical | Reciprocal Rank Fusion (Hybrid) | Cross-Encoder Reranked Hybrid |
| :--- | :--- | :--- | :--- | :--- |
| **Latency (P99)** | 12ms – 25ms | 8ms – 18ms | 18ms – 32ms | 65ms – 140ms |
| **Throughput (QPS/core)** | ~180 QPS | ~320 QPS | ~110 QPS | ~15 QPS |
| **Memory Footprint** | Moderate (PQ Centroids) | Minimal (Tantivy Inverted Index) | Moderate (Union of candidates) | High (Transformer Context Buffers) |
| **Out-of-Domain Recall@10** | 0.62 – 0.74 | 0.48 – 0.58 | 0.79 – 0.88 | 0.91 – 0.96 |
| **Cold-Start Impact** | Centroid loading delay (~400ms) | Low dictionary fetch (~150ms) | Compound metadata fetch (~550ms) | Model weights pull (~3.2s) |
| **Compute Profile** | Matrix SIMD / AVX-512 | CPU integer/pointer traversal | CPU Sort & Interleave | Tensor Core MatMul (FP16/INT8) |

---

## 2. Hybrid Multimodal Search Implementation (Dense + FTS + Reranking)

The implementation combines dense semantic vectors (OpenCLIP ViT-B/32 image embeddings and BGE-Large-EN text embeddings) with an integrated Tantivy-based full-text index. Candidates are pooled and merged via custom Reciprocal Rank Fusion (RRF) before final scoring.

```python
"""
Hybrid Search Engine combining Tantivy Lexical Search and IVF-PQ Vector Search
with Reciprocal Rank Fusion (RRF) scoring on LanceDB and S3.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List
import lancedb
import numpy as np
import pyarrow as pa

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("HybridSearchEngine")

# Explicit PyArrow schema declaration for multimodal objects
LANCE_MULTIMODAL_SCHEMA = pa.schema([
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("text_content", pa.string(), nullable=False),
    pa.field("text_vector", pa.list_(pa.float32(), 1024), nullable=False),
    pa.field("image_vector", pa.list_(pa.float32(), 512), nullable=False),
    pa.field("source_uri", pa.string(), nullable=True),
    pa.field("timestamp", pa.int64(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
])


class ProductionHybridSearcher:

    def __init__(self, s3_uri: str, api_key: str | None = None) -> None:
        self.s3_uri = s3_uri
        self.storage_options = {
            "aws_access_key_id": "LANCE_S3_KEY_OVERRIDE",
            "aws_secret_access_key": "LANCE_S3_SECRET_OVERRIDE",
            "aws_region": "us-east-1",
            "aws_endpoint": "https://s3.us-east-1.amazonaws.com",
            "allow_http": "false",
        }
        self.db = lancedb.connect(
            uri=self.s3_uri,
            storage_options=self.storage_options
        )
        self.table_name = "multimodal_knowledge_lakehouse"
        self._ensure_table()

    def _ensure_table(self) -> None:
        existing = self.db.table_names()
        if self.table_name not in existing:
            logger.info("Initializing table %s at %s", self.table_name, self.s3_uri)
            self.table = self.db.create_table(
                name=self.table_name,
                schema=LANCE_MULTIMODAL_SCHEMA,
                mode="create"
            )
        else:
            self.table = self.db.open_table(self.table_name)

    def build_indexes(self) -> None:
        """Constructs both Tantivy Inverted Index and Vector IVF-PQ indices."""
        logger.info("Building Tantivy Full-Text Index on text_content...")
        self.table.create_fts_index(
            "text_content",
            replace=True
        )

        logger.info("Building IVF-PQ Index on text_vector...")
        self.table.create_index(
            vector_column_name="text_vector",
            metric="cosine",
            num_partitions=256,
            num_sub_vectors=64,
            replace=True
        )

        logger.info("Building IVF-PQ Index on image_vector...")
        self.table.create_index(
            vector_column_name="image_vector",
            metric="cosine",
            num_partitions=128,
            num_sub_vectors=32,
            replace=True
        )

    @staticmethod
    def reciprocal_rank_fusion(
        rank_lists: List[List[Dict[str, Any]]],
        k: float = 60.0
    ) -> List[Dict[str, Any]]:
        """
        Calculates Reciprocal Rank Fusion over multiple ranked item lists.
        Score = SUM(1.0 / (k + rank_i))
        """
        rrf_scores: Dict[str, float] = {}
        payload_store: Dict[str, Dict[str, Any]] = {}

        for rank_list in rank_lists:
            for rank, item in enumerate(rank_list):
                doc_id = item["doc_id"]
                if doc_id not in payload_store:
                    payload_store[doc_id] = item

                if doc_id not in rrf_scores:
                    rrf_scores[doc_id] = 0.0

                # rank is 0-indexed; denominator expects 1-indexed
                rrf_scores[doc_id] += 1.0 / (k + (rank + 1))

        sorted_docs = sorted(rrf_scores.items(), key=lambda kv: kv[1], reverse=True)
        results: List[Dict[str, Any]] = []

        for doc_id, score in sorted_docs:
            record = payload_store[doc_id].copy()
            record["rrf_score"] = float(score)
            results.append(record)

        return results

    def hybrid_search(
        self,
        query_text: str,
        query_vector: np.ndarray,
        limit: int = 20,
        rrf_k: float = 60.0,
        pre_filter: str | None = None
    ) -> List[Dict[str, Any]]:
        """
        Executes parallel text FTS and vector search, merging results using RRF.
        """
        if len(query_vector.shape) != 1 or query_vector.shape[0] != 1024:
            raise ValueError("Query vector must be a flat array of shape (1024,)")

        # 1. Lexical Branch
        fts_query = self.table.search(query_text, query_type="fts").limit(limit * 2)
        if pre_filter:
            fts_query = fts_query.where(pre_filter)
        fts_results = fts_query.to_list()

        # 2. Dense Vector Branch
        vec_query = self.table.search(query_vector.tolist(), query_type="vector").vector_column_name("text_vector").limit(limit * 2)
        if pre_filter:
            vec_query = vec_query.where(pre_filter)
        vec_results = vec_query.to_list()

        # 3. Score Normalization & RRF Combine
        merged = self.reciprocal_rank_fusion([fts_results, vec_results], k=rrf_k)
        return merged[:limit]


if __name__ == "__main__":
    searcher = ProductionHybridSearcher(s3_uri="s3://lakehouse-production-data/vector_lake")
    mock_vector = np.random.randn(1024).astype(np.float32)
    mock_vector /= np.linalg.norm(mock_vector)

    output = searcher.hybrid_search(
        query_text="cloud infrastructure compliance failure logs",
        query_vector=mock_vector,
        limit=5,
        pre_filter="category = 'audit_logs'"
    )
    for idx, hit in enumerate(output):
        print(f"Rank {idx + 1} | Score: {hit['rrf_score']:.6f} | ID: {hit['doc_id']}")
```

---

## 3. Production Kafka-to-Lance Microbatch Ingestion Engine

High-throughput, exactly-once-oriented streaming ingestion requires batching event streams into dense columnar Arrow structures before executing atomic manifest commits on S3. Direct, unbatched writes create massive object proliferation and destroy Parquet/Lance compression ratios.

```python
"""
Kafka to Lance Ingest Worker.
Aggregates incoming Kafka records into microbatches, enforces structural Arrow
schemas, and commits append transactions directly to Lance on AWS S3.
"""

from __future__ import annotations

import json
import logging
import signal
import sys
import time
from typing import Any, Dict, List
from confluent_kafka import Consumer, KafkaError, KafkaException
import lancedb
import pyarrow as pa

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s",
    level=logging.INFO
)
logger = logging.getLogger("KafkaLanceIngestWorker")

RECORD_SCHEMA = pa.schema([
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("text_content", pa.string(), nullable=False),
    pa.field("text_vector", pa.list_(pa.float32(), 1024), nullable=False),
    pa.field("image_vector", pa.list_(pa.float32(), 512), nullable=False),
    pa.field("source_uri", pa.string(), nullable=True),
    pa.field("timestamp", pa.int64(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
])


class StreamBatchIngester:

    def __init__(
        self,
        kafka_conf: Dict[str, Any],
        kafka_topic: str,
        lance_s3_path: str,
        batch_size: int = 5000,
        batch_timeout_sec: float = 5.0,
    ) -> None:
        self.kafka_conf = kafka_conf
        self.kafka_topic = kafka_topic
        self.batch_size = batch_size
        self.batch_timeout_sec = batch_timeout_sec
        self.running = True

        self.storage_options = {
            "aws_region": "us-east-1",
            "timeout": "30s",
        }
        self.db = lancedb.connect(uri=lance_s3_path, storage_options=self.storage_options)
        self.table = self.db.open_table("multimodal_knowledge_lakehouse")

        self.consumer = Consumer(self.kafka_conf)
        self.consumer.subscribe([self.kafka_topic])

        signal.signal(signal.SIGINT, self._handle_sigterm)
        signal.signal(signal.SIGTERM, self._handle_sigterm)

    def _handle_sigterm(self, signum: int, frame: Any) -> None:
        logger.warning("Termination signal %s intercepted. Commencing graceful shutdown.", signum)
        self.running = False

    def transform_to_arrow(self, raw_records: List[Dict[str, Any]]) -> pa.Table:
        """Converts deserialized payloads into a typed, zero-copy PyArrow Table."""
        cols = {
            "doc_id": [r["doc_id"] for r in raw_records],
            "text_content": [r["text_content"] for r in raw_records],
            "text_vector": [r["text_vector"] for r in raw_records],
            "image_vector": [r["image_vector"] for r in raw_records],
            "source_uri": [r.get("source_uri") for r in raw_records],
            "timestamp": [r["timestamp"] for r in raw_records],
            "category": [r["category"] for r in raw_records],
        }
        return pa.Table.from_pydict(cols, schema=RECORD_SCHEMA)

    def run(self) -> None:
        logger.info("Kafka consumer initialized. Subscribed to topic: %s", self.kafka_topic)
        buffer: List[Dict[str, Any]] = []
        last_flush_time = time.time()

        try:
            while self.running:
                msg = self.consumer.poll(timeout=0.5)

                if msg is not None:
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            continue
                        logger.error("Kafka error received: %s", msg.error())
                        raise KafkaException(msg.error())

                    try:
                        parsed_payload = json.loads(msg.value().decode("utf-8"))
                        buffer.append(parsed_payload)
                    except Exception as parse_err:
                        logger.error("Failed to parse record JSON: %s. Dropping message.", parse_err)

                current_time = time.time()
                time_elapsed = current_time - last_flush_time
                size_reached = len(buffer) >= self.batch_size
                timeout_reached = time_elapsed >= self.batch_timeout_sec and len(buffer) > 0

                if size_reached or timeout_reached:
                    self._flush_batch(buffer)
                    self.consumer.commit(asynchronous=False)
                    buffer.clear()
                    last_flush_time = time.time()

        finally:
            if buffer:
                logger.info("Draining trailing %d records before process termination.", len(buffer))
                self._flush_batch(buffer)
                self.consumer.commit(asynchronous=False)
            self.consumer.close()
            logger.info("Kafka consumer cleanly detached.")

    def _flush_batch(self, batch_data: List[Dict[str, Any]]) -> None:
        start = time.perf_counter()
        arrow_table = self.transform_to_arrow(batch_data)
        self.table.add(arrow_table, mode="append")
        latency = (time.perf_counter() - start) * 1000.0
        logger.info(
            "Flushed %d records to S3 Lance table in %.2f ms (Throughput: %.2f rec/sec)",
            len(batch_data),
            latency,
            len(batch_data) / (latency / 1000.0) if latency > 0 else 0.0
        )


if __name__ == "__main__":
    KAFKA_BOOTSTRAP = "kafka-broker-prod-1.internal:9092,kafka-broker-prod-2.internal:9092"
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "lance-lakehouse-ingest-group-1",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
        "session.timeout.ms": 45000,
        "max.poll.interval.ms": 300000,
    }

    worker = StreamBatchIngester(
        kafka_conf=conf,
        kafka_topic="enterprise.multimodal.events",
        lance_s3_path="s3://lakehouse-production-data/vector_lake",
        batch_size=5000,
        batch_timeout_sec=5.0
    )
    worker.run()
```

---

## 4. Serverless Query Execution Blueprints

### Blueprint A: AWS Lambda Container Deployment (CPU Hybrid Engine)

AWS Lambda minimizes idle operational costs, but requires aggressive container image optimization to limit cold starts under 800ms while loading native C++ Tantivy dependencies.

#### Lambda Multi-Stage Optimized Dockerfile

```dockerfile
# Stage 1: Build & Dependency Wheel Cache
FROM public.ecr.aws/lambda/python:3.11 as builder

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /install

RUN yum update -y && yum install -y gcc gcc-c++ git make

COPY requirements-lambda.txt .
RUN pip install --prefix=/install/build -r requirements-lambda.txt

# Stage 2: Runtime Production Image
FROM public.ecr.aws/lambda/python:3.11

LABEL maintainer="Lakehouse Platform Engineering"
ENV LANCE_LOG=WARN \
    PYTHONOPTIMIZE=2 \
    AWS_EXECUTION_ENV=AWS_Lambda_python3.11

WORKDIR ${LAMBDA_TASK_ROOT}

COPY --from=builder /install/build /var/lang/
COPY app.py ${LAMBDA_TASK_ROOT}/

# Strip symbols to trim image size
RUN find /var/lang/lib/python3.11/site-packages -name "*.so" -exec strip --strip-unneeded {} + || true

CMD ["app.lambda_handler"]
```

#### Lambda Function Entry Point: `app.py`

```python
"""
AWS Lambda Serverless Query Gateway.
Executes low-latency vector + lexical queries on read-only Lance tables on S3.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict
import lancedb

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Global warm scope initialization
S3_URI = os.environ.get("LANCE_S3_URI", "s3://lakehouse-production-data/vector_lake")
TABLE_NAME = os.environ.get("LANCE_TABLE_NAME", "multimodal_knowledge_lakehouse")

STORAGE_OPTIONS = {
    "aws_region": os.environ.get("AWS_REGION", "us-east-1"),
    "timeout": "10s",
}

# Reused across Lambda warm container invocations
DB_CONNECTION = lancedb.connect(uri=S3_URI, storage_options=STORAGE_OPTIONS)
LANCE_TABLE = DB_CONNECTION.open_table(TABLE_NAME)


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    try:
        http_method = event.get("httpMethod", "POST")
        if http_method != "POST":
            return {
                "statusCode": 405,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"error": "Method Not Allowed"}),
            }

        body = json.loads(event.get("body", "{}"))
        query_text = body.get("query_text")
        query_vector = body.get("query_vector")
        limit = min(int(body.get("limit", 10)), 100)
        filter_expr = body.get("filter")

        if not query_text and not query_vector:
            return {
                "statusCode": 400,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"error": "Payload must include query_text or query_vector"}),
            }

        query = LANCE_TABLE.search(query_vector if query_vector else query_text)

        if query_vector:
            query = query.vector_column_name("text_vector")

        if filter_expr:
            query = query.where(filter_expr)

        query = query.limit(limit)
        results = query.to_list()

        cleaned_records = []
        for r in results:
            r.pop("text_vector", None)
            r.pop("image_vector", None)
            cleaned_records.append(r)

        return {
            "statusCode": 200,
            "headers": {
                "Content-Type": "application/json",
                "X-Engine": "LanceDB-Lambda-Serverless"
            },
            "body": json.dumps({
                "hits_count": len(cleaned_records),
                "hits": cleaned_records
            }),
        }

    except Exception as err:
        logger.exception("Lambda query execution failed: %s", str(err))
        return {
            "statusCode": 500,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"error": "Internal Retrieval Exception", "details": str(err)}),
        }
```

#### IAM Least-Privilege Execution Policy

Attach this inline IAM policy to the Lambda execution role to restrict access strictly to the lakehouse manifest and data objects:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "LakehouseS3ObjectAccess",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": [
        "arn:aws:s3:::lakehouse-production-data",
        "arn:aws:s3:::lakehouse-production-data/*"
      ]
    },
    {
      "Sid": "LambdaTelemetryDelivery",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/lance-lakehouse-search:*"
    }
  ]
}
```

---

### Blueprint B: Modal Serverless Deployment (GPU Inference & Cross-Encoder Reranking)

Modal runs GPU workloads without cluster management overhead. This blueprint defines a serverless multimodal endpoint that loads `open_clip` and a `CrossEncoder` reranker directly onto an NVIDIA A10G GPU, pulling data zero-copy from S3 Lance partitions.

```python
"""
Modal Serverless GPU Multimodal Query & Reranking Architecture.
Runs OpenCLIP vector encoding, IVF-PQ search on LanceDB, and Cross-Encoder Rescoring.
"""

from __future__ import annotations

import os
from typing import Any, Dict, List
import modal

APP_NAME = "modal-multimodal-lance-lakehouse"

image = (
    modal.Image.debian_slim(python_version="3.11")
    .apt_install("git")
    .pip_install(
        "lancedb==0.6.3",
        "pyarrow==15.0.0",
        "torch==2.2.0",
        "open_clip_torch==2.24.0",
        "sentence-transformers==2.5.1",
        "boto3==1.34.40",
        "numpy<2.0.0"
    )
)

app = modal.App(APP_NAME, image=image)

# AWS Secret definitions mounted directly to the function
aws_secret = modal.Secret.from_dict({
    "AWS_ACCESS_KEY_ID": "MODAL_S3_KEY_OVERRIDE",
    "AWS_SECRET_ACCESS_KEY": "MODAL_S3_SECRET_OVERRIDE",
    "AWS_DEFAULT_REGION": "us-east-1"
})


@app.cls(
    gpu="A10G",
    secrets=[aws_secret],
    scaledown_window=180,  # Keep hot for 3 minutes
    keep_warm=1
)
class MultimodalEngine:

    @modal.enter()
    def initialize(self) -> None:
        import open_clip
        import torch
        from sentence_transformers import CrossEncoder

        self.device = "cuda" if torch.cuda.is_available() else "cpu"

        # 1. OpenCLIP ViT-B/32 setup
        self.clip_model, _, self.clip_preprocess = open_clip.create_model_and_transforms(
            "ViT-B-32",
            pretrained="laion2b_s34b_b79k"
        )
        self.clip_model = self.clip_model.to(self.device).eval()
        self.clip_tokenizer = open_clip.get_tokenizer("ViT-B-32")

        # 2. Cross-Encoder initialization for candidate reranking
        self.reranker = CrossEncoder("cross-encoder/ms-marco-MiniLM-L-6-v2", max_length=512, device=self.device)

        # 3. LanceDB Lakehouse attach
        self.s3_uri = "s3://lakehouse-production-data/vector_lake"
        self.db = lancedb.connect(
            uri=self.s3_uri,
            storage_options={
                "aws_region": os.environ["AWS_DEFAULT_REGION"],
            }
        )
        self.table = self.db.open_table("multimodal_knowledge_lakehouse")

    @modal.method()
    def search_and_rerank(
        self,
        query_str: str,
        top_k: int = 10,
        candidate_multiplier: int = 4
    ) -> List[Dict[str, Any]]:
        import torch

        # Compute query vector via OpenCLIP
        text_tokens = self.clip_tokenizer([query_str]).to(self.device)
        with torch.no_grad():
            text_features = self.clip_model.encode_text(text_tokens)
            text_features /= text_features.norm(dim=-1, keepdim=True)
            query_vector = text_features.squeeze(0).cpu().numpy().tolist()

        # Step 1: Candidate Generation via LanceDB Table Read
        num_candidates = top_k * candidate_multiplier
        candidates = (
            self.table.search(query_vector)
            .vector_column_name("image_vector")
            .limit(num_candidates)
            .to_list()
        )

        if not candidates:
            return []

        # Step 2: Cross-Encoder Inference Reranking
        sentence_pairs = [[query_str, c["text_content"]] for c in candidates]
        scores = self.reranker.predict(sentence_pairs)

        for idx, score in enumerate(
