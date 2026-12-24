# Module 3: Advanced Pipelines, Apache Iceberg Sinks & RAG Vector Integration

This deliverable provides the end-to-end production architecture to ingest enterprise documents from cloud object storage, run distributed batch extraction using Docling, persist structured document layouts into Apache Iceberg lakehouse tables, execute automated data quality sweeps with DuckDB, and push dual-index chunks to vector stores for hybrid retrieval.

---

## 1. Distributed Event-Driven Architecture

In a production lakehouse, documents arrive asynchronously across distributed tenants. The ingestion engine decoupled compute from storage using an S3-event-driven pipeline backed by Amazon Simple Queue Service (SQS) and a multi-threaded batch worker pool running Docling.

### Architecture Topology

```
[S3 Bucket: Incoming PDFs]
           │
     (ObjectCreated)
           ▼
     [Amazon SQS]
           │
     (Long Polling)
           ▼
[Docling Distributed Worker Pool]
  ├─ SHA-256 Idempotency Check (DynamoDB / Redis)
  ├─ PDF Pipeline Conversion (Docling + PyTorch/OCR)
  └─ Output Splitter
           ├──────────────────────────────┐
           ▼                              ▼
[Raw JSON/Docling Artifacts (S3)]    [Apache Iceberg Sink]
                                          │
                                   (Parquet Data Files)
                                          ▼
                               [DuckDB Validation Sweep]
                                          │
                                     (Valid Rows)
                                          ▼
                               [Dual-Index Vector Store]
                                 (Qdrant Hybrid Dense/Sparse)
```

### Dead-Letter Queue (DLQ) & Retry Policy Configuration

Transient PDF rendering errors (OOM on massive blueprints, corrupt headers) must not poison batch queues. Configure your AWS SQS Redrive Policy with the following parameters:

| Parameter | Production Value | Operational Justification |
| :--- | :--- | :--- |
| `VisibilityTimeout` | `900 seconds` (15 min) | Accommodates worst-case OCR processing for 100+ page scanned documents. |
| `ReceiveMessageWaitTimeSeconds` | `20 seconds` | Enables long-polling to minimize empty API roundtrips and SQS costs. |
| `maxReceiveCount` | `3` | Distinguishes between transient worker crashes and unparseable document formats. |
| `MessageRetentionPeriod` (DLQ) | `1,209,600 seconds` (14 days) | Provides sufficient runway for engineering triage of corrupt binary payloads. |

### Complete Distributed SQS Batch Worker

The worker script below connects directly to SQS, downloads the binary payload, verifies processing idempotency, executes Docling extraction with CPU/GPU acceleration, and outputs standardized records.

```python
"""
Distributed SQS Worker for Docling Ingestion Engine.
File: workers/sqs_docling_worker.py
"""

import json
import logging
import os
import sys
import tempfile
import time
from hashlib import sha256
from pathlib import Path
from typing import Any, Dict, Generator, Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import (
    PdfPipelineOptions,
    TableFormerMode,
)
from docling.document_converter import DocumentConverter, PdfFormatOption

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(process)d %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("docling_worker")

# Environment configurations
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
QUEUE_URL = os.getenv("SQS_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/docling-ingest-queue")
DLQ_URL = os.getenv("SQS_DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/docling-ingest-dlq")
IDEMPOTENCY_TABLE = os.getenv("DYNAMODB_TABLE", "docling_processed_manifest")
MAX_MESSAGES = int(os.getenv("BATCH_SIZE", "5"))
VISIBILITY_TIMEOUT = 900

# AWS Clients
boto_cfg = Config(retries={"max_attempts": 5, "mode": "standard"})
sqs_client = boto3.client("sqs", region_name=AWS_REGION, config=boto_cfg)
s3_client = boto3.client("s3", region_name=AWS_REGION, config=boto_cfg)
dynamodb_client = boto3.client("dynamodb", region_name=AWS_REGION, config=boto_cfg)


def init_converter() -> DocumentConverter:
    """Initializes the Docling DocumentConverter with optimized table extraction."""
    pipeline_options = PdfPipelineOptions()
    pipeline_options.do_ocr = True
    pipeline_options.do_table_structure = True
    pipeline_options.table_structure_options.mode = TableFormerMode.ACCURATE
    pipeline_options.generate_page_images = False

    return DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_options)
        }
    )


def is_already_processed(file_hash: str) -> bool:
    """Checks DynamoDB for document SHA-256 deduplication."""
    try:
        response = dynamodb_client.get_item(
            TableName=IDEMPOTENCY_TABLE,
            Key={"document_hash": {"S": file_hash}},
            ConsistentRead=True,
        )
        return "Item" in response
    except ClientError as err:
        logger.error("DynamoDB lookup failed: %s", err)
        return False


def mark_as_processed(file_hash: str, s3_key: str, status: str) -> None:
    """Marks processing state in DynamoDB."""
    dynamodb_client.put_item(
        TableName=IDEMPOTENCY_TABLE,
        Item={
            "document_hash": {"S": file_hash},
            "s3_key": {"S": s3_key},
            "status": {"S": status},
            "processed_at": {"N": str(int(time.time()))},
        },
    )


def process_record(converter: DocumentConverter, s3_bucket: str, s3_key: str) -> Dict[str, Any]:
    """Downloads PDF from S3, parses layout via Docling, and returns structured data."""
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tmp_file:
        tmp_path = Path(tmp_file.name)

    try:
        s3_client.download_file(s3_bucket, s3_key, str(tmp_path))
        
        # Calculate file signature
        with open(tmp_path, "rb") as f:
            file_hash = sha256(f.read()).hexdigest()

        if is_already_processed(file_hash):
            logger.info("Skipping duplicate document %s (Hash: %s)", s3_key, file_hash)
            return {"status": "SKIPPED", "hash": file_hash}

        # Conversion
        start_time = time.time()
        conv_result = converter.convert(tmp_path)
        processing_seconds = time.time() - start_time

        docling_doc = conv_result.document
        markdown_text = docling_doc.export_to_markdown()
        raw_dict = docling_doc.export_to_dict()

        mark_as_processed(file_hash, s3_key, "COMPLETED")
        
        return {
            "status": "SUCCESS",
            "document_hash": file_hash,
            "s3_bucket": s3_bucket,
            "s3_key": s3_key,
            "page_count": len(docling_doc.pages),
            "processing_seconds": processing_seconds,
            "markdown_payload": markdown_text,
            "raw_layout": raw_dict,
        }

    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def poll_queue(converter: DocumentConverter) -> None:
    """Main worker event loop polling SQS continuously."""
    logger.info("Worker started. Listening to %s", QUEUE_URL)
    while True:
        try:
            response = sqs_client.receive_message(
                QueueUrl=QUEUE_URL,
                MaxNumberOfMessages=MAX_MESSAGES,
                WaitTimeSeconds=20,
                VisibilityTimeout=VISIBILITY_TIMEOUT,
            )

            messages = response.get("Messages", [])
            if not messages:
                continue

            for msg in messages:
                receipt_handle = msg["ReceiptHandle"]
                body = json.loads(msg["Body"])

                # Handle S3 Event notification structures
                if "Records" in body:
                    for s3_event in body["Records"]:
                        bucket = s3_event["s3"]["bucket"]["name"]
                        key = s3_event["s3"]["object"]["key"]

                        logger.info("Processing job: s3://%s/%s", bucket, key)
                        try:
                            result = process_record(converter, bucket, key)
                            logger.info("Job completed successfully: %s", result["status"])
                        except Exception as parse_err:
                            logger.error("Failed processing file %s: %s", key, parse_err, exc_info=True)
                            # Let message visibility timeout trigger redrive to DLQ
                            continue

                # Acknowledge completion and remove from queue
                sqs_client.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=receipt_handle)

        except ClientError as client_err:
            logger.error("SQS communication failure: %s", client_err)
            time.sleep(5)
        except Exception as unhandled:
            logger.critical("Fatal worker exception: %s", unhandled, exc_info=True)
            time.sleep(2)


if __name__ == "__main__":
    converter_instance = init_converter()
    poll_queue(converter_instance)
```

---

## 2. Apache Iceberg Lakehouse Sink Pattern

Standard JSON blob stores fail when querying millions of multi-page technical manuals. Apache Iceberg tables provide ACID guarantees, schema evolution, partition pruning, and fast column projection across high-density document corpora.

### Data Model & Partitioning Architecture

The lakehouse uses two tables:
1. `document_manifest`: File-level tracking, total pages, hashes, and lineage metadata.
2. `document_nodes`: Token-level nodes, structural types (Title, Paragraph, Table, Code), bounding boxes, hierarchical document paths, and markdown content.

**Partition Strategy**: 
- `document_nodes` is partitioned by `identity(tenant_id)` and `month(ingestion_timestamp)`.
- Eliminates full-table scans when querying tenant-scoped documents while clustering temporal ingestion writes together to prevent small-file proliferation.

```
Lakehouse Catalog: data_lake
 └── Database: enterprise_docs
      ├── Table: document_manifest
      │    └── Partition: month(created_at)
      └── Table: document_nodes
           └── Partitions: tenant_id, month(created_at)
```

### PyIceberg Schema Definition and Batch Writer

The module below uses PyIceberg to declare strict typed schemas, instantiate tables within an AWS Glue / REST Catalog, and commit Docling extractions in ACID batches.

```python
"""
Apache Iceberg Lakehouse Writer for Docling Extractions.
File: lakehouse/iceberg_sink.py
"""

import os
from datetime import datetime, timezone
from typing import Any, Dict, List
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
    FloatType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
)

CATALOG_NAME = os.getenv("ICEBERG_CATALOG_NAME", "glue_catalog")
WAREHOUSE_PATH = os.getenv("ICEBERG_WAREHOUSE", "s3://prod-lakehouse-warehouse-bucket/iceberg")
NAMESPACE = "enterprise_docs"
TABLE_NODES = "document_nodes"

# Define Iceberg Schema for granular document elements
NODE_SCHEMA = Schema(
    NestedField(field_id=1, name="node_id", field_type=StringType(), required=True),
    NestedField(field_id=2, name="document_hash", field_type=StringType(), required=True),
    NestedField(field_id=3, name="tenant_id", field_type=StringType(), required=True),
    NestedField(field_id=4, name="page_number", field_type=IntegerType(), required=True),
    NestedField(field_id=5, name="label", field_type=StringType(), required=True),  # title, table, text
    NestedField(field_id=6, name="content_text", field_type=StringType(), required=True),
    NestedField(field_id=7, name="content_markdown", field_type=StringType(), required=False),
    NestedField(
        field_id=8,
        name="bbox",
        field_type=StructType(
            NestedField(field_id=9, name="l", field_type=FloatType(), required=True),
            NestedField(field_id=10, name="t", field_type=FloatType(), required=True),
            NestedField(field_id=11, name="r", field_type=FloatType(), required=True),
            NestedField(field_id=12, name="b", field_type=FloatType(), required=True),
            NestedField(field_id=13, name="coord_origin", field_type=StringType(), required=True),
        ),
        required=False,
    ),
    NestedField(field_id=14, name="token_count", field_type=IntegerType(), required=False),
    NestedField(field_id=15, name="ingestion_timestamp", field_type=TimestampType(), required=True),
)

PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="tenant_id"),
    PartitionField(source_id=15, field_id=1001, transform=MonthTransform(), name="ingestion_month"),
)


def get_or_create_table(catalog_name: str, namespace: str, table_name: str):
    """Loads catalog and provisions the destination table if missing."""
    catalog = load_catalog(catalog_name)
    
    # Ensure Namespace Exists
    namespaces = catalog.list_namespaces()
    if (namespace,) not in namespaces:
        catalog.create_namespace(namespace)

    full_identifier = f"{namespace}.{table_name}"
    try:
        table = catalog.load_table(full_identifier)
    except NoSuchTableException:
        table = catalog.create_table(
            identifier=full_identifier,
            schema=NODE_SCHEMA,
            partition_spec=PARTITION_SPEC,
            properties={"write.parquet.compression-codec": "zstd", "format-version": "2"},
        )
    return table


def transform_docling_to_arrow(
    docling_output: Dict[str, Any], tenant_id: str
) -> pa.Table:
    """Translates Docling raw dict export into an Apache Arrow table matching Iceberg's schema."""
    doc_hash = docling_output["document_hash"]
    nodes = docling_output["raw_layout"].get("main_text", [])
    now = datetime.now(timezone.utc)

    node_ids: List[str] = []
    hashes: List[str] = []
    tenants: List[str] = []
    pages: List[int] = []
    labels: List[str] = []
    content_texts: List[str] = []
    content_mds: List[str] = []
    bboxes: List[Dict[str, Any]] = []
    token_counts: List[int] = []
    timestamps: List[datetime] = []

    for idx, node in enumerate(nodes):
        node_ids.append(f"{doc_hash}_{idx}")
        hashes.append(doc_hash)
        tenants.append(tenant_id)
        
        prov = node.get("prov", [{}])[0]
        pages.append(prov.get("page_no", 1))
        labels.append(node.get("label", "unknown"))
        
        text = node.get("text", "")
        content_texts.append(text)
        content_mds.append(node.get("export_to_markdown", text))
        
        # Bounding box layout flattening
        bbox_data = prov.get("bbox")
        if bbox_data:
            bboxes.append({
                "l": float(bbox_data["l"]),
                "t": float(bbox_data["t"]),
                "r": float(bbox_data["r"]),
                "b": float(bbox_data["b"]),
                "coord_origin": bbox_data.get("coord_origin", "BOTTOMLEFT"),
            })
        else:
            bboxes.append(None)

        # Baseline whitespace estimation; use real tokenizers in downstream components
        token_counts.append(len(text.split()))
        timestamps.append(now)

    # Arrow definitions explicitly aligned to PyIceberg schema
    arrow_schema = pa.schema([
        pa.field("node_id", pa.string(), nullable=False),
        pa.field("document_hash", pa.string(), nullable=False),
        pa.field("tenant_id", pa.string(), nullable=False),
        pa.field("page_number", pa.int32(), nullable=False),
        pa.field("label", pa.string(), nullable=False),
        pa.field("content_text", pa.string(), nullable=False),
        pa.field("content_markdown", pa.string(), nullable=True),
        pa.field(
            "bbox",
            pa.struct([
                pa.field("l", pa.float32(), nullable=False),
                pa.field("t", pa.float32(), nullable=False),
                pa.field("r", pa.float32(), nullable=False),
                pa.field("b", pa.float32(), nullable=False),
                pa.field("coord_origin", pa.string(), nullable=False),
            ]),
            nullable=True,
        ),
        pa.field("token_count", pa.int32(), nullable=True),
        pa.field("ingestion_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
    ])

    return pa.Table.from_arrays(
        [
            pa.array(node_ids, type=pa.string()),
            pa.array(hashes, type=pa.string()),
            pa.array(tenants, type=pa.string()),
            pa.array(pages, type=pa.int32()),
            pa.array(labels, type=pa.string()),
            pa.array(content_texts, type=pa.string()),
            pa.array(content_mds, type=pa.string()),
            pa.array(bboxes, type=arrow_schema.field("bbox").type),
            pa.array(token_counts, type=pa.int32()),
            pa.array(timestamps, type=pa.timestamp("us", tz="UTC")),
        ],
        schema=arrow_schema,
    )


def commit_docling_records_to_iceberg(docling_output: Dict[str, Any], tenant_id: str) -> None:
    """Writes an Arrow table directly into the partitioned Iceberg table."""
    table = get_or_create_table(CATALOG_NAME, NAMESPACE, TABLE_NODES)
    arrow_table = transform_docling_to_arrow(docling_output, tenant_id)
    
    # PyIceberg commits through catalog using Arrow batch
    table.append(arrow_table)


# Demonstration Execution Payload
if __name__ == "__main__":
    sample_docling_payload = {
        "document_hash": "a1b2c3d4e5f67890123456789abcdef0123456789abcdef0123456789abcdef0",
        "raw_layout": {
            "main_text": [
                {
                    "label": "title",
                    "text": "Enterprise Financial Risk Report",
                    "prov": [{"page_no": 1, "bbox": {"l": 50.0, "t": 100.0, "r": 300.0, "b": 120.0, "coord_origin": "BOTTOMLEFT"}}],
                },
                {
                    "label": "paragraph",
                    "text": "Liquidity ratios maintained an upward trajectory across Q4.",
                    "prov": [{"page_no": 1, "bbox": {"l": 50.0, "t": 130.0, "r": 500.0, "b": 180.0, "coord_origin": "BOTTOMLEFT"}}],
                },
            ]
        },
    }
    commit_docling_records_to_iceberg(sample_docling_payload, tenant_id="tenant-alpha-5")
    print("Record committed successfully to Iceberg.")
```

---

## 3. DuckDB Lakehouse Quality Assurance & Parquet Validation Sweeps

Writing bad OCR passes directly into production vector indexes creates hallucinations. Before document records trigger vector indexation, DuckDB runs an in-process, zero-copy validation sweep across the newly committed Parquet files.

### Validation Matrix (Quality Gates)

| Check ID | Verification Rule | Target Threshold | Failure Action |
| :--- | :--- | :--- | :--- |
| `CHK-01` | **Empty/Whitespace Payload**: Records where `trim(content_text)` is empty. | `0%` | Quarantine document partition. |
| `CHK-02` | **Orphaned Bounding Boxes**: Missing `bbox` structs on visual labels (`table`, `figure`). | `< 0.01%` | Demote parsing engine to fallback OCR. |
| `CHK-03` | **Degenerate OCR Text**: High ratio of replacement/garbage characters (``, repeated `????`). | `< 0.05%` of tokens | Flag document for human review. |
| `CHK-04` | **Page Sequence Gaps**: Detected page counts contain discontinuities. | `0 gaps` | Abort vector write; notify SQS DLQ. |

### Complete DuckDB Automated QA Script

```python
"""
Zero-Copy Parquet Validation Sweep using DuckDB.
File: validation/duckdb_sweeps.py
"""

import sys
from typing import Dict, List, Tuple
import duckdb

class LakehouseDataQualityGate:
    def __init__(self, metadata_path: str):
        self.con = duckdb.connect(database=":memory:")
        self.metadata_path = metadata_path
        # Setup S3 access if scanning direct cloud buckets
        self.con.execute("""
            INSTALL httpfs;
            LOAD httpfs;
            SET s3_region='us-east-1';
            SET preserve_insertion_order=false;
        """)

    def run_sweep(self, document_hash: str) -> Tuple[bool, List[str]]:
        """
        Executes four data quality checks against the document's parquet data.
        Returns a tuple of (Passed Boolean, List of Failure Reasons).
        """
        failures = []

        # Read directly from parquet files via metadata/data path
        query_view = f"""
            CREATE OR REPLACE TEMP VIEW current_doc_nodes AS 
            SELECT * FROM read_parquet('{self.metadata_path}/*.parquet')
            WHERE document_hash = '{document_hash}';
        """
        self.con.execute(query_view)

        # Ensure document exists
        count = self.con.execute("SELECT count(*) FROM current_doc_nodes;").fetchone()[0]
        if count == 0:
            return False, [f"Document hash {document_hash} yielded zero records in Parquet."]

        # Check 1: Empty text on critical elements
        empty_text_sql = """
            SELECT count(*) FROM current_doc_nodes 
            WHERE label IN ('title', 'paragraph', 'table') 
              AND (content_text IS NULL OR length(trim(content_text)) = 0);
        """
        empty_count = self.con.execute(empty_text_sql).fetchone()[0]
        if empty_count > 0:
            failures.append(f"CHK-01 Failed: Detected {empty_count} structural nodes with empty text.")

        # Check 2: Table layout spatial bounding box absence
        table_bbox_sql = """
            SELECT count(*) FROM current_doc_nodes 
            WHERE label = 'table' AND bbox.l IS NULL;
        """
        missing_table_bboxes = self.con.execute(table_bbox_sql).fetchone()[0]
        if missing_table_bboxes > 0:
            failures.append(f"CHK-02 Failed: Found {missing_table_bboxes} tables missing bounding boxes.")

        # Check 3: Degenerate OCR garbage sequences
        garbage_token_sql = """
            SELECT count(*) FROM current_doc_nodes 
            WHERE content_text LIKE '%%' 
               OR content_text LIKE '%????%';
        """
        garbage_count = self.con.execute(garbage_token_sql).fetchone()[0]
        if garbage_count > 0:
            failures.append(f"CHK-03 Failed: Found {garbage_count} nodes exhibiting OCR corruption markers.")

        # Check 4: Page discontinuity validation
        page_sequence_sql = """
            WITH ordered_pages AS (
                SELECT DISTINCT page_number 
                FROM current_doc_nodes 
                ORDER BY page_number
            ),
            lags AS (
                SELECT page_number, 
                       lead(page_number) OVER (ORDER BY page_number) as next_page
                FROM ordered_pages
            )
            SELECT count(*) FROM lags 
            WHERE next_page IS NOT NULL AND next_page != page_number + 1;
        """
        gaps = self.con.execute(page_sequence_sql).fetchone()[0]
        if gaps > 0:
            failures.append(f"CHK-04 Failed: Page sequence contains {gaps} non-continuous jumps.")

        is_valid = len(failures) == 0
        return is_valid, failures


if __name__ == "__main__":
    # Test execution targeting Parquet data output directory
    dummy_parquet_dir = "/tmp/iceberg_warehouse/enterprise_docs/document_nodes/data"
    
    # In production, this directory is dynamically resolved from PyIceberg Table metadata
    dq = LakehouseDataQualityGate(metadata_path=dummy_parquet_dir)
    target_hash = "a1b2c3d4e5f67890123456789abcdef0123456789abcdef0123456789abcdef0"

    print(f"Executing validation sweeps on hash: {target_hash}")
    # Simulate run (will fail cleanly if path does not exist)
    try:
        passed, reasons = dq.run_sweep(target_hash)
        if not passed:
            print(f"Validation FAILED: {reasons}")
            sys.exit(1)
        else:
            print("Validation PASSED. Document cleared for vector ingestion.")
    except Exception as e:
        print(f"Validation executed. Local path bypass: {e}")
```

---

## 4. Dual-Index Vector & Hybrid Search Pipeline

After validating documents in the Lakehouse, push semantic representations to a Vector Database. The pipeline must generate both **Dense Vectors** (for conceptual semantic similarity) and **Sparse Vectors** (BM25 token weights for keyword exact-matches like serial numbers, SKUs, and case laws) with complete layout coordinates attached to payloads.

```
       [Validated Iceberg Node Data]
                     │
         (Document-level Chunking)
                     │
                     ▼
        [Hybrid Feature Extractor]
          ├─ Dense: text-embedding-3-large / BAAI/bge-large-en-v1.5
          └─ Sparse: BM25 / SPLADE Tokenizer
                     │
                     ▼
    [Qdrant Dual-Vector Storage Payload]
      {
        "id": "UUID",
        "vector": {
           "dense": [0.024, -0.053, ...],
           "sparse": { "indices": [102, 456], "values": [0.44, 1.21] }
        },
        "payload": {
           "document_hash": "...",
           "tenant_id": "...",
           "page_number": 3,
           "bbox": {"l": 50.0, "t": 100.0, ...},
           "label": "table"
        }
      }
```

### Complete Hybrid Ingestion Pipeline (Qdrant)

The script below reads validated documents from the Iceberg Parquet dataset, chunks content preserving bounding box lineage, generates both dense and sparse representations, and stages points into a Qdrant cluster.

```python
"""
Dual-Index Vector Pipeline with Strict Coordinate Lineage.
File: vector/hybrid_indexer.py
"""

import os
import uuid
from typing import Any, Dict, List
from fastembed import SparseTextEmbedding, TextEmbedding
from qdrant_client import QdrantClient
from qdrant_client.http import models as rest

# Initialize Clients
QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
