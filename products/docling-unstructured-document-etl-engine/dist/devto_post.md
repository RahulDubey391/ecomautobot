---
title: Building a Production Multimodal Document ETL Pipeline with Docling & Parquet
published: true
tags: python, dataengineering, machinelearning, ai
---

Enterprise document processing often breaks down the moment raw production data hits your ingestion workers. Naive approaches using basic text scrapers or simple regex pipelines strip out critical layout hierarchies, corrupt nested financial tables, and completely scramble multi-column reading orders.

Conversely, blindly throwing heavy vision-language models at thousands of multi-page PDFs causes worker pods to OOM. Layout models like RT-DETR and TableFormer require non-linear compute and variable memory budgets depending on page density, vector graphics, and scan artifacts. 

To process complex enterprise PDFs reliably at scale, you need a decoupled, event-driven multimodal ETL pipeline that normalizes unstructured documents into structured Parquet tables.

---

### 🛠️ 1. Decoupled Ingestion & Pre-flight Gatekeeping

Never send raw PDF payloads directly into GPU-bound layout inference models. Production pipelines must decouple ingestion from model execution using an asynchronous message queue (e.g., AWS SQS, Kafka) and run a fast pre-flight validation layer on cheap CPU nodes.

Before running deep layout inference, your pre-flight gatekeeper should:
- **Validate MIME types and headers**: Detect disguised binary formats or corrupted uploads.
- **Repair linear structures**: Run utilities like `qpdf` to resolve broken cross-reference tables.
- **Classify digital vs. scanned pages**: Avoid executing costly OCR engines on clean, digitally-born vector PDFs.

```python
import subprocess
from pypdf import PdfReader

def preflight_inspect_pdf(file_path: str) -> dict:
    # Repair damaged cross-reference tables with qpdf
    repaired_path = f"{file_path}.clean.pdf"
    subprocess.run(["qpdf", "--linearize", file_path, repaired_path], check=True)
    
    reader = PdfReader(repaired_path)
    total_pages = len(reader.pages)
    
    # Probe first few pages for native text streams
    has_native_text = any(len(page.extract_text() or "") > 50 for page in reader.pages[:3])
    
    return {
        "clean_path": repaired_path,
        "total_pages": total_pages,
        "requires_ocr": not has_native_text
    }
```

---

### ⚡ 2. Layout-Aware Parsing with Docling

Once pre-flight checks pass, process the document using IBM's Docling framework. Docling coordinates document layout analysis (via RT-DETR backbones) and structural matrix parsing (via TableFormer) to extract tables and text in deterministic reading order.

Here is how to configure a worker pipeline with hybrid OCR fallback and high-precision table extraction:

```python
from docling.document_converter import DocumentConverter, PdfFormatOption
from docling.datamodel.pipeline_options import PdfPipelineOptions, TableFormerMode
from docling.datamodel.base_models import InputFormat

def initialize_docling_converter() -> DocumentConverter:
    pipeline_options = PdfPipelineOptions()
    
    # Enable structural table extraction with TableFormer
    pipeline_options.do_table_structure = True
    pipeline_options.table_structure_options.mode = TableFormerMode.ACCURATE
    
    # Dynamic OCR configuration
    pipeline_options.do_ocr = True
    
    return DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_options)
        }
    )
```

By preserving bounding boxes, cell spans, and topological reading orders, Docling converts unstructured visual layouts into a unified document graph (`DoclingDocument`).

---

### 📌 3. Normalizing to Hierarchical Parquet for the Lakehouse

Extracting markdown or plain text strings is insufficient for analytical workloads. Downstream platforms (like Apache Iceberg or Delta Lake) need relational records with schema enforcement, cell coordinates, and hierarchical chunk metadata for hybrid vector search.

Map Docling output nodes directly into an Apache PyArrow Table and export to partitioned Parquet:

```python
import pyarrow as pa
import pyarrow.parquet as pq

def export_document_chunks_to_parquet(doc, doc_id: str, output_path: str):
    records = []
    
    for item, level in doc.iterate_items():
        records.append({
            "document_id": doc_id,
            "item_type": item.label,
            "text": item.text if hasattr(item, "text") else "",
            "reading_order": getattr(item, "index", 0),
            "page_no": item.prov[0].page_no if item.prov else None,
            "bbox_x0": item.prov[0].bbox.l if item.prov else None,
            "bbox_y0": item.prov[0].bbox.t if item.prov else None,
            "bbox_x1": item.prov[0].bbox.r if item.prov else None,
            "bbox_y1": item.prov[0].bbox.b if item.prov else None,
        })
    
    table = pa.Table.from_pylist(records)
    pq.write_to_dataset(
        table,
        root_path=output_path,
        partition_cols=["item_type"],
        compression="snappy"
    )
```

This structure enables rapid SQL querying over specific document objects (e.g., querying only tables or section headers) directly in the Lakehouse engine without re-parsing raw PDF artifacts.

---

### 🚀 Production Hardening

Scaling document ETL to enterprise volumes requires tackling operational edge cases: dynamic memory-budgeted worker scaling, handling multi-page spanning table splits, and managing OCR failure fallbacks gracefully across heterogeneous document sets.

👉 For complete end-to-end architecture patterns, production Docker configurations, and Lakehouse integration scripts, check out the comprehensive [Docling Unstructured Document ETL Engine](https://pallavipanda.gumroad.com/l/docling-unstructured-document-etl-engine).