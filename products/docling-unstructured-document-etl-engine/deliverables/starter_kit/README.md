# Production Docling & Multimodal Document ETL Engine

High-throughput, asynchronous pipeline engine for converting complex enterprise PDFs and multi-column documents into structured, queryable Parquet datasets for Data Lakehouses (Iceberg/Delta-ready).

## Architecture Overview

```
[Input PDFs] 
     │
     ▼
[Docling Multimodal Parser] ──► Extracts Layout, Headings, Text Blocks, & Tables
     │
     ▼
[Normalized Document Models] ──► Pydantic v2 Contract (Docs, Chunks, Tables)
     │
     ▼
[PyArrow Lakehouse Exporter] ──► Partitioned Parquet Lakehouse (`_lakehouse/`)
     │
     ▼
[DuckDB Lakehouse Engine]   ──► SQL Verification & Relational Analytical Projections
```

## Prerequisites

- Python 3.10+
- Memory: Minimum 4GB RAM (8GB+ recommended if running deep-learning OCR models)

## Quickstart

1. **Set up virtual environment & install dependencies:**
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Generate synthetic enterprise PDFs (Tables, Reports, Invoices):**
   ```bash
   python -m src.generator
   ```
   This generates structured sample PDFs inside `data/input/` without requiring external downloads.

3. **Run the ETL Pipeline:**
   ```bash
   python -m src.pipeline --config config/pipeline_config.yaml
   ```

4. **Verify Parquet Lakehouse Data:**
   The script automatically runs DuckDB checks on the generated Parquet datasets:
   - `data/lakehouse/documents/` (Document-level metadata & summary stats)
   - `data/lakehouse/text_chunks/` (Dense text chunks partitioned by `doc_type`)
   - `data/lakehouse/extracted_tables/` (Relational representations of tabular data)
