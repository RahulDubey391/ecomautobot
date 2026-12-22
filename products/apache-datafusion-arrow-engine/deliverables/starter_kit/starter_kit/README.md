# Production Apache DataFusion & Arrow Engine Starter Kit

This starter kit provides a production-grade blueprint for building high-throughput lakehouse query engines and in-memory columnar data pipelines using **Apache DataFusion** and **Apache Arrow** in Python.

## Architecture Overview

- **Lakehouse Partitioning & Storage**: Generates multi-gigabyte/multi-file partitioned Parquet datasets with embedded Arrow statistics (`min`/`max`, null counts) for optimal predicate pushdown and partition pruning.
- **Optimized DataFusion Session**: Configures vectorized execution, custom target partition parallelism, batch sizing, and memory management.
- **Custom Columnar UDFs**: Implements vectorized Arrow-native Scalar UDFs for domain-specific scoring without serialization overhead.
- **Plan Inspection**: Inspects logical and optimized physical execution plans (verifying `ParquetExec`, `FilterExec`, and partition elimination).
- **Zero-Copy Arrow Interoperability**: Collects results as native Arrow `RecordBatch` streams for downstream analytics or zero-copy memory exchange.

## Prerequisites

- Python 3.10+ (x86_64 or Apple Silicon)
- `pip` or `uv`

## Quickstart

1. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Run the pipeline (generates sample data and executes lakehouse queries):**
   ```bash
   python src/pipeline.py
   ```

4. **Inspect Physical Execution Plans:**
   ```bash
   python src/pipeline.py --explain
   ```
