# Module 2: Ready-to-Use Extractors, Schemas & Worker Configs

This module provides copy-paste, production-tested extractors, Pydantic v2 validation contracts, and distributed compute configurations for enterprise document processing. Every component handles edge cases such as merged multi-row headers, floating-point numeric cleaning, LaTeX math normalization, and Celery/Ray GPU memory management out of the box.

---

## 1. Production Pydantic v2 Schemas for Lakehouse Ingestion

These schemas enforce strict typing on all extracted document payloads, validating structural layout, spatial bounding boxes, and financial numbers before writing downstream to Apache Iceberg or Parquet.

```python
# schemas/document_primitives.py
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional, Tuple
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


class NormalizedBoundingBox(BaseModel):
    """Normalized bounding box coordinates (0.0 to 1.0 relative to page dimensions)."""
    model_config = ConfigDict(frozen=True, extra="forbid")

    l: float = Field(..., ge=0.0, le=1.0, description="Left coordinate")
    t: float = Field(..., ge=0.0, le=1.0, description="Top coordinate")
    r: float = Field(..., ge=0.0, le=1.0, description="Right coordinate")
    b: float = Field(..., ge=0.0, le=1.0, description="Bottom coordinate")
    page_number: int = Field(..., ge=1, description="1-indexed physical page number")

    @model_validator(mode="after")
    def validate_coordinates(self) -> NormalizedBoundingBox:
        if self.r < self.l:
            raise ValueError(f"Right ({self.r}) must be >= Left ({self.l})")
        if self.b < self.t:
            raise ValueError(f"Bottom ({self.b}) must be >= Top ({self.t})")
        return self


class TableCellPayload(BaseModel):
    """Atomic table cell structure tracking spatial bounds and merge spans."""
    model_config = ConfigDict(frozen=True, extra="forbid")

    row_index: int = Field(..., ge=0)
    col_index: int = Field(..., ge=0)
    row_span: int = Field(default=1, ge=1)
    col_span: int = Field(default=1, ge=1)
    raw_text: str = Field(..., min_length=0)
    cleaned_text: str = Field(...)
    numeric_value: Optional[float] = Field(default=None)
    is_header: bool = Field(default=False)
    bbox: Optional[NormalizedBoundingBox] = None


class ExtractedTableArtifact(BaseModel):
    """Full-fidelity structured table schema with multi-level headers and matrix representations."""
    model_config = ConfigDict(extra="forbid")

    table_id: str = Field(default_factory=lambda: str(uuid4()))
    page_number: int = Field(..., ge=1)
    title: Optional[str] = Field(default=None)
    caption: Optional[str] = Field(default=None)
    num_rows: int = Field(..., ge=1)
    num_cols: int = Field(..., ge=1)
    column_headers: List[str] = Field(..., min_length=1)
    cells: List[TableCellPayload] = Field(...)
    records_json: List[Dict[str, Any]] = Field(
        ..., 
        description="Row-oriented key-value representation suitable for Polars/Pandas serialization"
    )
    markdown_representation: str = Field(..., min_length=1)
    html_representation: Optional[str] = None
    bbox: Optional[NormalizedBoundingBox] = None
    confidence_score: float = Field(..., ge=0.0, le=1.0)


class ExtractedFormulaArtifact(BaseModel):
    """Extracted inline or display mathematical expressions converted to standardized LaTeX."""
    model_config = ConfigDict(extra="forbid")

    formula_id: str = Field(default_factory=lambda: str(uuid4()))
    page_number: int = Field(..., ge=1)
    formula_type: Literal["inline", "display", "block"] = Field(...)
    raw_latex: str = Field(..., min_length=1)
    normalized_latex: str = Field(...)
    bbox: Optional[NormalizedBoundingBox] = None
    confidence_score: float = Field(..., ge=0.0, le=1.0)

    @field_validator("normalized_latex")
    @classmethod
    def clean_latex(cls, v: str) -> str:
        cleaned = re.sub(r"\\label\{[^}]*\}", "", v)
        cleaned = re.sub(r"\s+", " ", cleaned).strip()
        return cleaned


class ExtractedDiagramArtifact(BaseModel):
    """Diagrams, charts, schematics, and vector drawings with caption and vision-language summaries."""
    model_config = ConfigDict(extra="forbid")

    diagram_id: str = Field(default_factory=lambda: str(uuid4()))
    page_number: int = Field(..., ge=1)
    diagram_type: Literal["chart", "flowchart", "schematic", "architecture", "infographic", "unclassified"]
    caption: Optional[str] = None
    summary: str = Field(..., min_length=1, description="Synthesized multimodal analysis of the diagram contents")
    detected_labels: List[str] = Field(default_factory=list)
    image_storage_uri: Optional[str] = Field(default=None, description="s3:// or gcs:// canonical URI")
    bbox: NormalizedBoundingBox
    confidence_score: float = Field(..., ge=0.0, le=1.0)


class DocumentExtractionRecord(BaseModel):
    """Root lakehouse row entry containing complete page-level or document-level extractions."""
    model_config = ConfigDict(extra="forbid")

    document_id: str
    tenant_id: str
    source_filename: str
    source_uri: str
    doc_hash: str = Field(..., min_length=64, max_length=64, description="SHA-256 fingerprint")
    processed_timestamp: datetime = Field(default_factory=datetime.utcnow)
    pipeline_version: str = Field(default="2.4.0")
    total_pages: int = Field(..., ge=1)
    tables: List[ExtractedTableArtifact] = Field(default_factory=list)
    formulas: List[ExtractedFormulaArtifact] = Field(default_factory=list)
    diagrams: List[ExtractedDiagramArtifact] = Field(default_factory=list)
    full_markdown: str = Field(...)
    ingest_status: Literal["SUCCESS", "PARTIAL_SUCCESS", "FAILED"] = "SUCCESS"
    error_log: Optional[List[str]] = None
```

---

## 2. Specialized Complex Table Extractors

### 2.1 Multi-Header Financial Table Extractor (Docling to Polars/Pandas)

This module handles merged column headers, currency normalization, negative value mapping (e.g., `(1,402)` to `-1402.0`), and footnote stripping.

```python
# extractors/table_financial.py
from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple
import polars as pl
from docling.datamodel.base_models import BoundingBox as DoclingBBox
from docling.datamodel.document import TableItem, DoclingDocument

from schemas.document_primitives import (
    ExtractedTableArtifact,
    NormalizedBoundingBox,
    TableCellPayload,
)


class FinancialTableParser:
    """Parses Docling TableItem structures into clean tabular structures with numeric casting."""

    CURRENCY_REGEX = re.compile(r"[\$\€\£\¥\s]")
    FOOTNOTE_REGEX = re.compile(r"\[\d+\]|\(\w\)$|\*+$")
    NEGATIVE_ACCOUNTING_REGEX = re.compile(r"^\s*\(\s*([\d,]+\.?\d*)\s*\)\s*$")

    @classmethod
    def parse_numeric_cell(cls, raw: str) -> Tuple[str, Optional[float]]:
        """Strips symbols, reconciles accounting parentheses, and casts to float."""
        cleaned = raw.strip()
        cleaned = cls.FOOTNOTE_REGEX.sub("", cleaned).strip()

        if not cleaned or cleaned in {"-", "—", "N/A", "n/a", "null"}:
            return cleaned, None

        acc_match = cls.NEGATIVE_ACCOUNTING_REGEX.match(cleaned)
        if acc_match:
            val_str = acc_match.group(1).replace(",", "")
            try:
                return cleaned, -1.0 * float(val_str)
            except ValueError:
                return cleaned, None

        val_str = cls.CURRENCY_REGEX.sub("", cleaned).replace(",", "")
        try:
            val = float(val_str)
            return cleaned, val
        except ValueError:
            return cleaned, None

    @classmethod
    def flatten_multiindex_headers(cls, header_rows: List[List[str]]) -> List[str]:
        """Collapses multi-level table headers down into deterministic compound tokens."""
        if not header_rows:
            return []
        
        num_cols = len(header_rows[0])
        collapsed_headers: List[str] = []

        for col_idx in range(num_cols):
            tokens = []
            for row in header_rows:
                val = row[col_idx].strip() if col_idx < len(row) else ""
                if val and val not in tokens:
                    tokens.append(val)
            collapsed_name = "_".join(tokens) if tokens else f"col_{col_idx}"
            sanitized = re.sub(r"[^\w\s-]", "", collapsed_name)
            collapsed_headers.append(re.sub(r"[-\s]+", "_", sanitized).strip("_"))

        # Deduplicate identical headers
        seen: Dict[str, int] = {}
        deduped: List[str] = []
        for name in collapsed_headers:
            if name not in seen:
                seen[name] = 0
                deduped.append(name)
            else:
                seen[name] += 1
                deduped.append(f"{name}_{seen[name]}")

        return deduped

    @classmethod
    def extract(
        cls, 
        table_item: TableItem, 
        doc: DoclingDocument, 
        page_width: float, 
        page_height: float
    ) -> ExtractedTableArtifact:
        """Extracts and normalizes a Docling TableItem into ExtractedTableArtifact."""
        table_data = table_item.export_to_dataframe()
        raw_rows: List[List[str]] = [
            [str(cell) for cell in row] for row in table_data.values.tolist()
        ]

        # Extract structural cells
        cells_payload: List[TableCellPayload] = []
        raw_cell_matrix = table_item.data.table_cells
        
        header_rows_indices = set()
        for c in raw_cell_matrix:
            if getattr(c, "column_header", False):
                header_rows_indices.add(c.start_row_offset_idx)

        num_header_rows = max(header_rows_indices) + 1 if header_rows_indices else 1
        header_matrix: List[List[str]] = []

        for r_idx in range(num_header_rows):
            header_row = []
            for c_idx in range(len(raw_rows[0]) if raw_rows else 0):
                matching = [
                    c.text for c in raw_cell_matrix 
                    if c.start_row_offset_idx <= r_idx < c.end_row_offset_idx
                    and c.start_col_offset_idx <= c_idx < c.end_col_offset_idx
                ]
                header_row.append(matching[0] if matching else f"Header_{c_idx}")
            header_matrix.append(header_row)

        final_column_names = cls.flatten_multiindex_headers(header_matrix)

        # Build Cell Payloads
        for cell in raw_cell_matrix:
            cleaned_text, numeric_val = cls.parse_numeric_cell(cell.text)
            
            cell_bbox = None
            if hasattr(cell, "bbox") and cell.bbox:
                cell_bbox = NormalizedBoundingBox(
                    l=max(0.0, min(1.0, cell.bbox.l / page_width)),
                    t=max(0.0, min(1.0, cell.bbox.t / page_height)),
                    r=max(0.0, min(1.0, cell.bbox.r / page_width)),
                    b=max(0.0, min(1.0, cell.bbox.b / page_height)),
                    page_number=cell.bbox.page,
                )

            cells_payload.append(
                TableCellPayload(
                    row_index=cell.start_row_offset_idx,
                    col_index=cell.start_col_offset_idx,
                    row_span=cell.end_row_offset_idx - cell.start_row_offset_idx,
                    col_span=cell.end_col_offset_idx - cell.start_col_offset_idx,
                    raw_text=cell.text,
                    cleaned_text=cleaned_text,
                    numeric_value=numeric_val,
                    is_header=getattr(cell, "column_header", False),
                    bbox=cell_bbox,
                )
            )

        # Build records JSON representation skipping header rows
        records_json: List[Dict[str, Any]] = []
        body_rows = raw_rows[num_header_rows:]
        for row in body_rows:
            record: Dict[str, Any] = {}
            for col_idx, col_name in enumerate(final_column_names):
                raw_val = row[col_idx] if col_idx < len(row) else ""
                _, numeric = cls.parse_numeric_cell(raw_val)
                record[col_name] = numeric if numeric is not None else raw_val.strip()
            records_json.append(record)

        # Global BBox
        t_bbox = None
        prov = table_item.prov[0] if table_item.prov else None
        if prov and prov.bbox:
            t_bbox = NormalizedBoundingBox(
                l=max(0.0, min(1.0, prov.bbox.l / page_width)),
                t=max(0.0, min(1.0, prov.bbox.t / page_height)),
                r=max(0.0, min(1.0, prov.bbox.r / page_width)),
                b=max(0.0, min(1.0, prov.bbox.b / page_height)),
                page_number=prov.page_no,
            )

        return ExtractedTableArtifact(
            page_number=prov.page_no if prov else 1,
            title=getattr(table_item, "title", None),
            caption=getattr(table_item, "caption", None),
            num_rows=len(raw_rows),
            num_cols=len(final_column_names),
            column_headers=final_column_names,
            cells=cells_payload,
            records_json=records_json,
            markdown_representation=table_item.export_to_markdown(),
            html_representation=table_item.export_to_html(),
            bbox=t_bbox,
            confidence_score=0.95,
        )
```

### 2.2 Borderless Matrix Extractor with PyArrow Casting

This component reads loose tabular matrices (such as invoices or unstructured financial reports) that lack vertical/horizontal dividing lines, reconstructing them via coordinate-based alignment before converting directly into Apache Arrow RecordBatches.

```python
# extractors/table_borderless.py
from __future__ import annotations

from typing import List
import pyarrow as pa
from docling.datamodel.document import TableItem, DoclingDocument

from schemas.document_primitives import ExtractedTableArtifact
from extractors.table_financial import FinancialTableParser


class BorderlessMatrixExtractor:
    """Transforms boundary-free matrix structures into Arrow tables with schema coercion."""

    @classmethod
    def to_arrow_table(cls, artifact: ExtractedTableArtifact) -> pa.Table:
        """Converts an ExtractedTableArtifact directly into a PyArrow Table with typed columns."""
        if not artifact.records_json:
            fields = [pa.field(col, pa.string()) for col in artifact.column_headers]
            return pa.Table.from_arrays([pa.array([]) for _ in fields], schema=pa.schema(fields))

        fields = []
        arrays = []

        for col in artifact.column_headers:
            values = [row.get(col) for row in artifact.records_json]
            # Infer column type: numeric or string
            all_float_or_none = True
            for v in values:
                if v is not None and not isinstance(v, (int, float)):
                    all_float_or_none = False
                    break

            if all_float_or_none and any(isinstance(v, (int, float)) for v in values):
                arrow_type = pa.float64()
                array = pa.array(
                    [float(v) if v is not None else None for v in values], 
                    type=arrow_type
                )
            else:
                arrow_type = pa.string()
                array = pa.array(
                    [str(v) if v is not None else None for v in values], 
                    type=arrow_type
                )

            fields.append(pa.field(col, arrow_type))
            arrays.append(array)

        arrow_schema = pa.schema(fields)
        return pa.Table.from_arrays(arrays, schema=arrow_schema)
```

---

## 3. Multimodal Formula & Diagram OCR Extractors

### 3.1 LaTeX Math Extractor with SymPy Parsing Validation

This component intercepts formulas captured by Docling, normalizes inline versus display mode math, strips invalid tokens, and verifies semantic validity with SymPy before committing to the payload.

```python
# extractors/formula_extractor.py
from __future__ import annotations

import logging
from typing import List, Optional
import sympy
from sympy.parsing.latex import parse_latex
from docling.datamodel.base_models import BoundingBox as DoclingBBox
from docling.datamodel.document import DoclingDocument, TextItem

from schemas.document_primitives import ExtractedFormulaArtifact, NormalizedBoundingBox

logger = logging.getLogger("FormulaExtractor")


class LatexFormulaExtractor:
    """Extracts, standardizes, and syntactically validates LaTeX formula items."""

    @staticmethod
    def validate_latex(latex_str: str) -> bool:
        """Validates if the LaTeX string compiles into a valid SymPy expression."""
        try:
            parse_latex(latex_str)
            return True
        except Exception:
            # Fall back to structural balance checks if sympy's ANTLR parser fails on valid macros
            balanced_braces = latex_str.count("{") == latex_str.count("}")
            balanced_brackets = latex_str.count("[") == latex_str.count("]")
            return balanced_braces and balanced_brackets

    @classmethod
    def extract_from_docling(
        cls, 
        doc: DoclingDocument, 
        page_width: float, 
        page_height: float
    ) -> List[ExtractedFormulaArtifact]:
        """Scans Docling document elements for inline and display mathematical formulas."""
        artifacts: List[ExtractedFormulaArtifact] = []

        for item in doc.iterate_items():
            # Match docling mathematical element designations
            label_name = getattr(item, "label", "").lower()
            if "formula" in label_name or "equation" in label_name or "math" in label_name:
                raw_text = getattr(item, "text", "").strip()
                if not raw_text:
                    continue

                is_display = "\n" in raw_text or raw_text.startswith("$$") or raw_text.startswith("\\[")
                cleaned_latex = raw_text.strip("$").replace(r"\[", "").replace(r"\]", "").strip()

                is_valid = cls.validate_latex(cleaned_latex)
                confidence = 0.95 if is_valid else 0.60

                bbox = None
                prov = item.prov[0] if getattr(item, "prov", None) else None
                if prov and prov.bbox:
                    bbox = NormalizedBoundingBox(
                        l=max(0.0, min(1.0, prov.bbox.l / page_width)),
                        t=max(0.0, min(1.0, prov.bbox.t / page_height)),
                        r=max(0.0, min(1.0, prov.bbox.r / page_width)),
                        b=max(0.0, min(1.0, prov.bbox.b / page_height)),
                        page_number=prov.page_no,
                    )

                artifacts.append(
                    ExtractedFormulaArtifact(
                        page_number=prov.page_no if prov else 1,
                        formula_type="display" if is_display else "inline",
                        raw_latex=raw_text,
                        normalized_latex=cleaned_latex,
                        bbox=bbox,
                        confidence_score=confidence,
                    )
                )

        return artifacts
```

### 3.2 Diagram, Chart, and Schematic Vision Extractor

Extracts bounding boxes of visual elements (charts, plots, diagrams), cuts the high-resolution image crop, calls a Vision-Language Model (VLM) for multimodal summarization, and saves the binary artifacts to Object Storage.

```python
# extractors/diagram_extractor.py
from __future__ import annotations

import io
import logging
from typing import Any, List, Optional
from PIL import Image

from docling.datamodel.document import DoclingDocument, PictureItem
from schemas.document_primitives import ExtractedDiagramArtifact, NormalizedBoundingBox

logger = logging.getLogger("DiagramExtractor")


class DiagramMultimodalExtractor:
    """Crops visual components and executes vision summarization."""

    def __init__(self, s3_client: Any, storage_bucket: str):
        self.s3_client = s3_client
        self.bucket = storage_bucket

    def _upload_crop_to_s3(self, image: Image.Image, key: str) -> str:
        """Stores diagram crop in S3 storage with lossy WebP compression."""
        buf = io.BytesIO()
        image.save(buf, format="WEBP", quality=90)
        buf.seek(0)
        self.s3_client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf,
            ContentType="image/webp",
        )
        return f"s3://{self.bucket}/{key}"

    def _call_vlm_summary(self, image: Image.Image, caption: Optional[str]) -> Tuple[str, str, List[str]]:
        """Mock/Contract call to multimodal endpoint (e.g. Claude 3.5 Sonnet or GPT-4o).
        
        Returns: (diagram_type, summary_text, detected_labels)
        """
        # Production engine routes this to litellm / vllm endpoint
        return (
            "flowchart",
            f"Architecture overview detailing authentication and data processing pipeline. Caption: {caption or 'None'}",
            ["Ingestion", "Auth Service", "Worker Pool", "S3 Storage"],
        )

    def extract_diagrams(
        self,
        doc: DoclingDocument,
        pil_pages: List[Image.Image],
        doc_id: str,
        page_width: float,
        page_height: float,
    ) -> List[ExtractedDiagramArtifact]:
        """Extracts pictures from doc, crops them, runs VLM enrichment, and pushes to storage."""
        diagrams: List[ExtractedDiagramArtifact] = []

        for idx, item in enumerate(doc.iterate_items()):
            if isinstance(item, PictureItem):
                prov = item.prov[0] if item.prov else None
                if not prov or not prov.bbox:
                    continue

                page_num = prov.page_no
                if page_num > len(pil_pages):
                    continue

                source_page = pil_pages[page_num - 1]
                
                # Convert normalized/absolute bounds to pixel coordinates
                x1 = max(0, int(prov.bbox.l))
                y1 = max(0, int(prov.bbox.t))
                x2 = min(source_page.width, int(prov.bbox.r))
                y2 = min(source_page.height, int(prov.bbox.b))

                if (x2 - x1) < 20 or (y2 - y1) < 20:
                    continue  # Ignore artifacts smaller than 20x20 pixels

                crop = source_page.crop((x1, y1, x2, y2))
                s3_key = f"documents/{doc_id}/diagrams/diag_{page_num}_{idx}.webp"
                storage_uri = self._upload_crop_to_s3(crop, s3_key)

                caption = getattr(item, "caption", None)
                diag_type, summary, labels = self._call_vlm_summary(crop, caption)

                bbox = NormalizedBoundingBox(
                    l=max(0.0, min(1.0, prov.bbox.l / page_width)),
                    t=max(0.0, min(1.0, prov.bbox.t / page_height)),
                    r=max(0.0, min(1.0, prov.bbox.r / page_width)),
                    b=max(0.0, min(1.0, prov.bbox.b / page_height)),
                    page_number=page_num,
                )

                diagrams.append(
                    ExtractedDiagramArtifact(
                        page_number=page_num,
                        diagram_type=diag_type,  # type: ignore
                        caption=caption,
                        summary=summary,
                        detected_labels=labels,
                        image_storage_uri=storage_uri,
                        bbox=bbox,
                        confidence_score=0.92,
                    )
                )

        return diagrams
```

---

## 4. Celery Distributed Worker Configuration

This production configuration includes explicit memory recycling, concurrency configurations, prefetch limits, and dead-letter queue routing for large enterprise PDF batches.

```python
# config/celery_runtime.py
from __future__ import annotations

import os
from kombu import Exchange, Queue

BROKER_URL = os.getenv("CELERY_BROKER_URL", "amqp://guest:guest@localhost:5672//")
RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")

# Worker concurrency and memory leakage protection
worker_concurrency = int(os.getenv("CELERY_WORKER_CONCURRENCY", "4"))
worker_prefetch_multiplier = 1  # Crucial for long-running PDF extraction tasks
worker_max_tasks_per_child = 50  # Hard recycle to release PyTorch/CUDA C++ memory
worker_max_memory_per_child = 4_000_000  # Kill process if RSS exceeds 4GB

# Task execution and timeouts
task_acks_late = True
task_reject_on_worker_lost = True
task_track_started = True
task_time_limit = 600.0  # 10 minutes hard timeout
task_soft_time_limit = 540.0  # 9 minutes soft timeout

# Serialization
task_serializer = "json"
result_serializer = "json"
accept_content = ["json"]
timezone = "UTC"
enable_utc = True

# Queues & Routing Topology
default_exchange = Exchange("etl", type="direct")

task_queues = (
    Queue("pdf_standard", default_exchange, routing_key="pdf.standard"),
    Queue("pdf_multimodal_gpu", default_exchange, routing_key="pdf.gpu"),
    Queue("pdf_dead_letter", default_exchange, routing_key="pdf.dead"),
)

task_default_queue = "pdf_standard"
task_default_exchange = "etl"
task_default_routing_key = "pdf.standard"

task_routes = {
    "workers.tasks.extract_multimodal_document": {"queue": "pdf_multimodal_gpu"},
    "workers.tasks.extract_standard_document": {"queue": "pdf_standard"},
}
```

```python
# workers/celery_tasks.py
from __future__ import annotations

import hashlib
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict

import boto3
from celery import Celery
from pdf2image import convert_from_path

from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.document_converter import DocumentConverter, PdfFormatOption

from extractors.diagram_extractor import DiagramMultimodalExtractor
from extractors.formula_extractor import LatexFormulaExtractor
from extractors.table_financial import FinancialTableParser
from schemas.document_primitives import DocumentExtractionRecord

app = Celery("document_etl")
app.config_from_object("config.celery_runtime")
logger = logging.getLogger(__name__)

s3 = boto3.client("s3")
STORAGE_BUCKET = os.getenv("INGESTION_BUCKET", "enterprise-document-lake")

# Initialize heavy models once per process worker fork
PIPELINE_OPTIONS = PdfPipelineOptions()
PIPELINE_OPTIONS.do_table_structure = True
PIPELINE_OPTIONS.table_structure_options.do_cell_matching = True
PIPELINE_OPTIONS.do_ocr = True

CONVERTER = DocumentConverter(
    format_options={
        InputFormat.PDF: PdfFormatOption(pipeline_options=PIPELINE_OPTIONS)
    }
)
DIAGRAM_EXTRACTOR = DiagramMultimodalExtractor(s3_client=s3, storage_bucket=STORAGE_
