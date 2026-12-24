import argparse
import sys
from pathlib import Path
from typing import List
import yaml
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from rich.console import Console
from rich.table import Table as RichTable

from src.extractor import MultimodalExtractor, DocumentMetadata, ExtractedChunk, ExtractedTable
from src.generator import generate_all_samples

console = Console()

DOCS_SCHEMA = pa.schema([
    ("doc_id", pa.string()),
    ("doc_name", pa.string()),
    ("doc_type", pa.string()),
    ("file_path", pa.string()),
    ("file_size_bytes", pa.int64()),
    ("page_count", pa.int32()),
    ("status", pa.string()),
    ("created_at", pa.string()),
])

CHUNKS_SCHEMA = pa.schema([
    ("chunk_id", pa.string()),
    ("doc_id", pa.string()),
    ("doc_name", pa.string()),
    ("doc_type", pa.string()),
    ("page_number", pa.int32()),
    ("chunk_index", pa.int32()),
    ("text", pa.string()),
    ("token_estimate", pa.int32()),
    ("created_at", pa.string()),
])

TABLES_SCHEMA = pa.schema([
    ("table_id", pa.string()),
    ("doc_id", pa.string()),
    ("doc_name", pa.string()),
    ("doc_type", pa.string()),
    ("page_number", pa.int32()),
    ("table_index", pa.int32()),
    ("headers", pa.list_(pa.string())),
    ("rows_json", pa.string()),
    ("row_count", pa.int32()),
    ("created_at", pa.string()),
])

def write_lakehouse_table(data_dicts: List[dict], schema: pa.Schema, target_path: Path, partition_cols: List[str] = None):
    target_path.mkdir(parents=True, exist_ok=True)
    if not data_dicts:
        return
    table = pa.Table.from_pylist(data_dicts, schema=schema)
    pq.write_to_dataset(
        table,
        root_path=str(target_path),
        partition_cols=partition_cols,
        compression="SNAPPY",
        use_dictionary=True
    )

def verify_with_duckdb(lakehouse_path: Path):
    console.print("\n[bold cyan]=== Lakehouse Analytical Verification (DuckDB) ===[/bold cyan]")
    con = duckdb.connect(database=":memory:")
    
    docs_path = lakehouse_path / "documents" / "**" / "*.parquet"
    chunks_path = lakehouse_path / "text_chunks" / "**" / "*.parquet"
    tables_path = lakehouse_path / "extracted_tables" / "**" / "*.parquet"
    
    # Register views
    con.execute(f"CREATE VIEW v_docs AS SELECT * FROM read_parquet('{docs_path}')")
    con.execute(f"CREATE VIEW v_chunks AS SELECT * FROM read_parquet('{chunks_path}')")
    con.execute(f"CREATE VIEW v_tables AS SELECT * FROM read_parquet('{tables_path}')")

    # Analytical Join
    query = """
    SELECT 
        d.doc_name,
        d.doc_type,
        d.page_count,
        COUNT(DISTINCT c.chunk_id) AS chunk_count,
        COUNT(DISTINCT t.table_id) AS table_count,
        SUM(t.row_count) AS total_table_rows
    FROM v_docs d
    LEFT JOIN v_chunks c ON d.doc_id = c.doc_id
    LEFT JOIN v_tables t ON d.doc_id = t.doc_id
    GROUP BY d.doc_name, d.doc_type, d.page_count
    ORDER BY d.doc_name;
    """
    df = con.execute(query).df()
    
    rich_table = RichTable(title="Lakehouse Aggregated Metrics")
    for col in df.columns:
        rich_table.add_column(col, style="magenta" if "count" in col else "green")
        
    for _, row in df.iterrows():
        rich_table.add_row(*[str(val) for val in row])
        
    console.print(rich_table)

def run_pipeline(config_path: str):
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    input_dir = Path(cfg["paths"]["input_dir"])
    lakehouse_dir = Path(cfg["paths"]["output_lakehouse_dir"])

    # Generate test files if empty
    if not input_dir.exists() or not list(input_dir.glob("*.pdf")):
        console.print("[yellow]Input directory missing or empty. Generating sample PDFs...[/yellow]")
        generate_all_samples(str(input_dir))

    pdf_files = list(input_dir.glob("*.pdf"))
    console.print(f"[bold green]Found {len(pdf_files)} PDF documents to process in {input_dir}[/bold green]")

    extractor = MultimodalExtractor(cfg["parser"])
    
    all_docs: List[dict] = []
    all_chunks: List[dict] = []
    all_tables: List[dict] = []

    for pdf_path in pdf_files:
        console.print(f"Processing [bold]{pdf_path.name}[/bold]...")
        doc_meta, chunks, tables = extractor.process_document(pdf_path)
        all_docs.append(doc_meta.model_dump())
        all_chunks.extend([c.model_dump() for c in chunks])
        all_tables.extend([t.model_dump() for t in tables])

    # Write to Lakehouse Parquet partitions
    console.print("\n[bold blue]Landing datasets to Parquet Lakehouse partitions...[/bold blue]")
    write_lakehouse_table(all_docs, DOCS_SCHEMA, lakehouse_dir / "documents")
    write_lakehouse_table(
        all_chunks, 
        CHUNKS_SCHEMA, 
        lakehouse_dir / "text_chunks", 
        partition_cols=cfg["lakehouse"]["partition_columns"]["text_chunks"]
    )
    write_lakehouse_table(
        all_tables, 
        TABLES_SCHEMA, 
        lakehouse_dir / "extracted_tables", 
        partition_cols=cfg["lakehouse"]["partition_columns"]["extracted_tables"]
    )

    console.print(f"[bold green]Successfully written to {lakehouse_dir}[/bold green]")
    
    # Run verification SQL
    verify_with_duckdb(lakehouse_dir)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Docling Multimodal Document ETL")
    parser.add_argument("--config", default="config/pipeline_config.yaml", help="Path to config YAML")
    args = parser.parse_args()
    run_pipeline(args.config)
