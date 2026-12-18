import os
from datetime import datetime
import duckdb
import pyarrow as pa
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (DoubleType, LongType, NestedField, StringType,
                             TimestampType)
from rich.console import Console
from rich.table import Table

load_dotenv()
console = Console()

POLARIS_BASE_URL = os.getenv("POLARIS_BASE_URL", "http://localhost:8181")
POLARIS_CATALOG_NAME = os.getenv("POLARIS_CATALOG_NAME", "prod_lakehouse")
POLARIS_CLIENT_ID = os.getenv("POLARIS_CLIENT_ID", "polaris_root")
POLARIS_CLIENT_SECRET = os.getenv("POLARIS_CLIENT_SECRET", "secret123")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "password123")

def get_iceberg_catalog():
    return load_catalog(
        "polaris",
        **{
            "type": "rest",
            "uri": f"{POLARIS_BASE_URL}/api/catalog",
            "credential": f"{POLARIS_CLIENT_ID}:{POLARIS_CLIENT_SECRET}",
            "warehouse": POLARIS_CATALOG_NAME,
            "scope": "PRINCIPAL_ROLE:ALL",
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        },
    )

def main():
    console.rule("[bold blue]Iceberg & Polaris Zero-Lockin Pipeline[/bold blue]")
    catalog = get_iceberg_catalog()

    # 1. Namespace management
    namespace = "telemetry"
    existing_namespaces = [ns[0] for ns in catalog.list_namespaces()]
    if namespace not in existing_namespaces:
        console.log(f"Creating namespace: [cyan]{namespace}[/cyan]")
        catalog.create_namespace(namespace)
    else:
        console.log(f"Namespace [cyan]{namespace}[/cyan] verified.")

    # 2. Schema and Table Creation
    table_identifier = f"{namespace}.device_metrics"
    schema = Schema(
        NestedField(field_id=1, name="device_id", field_type=StringType(), required=True),
        NestedField(field_id=2, name="timestamp", field_type=TimestampType(), required=True),
        NestedField(field_id=3, name="cpu_load", field_type=DoubleType(), required=True),
        NestedField(field_id=4, name="memory_mb", field_type=LongType(), required=True),
        NestedField(field_id=5, name="status", field_type=StringType(), required=True),
    )

    if catalog.table_exists(table_identifier):
        console.log(f"Loading existing table: [cyan]{table_identifier}[/cyan]")
        table = catalog.load_table(table_identifier)
    else:
        console.log(f"Creating new partitioned Iceberg table: [cyan]{table_identifier}[/cyan]")
        table = catalog.create_table(identifier=table_identifier, schema=schema)

    # 3. Write data via PyArrow into Iceberg
    now = datetime.utcnow()
    arrow_data = pa.Table.from_pydict(
        {
            "device_id": ["edge-001", "edge-002", "edge-003", "edge-001"],
            "timestamp": [now, now, now, now],
            "cpu_load": [72.4, 45.1, 88.9, 78.0],
            "memory_mb": [4096, 2048, 8192, 4096],
            "status": ["HEALTHY", "HEALTHY", "CRITICAL", "WARNING"],
        }
    )
    console.log("Appending PyArrow dataset commit to Polaris Catalog...")
    table.append(arrow_data)

    # 4. Display Metadata and Snapshots
    current_snapshot = table.current_snapshot()
    console.log(f"Current Snapshot ID: [magenta]{current_snapshot.snapshot_id if current_snapshot else 'N/A'}[/magenta]")
    console.log(f"Metadata File Location: [dim]{table.metadata_location}[/dim]")

    # 5. Query using DuckDB (Zero-Copy Interoperability Verification)
    console.rule("[bold green]DuckDB Zero-Copy Analytics Verification[/bold green]")
    # Scan PyIceberg table directly to Arrow for high-speed DuckDB relational execution
    arrow_scan = table.scan().to_arrow()
    con = duckdb.connect(database=":memory:")
    con.register("iceberg_metrics", arrow_scan)

    query = """
        SELECT
            status,
            COUNT(*) as record_count,
            ROUND(AVG(cpu_load), 2) as avg_cpu_load,
            MAX(memory_mb) as max_memory_mb
        FROM iceberg_metrics
        GROUP BY status
        ORDER BY record_count DESC;
    """
    df_result = con.execute(query).df()

    rich_table = Table(title="Polaris-governed Table Query via DuckDB")
    for col in df_result.columns:
        rich_table.add_column(col, style="cyan")
    for _, row in df_result.iterrows():
        rich_table.add_row(*[str(val) for val in row.values])

    console.print(rich_table)

if __name__ == "__main__":
    main()
