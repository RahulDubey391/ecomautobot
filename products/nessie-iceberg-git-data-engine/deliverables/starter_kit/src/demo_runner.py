"""Executable Demonstration of Nessie & Iceberg Git-for-Data Patterns."""

import os
import sys
import pyarrow as pa
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, StringType, DoubleType, NestedField
from pyiceberg.exceptions import NoSuchTableError
from nessie_manager import NessieBranchManager

load_dotenv()
console = Console()

S3_ENDPOINT = os.getenv("AWS_S3_ENDPOINT", "http://localhost:9000")
S3_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
S3_SECRET = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
NESSIE_ICEBERG = os.getenv("NESSIE_ICEBERG_BASE_URI", "http://localhost:19120/iceberg")

def get_iceberg_catalog(branch: str = "main"):
    uri = f"{NESSIE_ICEBERG}/{branch}"
    return load_catalog(
        f"nessie_{branch}",
        **{
            "type": "rest",
            "uri": uri,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_KEY,
            "s3.secret-access-key": S3_SECRET,
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        }
    )

def display_dataset(title: str, arrow_table: pa.Table):
    tbl = Table(title=title)
    for col in arrow_table.column_names:
        tbl.add_column(col)
    for row in arrow_table.to_pylist():
        tbl.add_row(*[str(row[c]) for c in arrow_table.column_names])
    console.print(tbl)

def main():
    console.rule("[bold blue]Production Project Nessie & Iceberg Engine Demo[/bold blue]")
    nessie = NessieBranchManager()
    
    # 1. Base Setup on Main
    console.print("\n[bold green][1/4] Initializing Baseline Table on 'main' branch...[/bold green]")
    main_catalog = get_iceberg_catalog("main")
    table_id = ("ecommerce", "orders")
    
    schema = Schema(
        NestedField(field_id=1, name="order_id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="customer_id", field_type=StringType(), required=True),
        NestedField(field_id=3, name="amount", field_type=DoubleType(), required=True),
        NestedField(field_id=4, name="status", field_type=StringType(), required=True),
    )
    
    try:
        orders_table = main_catalog.load_table(table_id)
        main_catalog.drop_table(table_id)
    except NoSuchTableError:
        pass
        
    orders_table = main_catalog.create_table(identifier=table_id, schema=schema)
    
    initial_data = pa.Table.from_pydict({
        "order_id": [1001, 1002, 1003],
        "customer_id": ["cust_alpha", "cust_beta", "cust_gamma"],
        "amount": [120.50, 45.00, 310.20],
        "status": ["COMPLETED", "COMPLETED", "PENDING"]
    })
    orders_table.append(initial_data)
    display_dataset("Main Branch - Baseline Orders", orders_table.scan().to_arrow())

    # 2. Zero-Copy Isolation Branch
    console.print("\n[bold green][2/4] Creating Zero-Copy Sandbox Branch 'sandbox/analytics-exp'...[/bold green]")
    nessie.create_branch("sandbox/analytics-exp", source_ref="main")
    sandbox_catalog = get_iceberg_catalog("sandbox/analytics-exp")
    sandbox_orders = sandbox_catalog.load_table(table_id)
    
    exp_data = pa.Table.from_pydict({
        "order_id": [9999],
        "customer_id": ["cust_synthetic"],
        "amount": [9999.00],
        "status": ["EXPERIMENTAL"]
    })
    sandbox_orders.append(exp_data)
    
    display_dataset("Sandbox Branch Data (Isolated Mutation)", sandbox_orders.scan().to_arrow())
    display_dataset("Main Branch Data (Untouched/Unaffected)", main_catalog.load_table(table_id).scan().to_arrow())

    # 3. Write-Audit-Publish (WAP) Pipeline
    console.print("\n[bold green][3/4] Executing Write-Audit-Publish (WAP) Pattern...[/bold green]")
    wap_branch = "etl/wap-batch-202504"
    nessie.create_branch(wap_branch, source_ref="main")
    wap_catalog = get_iceberg_catalog(wap_branch)
    wap_orders = wap_catalog.load_table(table_id)
    
    # WRITE step
    batch_data = pa.Table.from_pydict({
        "order_id": [1004, 1005],
        "customer_id": ["cust_delta", "cust_epsilon"],
        "amount": [89.90, 240.00],
        "status": ["COMPLETED", "COMPLETED"]
    })
    wap_orders.append(batch_data)
    console.print("[cyan]WAP Write Step: Staged batch data in dedicated branch.[/cyan]")

    # AUDIT step (Data Quality Checks)
    console.print("[cyan]WAP Audit Step: Executing data quality gate checks...[/cyan]")
    staged_arrow = wap_orders.scan().to_arrow()
    amounts = staged_arrow["amount"].to_pylist()
    statuses = staged_arrow["status"].to_pylist()
    
    audit_passed = True
    if any(a <= 0.0 for a in amounts):
        audit_passed = False
        console.print("[red]Audit Failed: Non-positive amount detected.[/red]")
    if not all(s in ["COMPLETED", "PENDING", "CANCELLED"] for s in statuses):
        audit_passed = False
        console.print("[red]Audit Failed: Invalid order status detected.[/red]")
        
    if audit_passed:
        console.print("[green]Audit Succeeded: All business rules & invariants valid![/green]")
        # PUBLISH step
        console.print("[cyan]WAP Publish Step: Merging audited branch into main...[/cyan]")
        nessie.merge_branch(source_branch=wap_branch, target_branch="main")
        console.print("[bold green]Merge completed successfully via fast-forward reference update![/bold green]")
    else:
        console.print("[bold red]Publish aborted due to audit failure.[/bold red]")
        sys.exit(1)

    # 4. Final State Verification
    console.print("\n[bold green][4/4] Validating Production Lakehouse State on 'main'...[/bold green]")
    final_main_table = get_iceberg_catalog("main").load_table(table_id)
    display_dataset("Final Production Table on Main", final_main_table.scan().to_arrow())
    
    # Cleanup ephemeral WAP branch
    nessie.delete_branch(wap_branch)
    console.print(f"Ephemeral branch '{wap_branch}' pruned successfully.")

if __name__ == "__main__":
    main()
