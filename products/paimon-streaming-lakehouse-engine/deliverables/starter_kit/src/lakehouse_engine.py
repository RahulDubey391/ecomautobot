import time
import logging
from typing import List, Dict, Any
import boto3
from botocore.client import Config
from trino.dbapi import connect
from rich.console import Console
from rich.table import Table

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("LakehouseEngine")
console = Console()

S3_ENDPOINT = "http://localhost:9000"
S3_KEY = "admin"
S3_SECRET = "adminpassword"
BUCKET_NAME = "lakehouse"

TRINO_HOST = "localhost"
TRINO_PORT = 8080
TRINO_USER = "lakehouse_admin"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_KEY,
        aws_secret_access_key=S3_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_storage_ready():
    """Validates MinIO connectivity and verifies lakehouse root bucket."""
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
        logger.info("MinIO storage bucket '%s' verified.", BUCKET_NAME)
    except Exception as e:
        logger.warning("Bucket check failed (%s). Creating '%s'...", e, BUCKET_NAME)
        s3.create_bucket(Bucket=BUCKET_NAME)
        logger.info("Bucket '%s' created successfully.", BUCKET_NAME)


def execute_trino_query(sql: str) -> List[tuple]:
    """Runs an analytical query via Trino against Paimon connector."""
    conn = connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog="paimon",
        schema="ecomm_lakehouse",
    )
    cursor = conn.cursor()
    cursor.execute(sql)
    return cursor.fetchall()


def inspect_paimon_metadata():
    """Inspects Paimon manifest files and LSM levels on MinIO storage."""
    s3 = get_s3_client()
    prefix = "paimon/ecomm_lakehouse.db/"
    response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix)
    
    table = Table(title="Paimon Storage Layout (LSM Manifests & Data Files)")
    table.add_column("Key", style="cyan")
    table.add_column("Size (Bytes)", justify="right", style="magenta")
    table.add_column("Last Modified", style="green")

    if "Contents" in response:
        for item in response["Contents"]:
            table.add_row(item["Key"], str(item["Size"]), str(item["LastModified"]))
    else:
        table.add_row("No files committed yet", "0", "-")
    
    console.print(table)


def demonstrate_lsm_upsert_simulation():
    """Simulates stream processing CDC row generation."""
    console.rule("[bold blue]Step 1: CDC Mutation Generation")
    events: List[Dict[str, Any]] = [
        {"order_id": 1001, "customer_id": 501, "order_status": "PENDING", "total_amount": 149.50, "seq": 1},
        {"order_id": 1002, "customer_id": 502, "order_status": "PENDING", "total_amount": 89.00, "seq": 1},
        # Upsert: order 1001 transitions to PAID
        {"order_id": 1001, "customer_id": 501, "order_status": "PAID", "total_amount": 149.50, "seq": 2},
        # Upsert: order 1002 transitions to SHIPPED
        {"order_id": 1002, "customer_id": 502, "order_status": "SHIPPED", "total_amount": 89.00, "seq": 2},
    ]

    logger.info("Generated %d stream mutations (Insert + Update).", len(events))
    for event in events:
        logger.info("CDC Event -> ID: %s | Status: %s | Seq: %s", event["order_id"], event["order_status"], event["seq"])


def main():
    console.print("[bold green]=== Apache Paimon Streaming Lakehouse Engine ===[/bold green]")
    ensure_storage_ready()
    demonstrate_lsm_upsert_simulation()
    inspect_paimon_metadata()

    logger.info("To execute live Flink SQL submission, see instructions in README.md")


if __name__ == "__main__":
    main()
