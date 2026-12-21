import os
import sys
import json
import requests
from dotenv import load_dotenv
import pyarrow as pa
from deltalake import write_deltalake

load_dotenv()

UC_SERVER_URL = os.getenv("UC_SERVER_URL", "http://localhost:8080/api/2.1/unity-catalog").rstrip("/")
CATALOG_NAME = os.getenv("CATALOG_NAME", "production_lake")
SCHEMA_NAME = os.getenv("SCHEMA_NAME", "finance")
TABLE_NAME = os.getenv("TABLE_NAME", "transactions")
S3_BUCKET = os.getenv("S3_BUCKET_NAME", "lakehouse")
S3_ENDPOINT = os.getenv("AWS_S3_ENDPOINT", "http://localhost:9000")
AWS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "admin")
AWS_SECRET = os.getenv("AWS_SECRET_ACCESS_KEY", "password123")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")


def uc_request(method: str, endpoint: str, data: dict = None):
    url = f"{UC_SERVER_URL}/{endpoint.lstrip('/')}"
    headers = {"Content-Type": "application/json"}
    resp = requests.request(method, url, headers=headers, json=data)
    if resp.status_code not in [200, 201, 409]:
        print(f"[ERROR] HTTP {resp.status_code} on {url}: {resp.text}")
        resp.raise_for_status()
    return resp.json() if resp.text else {}


def bootstrap_catalog():
    print("[*] 1. Bootstrapping Catalog in Unity Catalog OSS...")
    try:
        uc_request("POST", "/catalogs", {
            "name": CATALOG_NAME,
            "comment": "Production governed lakehouse catalog"
        })
        print(f"    [+] Catalog '{CATALOG_NAME}' created or already exists.")
    except Exception as e:
        print(f"    [!] Catalog init note: {e}")

    print("[*] 2. Bootstrapping Schema in Unity Catalog OSS...")
    try:
        uc_request("POST", "/schemas", {
            "name": SCHEMA_NAME,
            "catalog_name": CATALOG_NAME,
            "comment": "Financial transactions and auditing schema"
        })
        print(f"    [+] Schema '{CATALOG_NAME}.{SCHEMA_NAME}' ready.")
    except Exception as e:
        print(f"    [!] Schema init note: {e}")


def seed_delta_lake_storage():
    print("[*] 3. Seeding Delta Lake table into MinIO storage...")
    table_path = f"s3://{S3_BUCKET}/{SCHEMA_NAME}/{TABLE_NAME}"
    
    data = pa.table({
        "transaction_id": ["TX-1001", "TX-1002", "TX-1003", "TX-1004", "TX-1005"],
        "customer_id": ["C-901", "C-902", "C-903", "C-904", "C-905"],
        "region": ["US", "EU", "US", "APAC", "EU"],
        "amount": [12500.50, 430.00, 98200.00, 1540.20, 3100.00],
        "status": ["APPROVED", "APPROVED", "FLAGGED", "APPROVED", "SETTLED"]
    })

    storage_options = {
        "AWS_ACCESS_KEY_ID": AWS_KEY,
        "AWS_SECRET_ACCESS_KEY": AWS_SECRET,
        "AWS_ENDPOINT_URL": S3_ENDPOINT,
        "AWS_REGION": AWS_REGION,
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true"
    }

    write_deltalake(
        table_path,
        data,
        mode="overwrite",
        storage_options=storage_options
    )
    print(f"    [+] Delta Lake data written to {table_path}")
    return table_path


def register_table_in_uc(storage_location: str):
    print("[*] 4. Registering Delta Table metadata in Unity Catalog...")
    payload = {
        "name": TABLE_NAME,
        "catalog_name": CATALOG_NAME,
        "schema_name": SCHEMA_NAME,
        "table_type": "EXTERNAL",
        "data_source_format": "DELTA",
        "storage_location": storage_location,
        "columns": [
            {"name": "transaction_id", "type_name": "STRING", "type_text": "string", "type_json": "{\"type\":\"string\"}", "position": 0, "nullable": False},
            {"name": "customer_id", "type_name": "STRING", "type_text": "string", "type_json": "{\"type\":\"string\"}", "position": 1, "nullable": False},
            {"name": "region", "type_name": "STRING", "type_text": "string", "type_json": "{\"type\":\"string\"}", "position": 2, "nullable": False},
            {"name": "amount", "type_name": "DOUBLE", "type_text": "double", "type_json": "{\"type\":\"double\"}", "position": 3, "nullable": False},
            {"name": "status", "type_name": "STRING", "type_text": "string", "type_json": "{\"type\":\"string\"}", "position": 4, "nullable": False}
        ],
        "comment": "Multi-engine accessible transactional log"
    }

    try:
        res = uc_request("POST", "/tables", payload)
        print(f"    [+] Table registered in UC: {CATALOG_NAME}.{SCHEMA_NAME}.{TABLE_NAME}")
    except Exception as e:
        print(f"    [!] Registration note: {e}")


if __name__ == "__main__":
    try:
        bootstrap_catalog()
        loc = seed_delta_lake_storage()
        register_table_in_uc(loc)
        print("\n[SUCCESS] Lakehouse catalog initialization complete.")
    except Exception as exc:
        print(f"[FAILURE] {exc}", file=sys.stderr)
        sys.exit(1)
