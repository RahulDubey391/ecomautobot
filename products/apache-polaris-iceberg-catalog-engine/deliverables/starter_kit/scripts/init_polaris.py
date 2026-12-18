import os
import sys
import requests
import boto3
from botocore.client import Config
from dotenv import load_dotenv
from rich.console import Console

load_dotenv()
console = Console()

POLARIS_BASE_URL = os.getenv("POLARIS_BASE_URL", "http://localhost:8181")
POLARIS_CLIENT_ID = os.getenv("POLARIS_CLIENT_ID", "polaris_root")
POLARIS_CLIENT_SECRET = os.getenv("POLARIS_CLIENT_SECRET", "secret123")
CATALOG_NAME = os.getenv("POLARIS_CATALOG_NAME", "prod_lakehouse")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "password123")
S3_BUCKET = os.getenv("S3_BUCKET_NAME", "warehouse")

def ensure_s3_bucket():
    console.log(f"[bold cyan]1. Ensuring S3 bucket '{S3_BUCKET}' exists in MinIO...[/bold cyan]")
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if S3_BUCKET not in buckets:
        s3.create_bucket(Bucket=S3_BUCKET)
        console.log(f"[green]Created bucket: {S3_BUCKET}[/green]")
    else:
        console.log(f"[yellow]Bucket '{S3_BUCKET}' already exists.[/yellow]")

def get_admin_token() -> str:
    console.log("[bold cyan]2. Authenticating with Polaris OAuth service...[/bold cyan]")
    token_url = f"{POLARIS_BASE_URL}/api/catalog/v1/oauth/tokens"
    payload = {
        "grant_type": "client_credentials",
        "client_id": POLARIS_CLIENT_ID,
        "client_secret": POLARIS_CLIENT_SECRET,
        "scope": "PRINCIPAL_ROLE:ALL",
    }
    response = requests.post(token_url, data=payload, headers={"Content-Type": "application/x-www-form-urlencoded"})
    if response.status_code != 200:
        console.log(f"[red]OAuth failed ({response.status_code}): {response.text}[/red]")
        sys.exit(1)
    token = response.json()["access_token"]
    console.log("[green]OAuth token successfully retrieved.[/green]")
    return token

def create_or_verify_catalog(token: str):
    console.log(f"[bold cyan]3. Provisioning Catalog '{CATALOG_NAME}' in Polaris...[/bold cyan]")
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    url = f"{POLARIS_BASE_URL}/api/management/v1/catalogs"

    # Check if catalog exists
    check_res = requests.get(f"{url}/{CATALOG_NAME}", headers=headers)
    if check_res.status_code == 200:
        console.log(f"[yellow]Catalog '{CATALOG_NAME}' already exists.[/yellow]")
        return

    catalog_payload = {
        "catalog": {
            "name": CATALOG_NAME,
            "type": "INTERNAL",
            "readOnly": False,
            "properties": {
                "default-base-location": f"s3://{S3_BUCKET}/{CATALOG_NAME}"
            },
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [f"s3://{S3_BUCKET}/*"],
            },
        }
    }
    create_res = requests.post(url, json=catalog_payload, headers=headers)
    if create_res.status_code in (200, 201):
        console.log(f"[green]Successfully registered catalog '{CATALOG_NAME}'.[/green]")
    else:
        console.log(f"[red]Failed to create catalog ({create_res.status_code}): {create_res.text}[/red]")
        sys.exit(1)

if __name__ == "__main__":
    console.rule("[bold blue]Polaris Lakehouse Bootstrapper[/bold blue]")
    ensure_s3_bucket()
    token = get_admin_token()
    create_or_verify_catalog(token)
    console.rule("[bold green]Catalog Provisioning Complete[/bold green]")
