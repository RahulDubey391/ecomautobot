import os
import lancedb
from dotenv import load_dotenv

load_dotenv()

ENDPOINT = os.getenv("AWS_ENDPOINT", "http://127.0.0.1:9000")
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
REGION = os.getenv("AWS_REGION", "us-east-1")
BUCKET_URI = os.getenv("LANCE_BUCKET_URI", "s3://multimodal-lakehouse/data/catalog")

def main():
    storage_options = {
        "aws_endpoint": ENDPOINT,
        "aws_access_key_id": ACCESS_KEY,
        "aws_secret_access_key": SECRET_KEY,
        "aws_region": REGION,
        "allow_http": "true",
    }
    
    print(f"[*] Connecting to Lance Lakehouse at: {BUCKET_URI}")
    db = lancedb.connect(BUCKET_URI, storage_options=storage_options)
    table_name = "product_multimodal_catalog"
    table = db.open_table(table_name)

    # Inspect current schema and row counts
    count = table.count_rows()
    print(f"[✓] Table '{table_name}' currently holds {count} rows.")
    
    lance_ds = table.to_lance()
    versions = lance_ds.versions()
    print(f"[✓] Dataset Version History: Latest Version = {lance_ds.version}")
    for v in versions[-3:]:
        print(f"    - Version {v['version']} created at {v['timestamp']}")

    print("[*] Running fragment compaction and cleanup...")
    table.compact_files()
    table.cleanup_old_versions()
    print("[✓] Compaction complete: Small fragments merged and obsolete manifests cleared.")

if __name__ == "__main__":
    main()
