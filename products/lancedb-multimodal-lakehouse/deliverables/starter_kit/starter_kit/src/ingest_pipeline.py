import os
import numpy as np
import pyarrow as pa
import lancedb
from dotenv import load_dotenv

load_dotenv()

ENDPOINT = os.getenv("AWS_ENDPOINT", "http://127.0.0.1:9000")
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
REGION = os.getenv("AWS_REGION", "us-east-1")
BUCKET_URI = os.getenv("LANCE_BUCKET_URI", "s3://multimodal-lakehouse/data/catalog")

VECTOR_DIM = 128

def get_db_connection():
    # Connect to LanceDB backed by MinIO S3 object store
    storage_options = {
        "aws_endpoint": ENDPOINT,
        "aws_access_key_id": ACCESS_KEY,
        "aws_secret_access_key": SECRET_KEY,
        "aws_region": REGION,
        "allow_http": "true",
    }
    return lancedb.connect(BUCKET_URI, storage_options=storage_options)

def generate_sample_data(num_samples: int = 1000):
    np.random.seed(42)
    embeddings = np.random.randn(num_samples, VECTOR_DIM).astype(np.float32)
    # Normalize for cosine similarity simulation
    embeddings = embeddings / np.linalg.norm(embeddings, axis=1, keepdims=True)

    categories = ["electronics", "apparel", "home", "industrial"]
    modalities = ["image_and_text", "image_only", "text_only"]

    schema = pa.schema([
        pa.field("item_id", pa.string()),
        pa.field("title", pa.string()),
        pa.field("category", pa.string()),
        pa.field("modality", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("vector", pa.list_(pa.float32(), VECTOR_DIM))
    ])

    records = []
    for idx in range(num_samples):
        records.append({
            "item_id": f"itm_{idx:05d}",
            "title": f"Multimodal Lakehouse Asset #{idx}",
            "category": categories[idx % len(categories)],
            "modality": modalities[idx % len(modalities)],
            "price": round(float(10.0 + (idx % 150) * 1.75), 2),
            "vector": embeddings[idx].tolist()
        })

    return pa.Table.from_pylist(records, schema=schema)

def main():
    print(f"[*] Connecting to Lance Lakehouse at: {BUCKET_URI}")
    db = get_db_connection()

    table_name = "product_multimodal_catalog"
    arrow_table = generate_sample_data(num_samples=1200)

    print(f"[*] Ingesting {len(arrow_table)} records into Lance table '{table_name}'...")
    table = db.create_table(table_name, arrow_table, mode="overwrite")
    print(f"[✓] Table '{table_name}' successfully created in S3.")

    print("[*] Building IVF-PQ Vector Index for sub-millisecond retrieval...")
    table.create_index(
        metric="cosine",
        vector_column_name="vector",
        num_partitions=16,
        num_sub_vectors=8,
        replace=True
    )
    print("[✓] IVF-PQ Index built and persisted to S3 storage.")

if __name__ == "__main__":
    main()
