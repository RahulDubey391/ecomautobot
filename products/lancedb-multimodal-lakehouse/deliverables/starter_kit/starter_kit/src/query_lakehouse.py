import os
import numpy as np
import lancedb
from dotenv import load_dotenv

load_dotenv()

ENDPOINT = os.getenv("AWS_ENDPOINT", "http://127.0.0.1:9000")
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
REGION = os.getenv("AWS_REGION", "us-east-1")
BUCKET_URI = os.getenv("LANCE_BUCKET_URI", "s3://multimodal-lakehouse/data/catalog")

VECTOR_DIM = 128

def main():
    storage_options = {
        "aws_endpoint": ENDPOINT,
        "aws_access_key_id": ACCESS_KEY,
        "aws_secret_access_key": SECRET_KEY,
        "aws_region": REGION,
        "allow_http": "true",
    }
    
    print(f"[*] Connecting to Lance Lakehouse: {BUCKET_URI}")
    db = lancedb.connect(BUCKET_URI, storage_options=storage_options)
    table = db.open_table("product_multimodal_catalog")

    # Generate a deterministic synthetic query vector representing multimodal input
    np.random.seed(1337)
    query_vector = np.random.randn(VECTOR_DIM).astype(np.float32)
    query_vector = query_vector / np.linalg.norm(query_vector)

    print("[*] Executing Hybrid Query: Vector Search + Scalar Pushdown Filter...")
    print("    Filter: category = 'electronics' AND price < 150.0")
    
    results = (
        table.search(query_vector.tolist())
        .metric("cosine")
        .where("category = 'electronics' AND price < 150.0")
        .limit(5)
        .to_arrow()
    )

    pylist = results.to_pylist()
    print(f"\n[✓] Retrieved {len(pylist)} matches from S3-backed Lance dataset:")
    for rank, row in enumerate(pylist, start=1):
        distance = row.get("_distance", 0.0)
        print(f"  {rank}. [{row['item_id']}] {row['title']}")
        print(f"     Category: {row['category']} | Price: ${row['price']} | Modality: {row['modality']}")
        print(f"     Cosine Distance: {distance:.4f}")

if __name__ == "__main__":
    main()
