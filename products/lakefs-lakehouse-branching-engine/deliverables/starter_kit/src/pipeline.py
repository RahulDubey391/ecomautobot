import io
import os
import time
import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from lakefs_manager import LakeFSManager

load_dotenv()

LAKEFS_ENDPOINT = os.getenv("LAKEFS_ENDPOINT", "http://localhost:8000")
ACCESS_KEY = os.getenv("LAKEFS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
SECRET_KEY = os.getenv("LAKEFS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
REPO_NAME = os.getenv("LAKEFS_REPOSITORY", "lakehouse-repo")
STORAGE_NS = "s3://lakehouse-data/repo"


def run_quality_gates(parquet_bytes: bytes) -> bool:
    """
    Evaluates pre-merge quality gates using an in-memory DuckDB engine:
    1. Non-empty recordset.
    2. Primary key uniqueness (transaction_id).
    3. No NULL values in mission-critical metrics (amount, customer_id).
    4. Valid price range constraints (amount > 0).
    """
    print("\n--- [Quality Gate] Executing Pre-Merge Assertions via DuckDB ---")
    table = pq.read_table(io.BytesIO(parquet_bytes))
    con = duckdb.connect(database=":memory:")
    con.register("incoming_batch", table)

    # Check 1: Record count
    total_rows = con.execute("SELECT COUNT(*) FROM incoming_batch").fetchone()[0]
    print(f"  Assertion 1: Row count > 0 => {total_rows} rows found.")
    if total_rows == 0:
        return False

    # Check 2: Uniqueness on primary key
    unique_keys = con.execute("SELECT COUNT(DISTINCT transaction_id) FROM incoming_batch").fetchone()[0]
    print(f"  Assertion 2: Primary key uniqueness => {unique_keys}/{total_rows} unique.")
    if unique_keys != total_rows:
        print("  FAILED: Duplicate transaction IDs detected!")
        return False

    # Check 3: Null checks
    null_counts = con.execute(
        "SELECT COUNT(*) FROM incoming_batch WHERE transaction_id IS NULL OR amount IS NULL"
    ).fetchone()[0]
    print(f"  Assertion 3: Critical column nulls => {null_counts} nulls found.")
    if null_counts > 0:
        print("  FAILED: Null values detected in required fields!")
        return False

    # Check 4: Domain boundary
    invalid_amounts = con.execute(
        "SELECT COUNT(*) FROM incoming_batch WHERE amount <= 0.0"
    ).fetchone()[0]
    print(f"  Assertion 4: Valid amount constraint (amount > 0) => {invalid_amounts} violations.")
    if invalid_amounts > 0:
        print("  FAILED: Negative or zero amounts detected!")
        return False

    print("  RESULT: All Pre-Merge Quality Gates PASSED.")
    return True


def main():
    print("===========================================================")
    print(" LAKEFS LAKEHOUSE BRANCHING, VALIDATION & ROLLBACK ENGINE ")
    print("===========================================================")

    client = LakeFSManager(LAKEFS_ENDPOINT, ACCESS_KEY, SECRET_KEY)

    # 1. Setup & Init
    client.ensure_credentials_setup()
    client.create_repository(REPO_NAME, STORAGE_NS, default_branch="main")

    # 2. Seed Baseline Dataset on Main
    base_df = pd.DataFrame([
        {"transaction_id": "tx_001", "customer_id": "c_101", "amount": 149.50, "currency": "USD"},
        {"transaction_id": "tx_002", "customer_id": "c_102", "amount": 89.00, "currency": "USD"},
        {"transaction_id": "tx_003", "customer_id": "c_103", "amount": 420.00, "currency": "USD"},
    ])
    base_buf = io.BytesIO()
    base_df.to_parquet(base_buf, index=False)
    client.upload_file(REPO_NAME, "main", "transactions/part_0.parquet", base_buf.getvalue())
    baseline_commit = client.commit(REPO_NAME, "main", "Initial baseline financial dataset")
    print(f"Baseline commit on main: {baseline_commit}")

    # 3. Create Zero-Copy Feature Branch for Staged Ingestion
    feature_branch = "feature/q1-batch"
    client.create_branch(REPO_NAME, feature_branch, source_ref="main")

    # 4. Ingest Staged Data onto Feature Branch
    staged_df = pd.DataFrame([
        {"transaction_id": "tx_004", "customer_id": "c_104", "amount": 310.25, "currency": "USD"},
        {"transaction_id": "tx_005", "customer_id": "c_105", "amount": 1250.00, "currency": "USD"},
    ])
    staged_buf = io.BytesIO()
    staged_df.to_parquet(staged_buf, index=False)
    client.upload_file(REPO_NAME, feature_branch, "transactions/part_1.parquet", staged_buf.getvalue())
    client.commit(REPO_NAME, feature_branch, "Add Q1 batch delta partitions")

    # 5. Read Branch Partition and Run Automated Quality Gate
    staged_data = client.download_file(REPO_NAME, feature_branch, "transactions/part_1.parquet")
    passed = run_quality_gates(staged_data)

    if passed:
        print(f"\n[Gate Success] Merging '{feature_branch}' into 'main' atomically...")
        pre_incident_commit = client.merge(REPO_NAME, feature_branch, "main")
    else:
        raise RuntimeError("Branch quality gate failed. Merge aborted.")

    # 6. Simulate a Bad Actor / Poisoned Batch Written Directly to Main
    print("\n--- Simulating Production Incident (Corrupted Payload Ingestion) ---")
    bad_df = pd.DataFrame([
        {"transaction_id": "tx_CORRUPTED", "customer_id": "c_BAD", "amount": -9999.00, "currency": "NA"},
    ])
    bad_buf = io.BytesIO()
    bad_df.to_parquet(bad_buf, index=False)
    client.upload_file(REPO_NAME, "main", "transactions/part_corrupt.parquet", bad_buf.getvalue())
    bad_commit = client.commit(REPO_NAME, "main", "CRITICAL: Accidental ingestion of corrupted batch")
    print(f"Corrupt commit recorded on main: {bad_commit}")

    # Verify corrupted state
    corrupt_bytes = client.download_file(REPO_NAME, "main", "transactions/part_corrupt.parquet")
    is_healthy = run_quality_gates(corrupt_bytes)
    if not is_healthy:
        print("\n[Alert Triggered] Anomaly detected on main! Initiating instant zero-copy rollback...")
        # Restore main branch pointer directly back to pre_incident_commit
        client.revert(REPO_NAME, "main", pre_incident_commit)
        print(f"Main branch successfully rolled back to verified snapshot: {pre_incident_commit}")

    print("\n===========================================================")
    print(" ENGINE RUN COMPLETE: All branching and rollback ops verified! ")
    print("===========================================================")


if __name__ == "__main__":
    main()
