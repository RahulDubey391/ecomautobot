import time
import duckdb


def run_analytics():
    print("Initializing DuckDB Lakehouse Engine...")
    con = duckdb.connect(database=":memory:")

    # Configure DuckDB S3 / MinIO integration
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_endpoint='localhost:9000';")
    con.execute("SET s3_access_key_id='minioadmin';")
    con.execute("SET s3_secret_access_key='minioadmin';")
    con.execute("SET s3_use_ssl=false;")

    print("Scanning tiered S3 lakehouse storage: 's3://lakehouse/data/transactions/*/*.json'...")

    # Allow Redpanda Connect batching buffer time
    max_retries = 10
    for attempt in range(1, max_retries + 1):
        try:
            count_res = con.execute(
                "SELECT COUNT(*) FROM read_ndjson('s3://lakehouse/data/transactions/*/*.json')"
            ).fetchone()[0]
            if count_res > 0:
                print(f"Detected {count_res} raw transactions persisted in Lakehouse tier!")
                break
        except Exception:
            pass
        print(f"Waiting for pipeline buffer to flush (attempt {attempt}/{max_retries})...")
        time.sleep(2)
    else:
        print("No lakehouse files found yet. Ensure producer and connect pipeline are running.")
        return

    print("\n--- Lakehouse Metrics: Volume and Aggregates by Currency ---")
    df_metrics = con.execute("""
        SELECT
            currency,
            COUNT(*) AS transaction_count,
            ROUND(MIN(amount), 2) AS min_amt,
            ROUND(AVG(amount), 2) AS avg_amt,
            ROUND(MAX(amount), 2) AS max_amt,
            ROUND(SUM(amount), 2) AS total_volume
        FROM read_ndjson('s3://lakehouse/data/transactions/*/*.json')
        GROUP BY currency
        ORDER BY total_volume DESC;
    """).df()
    print(df_metrics.to_string(index=False))

    print("\n--- Top Merchants by Processed Volume ---")
    df_merchants = con.execute("""
        SELECT
            merchant,
            COUNT(*) AS transactions,
            ROUND(SUM(amount), 2) AS gross_sales,
            MIN(partition_date) AS earliest_date
        FROM read_ndjson('s3://lakehouse/data/transactions/*/*.json')
        GROUP BY merchant
        ORDER BY gross_sales DESC
        LIMIT 5;
    """).df()
    print(df_merchants.to_string(index=False))


if __name__ == "__main__":
    run_analytics()
