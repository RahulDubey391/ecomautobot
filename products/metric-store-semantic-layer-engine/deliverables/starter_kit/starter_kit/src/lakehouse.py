import os
from datetime import datetime, timedelta
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

DATA_DIR = "data/lakehouse"

def seed_lakehouse():
    os.makedirs(DATA_DIR, exist_ok=True)
    
    # 1. Customers Table
    customers_data = {
        "customer_id": [f"cust_{i:03d}" for i in range(1, 21)],
        "tier": ["Enterprise" if i % 4 == 0 else "Pro" if i % 2 == 0 else "Standard" for i in range(1, 21)],
        "country": ["US", "DE", "UK", "CA"] * 5,
    }
    customers_table = pa.Table.from_pydict(customers_data)
    pq.write_table(customers_table, os.path.join(DATA_DIR, "customers.parquet"))

    # 2. Subscriptions Table
    subscriptions_data = {
        "subscription_id": [f"sub_{i:03d}" for i in range(1, 21)],
        "customer_id": [f"cust_{i:03d}" for i in range(1, 21)],
        "is_active": [True if i % 5 != 0 else False for i in range(1, 21)],
        "monthly_fee": [299.0 if i % 4 == 0 else 99.0 if i % 2 == 0 else 29.0 for i in range(1, 21)],
        "renew_date": [datetime(2025, 1, 1) + timedelta(days=i * 5) for i in range(1, 21)]
    }
    subscriptions_table = pa.Table.from_pydict(subscriptions_data)
    pq.write_table(subscriptions_table, os.path.join(DATA_DIR, "subscriptions.parquet"))

    # 3. Orders Table
    orders_data = {
        "order_id": [f"ord_{i:04d}" for i in range(1, 101)],
        "customer_id": [f"cust_{(i % 20) + 1:03d}" for i in range(1, 101)],
        "order_timestamp": [datetime(2024, 1, 1) + timedelta(days=i * 3, hours=i % 12) for i in range(1, 101)],
        "gross_amount": [150.0 + (i * 12.5) for i in range(1, 101)],
        "discount_amount": [15.0 if i % 3 == 0 else 0.0 for i in range(1, 101)],
        "status": ["completed" if i % 10 != 0 else "refunded" for i in range(1, 101)]
    }
    orders_table = pa.Table.from_pydict(orders_data)
    pq.write_table(orders_table, os.path.join(DATA_DIR, "orders.parquet"))

    print(f"[+] Lakehouse seeded successfully in '{DATA_DIR}/' (Parquet format).")

def get_duckdb_connection():
    con = duckdb.connect(database=":memory:")
    con.execute("SET timezone='UTC';")
    return con

if __name__ == "__main__":
    seed_lakehouse()
