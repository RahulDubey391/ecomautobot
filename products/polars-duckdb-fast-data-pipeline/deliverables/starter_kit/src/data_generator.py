import argparse
import os
from datetime import datetime, timedelta
import numpy as np
import polars as pl
from rich.console import Console

console = Console()

def generate_dataset(num_records: int, output_dir: str):
    console.print(f"[bold green]Generating {num_records:,} transactional records...[/bold green]")
    np.random.seed(42)

    customer_ids = [f"CUST_{i:06d}" for i in range(1, 10001)]
    product_categories = ["electronics", "apparel", "groceries", "home", "sports", "books"]
    currencies = ["USD", "EUR", "GBP"]

    base_date = datetime(2025, 1, 1)
    random_seconds = np.random.randint(0, 90 * 86400, size=num_records) # 90-day window
    timestamps = [base_date + timedelta(seconds=int(s)) for s in random_seconds]

    amounts = np.round(np.random.exponential(scale=75.0, size=num_records) + 5.0, 2)
    quantities = np.random.choice([1, 2, 3, 4, 5], size=num_records, p=[0.6, 0.2, 0.1, 0.06, 0.04])
    categories = np.random.choice(product_categories, size=num_records)
    selected_customers = np.random.choice(customer_ids, size=num_records)
    selected_currencies = np.random.choice(currencies, size=num_records, p=[0.75, 0.15, 0.10])

    df = pl.DataFrame({
        "transaction_id": [f"TXN_{i:09d}" for i in range(1, num_records + 1)],
        "timestamp": timestamps,
        "customer_id": selected_customers,
        "category": categories,
        "amount": amounts,
        "quantity": quantities,
        "currency": selected_currencies,
    })

    # Add date partition columns
    df = df.with_columns([
        pl.col("timestamp").dt.year().alias("year"),
        pl.col("timestamp").dt.month().alias("month"),
    ])

    os.makedirs(output_dir, exist_ok=True)
    target_file = os.path.join(output_dir, "transactions.parquet")
    df.write_parquet(
        target_file,
        compression="zstd",
        compression_level=3,
        use_pyarrow=False,
    )

    console.print(f"[bold cyan]Successfully created partitioned parquet file at: {target_file}[/bold cyan]")
    console.print(f"File Size: {os.path.getsize(target_file) / (1024 * 1024):.2f} MB")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate transactional mock data for pipeline")
    parser.add_argument("--records", type=int, default=250000, help="Number of records to generate")
    parser.add_argument("--out-dir", type=str, default="data/raw", help="Output directory")
    args = parser.parse_args()

    generate_dataset(args.records, args.out_dir)
