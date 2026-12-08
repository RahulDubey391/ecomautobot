import os
import time
import duckdb
import polars as pl
from deltalake import write_deltalake
from rich.console import Console
from rich.table import Table

console = Console()

DATA_RAW = os.getenv("DATA_DIR", "./data") + "/raw/transactions.parquet"
DELTA_TARGET = os.getenv("DATA_DIR", "./data") + "/delta/customer_metrics"

def ensure_sample_data():
    if not os.path.exists(DATA_RAW):
        console.print("[yellow]Data file not found. Generating default data batch...[/yellow]")
        from data_generator import generate_dataset
        generate_dataset(250000, os.path.dirname(DATA_RAW))

def run_polars_streaming_pipeline():
    console.rule("[bold blue]Step 1: Polars Streaming LazyFrame Pipeline[/bold blue]")
    start_time = time.perf_counter()

    # Polars LazyFrame with predicate pushdown and streaming engine
    lazy_df = pl.scan_parquet(DATA_RAW)

    processed_lf = (
        lazy_df
        .filter(pl.col("amount") > 10.0)
        .with_columns([
            # Window function: cumulative sum per customer over time
            pl.col("amount").cum_sum().over(partition_by="customer_id", order_by="timestamp").alias("running_total_spent"),
            # Transaction count per customer
            pl.len().over(partition_by="customer_id").alias("total_customer_txns"),
            # Normalize currency to USD equivalent (illustrative)
            pl.when(pl.col("currency") == "EUR").then(pl.col("amount") * 1.08)
              .when(pl.col("currency") == "GBP").then(pl.col("amount") * 1.28)
              .otherwise(pl.col("amount"))
              .alias("amount_usd")
        ])
        .group_by("customer_id")
        .agg([
            pl.col("amount_usd").sum().alias("lifetime_usd_spend"),
            pl.col("amount_usd").mean().alias("avg_transaction_usd"),
            pl.col("transaction_id").count().alias("lifetime_transactions"),
            pl.col("timestamp").max().alias("last_active_at"),
            pl.col("category").mode().first().alias("favorite_category"),
        ])
        .sort("lifetime_usd_spend", descending=True)
    )

    # Stream execution into memory
    result_df = processed_lf.collect(streaming=True)
    elapsed = time.perf_counter() - start_time

    console.print(f"Polars aggregation completed in: [bold green]{elapsed:.3f}s[/bold green]")
    console.print(f"Transformed rows: [bold cyan]{len(result_df):,}[/bold cyan]")

    # Write output to Delta Lake format with ACID support
    os.makedirs(os.path.dirname(DELTA_TARGET), exist_ok=True)
    write_deltalake(
        DELTA_TARGET,
        result_df.to_arrow(),
        mode="overwrite",
        overwrite_schema=True,
    )
    console.print(f"Written to Delta Lake at: [bold]{DELTA_TARGET}[/bold]")
    return result_df

def run_duckdb_delta_analytics():
    console.rule("[bold blue]Step 2: DuckDB Zero-Copy Analytics on Delta Table[/bold blue]")
    start_time = time.perf_counter()

    con = duckdb.connect(database=":memory:")
    con.execute("INSTALL delta; LOAD delta;")

    # Query Delta Lake table directly using DuckDB delta_scan
    query = f"""
        SELECT 
            favorite_category,
            COUNT(*) AS total_customers,
            ROUND(AVG(lifetime_usd_spend), 2) AS avg_ltv,
            ROUND(MAX(lifetime_usd_spend), 2) AS max_ltv,
            SUM(lifetime_transactions) AS category_txns
        FROM delta_scan('{DELTA_TARGET}')
        GROUP BY favorite_category
        ORDER BY avg_ltv DESC;
    """

    duck_res = con.execute(query).fetch_arrow_table()
    elapsed = time.perf_counter() - start_time

    console.print(f"DuckDB Delta table query completed in: [bold green]{elapsed:.3f}s[/bold green]")

    # Display summary with Rich
    table = Table(title="Category Performance (Calculated by DuckDB over Delta)")
    table.add_column("Favorite Category", style="cyan")
    table.add_column("Customers", justify="right")
    table.add_column("Avg LTV ($)", justify="right", style="green")
    table.add_column("Max LTV ($)", justify="right", style="bold green")
    table.add_column("Total Txns", justify="right")

    for batch in duck_res.to_batches():
        for row in batch.to_pylist():
            table.add_row(
                str(row["favorite_category"]),
                f"{row['total_customers']:,}",
                f"{row['avg_ltv']:,.2f}",
                f"{row['max_ltv']:,.2f}",
                f"{row['category_txns']:,}"
            )

    console.print(table)

def main():
    console.print("[bold yellow]=== Polars & DuckDB Modern Data Pipeline ===[/bold yellow]")
    ensure_sample_data()
    run_polars_streaming_pipeline()
    run_duckdb_delta_analytics()
    console.print("[bold green]✓ Pipeline executed with zero JVM overhead and full ACID Delta support![/bold green]")

if __name__ == "__main__":
    main()
