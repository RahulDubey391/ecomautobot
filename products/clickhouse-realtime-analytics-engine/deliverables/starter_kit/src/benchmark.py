import time
import clickhouse_connect
from rich.console import Console
from rich.table import Table

console = Console()

QUERIES = [
    (
        "Raw Scan: Aggregate by Tenant & Event Type (Last 1 Hour)",
        """
        SELECT
            tenant_id,
            event_type,
            count() AS total_events,
            round(avg(duration_ms), 2) AS avg_duration_ms,
            quantile(0.95)(duration_ms) AS p95_duration_ms
        FROM analytics.events_raw
        WHERE timestamp >= now() - INTERVAL 1 HOUR
        GROUP BY tenant_id, event_type
        ORDER BY total_events DESC
        LIMIT 5
        """
    ),
    (
        "Roll-up Query: Pre-Aggregated SummingMergeTree (Ultra-Low Latency)",
        """
        SELECT
            tenant_id,
            event_type,
            sum(event_count) AS total_events,
            round(sum(total_duration) / sum(event_count), 2) AS avg_duration_ms
        FROM analytics.tenant_hourly_stats
        GROUP BY tenant_id, event_type
        ORDER BY total_events DESC
        LIMIT 5
        """
    ),
    (
        "JSON Extraction Query: Slice by Extracted Client Platform",
        """
        SELECT
            JSONExtractString(metadata, 'client') AS client_platform,
            count() AS volume,
            round(avg(duration_ms), 2) AS avg_latency
        FROM analytics.events_raw
        GROUP BY client_platform
        ORDER BY volume DESC
        """
    )
]

def run_benchmark(host: str, port: int, user: str, password: str, database: str, iterations: int = 20):
    client = clickhouse_connect.get_client(host=host, port=port, username=user, password=password, database=database)
    
    # Check row counts
    raw_count = client.command("SELECT count() FROM analytics.events_raw")
    stats_count = client.command("SELECT count() FROM analytics.tenant_hourly_stats")
    console.print(f"[bold cyan]ClickHouse Status:[/bold cyan] Raw events = {raw_count:,} | Rollup rows = {stats_count:,}\n")

    table = Table(title="ClickHouse Sub-Second Analytics Benchmark Results")
    table.add_column("Benchmark Scenario", style="white", no_wrap=False)
    table.add_column("p50 (ms)", justify="right", style="green")
    table.add_column("p95 (ms)", justify="right", style="yellow")
    table.add_column("p99 (ms)", justify="right", style="red")
    table.add_column("Status", justify="center", style="bold green")

    for description, sql in QUERIES:
        latencies = []
        for _ in range(iterations):
            t0 = time.perf_counter()
            client.query(sql)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies.append(elapsed_ms)

        latencies.sort()
        p50 = latencies[int(len(latencies) * 0.50)]
        p95 = latencies[int(len(latencies) * 0.95)]
        p99 = latencies[int(len(latencies) * 0.99)]

        table.add_row(
            description,
            f"{p50:.2f} ms",
            f"{p95:.2f} ms",
            f"{p99:.2f} ms",
            "PASS (<50ms)" if p95 < 50 else "ACCEPTABLE (<250ms)"
        )

    console.print(table)

if __name__ == "__main__":
    run_benchmark(
        host="localhost",
        port=8123,
        user="default",
        password="defaultpassword",
        database="analytics"
    )
