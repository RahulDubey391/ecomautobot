import time
import trino
from rich.console import Console
from rich.table import Table
from tabulate import tabulate

console = Console()


def get_trino_cursor():
    conn = trino.dbapi.connect(
        host="localhost",
        port=8080,
        user="analytics_runner",
        catalog="postgresql",
        schema="public",
    )
    return conn.cursor()


def inspect_query_pushdown(cursor, sql_query):
    console.rule("[bold blue]Trino Cost-Based Distributed Plan (EXPLAIN)[/bold blue]")
    cursor.execute(f"EXPLAIN (TYPE DISTRIBUTED) {sql_query}")
    plan_rows = cursor.fetchall()
    plan_text = "\n".join([r[0] for r in plan_rows])
    console.print(f"[dim]{plan_text}[/dim]\n")


def run_federated_analytics():
    cursor = get_trino_cursor()

    # Cross-catalog join: PostgreSQL (OLTP Accounts) + Memory Lake (Analytical Telemetry)
    federated_query = """
    SELECT
        pg.account_id,
        pg.company_name,
        pg.subscription_tier,
        pg.region,
        COUNT(lake.event_id) AS total_requests,
        ROUND(AVG(lake.latency_ms), 2) AS p50_latency_ms,
        ROUND(MAX(lake.latency_ms), 2) AS max_latency_ms,
        SUM(CASE WHEN lake.status_code = 500 THEN 1 ELSE 0 END) AS error_count
    FROM postgresql.public.accounts pg
    JOIN memory.telemetry.event_logs lake
      ON pg.account_id = lake.account_id
    WHERE lake.event_date >= CURRENT_DATE - INTERVAL '3' DAY
      AND pg.subscription_tier = 'ENTERPRISE'
    GROUP BY
        pg.account_id,
        pg.company_name,
        pg.subscription_tier,
        pg.region
    ORDER BY total_requests DESC
    """

    inspect_query_pushdown(cursor, federated_query)

    console.rule("[bold green]Executing Federated Query Across Storage Engines[/bold green]")
    start_time = time.perf_counter()
    cursor.execute(federated_query)
    results = cursor.fetchall()
    execution_latency = (time.perf_counter() - start_time) * 1000.0

    headers = [
        "Account ID",
        "Company Name",
        "Tier",
        "Region",
        "Total Requests",
        "Avg Latency (ms)",
        "Max Latency (ms)",
        "5xx Errors",
    ]

    table = Table(title=f"Federated Result Set (Completed in {execution_latency:.2f} ms)")
    for h in headers:
        table.add_column(h, style="cyan" if "Name" in h else "white")

    for row in results:
        table.add_row(*[str(col) for col in row])

    console.print(table)
    assert execution_latency < 1000.0, f"Expected sub-second execution, took {execution_latency:.2f} ms"
    console.print(
        f"\n[bold green]✔ Verification Passed:[/] Sub-second query federation confirmed across heterogenous engines ({execution_latency:.2f} ms).\n"
    )


if __name__ == "__main__":
    run_federated_analytics()
