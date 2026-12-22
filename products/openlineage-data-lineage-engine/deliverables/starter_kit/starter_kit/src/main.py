import uuid
from rich.console import Console
from rich.panel import Panel
from src.sql_parser import SQLLineageParser
from src.lineage_emitter import OpenLineageClient
from src.impact_analyzer import LineageGraphEngine

console = Console()

def run_pipeline():
    console.print(Panel.fit("[bold cyan]OpenLineage Automated Lineage & Blast-Radius Engine[/bold cyan]"))

    # 1. Simulate SQL Transformations (Spark / dbt transformations)
    sql_step_1 = """
    CREATE TABLE silver.orders_cleaned AS
    SELECT 
        id AS order_id,
        customer_id AS customer_id,
        CAST(total_amount AS DOUBLE) AS amount_usd,
        status AS order_status
    FROM bronze.raw_orders
    """

    sql_step_2 = """
    CREATE TABLE gold.customer_ltv AS
    SELECT 
        customer_id AS customer_id,
        SUM(amount_usd) AS lifetime_value,
        COUNT(order_id) AS total_orders
    FROM silver.orders_cleaned
    GROUP BY customer_id
    """

    parser = SQLLineageParser()
    client = OpenLineageClient()
    graph = LineageGraphEngine()

    # 2. Process Step 1
    console.print("\n[bold blue]=== Step 1: Processing bronze.raw_orders -> silver.orders_cleaned ===[/bold blue]")
    step1_meta = parser.parse_query(sql_step_1)
    step1_mappings = {
        k: v.input_columns for k, v in step1_meta.column_mappings.items()
    }
    graph.register_pipeline_step(["bronze.raw_orders"], "silver.orders_cleaned", step1_mappings)

    run_id_1 = str(uuid.uuid4())
    evt_start = client.build_event(
        job_namespace="ecommerce_elt",
        job_name="bronze_to_silver_orders",
        run_id=run_id_1,
        event_type="START",
        input_tables=step1_meta.in_tables or ["bronze.raw_orders"],
        output_table="silver.orders_cleaned",
        column_mappings=step1_meta.column_mappings
    )
    client.emit(evt_start)

    evt_complete = client.build_event(
        job_namespace="ecommerce_elt",
        job_name="bronze_to_silver_orders",
        run_id=run_id_1,
        event_type="COMPLETE",
        input_tables=step1_meta.in_tables or ["bronze.raw_orders"],
        output_table="silver.orders_cleaned",
        column_mappings=step1_meta.column_mappings
    )
    client.emit(evt_complete)

    # 3. Process Step 2
    console.print("\n[bold blue]=== Step 2: Processing silver.orders_cleaned -> gold.customer_ltv ===[/bold blue]")
    step2_meta = parser.parse_query(sql_step_2)
    step2_mappings = {
        k: v.input_columns for k, v in step2_meta.column_mappings.items()
    }
    graph.register_pipeline_step(["silver.orders_cleaned"], "gold.customer_ltv", step2_mappings)

    run_id_2 = str(uuid.uuid4())
    evt2_complete = client.build_event(
        job_namespace="ecommerce_elt",
        job_name="silver_to_gold_ltv",
        run_id=run_id_2,
        event_type="COMPLETE",
        input_tables=step2_meta.in_tables or ["silver.orders_cleaned"],
        output_table="gold.customer_ltv",
        column_mappings=step2_meta.column_mappings
    )
    client.emit(evt2_complete)

    # 4. Automated Impact Analysis Simulation
    console.print("\n[bold blue]=== Step 3: Triggering Automated Impact Analysis ===[/bold blue]")
    console.print("Scenario: A data engineer plans to rename or delete column 'customer_id' in bronze.raw_orders.\n")
    graph.display_impact_report("bronze.raw_orders.customer_id")

    console.print("\nScenario: A data engineer modifies leaf metric 'lifetime_value' in gold.customer_ltv.\n")
    graph.display_impact_report("gold.customer_ltv.lifetime_value")

if __name__ == "__main__":
    run_pipeline()
