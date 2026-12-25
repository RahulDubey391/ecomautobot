#!/usr/bin/env python3
"""
Automated runner demonstrating SQLMesh Context, Column-Level Lineage,
and Zero-Copy Virtual Environment promotion.
"""
import os
from pathlib import Path
from rich.console import Console
from rich.table import Table
from sqlmesh.core.context import Context

console = Console()

def run():
    root_dir = Path(__file__).parent.parent.resolve()
    os.chdir(root_dir)

    console.rule("[bold blue]Production SQLMesh & Virtual Lakehouse Engine[/bold blue]")

    # 1. Initialize SQLMesh Context
    console.print("[yellow]-> Initializing SQLMesh context from config.yaml...[/yellow]")
    context = Context(paths=str(root_dir))

    # 2. Inspect Models
    models = context.models
    console.print(f"[green]OK[/green] Successfully loaded [bold]{len(models)}[/bold] models.")
    for model_name in sorted(models.keys()):
        console.print(f"   - Model: [cyan]{model_name}[/cyan] (Kind: {models[model_name].kind.name})")

    # 3. Extract and display Column-Level Lineage
    target_model = "lakehouse.fct_customer_ltv"
    target_column = "lifetime_spend"
    console.print(f"\n[yellow]-> Analyzing Column Lineage for '{target_model}.{target_column}'...[/yellow]")

    lineage_node = context.lineage(model_name=target_model, column=target_column)
    console.print(f"[green]OK[/green] Upstream lineage graph detected for [bold]{target_column}[/bold]:")
    for source_model, cols in lineage_node.graph.items():
        console.print(f"   <- Source: [magenta]{source_model}[/magenta]")

    # 4. Plan and Apply to Dev Environment
    console.print("\n[yellow]-> Running plan for 'dev' virtual environment...[/yellow]")
    plan_dev = context.plan(environment="dev", auto_apply=True, no_prompts=True)
    console.print("[green]OK[/green] Virtual environment 'dev' materialized with zero-copy isolation.")

    # 5. Plan and Promote to Production
    console.print("\n[yellow]-> Promoting state to 'prod' environment (Virtual Pointer Swap)...[/yellow]")
    plan_prod = context.plan(environment="prod", auto_apply=True, no_prompts=True)
    console.print("[green]OK[/green] Zero-copy promotion to 'prod' successful.")

    # 6. Verify contents using DuckDB direct query via SQLMesh engine adapter
    console.print("\n[yellow]-> Validating production mart query results...[/yellow]")
    adapter = context.engine_adapter
    df = adapter.fetchdf("SELECT * FROM lakehouse__prod.fct_customer_ltv ORDER BY customer_id")

    table = Table(title="lakehouse__prod.fct_customer_ltv Results")
    for col in df.columns:
        table.add_column(col, style="cyan")

    for _, row in df.iterrows():
        table.add_row(*[str(val) for val in row.values])

    console.print(table)
    console.print("\n[bold green]Pipeline execution and virtual lakehouse validation completed successfully![/bold green]")

if __name__ == "__main__":
    run()
