import argparse
from typing import Dict, List, Set, Tuple
import networkx as nx
from rich.console import Console
from rich.table import Table
from rich.panel import Panel

console = Console()

class LineageGraphEngine:
    """In-memory column and table lineage graph for automated impact and blast radius analysis."""

    def __init__(self):
        self.table_graph = nx.DiGraph()
        self.column_graph = nx.DiGraph()

    def register_pipeline_step(
        self,
        input_tables: List[str],
        output_table: str,
        column_mappings: Dict[str, List[str]]
    ):
        for in_tbl in input_tables:
            self.table_graph.add_edge(in_tbl, output_table)

        for out_col, in_cols in column_mappings.items():
            out_node = f"{output_table}.{out_col}"
            self.column_graph.add_node(out_node, table=output_table, column=out_col)
            for in_col in in_cols:
                in_node = in_col if "." in in_col else f"{input_tables[0]}.{in_col}"
                self.column_graph.add_node(in_node)
                self.column_graph.add_edge(in_node, out_node)

    def compute_blast_radius(self, node: str) -> Set[str]:
        """Returns all downstream nodes impacted if 'node' is modified or breaks."""
        if node not in self.column_graph:
            return set()
        return nx.descendants(self.column_graph, node)

    def compute_upstream_dependencies(self, node: str) -> Set[str]:
        """Returns all upstream root dependencies that feed into 'node'."""
        if node not in self.column_graph:
            return set()
        return nx.ancestors(self.column_graph, node)

    def display_impact_report(self, changed_column_node: str):
        impacted = self.compute_blast_radius(changed_column_node)
        upstream = self.compute_upstream_dependencies(changed_column_node)

        summary = Table(title=f"Impact Analysis Report: [{changed_column_node}]")
        summary.add_column("Impact Category", style="bold magenta")
        summary.add_column("Entities Count", style="bold cyan")
        summary.add_column("Impacted Elements", style="white")

        summary.add_row("Root Dependencies (Upstream)", str(len(upstream)), ", ".join(sorted(upstream)) if upstream else "None (Source Column)")
        summary.add_row("Blast Radius (Downstream Targets)", str(len(impacted)), ", ".join(sorted(impacted)) if impacted else "None (Leaf Column)")
        console.print(summary)

        if impacted:
            impacted_tables = {n.split(".")[0] + "." + n.split(".")[1] if len(n.split(".")) > 2 else n.rsplit(".", 1)[0] for n in impacted}
            console.print(Panel(f"[bold red]ALERT:[/bold red] Schema changes to [bold]{changed_column_node}[/bold] will break [bold]{len(impacted_tables)}[/bold] downstream models: {list(impacted_tables)}", title="Automated CI/CD Gate Status"))
        else:
            console.print(Panel("[bold green]SAFE:[/bold green] No downstream column dependencies detected.", title="Automated CI/CD Gate Status"))

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Automated Lineage Blast Radius Tool")
    parser.add_argument("--table", type=str, default="bronze.raw_orders", help="Table name")
    parser.add_argument("--column", type=str, default="customer_id", help="Column name")
    args = parser.parse_args()

    engine = LineageGraphEngine()
    # Sample DAG
    engine.register_pipeline_step(
        ["bronze.raw_orders"],
        "silver.orders_cleaned",
        {
            "order_id": ["bronze.raw_orders.id"],
            "customer_id": ["bronze.raw_orders.customer_id"],
            "amount_usd": ["bronze.raw_orders.total_amount"]
        }
    )
    engine.register_pipeline_step(
        ["silver.orders_cleaned"],
        "gold.customer_lifetime_value",
        {
            "customer_id": ["silver.orders_cleaned.customer_id"],
            "total_spend": ["silver.orders_cleaned.amount_usd"]
        }
    )

    target = f"{args.table}.{args.column}"
    engine.display_impact_report(target)
