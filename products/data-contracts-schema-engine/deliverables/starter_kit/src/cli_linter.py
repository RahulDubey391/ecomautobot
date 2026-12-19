from __future__ import annotations
import sys
import argparse
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from src.contract_engine import DataContract, SchemaEvolutionValidator

console = Console()

def lint_contract_change(prod_contract_path: str, candidate_contract_path: str) -> int:
    console.print(Panel.fit(
        f"[bold blue]Data Contract CI/CD Linter[/bold blue]\n" 
        f"Comparing Production: [yellow]{prod_contract_path}[/yellow] -> Candidate: [cyan]{candidate_contract_path}[/cyan]",
        border_style="blue"
    ))

    try:
        prod = DataContract.from_yaml_file(prod_contract_path)
        cand = DataContract.from_yaml_file(candidate_contract_path)
    except Exception as e:
        console.print(f"[bold red]FATAL: Failed to parse contract files:[/bold red] {e}")
        return 2

    violations = SchemaEvolutionValidator.check_evolution(prod, cand)

    table = Table(title="Contract Compatibility Analysis")
    table.add_column("Check Item", style="white")
    table.add_column("Result", style="bold")

    table.add_row("Compatibility Policy", cand.compatibilityMode.value)
    table.add_row("Production Version", prod.contractVersion)
    table.add_row("Candidate Version", cand.contractVersion)

    if violations:
        table.add_row("Gatekeeper Status", "[red]FAIL - BREAKING CHANGES DETECTED[/red]")
        console.print(table)
        console.print("\n[bold red]Breaking Schema Violations:[/bold red]")
        for idx, v in enumerate(violations, 1):
            console.print(f"  [red]{idx}.[/red] {v}")
        console.print("\n[red]CI Pipeline Blocked: Merge prevented to protect downstream models.[/red]")
        return 1
    else:
        table.add_row("Gatekeeper Status", "[green]PASS - FULLY BACKWARD COMPATIBLE[/green]")
        console.print(table)
        console.print("\n[green]All checks passed. Contract evolution is safe to deploy.[/green]")
        return 0

def main():
    parser = argparse.ArgumentParser(description="CI Schema Evolution Linter for Data Contracts")
    parser.add_argument("--prod", required=True, help="Path to current production data contract YAML")
    parser.add_argument("--candidate", required=True, help="Path to candidate/PR data contract YAML")
    args = parser.parse_args()

    exit_code = lint_contract_change(args.prod, args.candidate)
    sys.exit(exit_code)

if __name__ == "__main__":
    main()
