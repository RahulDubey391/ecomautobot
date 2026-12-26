import argparse
import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table
from src.crawler import WebExtractionEngine
from src.schemas import CrawlJobResult

load_dotenv()
console = Console()

DEFAULT_URLS = [
    "https://news.ycombinator.com",
    "https://httpbin.org/html"
]


def init_storage(output_path: str) -> Path:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def save_result(path: Path, result: CrawlJobResult):
    with open(path, "a", encoding="utf-8") as f:
        f.write(result.model_dump_json() + "\n")


async def run_pipeline(urls: list[str], output_file: str):
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    model_name = os.getenv("OPENAI_MODEL_NAME", "gpt-4o-mini")
    headless = os.getenv("CRAWLER_HEADLESS", "true").lower() == "true"
    verbose = os.getenv("CRAWLER_VERBOSE", "false").lower() == "true"

    output_path = init_storage(output_file)
    engine = WebExtractionEngine(headless=headless, verbose=verbose)

    console.rule("[bold blue]Production Crawl4AI Extraction Pipeline[/bold blue]")
    console.print(f"Target Count     : [yellow]{len(urls)}[/yellow]")
    console.print(f"Extraction Engine: [green]{'LLM (' + model_name + ')' if api_key else 'CSS Schema Heuristic (No API Key provided)'}[/green]")
    console.print(f"Destination File : [cyan]{output_path}[/cyan]\n")

    summary_table = Table(title="Batch Extraction Summary")
    summary_table.add_column("Source URL", style="cyan", no_wrap=True)
    summary_table.add_column("Status", justify="center")
    summary_table.add_column("Items", justify="right", style="green")
    summary_table.add_column("Mode", style="magenta")
    summary_table.add_column("Markdown Chars", justify="right")

    for target_url in urls:
        result = await engine.process_url(
            url=target_url,
            api_key=api_key,
            model_name=model_name
        )
        save_result(output_path, result)

        status_icon = "[green]200 OK[/green]" if result.status_code == 200 else f"[red]{result.status_code}[/red]"
        summary_table.add_row(
            result.source_url,
            status_icon,
            str(result.item_count),
            result.extraction_mode,
            f"{result.markdown_length:,}"
        )

        for idx, item in enumerate(result.items[:2], start=1):
            console.print(f"  [bold]• Item {idx}:[/bold] {item.title[:65]} (Author: {item.author})")
        if result.item_count > 2:
            console.print(f"  [dim]... and {result.item_count - 2} more items recorded.[/dim]")
        console.print("")

    console.print(summary_table)
    console.print(f"\n[bold green]✓ Pipeline completed.[/bold green] All records persisted to [underline]{output_path}[/underline]")


def main():
    parser = argparse.ArgumentParser(description="Production Crawl4AI Agentic Web Extraction")
    parser.add_argument("--urls", nargs="+", default=DEFAULT_URLS, help="List of URLs to scrape")
    parser.add_argument("--output", default=os.getenv("OUTPUT_FILE", "data/extracted_records.jsonl"), help="Destination JSONL file")
    args = parser.parse_args()

    asyncio.run(run_pipeline(args.urls, args.output))


if __name__ == "__main__":
    main()
