"""CLI harness and local execution runner for the Agentic RAG Workflow."""

import argparse
import asyncio
import os
from dotenv import load_dotenv
from rich.console import Console
from rich.panel import Panel

from llama_index.core import VectorStoreIndex, Document
from llama_index.core.llms.mock import MockLLM

from src.workflow import EnterpriseAgenticWorkflow

console = Console()

CORPUS = [
    Document(text="Enterprise Tier-1 Storage Disaster Recovery: RPO (Recovery Point Objective) is 15 minutes. RTO (Recovery Time Objective) is 1 hour across all primary regions."),
    Document(text="Tier-2 Archival Storage SLA: 99.9% availability, RPO is 24 hours, and RTO is 12 hours for cold-line restoration."),
    Document(text="Incident escalation policy: P1 outages require incident commander paging within 5 minutes of automated alert confirmation."),
]


def get_llm(mock: bool = False):
    if mock or not os.getenv("OPENAI_API_KEY") or os.getenv("MOCK_LLM", "false").lower() == "true":
        console.print("[yellow]Running in MOCK LLM mode (no API key required).[/yellow]")
        return MockLLM(max_tokens=256)
    from llama_index.llms.openai import OpenAI
    return OpenAI(model=os.getenv("LLM_MODEL", "gpt-4o-mini"), temperature=0.1)


async def run_pipeline(query: str, mock: bool = False, verbose: bool = False):
    llm = get_llm(mock=mock)
    index = VectorStoreIndex.from_documents(CORPUS)
    wf = EnterpriseAgenticWorkflow(index=index, llm=llm, timeout=30.0, verbose=verbose)

    console.print(Panel(f"[bold cyan]Input Query:[/bold cyan] {query}", title="Agent Workflow"))
    result = await wf.run(query=query)

    console.print("\n[bold green]Workflow Execution Completed![/bold green]")
    console.print(Panel(result.get("answer", "No response generated"), title="Final Response"))
    if "sources" in result:
        console.print(f"[dim]Sources used: {result['sources']} | Retries: {result.get('retries', 0)}[/dim]")


def main():
    load_dotenv()
    parser = argparse.ArgumentParser(description="Production LlamaIndex Workflow Runner")
    parser.add_argument("--query", type=str, default="What are the disaster recovery SLAs for tier-1 storage services?", help="Input prompt to test")
    parser.add_argument("--mock", action="store_true", help="Force Mock LLM mode without external calls")
    parser.add_argument("--verbose", action="store_true", help="Log every intermediate workflow step")
    args = parser.parse_args()

    asyncio.run(run_pipeline(args.query, mock=args.mock, verbose=args.verbose))


if __name__ == "__main__":
    main()
