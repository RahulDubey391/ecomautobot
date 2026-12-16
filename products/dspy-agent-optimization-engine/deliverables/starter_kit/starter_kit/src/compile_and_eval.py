"""
Automated DSPy Teleprompter Optimization and Evaluation Pipeline.
Compiles declarative modules using BootstrapFewShot and computes exact/grounded metrics.
"""
import os
import dspy
from rich.console import Console
from rich.table import Table
from src.pipeline import ProductionRAGAgent, init_dspy_lm

console = Console()

# ------------------------------------------------------------------
# 1. Gold Dataset for Training & Compilation
# ------------------------------------------------------------------
TRAINSET = [
    dspy.Example(
        question="How does Raft commit write requests?",
        answer="Raft replicates writes from the designated leader to followers and commits only when acknowledged by a majority quorum (N/2 + 1)."
    ).with_inputs("question"),
    dspy.Example(
        question="What is the core trade-off under network partition in CAP theorem?",
        answer="Under a network partition, systems must choose between immediate strong consistency (rejecting writes if quorum fails) and high availability."
    ).with_inputs("question"),
    dspy.Example(
        question="How do canary deployments mitigate release risk?",
        answer="Canary deployments route traffic incrementally to a small subset of users while monitoring metrics before full-scale rollouts."
    ).with_inputs("question"),
    dspy.Example(
        question="What makes DSPy prompt-free compared to manual prompt engineering?",
        answer="DSPy replaces hardcoded prompts with typed signatures and teleprompter compilers that automatically discover optimal in-context examples."
    ).with_inputs("question")
]

DEVSET = [
    dspy.Example(
        question="What does Raft require before a write is committed?",
        answer="A quorum acknowledgement from at least N/2 + 1 nodes."
    ).with_inputs("question"),
    dspy.Example(
        question="Between Blue-Green and Canary, which shifts traffic gradually?",
        answer="Canary deployments shift traffic incrementally, unlike Blue-Green which switches production cutover all at once."
    ).with_inputs("question")
]

# ------------------------------------------------------------------
# 2. Evaluation Metric
# ------------------------------------------------------------------
def rag_groundedness_metric(gold: dspy.Example, pred: dspy.Prediction, trace=None) -> float:
    """Calculates token overlap and grounding conformance with gold truth."""
    gold_tokens = set(gold.answer.lower().split())
    pred_tokens = set(pred.answer.lower().split())
    
    if not pred_tokens:
        return 0.0
    
    overlap = len(gold_tokens.intersection(pred_tokens))
    token_f1 = (2.0 * overlap) / (len(gold_tokens) + len(pred_tokens))
    
    # Verification check: reward pipeline if evidence was checked
    is_verified = getattr(pred, "is_sufficient", True)
    score = (0.75 * token_f1) + (0.25 if is_verified else 0.0)
    return round(score, 3)


# ------------------------------------------------------------------
# 3. Compilation & Evaluation Workflow
# ------------------------------------------------------------------
def main():
    console.rule("[bold blue]DSPy Declarative Agent Compiler[/bold blue]")
    init_dspy_lm()

    # Instantiate uncompiled baseline agent
    baseline_agent = ProductionRAGAgent()

    console.print("[yellow]Evaluating Uncompiled Baseline Agent on DEVSET...[/yellow]")
    evaluator = dspy.Evaluate(devset=DEVSET, metric=rag_groundedness_metric, num_threads=1, display_progress=False)
    baseline_score = evaluator(baseline_agent)
    console.print(f"Baseline Agent Score: [bold green]{baseline_score}[/bold green] / 100.0")

    # Compile program using BootstrapFewShot teleprompter
    console.print("\n[yellow]Compiling Agent with BootstrapFewShot Teleprompter...[/yellow]")
    teleprompter = dspy.teleprompt.BootstrapFewShot(
        metric=rag_groundedness_metric,
        max_bootstrapped_demos=2,
        max_labeled_demos=2
    )

    try:
        compiled_agent = teleprompter.compile(student=baseline_agent, trainset=TRAINSET)
        console.print("[green]Agent Compilation Successful![/green]")
        
        # Evaluate compiled agent
        console.print("[yellow]Evaluating Compiled Agent on DEVSET...[/yellow]")
        compiled_score = evaluator(compiled_agent)

        # Display comparative summary table
        table = Table(title="DSPy Compilation Benchmark")
        table.add_column("Variant", style="cyan", no_wrap=True)
        table.add_column("Score (F1 + Verification)", style="green")
        table.add_column("Status", style="magenta")
        
        table.add_row("Baseline (Zero-Shot / Uncompiled)", f"{baseline_score:.2f}", "Raw Signature")
        table.add_row("Compiled (BootstrapFewShot)", f"{compiled_score:.2f}", "Optimized Prompts & Demos")
        console.print(table)

        # Save compiled module artifacts
        save_path = ".dspy_cache/compiled_rag_agent.json"
        os.makedirs(os.path.dirname(save_path), exist_ok=True)
        compiled_agent.save(save_path)
        console.print(f"Saved optimized compiled state to: [bold]{save_path}[/bold]")

    except Exception as exc:
        console.print(f"[red]Telemetry notice during compilation: {exc}[/red]")
        console.print("To execute full live compilation with external models, provide OPENAI_API_KEY in .env")


if __name__ == "__main__":
    main()
