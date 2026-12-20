import os
import sys
import asyncio
from dotenv import load_dotenv
from src.agents import create_multi_agent_team
from src.sandbox import run_sandboxed_python

load_dotenv()

def human_in_the_loop_gate(task_summary: str) -> bool:
    """
    Enforces a human validation checkpoint prior to final release/commit.
    """
    auto_approve = os.getenv("AUTO_APPROVE", "false").lower() in ("true", "1", "yes")
    print("\n" + "=" * 60)
    print("HUMAN-IN-THE-LOOP VALIDATION GATE")
    print("=" * 60)
    print(f"Proposed Outcome:\n{task_summary.strip()}\n")

    if auto_approve:
        print("[HITL GATE]: AUTO_APPROVE enabled. Automatically signing off.")
        return True

    try:
        user_input = input("Approve this execution artifact? [Y/n]: ").strip().lower()
        return user_input in ("", "y", "yes")
    except (EOFError, KeyboardInterrupt):
        print("\n[HITL GATE]: Input aborted. Rejecting execution.")
        return False

async def run_pipeline():
    print("=" * 60)
    print("Starting AutoGen 0.4 Production Multi-Agent Engine")
    print("=" * 60)

    # 1. Self-test sandbox capability
    sandbox_probe = run_sandboxed_python("import sys; print(f'Sandbox runtime: Python {sys.version.split()[0]}')")
    print(f"[Sandbox Check]: {sandbox_probe}")

    # 2. Build multi-agent swarm
    team = create_multi_agent_team()

    task = (
        "Analyze cluster API response times: [120, 115, 130, 450, 122, 119, 900, 125] ms. "
        "Identify 95th percentile latency and any anomalies above 200ms."
    )

    print(f"\n[Dispatched Task]: {task}\n")
    final_output = ""

    # 3. Stream agent execution loop
    async for message in team.run_stream(task=task):
        sender = getattr(message, "source", "AgentSwarm")
        content = getattr(message, "content", "")
        if content:
            print(f"[{sender}]:\n{content}\n" + "-" * 40)
            final_output = str(content)

    # 4. Human Approval Gate
    approved = human_in_the_loop_gate(final_output)
    if approved:
        print("\n[Pipeline Status]: Artifact APPROVED by validation gate. Deployed successfully.")
        sys.exit(0)
    else:
        print("\n[Pipeline Status]: Artifact REJECTED by validator. Halting.")
        sys.exit(1)

if __name__ == "__main__":
    asyncio.run(run_pipeline())
