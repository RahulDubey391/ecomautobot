import asyncio
import os
from dotenv import load_dotenv
from pydantic_ai.models.test import TestModel
from src.agent import create_support_agent, SupportTicketResolution, ActionTaken
from src.dependencies import build_seed_dependencies

load_dotenv()


async def main():
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    model_config = os.getenv("AGENT_MODEL", "test").strip()

    print("=" * 65)
    print("Production PydanticAI & Type-Safe Agent Engine - Runner")
    print("=" * 65)

    if api_key and model_config != "test":
        model_identifier = f"openai:{model_config}"
        print(f"[*] Initializing Live Agent with model: {model_identifier}")
        agent = create_support_agent(model_override=model_identifier)
    else:
        print("[*] Running in DETERMINISTIC TEST MODE (TestModel)")
        print("    Set OPENAI_API_KEY and AGENT_MODEL in .env for live API inference.")
        # Prepare custom TestModel that supplies deterministic structured data
        deterministic_model = TestModel(
            custom_result_text=SupportTicketResolution(
                summary="Order ord_001 investigated; successfully verified status.",
                actions_performed=[ActionTaken.STATUS_LOOKUP],
                customer_message="Your package ord_001 was delivered. Tracking ID: TRK-991283-A.",
                requires_human_escalation=False,
                confidence_score=0.98
            ).model_dump_json()
        )
        agent = create_support_agent(model_override=deterministic_model)

    deps = build_seed_dependencies(customer_id="cust_101", tier="premium")
    user_prompt = "Hi, where is my package for order ord_001? It has been a few days."

    print(f"\n[User Prompt]: {user_prompt}")
    print("[*] Invoking Agent with injected runtime dependencies...")

    result = await agent.run(user_prompt, deps=deps)
    output: SupportTicketResolution = result.data

    print("\n--- Structured Output Verified ---")
    print(f"Summary:               {output.summary}")
    print(f"Actions:               {[a.value for a in output.actions_performed]}")
    print(f"Customer Message:      {output.customer_message}")
    print(f"Escalation Needed:     {output.requires_human_escalation}")
    print(f"Confidence Score:      {output.confidence_score}")
    print("=" * 65)


if __name__ == "__main__":
    asyncio.run(main())
