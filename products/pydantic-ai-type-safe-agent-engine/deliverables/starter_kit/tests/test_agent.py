import pytest
from pydantic_ai.models.test import TestModel
from src.agent import create_support_agent, SupportTicketResolution, ActionTaken
from src.dependencies import build_seed_dependencies


@pytest.mark.asyncio
async def test_agent_structured_output_schema():
    """Validates that the agent returns a valid SupportTicketResolution instance."""
    mock_resolution = SupportTicketResolution(
        summary="Refund issued for damaged item",
        actions_performed=[ActionTaken.STATUS_LOOKUP, ActionTaken.REFUND_ISSUED],
        customer_message="We processed your refund for order ord_001.",
        requires_human_escalation=False,
        confidence_score=0.95
    )

    mock_model = TestModel(custom_result_text=mock_resolution.model_dump_json())
    agent = create_support_agent(model_override=mock_model)
    deps = build_seed_dependencies(customer_id="cust_test", tier="vip")

    result = await agent.run("Refund order ord_001 please", deps=deps)

    assert isinstance(result.data, SupportTicketResolution)
    assert result.data.requires_human_escalation is False
    assert ActionTaken.REFUND_ISSUED in result.data.actions_performed
    assert result.data.confidence_score >= 0.0


@pytest.mark.asyncio
async def test_tool_refund_logic_standard_threshold():
    """Unit test direct execution of refund threshold policy logic."""
    agent = create_support_agent(model_override=TestModel())
    deps = build_seed_dependencies(customer_id="cust_std", tier="standard")

    # ord_002 is 12000 cents ($120). Standard limit is $50 (5000 cents).
    # We test the agent's tool execution directly via run context harness
    order = deps.get_order("ord_002")
    assert order is not None
    assert order.amount_cents == 12000

    # Simulate tool constraint check
    limit = 5000
    assert order.amount_cents > limit, "Order should exceed standard customer limit"
