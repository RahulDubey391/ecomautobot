from enum import Enum
from typing import List, Optional
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext
from pydantic_ai.models.test import TestModel
from src.dependencies import SupportAgentDeps


class ActionTaken(str, Enum):
    STATUS_LOOKUP = "status_lookup"
    REFUND_ISSUED = "refund_issued"
    REFUND_DENIED = "refund_denied"
    ESCALATED_TO_HUMAN = "escalated_to_human"
    GENERAL_INQUIRY = "general_inquiry"


class SupportTicketResolution(BaseModel):
    """Strict schema for the Agent's final response."""
    summary: str = Field(description="Summary of the customer situation and outcome.")
    actions_performed: List[ActionTaken] = Field(description="Sequence of actions executed.")
    customer_message: str = Field(description="Direct reply message for the user.")
    requires_human_escalation: bool = Field(default=False)
    confidence_score: float = Field(ge=0.0, le=1.0, description="Confidence score between 0.0 and 1.0")


def create_support_agent(model_override=None) -> Agent[SupportAgentDeps, SupportTicketResolution]:
    """Factory to instantiate the type-safe support agent."""
    agent: Agent[SupportAgentDeps, SupportTicketResolution] = Agent(
        model=model_override if model_override is not None else "test",
        deps_type=SupportAgentDeps,
        result_type=SupportTicketResolution,
        retries=2
    )

    @agent.system_prompt
    async def dynamic_system_prompt(ctx: RunContext[SupportAgentDeps]) -> str:
        cust = ctx.deps.customer
        return (
            f"You are an automated support engineer. Active Customer: {cust.customer_id} "
            f"(Tier: {cust.tier.upper()}). "
            "Always check order details via tools before taking action. "
            "VIP and Premium customers may receive refunds up to $100 (10000 cents) without supervisor override. "
            "Standard customers require human escalation for orders over $50. "
            "Always respond with the strict SupportTicketResolution schema."
        )

    @agent.tool
    async def lookup_order(ctx: RunContext[SupportAgentDeps], order_id: str) -> str:
        """Look up detailed tracking and fulfillment information for an order ID."""
        order = ctx.deps.get_order(order_id)
        if not order:
            return f"Order '{order_id}' not found in customer records."
        return (
            f"Order {order.order_id}: status={order.status}, "
            f"amount_cents={order.amount_cents}, tracking={order.tracking_number}"
        )

    @agent.tool
    async def process_refund(ctx: RunContext[SupportAgentDeps], order_id: str, reason: str) -> str:
        """Issue a refund if policy limits permit."""
        order = ctx.deps.get_order(order_id)
        if not order:
            return f"Cannot refund: order '{order_id}' does not exist."

        cust = ctx.deps.customer
        max_automated_cents = 10000 if cust.tier in ("premium", "vip") else 5000

        if order.amount_cents > max_automated_cents:
            return (
                f"Refund rejected: amount ({order.amount_cents} cents) exceeds "
                f"automated threshold ({max_automated_cents} cents) for tier '{cust.tier}'. "
                "Must escalate to human."
            )

        order.status = "cancelled"
        ctx.deps.record_refund(order_id, order.amount_cents, reason)
        return f"Refund of {order.amount_cents} cents successfully recorded for order {order_id}."

    return agent
