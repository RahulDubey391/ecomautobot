from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional
from pydantic import BaseModel, Field


class OrderRecord(BaseModel):
    order_id: str
    customer_id: str
    amount_cents: int
    status: str = Field(description="Status: 'shipped', 'delivered', 'processing', 'cancelled'")
    tracking_number: Optional[str] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class CustomerAccount(BaseModel):
    customer_id: str
    tier: str = Field(description="Customer tier: 'standard', 'premium', 'vip'")
    lifetime_spend_cents: int = 0
    is_blocked: bool = False


@dataclass
class SupportAgentDeps:
    """Runtime dependencies injected into the agent context."""
    customer: CustomerAccount
    order_database: Dict[str, OrderRecord] = field(default_factory=dict)
    refund_audit_log: list[str] = field(default_factory=list)

    def get_order(self, order_id: str) -> Optional[OrderRecord]:
        return self.order_database.get(order_id)

    def record_refund(self, order_id: str, amount_cents: int, reason: str) -> None:
        self.refund_audit_log.append(
            f"Order={order_id} Amount={amount_cents} Reason='{reason}' Time={datetime.now(timezone.utc).isoformat()}"
        )


def build_seed_dependencies(customer_id: str = "cust_987", tier: str = "premium") -> SupportAgentDeps:
    """Factory to generate deterministic seed state for runs and tests."""
    orders = {
        "ord_001": OrderRecord(
            order_id="ord_001",
            customer_id=customer_id,
            amount_cents=4500,
            status="delivered",
            tracking_number="TRK-991283-A"
        ),
        "ord_002": OrderRecord(
            order_id="ord_002",
            customer_id=customer_id,
            amount_cents=12000,
            status="processing",
            tracking_number=None
        ),
    }
    account = CustomerAccount(
        customer_id=customer_id,
        tier=tier,
        lifetime_spend_cents=16500,
        is_blocked=False
    )
    return SupportAgentDeps(customer=account, order_database=orders)
