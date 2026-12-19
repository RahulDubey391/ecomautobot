from __future__ import annotations
import re
import json
import datetime
from typing import Any, Dict, List, Tuple
from rich.console import Console
from rich.table import Table
from src.contract_engine import DataContract, ContractField

console = Console()

class StreamEnforcementEngine:
    """
    Evaluates real-time streaming payloads (e.g. Kafka/Kinesis)
    against a Data Contract, routing conforming events to the Lakehouse
    and non-conforming events to a Dead-Letter Queue (DLQ).
    """

    def __init__(self, contract: DataContract):
        self.contract = contract
        self.field_map = contract.get_field_map()

    def validate_record(self, record: Dict[str, Any]) -> Tuple[bool, List[str]]:
        errors: List[str] = []

        # Check required fields
        for field_name, field in self.field_map.items():
            if field.required and (field_name not in record or record[field_name] is None):
                errors.append(f"Missing required field: '{field_name}'")

        # Validate types and constraints
        for k, v in record.items():
            if k not in self.field_map:
                # Open-world vs closed-world: contracts flag undeclared columns
                errors.append(f"Undeclared schema drift: Column '{k}' not found in contract")
                continue

            field = self.field_map[k]
            if v is None and not field.required:
                continue

            # Basic Type Checks
            if field.type == "string" and not isinstance(v, str):
                errors.append(f"Type mismatch on '{k}': expected string, got {type(v).__name__}")
            elif field.type == "integer" and not (isinstance(v, int) and not isinstance(v, bool)):
                errors.append(f"Type mismatch on '{k}': expected integer, got {type(v).__name__}")
            elif field.type == "float" and not isinstance(v, (int, float)):
                errors.append(f"Type mismatch on '{k}': expected float, got {type(v).__name__}")
            elif field.type == "timestamp":
                try:
                    datetime.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
                except ValueError:
                    errors.append(f"Invalid ISO-8601 timestamp format for '{k}': {v}")

            # Constraints Checks
            if field.constraints:
                c = field.constraints
                if c.pattern and isinstance(v, str):
                    if not re.match(c.pattern, v):
                        errors.append(f"Regex constraint failed on '{k}': '{v}' !~ '{c.pattern}'")
                if c.enum and v not in c.enum:
                    errors.append(f"Enum constraint failed on '{k}': '{v}' not in {c.enum}")
                if c.minimum is not None and isinstance(v, (int, float)):
                    if v < c.minimum:
                        errors.append(f"Constraint violated on '{k}': value {v} < minimum {c.minimum}")

        return len(errors) == 0, errors

    def process_batch(self, stream_batch: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        accepted = []
        dead_letter_queue = []

        for item in stream_batch:
            is_valid, reasons = self.validate_record(item)
            if is_valid:
                accepted.append(item)
            else:
                dlq_record = {
                    "original_payload": item,
                    "contract": self.contract.dataset,
                    "contract_version": self.contract.contractVersion,
                    "rejection_reasons": reasons,
                    "quarantined_at": datetime.datetime.utcnow().isoformat() + "Z"
                }
                dead_letter_queue.append(dlq_record)

        return accepted, dead_letter_queue

if __name__ == "__main__":
    contract = DataContract.from_yaml_file("contracts/orders_contract.yaml")
    engine = StreamEnforcementEngine(contract)

    test_payloads = [
        # Valid Record
        {
            "order_id": "550e8400-e29b-41d4-a716-446655440000",
            "customer_id": "cust_99812",
            "order_status": "COMPLETED",
            "total_amount_cents": 4999,
            "currency": "USD",
            "item_count": 2,
            "discount_code": "SPRING20",
            "created_at_utc": "2025-01-15T10:30:00Z"
        },
        # Invalid Record: Invalid UUID format, negative amount, unapproved status
        {
            "order_id": "invalid-id-123",
            "customer_id": "cust_11204",
            "order_status": "SHIPPED_LEGACY",
            "total_amount_cents": -100,
            "currency": "USD",
            "item_count": 1,
            "created_at_utc": "2025-01-15T11:00:00Z"
        },
        # Schema Drift Record: Upstream added undocumented sensitive field 'card_cvv'
        {
            "order_id": "123e4567-e89b-12d3-a456-426614174000",
            "customer_id": "cust_44512",
            "order_status": "PENDING",
            "total_amount_cents": 1250,
            "currency": "EUR",
            "item_count": 1,
            "card_cvv": "342",
            "created_at_utc": "2025-01-15T11:15:00Z"
        }
    ]

    passed, dlq = engine.process_batch(test_payloads)

    console.print(f"\n[bold green]✓ Verified & Committed to Lakehouse:[/bold green] {len(passed)} records")
    console.print(f"[bold red]✗ Quarantined to Dead-Letter Queue (DLQ):[/bold red] {len(dlq)} records\n")

    table = Table(title="Dead-Letter Queue (DLQ) Quarantine Inspector")
    table.add_column("Order ID", style="cyan")
    table.add_column("Violations", style="red")

    for item in dlq:
        oid = item["original_payload"].get("order_id", "<MISSING>")
        table.add_row(oid, "\n".join(item["rejection_reasons"]))

    console.print(table)
