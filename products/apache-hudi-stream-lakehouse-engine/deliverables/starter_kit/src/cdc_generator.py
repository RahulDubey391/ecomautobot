import os
import time
import json
import random
import argparse
from datetime import datetime, timezone
from faker import Faker

fake = Faker()

REGIONS = ["us-east", "us-west", "eu-central", "ap-southeast"]
STATUSES = ["PENDING", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]

def generate_cdc_records(batch_index: int, events_per_batch: int, active_orders: dict) -> list:
    """
    Simulates CDC events: Inserts (I), Updates (U), and Deletes (D).
    """
    events = []
    now_epoch_ms = int(time.time() * 1000)
    
    for _ in range(events_per_batch):
        # 60% chance Insert, 30% Update, 10% Delete (if orders exist)
        rand = random.random()
        if rand < 0.60 or not active_orders:
            order_id = f"ord-{fake.uuid4()[:8]}"
            region = random.choice(REGIONS)
            record = {
                "order_id": order_id,
                "customer_id": f"cust-{fake.random_int(min=1000, max=9999)}",
                "region": region,
                "amount": round(random.uniform(10.0, 500.0), 2),
                "status": "PENDING",
                "updated_at": now_epoch_ms,
                "op": "I"
            }
            active_orders[order_id] = record
            events.append(record)
        elif rand < 0.90:
            # Update existing order
            order_id = random.choice(list(active_orders.keys()))
            existing = active_orders[order_id]
            next_status = random.choice(STATUSES)
            new_amount = round(existing["amount"] + random.uniform(-10.0, 50.0), 2)
            record = {
                "order_id": order_id,
                "customer_id": existing["customer_id"],
                "region": existing["region"],
                "amount": max(new_amount, 5.0),
                "status": next_status,
                "updated_at": now_epoch_ms,
                "op": "U"
            }
            active_orders[order_id] = record
            events.append(record)
        else:
            # Delete existing order (Hard/Soft CDC deletion)
            order_id = random.choice(list(active_orders.keys()))
            existing = active_orders.pop(order_id)
            record = {
                "order_id": order_id,
                "customer_id": existing["customer_id"],
                "region": existing["region"],
                "amount": existing["amount"],
                "status": "DELETED",
                "updated_at": now_epoch_ms,
                "op": "D"
            }
            events.append(record)
            
    return events

def main():
    parser = argparse.ArgumentParser(description="CDC Stream Event Generator")
    parser.add_argument("--output-dir", type=str, default="./data/cdc_stream", help="Output directory for CDC files")
    parser.add_argument("--batches", type=int, default=3, help="Number of batches to generate")
    parser.add_argument("--events-per-batch", type=int, default=50, help="Events per batch")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    active_orders = {}
    print(f"[*] Generating {args.batches} CDC batches to {args.output_dir}...")

    for b in range(args.batches):
        events = generate_cdc_records(b, args.events_per_batch, active_orders)
        file_path = os.path.join(args.output_dir, f"cdc_batch_{int(time.time()*1000)}_{b}.json")
        with open(file_path, "w") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
        print(f" -> Written {len(events)} events to {file_path}")
        time.sleep(1.0)

    print(f"[*] CDC generation complete. Active non-deleted orders tracked: {len(active_orders)}")

if __name__ == "__main__":
    main()
