import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
from rich.console import Console
from rich.progress import Progress

console = Console()

TENANTS = [f"tenant_{i:03d}" for i in range(1, 11)]
EVENT_TYPES = ["page_view", "checkout_started", "api_call", "payment_processed", "heartbeat"]

def generate_event() -> dict:
    return {
        "tenant_id": random.choice(TENANTS),
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "user_id": f"usr_{random.randint(1000, 9999)}",
        "duration_ms": random.choice([random.randint(10, 200), random.randint(201, 1500), random.randint(1501, 8000)]),
        "metadata": json.dumps({"client": "mobile" if random.random() > 0.5 else "web", "region": random.choice(["us-east", "eu-west", "ap-southeast"])}),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

def produce_events(bootstrap_servers: str, topic: str, total_events: int, batch_size: int):
    console.print(f"[bold green]Connecting to Kafka at {bootstrap_servers}...[/bold green]")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks=1,
        linger_ms=10,
        batch_size=batch_size * 256
    )

    console.print(f"[cyan]Emitting {total_events} analytical events into topic '{topic}'...[/cyan]")
    start_time = time.time()

    with Progress(console=console) as progress:
        task = progress.add_task("[magenta]Streaming events...", total=total_events)
        for i in range(0, total_events, batch_size):
            current_batch = min(batch_size, total_events - i)
            for _ in range(current_batch):
                producer.send(topic, value=generate_event())
            producer.flush()
            progress.update(task, advance=current_batch)

    elapsed = time.time() - start_time
    throughput = total_events / elapsed if elapsed > 0 else 0
    console.print(f"[bold green]Done! Produced {total_events} events in {elapsed:.2f}s ({throughput:,.0f} eps)[/bold green]")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="High-throughput Kafka analytical event producer.")
    parser.add_argument("--bootstrap", default="localhost:19092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="telemetry_events", help="Kafka topic name")
    parser.add_argument("--events", type=int, default=25000, help="Number of events to generate")
    parser.add_argument("--batch-size", type=int, default=1000, help="Batch buffer size")
    args = parser.parse_args()

    produce_events(args.bootstrap, args.topic, args.events, args.batch_size)
