import io
import json
import struct
import time
import uuid
import random
from datetime import datetime, timezone
import requests
from confluent_kafka import Producer
import fastavro

SCHEMA_REGISTRY_URL = "http://localhost:18081"
KAFKA_BROKER = "localhost:19092"
TOPIC = "financial.transactions"

AVRO_SCHEMA = {
    "type": "record",
    "name": "Transaction",
    "namespace": "com.lakehouse.finance",
    "fields": [
        {"name": "transaction_id", "type": "string"},
        {"name": "account_id", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "currency", "type": "string"},
        {"name": "merchant", "type": "string"},
        {"name": "timestamp_ms", "type": "long"},
    ],
}

PARSED_SCHEMA = fastavro.parse_schema(AVRO_SCHEMA)


def register_schema(subject: str, schema_dict: dict) -> int:
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions"
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    payload = {"schema": json.dumps(schema_dict)}
    res = requests.post(url, headers=headers, json=payload, timeout=5)
    if res.status_code in (200, 409):
        res = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest", timeout=5)
        return res.json()["id"]
    res.raise_for_status()
    return res.json()["id"]


def encode_avro_wire_format(schema_id: int, record: dict) -> bytes:
    # Wire format: [Magic Byte 0x00] [4-byte Schema ID (Big-Endian)] [Avro Binary Payload]
    out = io.BytesIO()
    out.write(struct.pack(">bI", 0, schema_id))
    fastavro.schemaless_writer(out, PARSED_SCHEMA, record)
    return out.getvalue()


def generate_event() -> dict:
    currencies = ["USD", "EUR", "GBP", "JPY", "CAD"]
    merchants = ["CloudServer Ltd", "Apex Hardware", "Subtle Coffee", "DataLake IO", "Acme SaaS"]
    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": f"acct-{random.randint(1000, 9999)}",
        "amount": round(random.uniform(5.50, 4800.00), 2),
        "currency": random.choice(currencies),
        "merchant": random.choice(merchants),
        "timestamp_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
    }


def main():
    print("[1/3] Registering Avro schema with Redpanda Schema Registry...")
    schema_id = register_schema(f"{TOPIC}-value", AVRO_SCHEMA)
    print(f" Schema registered with ID: {schema_id}")

    conf = {
        "bootstrap.servers": KAFKA_BROKER,
        "client.id": "fast-event-producer",
        "linger.ms": 5,
        "acks": "1",
    }
    producer = Producer(conf)

    print("[2/3] Emitting synthetic financial transactions...")
    total_events = 250
    start_time = time.perf_counter()

    for i in range(total_events):
        record = generate_event()
        payload = encode_avro_wire_format(schema_id, record)
        producer.produce(
            topic=TOPIC,
            key=record["account_id"].encode("utf-8"),
            value=payload,
        )
        if i % 50 == 0:
            producer.poll(0)
            print(f"  Emitted {i}/{total_events} events...")

    producer.flush()
    elapsed = time.perf_counter() - start_time
    rate = total_events / elapsed
    print(f"[3/3] Completed {total_events} events in {elapsed:.3f}s ({rate:.1f} events/sec) to topic '{TOPIC}'.")


if __name__ == "__main__":
    main()
