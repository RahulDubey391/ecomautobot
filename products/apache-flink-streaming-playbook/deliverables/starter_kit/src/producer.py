import json
import os
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "financial_transactions")

CURRENCIES = ["USD", "EUR", "GBP", "JPY"]
MERCHANTS = ["cloud_store", "stream_mart", "data_flow_coffee", "lakehouse_fuel"]
USERS = [f"usr_{i:04d}" for i in range(1, 101)]


def delivery_report(err, msg):
    if err is not None:
        print(f"[Producer] Message delivery failed: {err}")


def build_transaction():
    # Generate base transaction
    is_anomaly = random.random() < 0.05
    base_amount = round(random.uniform(5.0, 500.0), 2)
    amount = base_amount * 10 if is_anomaly else base_amount

    # Introduce small random event-time skew (out-of-orderness)
    skew_seconds = random.randint(-4, 0)
    event_time = datetime.now(timezone.utc).timestamp() + skew_seconds
    event_dt = datetime.fromtimestamp(event_time, tz=timezone.utc)

    return {
        "transaction_id": f"tx_{int(time.time()*1000)}_{random.randint(1000, 9999)}",
        "user_id": random.choice(USERS),
        "merchant_id": random.choice(MERCHANTS),
        "currency": random.choice(CURRENCIES),
        "amount": amount,
        "status": "FLAGGED" if is_anomaly else "COMPLETED",
        "event_timestamp": event_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    }


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "tx-stream-generator",
        "acks": "1"
    })

    print(f"[Producer] Streaming transactions to topic '{TOPIC}' on {BOOTSTRAP_SERVERS}...")
    try:
        while True:
            record = build_transaction()
            payload = json.dumps(record).encode("utf-8")
            producer.produce(
                topic=TOPIC,
                key=record["user_id"].encode("utf-8"),
                value=payload,
                on_delivery=delivery_report
            )
            producer.poll(0)
            time.sleep(0.05)  # ~20 records/sec
    except KeyboardInterrupt:
        print("\n[Producer] Stopping producer...")
    finally:
        producer.flush()
        print("[Producer] All buffered messages flushed.")


if __name__ == "__main__":
    main()
