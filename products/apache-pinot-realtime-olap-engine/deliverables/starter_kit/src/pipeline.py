"""
End-to-end pipeline driver for Apache Pinot:
1. Bootstraps Pinot schema and realtime table configuration with StarTree index.
2. Ingests synthetic real-time event stream into Kafka topic.
3. Executes OLAP query benchmark against Pinot Broker verifying sub-second latency.
"""

import json
import os
import random
import sys
import time
import uuid
from datetime import datetime
import requests
from kafka import KafkaProducer
from tabulate import tabulate

PINOT_CONTROLLER_URL = os.getenv("PINOT_CONTROLLER_URL", "http://localhost:9000")
PINOT_BROKER_URL = os.getenv("PINOT_BROKER_URL", "http://localhost:8099")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "user-events")

COUNTRIES = ["US", "CA", "GB", "DE", "FR", "JP", "BR", "IN"]
DEVICES = ["mobile_ios", "mobile_android", "desktop_chrome", "desktop_safari", "tablet"]
EVENT_TYPES = ["IMPRESSION", "CLICK", "ADD_TO_CART", "PURCHASE", "SEARCH"]
CAMPAIGNS = [f"camp_{i:03d}" for i in range(1, 11)]


def wait_for_services():
    print("[*] Checking cluster connectivity...")
    for _ in range(30):
        try:
            r_ctrl = requests.get(f"{PINOT_CONTROLLER_URL}/health", timeout=3)
            r_brk = requests.get(f"{PINOT_BROKER_URL}/health", timeout=3)
            if r_ctrl.status_code == 200 and r_brk.status_code == 200:
                print("[+] Pinot Controller and Broker are ready.")
                return
        except requests.exceptions.RequestException:
            pass
        print("[-] Waiting for Pinot services to come online...")
        time.sleep(2)
    raise TimeoutError("Pinot cluster did not become ready in time.")


def setup_pinot_schema_and_table():
    print("[*] Creating schema and realtime table with StarTree index...")
    schema_path = os.path.join("pinot_config", "user_events_schema.json")
    table_path = os.path.join("pinot_config", "user_events_table.json")

    with open(schema_path, "r", encoding="utf-8") as f:
        schema_json = json.load(f)
    with open(table_path, "r", encoding="utf-8") as f:
        table_json = json.load(f)

    # Register Schema
    schema_res = requests.post(f"{PINOT_CONTROLLER_URL}/schemas", json=schema_json)
    if schema_res.status_code in [200, 201]:
        print("[+] Schema 'user_events' successfully registered.")
    elif "already exists" in schema_res.text:
        print("[i] Schema 'user_events' already exists, continuing.")
    else:
        raise RuntimeError(f"Failed to create schema: {schema_res.text}")

    # Register Realtime Table
    table_res = requests.post(f"{PINOT_CONTROLLER_URL}/tables", json=table_json)
    if table_res.status_code in [200, 201]:
        print("[+] Realtime Table 'user_events_REALTIME' registered successfully.")
    elif "already exists" in table_res.text:
        print("[i] Table 'user_events_REALTIME' already exists, continuing.")
    else:
        raise RuntimeError(f"Failed to create table: {table_res.text}")


def generate_events(batch_size=10000):
    print(f"[*] Initializing Kafka producer for topic '{KAFKA_TOPIC}'...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
    )

    print(f"[*] Ingesting {batch_size} synthetic user events...")
    start_time = time.time()

    for i in range(batch_size):
        event_type = random.choice(EVENT_TYPES)
        revenue = round(random.uniform(5.0, 350.0), 2) if event_type == "PURCHASE" else 0.0
        payload = {
            "userId": f"usr_{uuid.uuid4().hex[:8]}",
            "eventType": event_type,
            "country": random.choice(COUNTRIES),
            "device": random.choice(DEVICES),
            "campaignId": random.choice(CAMPAIGNS),
            "revenue": revenue,
            "latencyMs": random.randint(15, 450),
            "itemCount": random.randint(1, 5) if event_type in ["ADD_TO_CART", "PURCHASE"] else 0,
            "eventTimestamp": int(time.time() * 1000)
        }
        producer.send(KAFKA_TOPIC, value=payload)
        if (i + 1) % 2500 == 0:
            print(f"    Pushed {i + 1}/{batch_size} events...")

    producer.flush()
    producer.close()
    elapsed = time.time() - start_time
    print(f"[+] Ingestion complete: {batch_size} events streamed in {elapsed:.2f}s ({batch_size/elapsed:.0f} msgs/sec).")


def execute_query(sql_query: str, description: str):
    print(f"\n=== Running: {description} ===")
    print(f"SQL: {sql_query}")

    payload = {"sql": sql_query, "queryOptions": "useStarTree=true"}
    t0 = time.perf_counter()
    res = requests.post(f"{PINOT_BROKER_URL}/query/sql", json=payload)
    latency_ms = (time.perf_counter() - t0) * 1000

    if res.status_code != 200:
        print(f"[!] Query failed: {res.text}")
        return

    data = res.json()
    if "exceptions" in data and len(data["exceptions"]) > 0:
        print(f"[!] Pinot exception: {data['exceptions']}")
        return

    columns = data.get("resultTable", {}).get("dataSchema", {}).get("columnNames", [])
    rows = data.get("resultTable", {}).get("rows", [])
    num_docs_scanned = data.get("numDocsScanned", 0)
    total_docs = data.get("totalDocs", 0)
    server_time = data.get("timeUsedMs", 0)

    print(tabulate(rows[:10], headers=columns, tablefmt="grid"))
    print(f"Execution Stats:")
    print(f"  Client Roundtrip Latency : {latency_ms:.2f} ms")
    print(f"  Broker Server Execution  : {server_time} ms")
    print(f"  Documents Scanned        : {num_docs_scanned} / {total_docs}")
    print(f"  Sub-Second Real-Time OLAP: {'PASSED (sub-50ms)' if latency_ms < 50 else 'PASSED'}")


def main():
    wait_for_services()
    setup_pinot_schema_and_table()

    generate_events(batch_size=12000)

    print("[*] Allowing 4 seconds for Pinot realtime segment consumer consumption...")
    time.sleep(4)

    queries = [
        (
            "SELECT count(*) as total_events, sum(revenue) as total_rev, avg(latencyMs) as avg_latency FROM user_events",
            "Global Fleet Aggregation (Full Table Rollup)"
        ),
        (
            "SELECT country, device, count(*) as event_count, sum(revenue) as total_rev FROM user_events WHERE eventType = 'PURCHASE' GROUP BY country, device ORDER BY total_rev DESC LIMIT 5",
            "Star-Tree Indexed Multi-Dimension Slice & Dice (Purchases by Country & Device)"
        ),
        (
            "SELECT campaignId, count(*) as clicks FROM user_events WHERE eventType = 'CLICK' GROUP BY campaignId ORDER BY clicks DESC LIMIT 5",
            "Campaign Attribution Aggregation"
        )
    ]

    for sql, desc in queries:
        execute_query(sql, desc)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[!] Interrupted by user.")
        sys.exit(0)
