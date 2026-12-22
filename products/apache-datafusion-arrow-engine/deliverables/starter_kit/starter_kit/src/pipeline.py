import argparse
import os
import time
import yaml
import pyarrow as pa
from lakehouse_generator import generate_partitioned_lakehouse
from engine import LakehouseEngine

def load_config(path: str = "config.yaml") -> dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)

def run():
    parser = argparse.ArgumentParser(description="DataFusion & Arrow Lakehouse Engine Starter")
    parser.add_argument("--config", default="config.yaml", help="Path to configuration YAML")
    parser.add_argument("--explain", action="store_true", help="Print physical execution plan")
    parser.add_argument("--force-regen", action="store_true", help="Force regeneration of test data")
    args = parser.parse_args()

    config = load_config(args.config)
    lakehouse_cfg = config["lakehouse"]
    engine_cfg = config["engine"]

    base_dir = lakehouse_cfg["base_path"]
    if args.force_regen or not os.path.exists(base_dir):
        print("Generating partitioned lakehouse dataset...")
        generate_partitioned_lakehouse(
            base_dir=base_dir,
            regions=lakehouse_cfg["regions"],
            records_per_partition=lakehouse_cfg["num_records_per_partition"]
        )

    engine = LakehouseEngine(engine_cfg)
    engine.register_lakehouse_table("events", base_dir)

    query = """
    SELECT
        event_type,
        COUNT(1) AS total_events,
        ROUND(AVG(latency_ms), 2) AS avg_latency,
        ROUND(MAX(calculate_anomaly_score(latency_ms, payload_size)), 4) AS max_anomaly_score,
        SUM(CASE WHEN is_error THEN 1 ELSE 0 END) AS error_count
    FROM events
    WHERE latency_ms > 20.0
    GROUP BY event_type
    ORDER BY total_events DESC
    """

    if args.explain:
        print("\n--- Query Physical Execution Plan ---")
        print(engine.explain(query, verbose=False))

    print("\n--- Executing Columnar Lakehouse Query ---")
    start_time = time.perf_counter()
    data_frame = engine.execute_sql(query)
    record_batches = data_frame.collect()
    duration_ms = (time.perf_counter() - start_time) * 1000.0

    total_rows = sum(b.num_rows for b in record_batches)
    combined_table = pa.Table.from_batches(record_batches)

    print(f"Execution finished in {duration_ms:.2f} ms. Result rows: {total_rows}")
    print("\nQuery Results (Arrow Table):")
    print(combined_table.to_pandas().to_string(index=False))

    # Zero-copy verification
    print("\n--- Arrow In-Memory Schema ---")
    for field in combined_table.schema:
        print(f"Column: {field.name:<20} Type: {field.type}")

if __name__ == "__main__":
    run()
