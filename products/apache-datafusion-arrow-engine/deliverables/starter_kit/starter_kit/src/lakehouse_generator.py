import os
import shutil
import random
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta

def generate_partitioned_lakehouse(base_dir: str, regions: list, records_per_partition: int):
    """Generates a multi-partition Parquet lakehouse with rich column statistics."""
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)

    schema = pa.schema([
        ("event_id", pa.string()),
        ("user_id", pa.int64()),
        ("timestamp", pa.timestamp("ms")),
        ("event_type", pa.dictionary(pa.int8(), pa.string())),
        ("latency_ms", pa.float64()),
        ("payload_size", pa.int32()),
        ("is_error", pa.bool_())
    ])

    event_types = ["view", "click", "purchase", "refresh", "checkout"]
    base_time = datetime(2025, 1, 1, 0, 0, 0)

    for region in regions:
        for day_offset in range(3):
            date_str = (base_time + timedelta(days=day_offset)).strftime("%Y-%m-%d")
            partition_dir = os.path.join(base_dir, f"region={region}", f"date={date_str}")
            os.makedirs(partition_dir, exist_ok=True)
            file_path = os.path.join(partition_dir, "data.parquet")

            event_ids = [f"evt_{region}_{day_offset}_{i}" for i in range(records_per_partition)]
            user_ids = [random.randint(1000, 9999) for _ in range(records_per_partition)]
            timestamps = [base_time + timedelta(days=day_offset, seconds=i % 86400) for i in range(records_per_partition)]
            types = [random.choice(event_types) for _ in range(records_per_partition)]
            latencies = [random.uniform(5.0, 850.0) if random.random() > 0.05 else random.uniform(1000.0, 5000.0) for _ in range(records_per_partition)]
            payload_sizes = [random.randint(64, 4096) for _ in range(records_per_partition)]
            errors = [random.random() < 0.03 for _ in range(records_per_partition)]

            table = pa.Table.from_arrays([
                pa.array(event_ids, pa.string()),
                pa.array(user_ids, pa.int64()),
                pa.array(timestamps, pa.timestamp("ms")),
                pa.array(types).dictionary_encode(),
                pa.array(latencies, pa.float64()),
                pa.array(payload_sizes, pa.int32()),
                pa.array(errors, pa.bool_())
            ], schema=schema)

            pq.write_table(
                table,
                file_path,
                compression="SNAPPY",
                write_statistics=True,
                use_dictionary=True,
                row_group_size=10000
            )

    print(f"Successfully generated lakehouse dataset at: {base_dir}")

if __name__ == "__main__":
    generate_partitioned_lakehouse("./data/lakehouse/events", ["us-east-1", "eu-west-1"], 10000)
