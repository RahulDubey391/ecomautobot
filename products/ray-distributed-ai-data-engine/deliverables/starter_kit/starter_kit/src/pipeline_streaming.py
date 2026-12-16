import os
import time
import shutil
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import ray
from ray.data.context import DataContext


def generate_mock_raw_data(data_dir: str, num_partitions: int = 4, rows_per_partition: int = 2500):
    os.makedirs(data_dir, exist_ok=True)
    categories = ["tech", "finance", "healthcare", "energy"]
    
    for part_idx in range(num_partitions):
        table = pa.Table.from_arrays(
            [
                pa.array([f"doc_{part_idx}_{i}" for i in range(rows_per_partition)]),
                pa.array(np.random.choice(categories, size=rows_per_partition)),
                pa.array([f"Sample content chunk for tokenization {i}" for i in range(rows_per_partition)]),
                pa.array(np.random.uniform(0.1, 10.0, size=rows_per_partition).astype(np.float32)),
            ],
            names=["id", "category", "content", "priority_score"]
        )
        file_path = os.path.join(data_dir, f"input_part_{part_idx}.parquet")
        pq.write_table(table, file_path)


def clean_and_normalize(batch: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    normalized_texts = [text.strip().lower() for text in batch["content"]]
    lengths = np.array([len(text) for text in normalized_texts], dtype=np.int32)
    filtered_priority = batch["priority_score"] * 1.05
    
    return {
        "id": batch["id"],
        "category": batch["category"],
        "normalized_content": np.array(normalized_texts, dtype=object),
        "char_length": lengths,
        "adjusted_priority": filtered_priority.astype(np.float32)
    }


def run_streaming_pipeline(input_dir: str, output_dir: str):
    if ray.is_initialized():
        ray.shutdown()
    ray.init(ignore_reinit_error=True)

    # Tune streaming buffer caps and memory limits
    ctx = DataContext.get_current()
    ctx.target_max_block_size = 32 * 1024 * 1024  # 32MB blocks
    ctx.execution_options.resource_limits.object_store_memory = 500 * 1024 * 1024

    print(f"[Pipeline] Reading Parquet files from {input_dir}...")
    dataset = ray.data.read_parquet(input_dir)

    print("[Pipeline] Transforming streaming data...")
    # Apply batch transformations and filter high priority items
    processed_ds = (
        dataset.map_batches(clean_and_normalize, batch_format="numpy", batch_size=512)
        .filter(lambda row: row["char_length"] > 10 and row["adjusted_priority"] > 1.0)
    )

    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)

    print(f"[Pipeline] Writing streaming output to {output_dir}...")
    processed_ds.write_parquet(output_dir)
    
    # Validate and summarize
    summary_ds = ray.data.read_parquet(output_dir)
    row_count = summary_ds.count()
    print(f"[Pipeline] Successfully processed and wrote {row_count} records.")
    sample = summary_ds.take(2)
    print("[Pipeline] Sample output row:", sample[0])


if __name__ == "__main__":
    data_root = os.path.join(os.getcwd(), "artifacts")
    raw_data_path = os.path.join(data_root, "raw_inputs")
    processed_data_path = os.path.join(data_root, "processed_sink")

    start_time = time.time()
    generate_mock_raw_data(raw_data_path, num_partitions=4, rows_per_partition=2000)
    run_streaming_pipeline(raw_data_path, processed_data_path)
    print(f"[Pipeline] Pipeline finished in {time.time() - start_time:.2f} seconds.")
