import time
import numpy as np
import ray


class LLMBatchPredictor:
    """Actor pool class simulating tensor-parallel batch LLM inference."""

    def __init__(self, model_tag: str = "llama-3-8b-instruct", max_batch_size: int = 64):
        self.model_tag = model_tag
        self.max_batch_size = max_batch_size
        # Warmup engine state
        self.kv_cache_budget_mb = 512
        self._embedding_weights = np.random.randn(128, 64).astype(np.float32)
        print(f"[Worker Initialized] {self.model_tag} ready for batch inference.")

    def __call__(self, batch: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
        prompts = batch["prompt"]
        batch_size = len(prompts)
        
        # Simulated low-latency tokenization and KV cache generation
        token_counts = np.array([max(len(p.split()), 1) for p in prompts], dtype=np.int32)
        latency_sim = 0.005 + (batch_size * 0.0005)
        time.sleep(latency_sim)

        # Generate deterministic mock embeddings and completions
        completions = [
            f"Response from {self.model_tag} for prompt ID [{batch['prompt_id'][i]}]: processed {token_counts[i]} input tokens."
            for i in range(batch_size)
        ]
        confidence_scores = np.random.uniform(0.85, 0.99, size=batch_size).astype(np.float32)

        return {
            "prompt_id": batch["prompt_id"],
            "completion": np.array(completions, dtype=object),
            "token_count": token_counts,
            "confidence": confidence_scores
        }


def run_distributed_batch_inference():
    if not ray.is_initialized():
        ray.init(ignore_reinit_error=True)

    print("[Batch Engine] Constructing synthetic inference workload...")
    dataset_size = 5000
    dataset = ray.data.range(dataset_size).map(
        lambda row: {
            "prompt_id": row["id"],
            "prompt": f"Explain the internal architecture of Ray Data stream executor for record #{row['id']}"
        }
    )

    print(f"[Batch Engine] Dispatching {dataset_size} items across actor pool...")
    start = time.perf_counter()

    # Utilize Ray ActorPoolStrategy with controlled concurrency
    predictions = dataset.map_batches(
        LLMBatchPredictor,
        compute=ray.data.ActorPoolStrategy(min_size=2, max_size=4),
        batch_size=128,
        batch_format="numpy"
    )

    # Force execution and materialize output statistics
    results = predictions.take_all()
    duration = time.perf_counter() - start
    throughput = len(results) / duration

    print(f"[Batch Engine] Completed {len(results)} inferences in {duration:.2f}s ({throughput:.1f} req/s).")
    print("[Batch Engine] Sample completion:", results[0])


if __name__ == "__main__":
    run_distributed_batch_inference()
