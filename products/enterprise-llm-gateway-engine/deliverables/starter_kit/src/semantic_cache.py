import json
import hashlib
import numpy as np
from typing import Optional, Tuple, Dict, Any
import redis


def _normalized_vector(arr: np.ndarray) -> np.ndarray:
    norm = np.linalg.norm(arr)
    if norm == 0:
        return arr
    return arr / norm


class SemanticCacheManager:
    """
    Semantic Caching layer backed by Redis.
    Generates dense vector representations (via mock-deterministic hash embeddings
    or production embedding models) and calculates cosine similarity thresholds.
    """
    def __init__(self, redis_client: redis.Redis, threshold: float = 0.88, ttl: int = 86400):
        self.redis = redis_client
        self.threshold = threshold
        self.ttl = ttl
        self.index_key = "cache:index:entries"

    def _compute_embedding(self, text: str, dimensions: int = 64) -> np.ndarray:
        """
        Fast, reproducible pseudo-semantic embedding for local environments.
        Maps character unigrams/bigrams to a unit-normalized dense float vector.
        In production with OpenAI key, replace with `litellm.embedding()`.
        """
        vec = np.zeros(dimensions, dtype=np.float32)
        tokens = text.lower().strip().split()
        for i, token in enumerate(tokens):
            token_hash = int(hashlib.sha256(token.encode('utf-8')).hexdigest()[:8], 16)
            idx = token_hash % dimensions
            vec[idx] += 1.0 / (i + 1.0)
        return _normalized_vector(vec)

    def get(self, query: str) -> Optional[Tuple[Dict[str, Any], float]]:
        """
        Searches semantic cache for entries exceeding similarity threshold.
        Returns (cached_payload, similarity_score) or None.
        """
        cached_keys = self.redis.smembers(self.index_key)
        if not cached_keys:
            return None

        query_vec = self._compute_embedding(query)
        best_match = None
        best_score = -1.0

        for raw_key in cached_keys:
            key = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else raw_key
            data = self.redis.hgetall(f"cache:entry:{key}")
            if not data:
                self.redis.srem(self.index_key, key)
                continue

            stored_vec_raw = data.get(b"vector" if b"vector" in data else "vector")
            if not stored_vec_raw:
                continue

            stored_vec = np.array(json.loads(stored_vec_raw), dtype=np.float32)
            score = float(np.dot(query_vec, stored_vec))

            if score > best_score:
                best_score = score
                raw_response = data.get(b"response" if b"response" in data else "response")
                best_match = json.loads(raw_response)

        if best_score >= self.threshold and best_match:
            return best_match, round(best_score, 4)

        return None

    def set(self, query: str, response: Dict[str, Any]) -> str:
        """Persists prompt embedding and gateway response in Redis."""
        query_vec = self._compute_embedding(query)
        cache_id = hashlib.sha256(query.encode("utf-8")).hexdigest()[:16]
        entry_key = f"cache:entry:{cache_id}"

        pipe = self.redis.pipeline()
        pipe.hset(entry_key, mapping={
            "query": query,
            "vector": json.dumps(query_vec.tolist()),
            "response": json.dumps(response)
        })
        pipe.expire(entry_key, self.ttl)
        pipe.sadd(self.index_key, cache_id)
        pipe.execute()
        return cache_id
