import time
import hashlib
from typing import Optional, Tuple, Dict, Any, List
import numpy as np
from sklearn.feature_extraction.text import HashingVectorizer

class SemanticCacheEngine:
    """
    Two-tier caching engine:
      L1: In-memory exact SHA-256 query key hash cache (sub-millisecond).
      L2: Cosine similarity vector search over embedded queries (~10ms).
    """

    def __init__(self, similarity_threshold: float = 0.88, ttl_seconds: int = 3600, max_l2_items: int = 10000):
        self.similarity_threshold = similarity_threshold
        self.ttl_seconds = ttl_seconds
        self.max_l2_items = max_l2_items

        # L1 exact cache: hash -> (response_payload, expiry_timestamp)
        self._l1_cache: Dict[str, Tuple[Dict[str, Any], float]] = {}

        # L2 semantic vector store
        # Using deterministic 1024-dim hashed n-gram embeddings for zero external dependencies
        self._vectorizer = HashingVectorizer(n_features=1024, alternate_sign=False, norm='l2')
        self._l2_embeddings: List[np.ndarray] = []
        self._l2_entries: List[Dict[str, Any]] = []

        # Metrics tracker
        self.metrics = {
            "l1_hits": 0,
            "l2_hits": 0,
            "misses": 0,
            "tokens_saved": 0,
            "approx_cost_saved_usd": 0.0
        }

    def _hash_key(self, model: str, canonical_prompt: str) -> str:
        raw = f"{model}::{canonical_prompt}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _embed(self, text: str) -> np.ndarray:
        vec = self._vectorizer.transform([text]).toarray()[0]
        norm = np.linalg.norm(vec)
        return vec if norm == 0 else vec / norm

    def lookup(self, model: str, canonical_prompt: str) -> Tuple[Optional[Dict[str, Any]], str, float]:
        """
        Searches L1 then L2 cache.
        Returns: (cached_response, hit_status, similarity_score)
                 hit_status in ['HIT_L1', 'HIT_L2', 'MISS']
        """
        now = time.time()
        h_key = self._hash_key(model, canonical_prompt)

        # 1. Check L1 Cache
        if h_key in self._l1_cache:
            payload, expiry = self._l1_cache[h_key]
            if now < expiry:
                self.metrics["l1_hits"] += 1
                self._record_savings(payload)
                return payload, "HIT_L1", 1.0
            else:
                del self._l1_cache[h_key]

        # 2. Check L2 Semantic Cache
        if not self._l2_entries:
            self.metrics["misses"] += 1
            return None, "MISS", 0.0

        query_vec = self._embed(canonical_prompt)
        matrix = np.array(self._l2_embeddings)
        # Dot product of normalized vectors equals cosine similarity
        similarities = np.dot(matrix, query_vec)
        best_idx = int(np.argmax(similarities))
        best_score = float(similarities[best_idx])

        if best_score >= self.similarity_threshold:
            entry = self._l2_entries[best_idx]
            if now < entry["expiry"] and entry["model"] == model:
                self.metrics["l2_hits"] += 1
                self._record_savings(entry["payload"])
                # Elevate to L1 cache for subsequent immediate hits
                self._l1_cache[h_key] = (entry["payload"], entry["expiry"])
                return entry["payload"], "HIT_L2", best_score

        self.metrics["misses"] += 1
        return None, "MISS", best_score

    def store(self, model: str, canonical_prompt: str, response_payload: Dict[str, Any]):
        now = time.time()
        expiry = now + self.ttl_seconds
        h_key = self._hash_key(model, canonical_prompt)

        # Store in L1
        self._l1_cache[h_key] = (response_payload, expiry)

        # Evict oldest entry in L2 if exceeding capacity
        if len(self._l2_entries) >= self.max_l2_items:
            self._l2_entries.pop(0)
            self._l2_embeddings.pop(0)

        # Store in L2
        vec = self._embed(canonical_prompt)
        self._l2_embeddings.append(vec)
        self._l2_entries.append({
            "model": model,
            "prompt": canonical_prompt,
            "payload": response_payload,
            "expiry": expiry
        })

    def _record_savings(self, payload: Dict[str, Any]):
        usage = payload.get("usage", {})
        total_tokens = usage.get("total_tokens", 150)
        self.metrics["tokens_saved"] += total_tokens
        # Approximate blended rate: $0.002 per 1K tokens saved
        self.metrics["approx_cost_saved_usd"] += (total_tokens / 1000.0) * 0.002
