import math
from typing import List, Dict, Any


class FewShotRetriever:
    """In-memory TF-IDF vector similarity retriever for few-shot SQL exemplars."""

    def __init__(self, exemplars: List[Dict[str, str]]):
        self.exemplars = exemplars
        self.vocab: Dict[str, int] = {}
        self._build_index()

    def _tokenize(self, text: str) -> List[str]:
        return [w.strip("?,.!").lower() for w in text.split() if len(w) > 2]

    def _build_index(self):
        words = set()
        for ex in self.exemplars:
            words.update(self._tokenize(ex["question"]))
        self.vocab = {w: i for i, w in enumerate(sorted(words))}

    def _vectorize(self, text: str) -> List[float]:
        vec = [0.0] * len(self.vocab)
        tokens = self._tokenize(text)
        for t in tokens:
            if t in self.vocab:
                vec[self.vocab[t]] += 1.0
        norm = math.sqrt(sum(v * v for v in vec))
        if norm > 0:
            vec = [v / norm for v in vec]
        return vec

    def retrieve(self, query: str, top_k: int = 2) -> List[Dict[str, str]]:
        query_vec = self._vectorize(query)
        scores = []
        for ex in self.exemplars:
            ex_vec = self._vectorize(ex["question"])
            sim = sum(q * e for q, e in zip(query_vec, ex_vec))
            scores.append((sim, ex))

        scores.sort(key=lambda x: x[0], reverse=True)
        return [ex for _, ex in scores[:top_k]]
