"""
In-memory semantic passage store and retrieval engine for DSPy pipelines.
"""
import math
import re
from collections import Counter
from typing import List, Dict, Any


class LocalVectorIndex:
    """Lightweight cosine-similarity TF-IDF passage index without external dependencies."""

    def __init__(self, documents: List[Dict[str, str]]):
        self.documents = documents
        self.vocab: Dict[str, int] = {}
        self.doc_vectors: List[Dict[int, float]] = []
        self.doc_lengths: List[float] = []
        self._build_index()

    def _tokenize(self, text: str) -> List[str]:
        return re.findall(r"\b[a-zA-Z0-9_]{2,}\b", text.lower())

    def _build_index(self) -> None:
        df: Counter = Counter()
        n_docs = len(self.documents)

        for doc in self.documents:
            tokens = set(self._tokenize(f"{doc['title']} {doc['content']}"))
            for tok in tokens:
                df[tok] += 1

        self.vocab = {term: idx for idx, term in enumerate(df.keys())}
        idf = {term: math.log((1 + n_docs) / (1 + freq)) + 1.0 for term, freq in df.items()}

        for doc in self.documents:
            tokens = self._tokenize(f"{doc['title']} {doc['content']}")
            tf = Counter(tokens)
            vec: Dict[int, float] = {}
            length_sq = 0.0
            for term, count in tf.items():
                if term in self.vocab:
                    idx = self.vocab[term]
                    val = count * idf[term]
                    vec[idx] = val
                    length_sq += val * val
            self.doc_vectors.append(vec)
            self.doc_lengths.append(math.sqrt(length_sq) or 1.0)

    def search(self, query: str, top_k: int = 3) -> List[Dict[str, Any]]:
        tokens = self._tokenize(query)
        q_tf = Counter(tokens)
        q_vec: Dict[int, float] = {}
        q_len_sq = 0.0

        for term, count in q_tf.items():
            if term in self.vocab:
                idx = self.vocab[term]
                q_vec[idx] = count
                q_len_sq += count * count

        q_len = math.sqrt(q_len_sq) or 1.0
        scores = []
        for idx, (doc_vec, doc_len) in enumerate(zip(self.doc_vectors, self.doc_lengths)):
            dot = sum(val * doc_vec.get(dim, 0.0) for dim, val in q_vec.items())
            score = dot / (q_len * doc_len)
            scores.append((score, self.documents[idx]))

        scores.sort(key=lambda x: x[0], reverse=True)
        return [item[1] for item in scores[:top_k]]


# Enterprise knowledge base sample corpus
CORPUS = [
    {
        "id": "kb-001",
        "title": "Distributed Database Consensus",
        "content": "Raft enforces consensus via a designated leader. Log replication occurs strictly from leader to followers, requiring a quorum (N/2 + 1) acknowledging write requests before commit."
    },
    {
        "id": "kb-002",
        "title": "CAP Theorem Architecture",
        "content": "Under network partition (P), distributed storage architectures must trade off between immediate strong consistency (C) and high availability (A). CP systems reject requests if quorum fails."
    },
    {
        "id": "kb-003",
        "title": "Zero-Downtime Migration Patterns",
        "content": "Blue-Green deployments minimize cutover risk through duplicate production environments. Canary deployments route traffic incrementally (e.g. 5% -> 25% -> 100%) checking telemetry for regression."
    },
    {
        "id": "kb-004",
        "title": "DSPy Declarative Optimization",
        "content": "DSPy replaces fragile prompting with declarative signatures and modular teleprompters (such as BootstrapFewShot and MIPROv2) that programmatically discover optimal weights and demonstrations."
    }
]

def get_default_retriever() -> LocalVectorIndex:
    return LocalVectorIndex(CORPUS)
