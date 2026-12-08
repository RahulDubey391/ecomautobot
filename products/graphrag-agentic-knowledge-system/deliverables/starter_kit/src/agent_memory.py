import hashlib
import uuid
from typing import Dict, List, Tuple
import numpy as np
from pydantic import BaseModel, Field
from src.graph_store import Neo4jGraphStore


def generate_deterministic_embedding(text: str, dim: int = 1536) -> List[float]:
    """Generates normalized vector embeddings without external API keys for turnkey local testing."""
    seed = int(hashlib.sha256(text.encode('utf-8')).hexdigest()[:8], 16)
    rng = np.random.default_rng(seed)
    vector = rng.standard_normal(dim)
    norm = np.linalg.norm(vector)
    return (vector / (norm if norm > 0 else 1.0)).tolist()


class KnowledgeTriple(BaseModel):
    subject: str = Field(..., description="Source entity name")
    relation: str = Field(..., description="Predicate relationship")
    object: str = Field(..., description="Target entity name")
    context: str = Field("", description="Edge contextual detail")


class AgenticMemoryManager:
    def __init__(self, store: Neo4jGraphStore):
        self.store = store
        self.store.init_schema()

    def ingest_knowledge(self, entities: List[Tuple[str, str, str]], relations: List[KnowledgeTriple]):
        """
        Populate semantic knowledge layer.
        entities: (name, entity_type, summary)
        """
        for name, etype, summary in entities:
            emb = generate_deterministic_embedding(f"{name}: {summary}")
            self.store.upsert_entity(name, etype, summary, emb)

        for rel in relations:
            self.store.upsert_relation(
                source_name=rel.subject,
                target_name=rel.object,
                rel_type=rel.relation,
                context=rel.context
            )

    def record_episode(self, prompt: str, response: str, referenced_entities: List[str]) -> str:
        """Commit episodic agent interaction linked to semantic entities."""
        episode_id = f"ep_{uuid.uuid4().hex[:8]}"
        self.store.store_episode(episode_id, prompt, response, referenced_entities)
        return episode_id

    def recall_context(self, query: str, top_k: int = 3) -> Dict[str, Any]:
        """Performs hybrid retrieval and formats grounding context payload for prompt synthesis."""
        query_vector = generate_deterministic_embedding(query)
        subgraph_records = self.store.hybrid_vector_graph_search(query_vector, top_k=top_k)

        grounding_facts = []
        unique_entities = set()

        for rec in subgraph_records:
            unique_entities.add(f"{rec['seed_name']} (score: {rec['similarity_score']:.3f})")
            unique_entities.add(rec['neighbor_name'])
            grounding_facts.append(
                f"- ({rec['source']}) -[:{rec['relationship']}]-> ({rec['target']})"
            )

        fact_summary = "\n".join(sorted(list(set(grounding_facts)))) if grounding_facts else "No direct graph neighbors found."
        
        return {
            "query": query,
            "entities_found": list(unique_entities),
            "grounding_graph": fact_summary,
            "raw_records": subgraph_records
        }
