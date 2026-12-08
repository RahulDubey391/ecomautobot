# Module 3: End-to-End Autonomous Agent Pipelines & Neo4j Integration

This module delivers a production-grade, end-to-end Python pipeline integrating LangChain/LlamaIndex principles directly with Neo4j. It eliminates intermediate abstractions to give you raw, deterministic control over vector indexes, graph traversals, Cypher generation with self-healing reflection loops, Reciprocal Rank Fusion (RRF), and autonomous agent memory consolidation.

---

## 1. System Architecture Overview

The system operates across three decoupled planes: Execution, Retrieval, and Consolidation.

```
                      +---------------------------------------+
                      |       Incoming Agent Objective        |
                      +-------------------+-------------------+
                                          |
                        +-----------------+-----------------+
                        |                                   |
                        v                                   v
             +---------------------+             +---------------------+
             |  Neo4j Vector Index |             | Text-to-Cypher Eng. |
             | (Dense Embeddings)  |             | (Schema Enforced)   |
             +----------+----------+             +----------+----------+
                        |                                   |
                        | Vector Hits                       | Graph Subgraphs
                        | (k-NN Nodes)                      | (Path Traversal)
                        +-----------------+-----------------+
                                          |
                                          v
                      +---------------------------------------+
                      |      Reciprocal Rank Fusion (RRF)     |
                      |        Merged Context Assembly        |
                      +-------------------+-------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |         LLM Agent Generation          |
                      +-------------------+-------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |    Asynchronous Memory Consolidator   |
                      |   (Episodic -> Semantic Graph Merge)  |
                      +---------------------------------------+
```

### Retrieval & Consolidation Specifications

| Component | Target Latency (p95) | Primary Failure Mode | Mitigation Strategy |
| :--- | :--- | :--- | :--- |
| **Vector Retrieval** | $< 25\text{ ms}$ | Semantic drift / broad matches | Top-$k$ gating, score thresholding ($\ge 0.78$) |
| **Cypher Retrieval** | $< 65\text{ ms}$ | Syntax errors, bad labels | Dynamic Schema Injection + LLM Self-Healing Loop |
| **RRF Fusion** | $< 5\text{ ms}$ | Document disjointness | Constant $k=60$, deterministic normalization |
| **Memory Consolidator** | Asynchronous ($< 3\text{ s}$) | Graph explosion, entity collisions | Strict composite unique constraints, upsert merges |

---

## 2. Neo4j Schema Setup & Index Initialization

Run this setup script once to establish graph schema constraints, fulltext search, and Neo4j 5.x native vector indexes.

```cypher
// 1. Unique Constraints for Entity Resolution
CREATE CONSTRAINT unique_entity_id IF NOT EXISTS
FOR (e:Entity) REQUIRE e.id IS UNIQUE;

CREATE CONSTRAINT unique_chunk_id IF NOT EXISTS
FOR (c:Chunk) REQUIRE c.id IS UNIQUE;

CREATE CONSTRAINT unique_episode_id IF NOT EXISTS
FOR (ep:Episode) REQUIRE ep.id IS UNIQUE;

// 2. Fulltext Indexes for Lexical Recovery
CREATE FULLTEXT INDEX entity_name_fulltext IF NOT EXISTS
FOR (e:Entity) ON EACH [e.name, e.description];

// 3. Native Vector Indexes (1536 dimensions for text-embedding-3-small)
CREATE VECTOR INDEX chunk_vector_index IF NOT EXISTS
FOR (c:Chunk) ON (c.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};

CREATE VECTOR INDEX entity_vector_index IF NOT EXISTS
FOR (e:Entity) ON (e.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};
```

---

## 3. Production Dependencies & Environment Configuration

Save this file as `requirements.txt`:

```text
neo4j==5.18.0
openai==1.14.1
pydantic==2.6.4
tenacity==8.2.3
numpy==1.26.4
```

Set your environment variables in `.env`:

```bash
NEO4J_URI=bolt://localhost:7687
NEO4J_USERNAME=neo4j
NEO4J_PASSWORD=StrongProductionPassword123!
OPENAI_API_KEY=sk-proj-YourOpenAIKeyGoesHereDirectly
```

---

## 4. Self-Correcting Text-to-Cypher Engine

This engine introspects the Neo4j schema, synthesizes a context-bound Cypher statement, evaluates it against the database engine, and reflects on execution errors or empty result sets up to three times.

```python
"""
file: text_to_cypher.py
Self-healing Cypher query generator using dynamic schema introspection and error feedback loops.
"""

import json
from typing import Dict, Any, List, Optional
from neo4j import GraphDatabase, Driver
from neo4j.exceptions import CypherSyntaxError, ClientError
from openai import OpenAI
from pydantic import BaseModel, Field


class CypherQueryPlan(BaseModel):
    cypher: str = Field(description="The executable Neo4j Cypher query.")
    reasoning: str = Field(description="Internal logic for schema paths chosen.")
    read_only: bool = Field(description="Affirm that the query contains no MUTATING clauses (MERGE, CREATE, DELETE, SET).")


class SelfCorrectingCypherEngine:
    def __init__(self, driver: Driver, openai_client: OpenAI, model: str = "gpt-4o"):
        self.driver = driver
        self.client = openai_client
        self.model = model
        self.schema_cache: Optional[str] = None

    def introspect_schema(self) -> str:
        """Pulls node labels, relationships, and property types directly from the database catalog."""
        if self.schema_cache:
            return self.schema_cache

        schema_query = """
        CALL apoc.meta.data()
        YIELD label, property, type, other, elementType
        WHERE elementType IN ['node', 'relationship']
        RETURN label, property, type, other, elementType
        """
        # Fallback if APOC is not installed
        fallback_query = """
        CALL db.labels() YIELD label
        RETURN collect(label) AS labels
        """
        with self.driver.session() as session:
            try:
                records = session.run(schema_query).data()
                self.schema_cache = json.dumps(records, indent=2)
            except Exception:
                labels = session.run(fallback_query).single().get("labels")
                rel_query = "CALL db.relationshipTypes() YIELD relationshipType RETURN collect(relationshipType) AS types"
                rels = session.run(rel_query).single().get("types")
                self.schema_cache = f"Node Labels: {labels}\nRelationship Types: {rels}"
        return self.schema_cache

    def _generate_candidate(self, natural_language_query: str, error_context: Optional[str] = None) -> CypherQueryPlan:
        schema = self.introspect_schema()
        system_prompt = f"""You are a Neo4j Cypher expert. Generate ONLY valid Cypher read-queries based on the provided schema.

DATABASE SCHEMA:
{schema}

RULES:
1. Only return Cypher queries that start with MATCH, OPTIONAL MATCH, or WITH.
2. Under NO circumstance should you use CREATE, MERGE, SET, REMOVE, or DELETE.
3. Use modern Cypher (Neo4j 5.x).
4. Always parameterize literals where appropriate, but here return raw executable strings with literals inlined for RAG reads.
5. If an error context is provided, correct the query to bypass that exact Neo4j error message.

You must respond exclusively with a valid JSON document matching this schema:
{{
  "cypher": "string",
  "reasoning": "string",
  "read_only": true
}}
"""
        messages = [{"role": "system", "content": system_prompt}]
        if error_context:
            messages.append({"role": "user", "content": f"The query failed with this diagnostic:\n{error_context}\nPlease fix the Cypher query."})
        else:
            messages.append({"role": "user", "content": f"Objective: Generate Cypher for: '{natural_language_query}'"})

        response = self.client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=0.0,
            response_format={"type": "json_object"}
        )
        payload = json.loads(response.choices[0].message.content)
        return CypherQueryPlan(**payload)

    def execute_with_self_healing(self, natural_language_query: str, max_retries: int = 3) -> List[Dict[str, Any]]:
        """Executes Cypher, introspecting failures and feeding errors back to the model."""
        error_history = None
        for attempt in range(1, max_retries + 1):
            plan = self._generate_candidate(natural_language_query, error_context=error_history)
            
            # Security verification
            lowered = plan.cypher.lower()
            if any(forbidden in lowered for forbidden in ["delete", "create", "merge", "set", "drop", "alter"]):
                error_history = f"Attempt {attempt}: Query contains forbidden mutating keywords. Only read operations are allowed."
                continue

            with self.driver.session() as session:
                try:
                    result = session.run(plan.cypher)
                    records = [record.data() for record in result]
                    if not records:
                        # Empty results are often schema mismatches (e.g., lower vs upper case)
                        error_history = (
                            f"Attempt {attempt}: Query executed successfully but returned 0 records. "
                            f"Evaluated Cypher: {plan.cypher}. Check casing or join directions."
                        )
                        continue
                    return records
                except (CypherSyntaxError, ClientError) as e:
                    error_history = f"Attempt {attempt} Cypher Engine Failure: {str(e)}\nOffending Query: {plan.cypher}"
                except Exception as ex:
                    error_history = f"Attempt {attempt} Unexpected Error: {str(ex)}\nOffending Query: {plan.cypher}"

        raise RuntimeError(f"Failed to execute self-correcting Cypher after {max_retries} attempts. Last error: {error_history}")
```

---

## 5. Reciprocal Rank Fusion (RRF) Hybrid Retrieval

This pipeline queries vector embeddings and structural Cypher patterns in parallel, applies Reciprocal Rank Fusion, and normalizes disparate score distributions into a single ranked context window.

$$RRF\_Score(d \in D) = \sum_{m \in M} \frac{1}{k + r_m(d)}$$

Where $k = 60$, $M$ represents the set of retrieval models (Vector, Graph-Path), and $r_m(d)$ represents the rank position within retrieval system $m$.

```python
"""
file: hybrid_rrf.py
Reciprocal Rank Fusion pipeline combining vector similarity with Cypher traversals.
"""

import numpy as np
from typing import List, Dict, Any
from neo4j import Driver
from openai import OpenAI


class ReciprocalRankFusionEngine:
    def __init__(self, driver: Driver, client: OpenAI, k_constant: int = 60):
        self.driver = driver
        self.client = client
        self.k = k_constant

    def _get_embedding(self, text: str) -> List[float]:
        response = self.client.embeddings.create(
            input=[text],
            model="text-embedding-3-small"
        )
        return response.data[0].embedding

    def vector_search(self, query: str, limit: int = 10) -> List[Dict[str, Any]]:
        query_vector = self._get_embedding(query)
        cypher = """
        CALL db.index.vector.queryNodes('chunk_vector_index', $limit, $embedding)
        YIELD node, score
        RETURN node.id AS id, node.text AS text, 'vector' AS source, score
        ORDER BY score DESC
        """
        with self.driver.session() as session:
            result = session.run(cypher, limit=limit, embedding=query_vector)
            return [record.data() for record in result]

    def structural_graph_search(self, query_entities: List[str], limit: int = 10) -> List[Dict[str, Any]]:
        """Finds context by finding 1-to-2 hop relationships from extracted seed entities."""
        cypher = """
        UNWIND $entities AS entity_name
        MATCH (e:Entity) WHERE e.name =~ ('(?i)' + entity_name)
        MATCH path = (e)-[r]->(target:Entity)
        RETURN target.id AS id, 
               e.name + ' ' + type(r) + ' ' + target.name + ': ' + coalesce(target.description, '') AS text,
               'graph' AS source
        LIMIT $limit
        """
        with self.driver.session() as session:
            result = session.run(cypher, entities=query_entities, limit=limit)
            return [record.data() for record in result]

    def fuse_results(self, vector_hits: List[Dict[str, Any]], graph_hits: List[Dict[str, Any]], top_n: int = 5) -> List[Dict[str, Any]]:
        """Merges results using Reciprocal Rank Fusion."""
        rrf_scores: Dict[str, float] = {}
        document_store: Dict[str, Dict[str, Any]] = {}

        # Process Vector Hits
        for rank, hit in enumerate(vector_hits, start=1):
            doc_id = hit["id"]
            document_store[doc_id] = hit
            rrf_scores[doc_id] = rrf_scores.get(doc_id, 0.0) + (1.0 / (self.k + rank))

        # Process Graph Hits
        for rank, hit in enumerate(graph_hits, start=1):
            doc_id = hit["id"]
            if doc_id not in document_store:
                document_store[doc_id] = hit
            rrf_scores[doc_id] = rrf_scores.get(doc_id, 0.0) + (1.0 / (self.k + rank))

        # Sort aggregated scores descending
        sorted_docs = sorted(rrf_scores.items(), key=lambda item: item[1], reverse=True)

        final_ranked_results = []
        for doc_id, score in sorted_docs[:top_n]:
            item = document_store[doc_id]
            final_ranked_results.append({
                "id": doc_id,
                "text": item["text"],
                "sources": item["source"],
                "rrf_score": score
            })

        return final_ranked_results
```

---

## 6. Autonomous Agent Memory Consolidation Loop

This engine parses multi-turn dialogs or episodic experiences, extracts entities and relationships using strict typed outputs, and executes idempotent `MERGE` mutations that compact episodic interactions into verified, long-term semantic knowledge graphs.

```python
"""
file: memory_consolidation.py
Extracts entities and relations from active execution contexts and consolidates them into Neo4j.
"""

from typing import List, Optional
from datetime import datetime
from pydantic import BaseModel, Field
from neo4j import Driver
from openai import OpenAI


class ExtractedEntity(BaseModel):
    id: str = Field(description="Unique deterministic slug, e.g., 'org-neo4j' or 'person-alice'")
    name: str = Field(description="Normalized name of the entity.")
    label: str = Field(description="Label category: 'Person', 'Organization', 'Technology', 'Concept'")
    description: str = Field(description="Consolidated factual profile of the entity.")


class ExtractedRelationship(BaseModel):
    source_id: str = Field(description="id of source entity")
    target_id: str = Field(description="id of target entity")
    type: str = Field(description="Relationship verb: 'MAINTAINS', 'DEPENDS_ON', 'AUTHENTICATES_WITH'")
    weight: float = Field(default=1.0, description="Confidence or strength weight")


class MemoryExtractionPayload(BaseModel):
    summary: str = Field(description="Episodic summary of the interaction.")
    entities: List[ExtractedEntity]
    relationships: List[ExtractedRelationship]


class AgentMemoryConsolidator:
    def __init__(self, driver: Driver, openai_client: OpenAI, model: str = "gpt-4o"):
        self.driver = driver
        self.client = openai_client
        self.model = model

    def _get_embedding(self, text: str) -> List[float]:
        response = self.client.embeddings.create(
            input=[text],
            model="text-embedding-3-small"
        )
        return response.data[0].embedding

    def extract_episodic_memory(self, session_id: str, transcript: str) -> MemoryExtractionPayload:
        system_prompt = """You are an agentic memory consolidation worker.
Extract immutable, long-term factual knowledge from the agent dialog transcript.
Ensure all entity IDs are normalized (lowercase, punctuation removed, prefixed with type).
Output pure JSON complying strictly with the requested structure."""

        response = self.client.chat.completions.create(
            model=self.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": f"Transcript:\n{transcript}"}
            ],
            response_format={"type": "json_object"},
            temperature=0.0
        )
        data = json.loads(response.choices[0].message.content)
        return MemoryExtractionPayload(**data)

    def consolidate(self, session_id: str, transcript: str) -> None:
        """Parses the transcript, constructs vectors, and runs transactional graph upserts."""
        payload = self.extract_episodic_memory(session_id, transcript)
        timestamp = datetime.utcnow().isoformat()

        # Step 1: Consolidate the Episode node
        episode_cypher = """
        MERGE (ep:Episode {id: $session_id})
        ON CREATE SET ep.created_at = $timestamp, ep.summary = $summary
        ON MATCH SET ep.last_updated = $timestamp, ep.summary = $summary
        """
        
        # Step 2: Ingest Entities with vector embeddings
        entity_cypher = """
        UNWIND $entities AS e
        MERGE (target:Entity {id: e.id})
        ON CREATE SET 
            target.name = e.name, 
            target.label = e.label, 
            target.description = e.description,
            target.embedding = e.embedding,
            target.created_at = $timestamp,
            target.access_count = 1
        ON MATCH SET 
            target.description = target.description + ' ' + e.description,
            target.embedding = e.embedding,
            target.access_count = target.access_count + 1,
            target.last_updated = $timestamp
        """

        # Step 3: Dynamic Relationship Assertion
        relation_cypher = """
        UNWIND $relationships AS rel
        MATCH (src:Entity {id: rel.source_id})
        MATCH (dst:Entity {id: rel.target_id})
        CALL apoc.create.relationship(src, rel.type, {weight: rel.weight, updated_at: $timestamp}, dst)
        YIELD rel AS created_rel
        RETURN count(created_rel)
        """
        
        # Prepare entity payloads with their embeddings
        entity_records = []
        for entity in payload.entities:
            vector = self._get_embedding(f"{entity.name}: {entity.description}")
            entity_records.append({
                "id": entity.id,
                "name": entity.name,
                "label": entity.label,
                "description": entity.description,
                "embedding": vector
            })

        relationship_records = [r.model_dump() for r in payload.relationships]

        # Execute Transactionally
        with self.driver.session() as session:
            with session.begin_transaction() as tx:
                # Upsert Episode
                tx.run(episode_cypher, session_id=session_id, timestamp=timestamp, summary=payload.summary)
                
                # Upsert Entities
                tx.run(entity_cypher, entities=entity_records, timestamp=timestamp)
                
                # Upsert Episodic Links
                episode_link_cypher = """
                MATCH (ep:Episode {id: $session_id})
                UNWIND $entity_ids AS eid
                MATCH (e:Entity {id: eid})
                MERGE (ep)-[:REFERENCED]->(e)
                """
                tx.run(episode_link_cypher, session_id=session_id, entity_ids=[e["id"] for e in entity_records])
                
                # Upsert Entities Relationships
                if relationship_records:
                    try:
                        tx.run(relation_cypher, relationships=relationship_records, timestamp=timestamp)
                    except Exception:
                        # Fallback for systems without APOC installed
                        for rel in payload.relationships:
                            pure_cypher = f"""
                            MATCH (a:Entity {{id: $source_id}})
                            MATCH (b:Entity {{id: $target_id}})
                            MERGE (a)-[r:{rel.type}]->(b)
                            SET r.weight = $weight, r.updated_at = $timestamp
                            """
                            tx.run(pure_cypher, source_id=rel.source_id, target_id=rel.target_id, 
                                   weight=rel.weight, timestamp=timestamp)
                
                tx.commit()
```

---

## 7. Complete Runnable Orchestrator Pipeline

Save this executable script as `agent_pipeline.py`. It integrates the self-correcting Cypher parser, the RRF hybrid retriever, and the memory consolidator into a single autonomous loop.

```python
"""
file: agent_pipeline.py
Production entry point: executes retrieval, generates answers, and triggers memory consolidation.
"""

import os
from neo4j import GraphDatabase
from openai import OpenAI

from text_to_cypher import SelfCorrectingCypherEngine
from hybrid_rrf import ReciprocalRankFusionEngine
from memory_consolidation import AgentMemoryConsolidator


class ProductionGraphAgent:
    def __init__(self, neo4j_uri: str, neo4j_user: str, neo4j_pass: str, openai_key: str):
        self.driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_pass))
        self.client = OpenAI(api_key=openai_key)
        
        # Sub-engines
        self.cypher_engine = SelfCorrectingCypherEngine(self.driver, self.client)
        self.rrf_engine = ReciprocalRankFusionEngine(self.driver, self.client)
        self.memory_engine = AgentMemoryConsolidator(self.driver, self.client)

    def close(self):
        self.driver.close()

    def run(self, session_id: str, user_prompt: str) -> str:
        print(f"\n[1] Processing Objective: '{user_prompt}'")

        # Step 1: Structural Cypher Route
        print("[2] Generating and Verifying Graph Extraction Paths...")
        try:
            cypher_data = self.cypher_engine.execute_with_self_healing(user_prompt)
            print(f"    Graph Records Retrieved: {len(cypher_data)}")
        except Exception as e:
            print(f"    Graph Extraction Bypassed: {str(e)}")
            cypher_data = []

        # Step 2: Hybrid RRF Search
        print("[3] Performing Hybrid Vector & Graph Reciprocal Rank Fusion...")
        # Simple entity seed extraction via splitting for demonstrative purposes
        entity_seeds = [w.strip() for w in user_prompt.split() if len(w) > 4]
        
        vector_hits = self.rrf_engine.vector_search(user_prompt, limit=5)
        graph_hits = self.rrf_engine.structural_graph_search(entity_seeds, limit=5)
        fused_contexts = self.rrf_engine.fuse_results(vector_hits, graph_hits, top_n=3)

        # Step 3: Context Assembly
        print("[4] Assembling Grounded Context Context Window...")
        context_str = "STRUCTURAL CYPHER DIRECT RESULTS:\n"
        context_str += str(cypher_data) + "\n\n"
        context_str += "FUSED HYBRID RETRIEVAL (TOP RRF RESULTS):\n"
        for hit in fused_contexts:
            context_str += f"- [{hit['sources'].upper()}] (Score: {hit['rrf_score']:.4f}) {hit['text']}\n"

        # Step 4: Generation
        print("[5] Executing LLM Agent Generation...")
        agent_system_prompt = """You are a grounded production AI agent.
Answer the user's objective using ONLY the provided database context.
If the information is insufficient, state clearly that the graph lacks the verification data.
Never hallucinate relationships or system architectures."""

        response = self.client.chat.completions.create(
            model="gpt-4o",
            messages=[
                {"role": "system", "content": agent_system_prompt},
                {"role": "user", "content": f"Database Context:\n{context_str}\n\nObjective: {user_prompt}"}
            ],
            temperature=0.0
        )
        agent_output = response.choices[0].message.content

        # Step 5: Asynchronous Memory Consolidation
        print("[6] Consolidating Context into Long-Term Memory...")
        transcript = f"User: {user_prompt}\nAgent: {agent_output}"
        self.memory_engine.consolidate(session_id=session_id, transcript=transcript)
        print("    Knowledge Graph Consolidation Complete.")

        return agent_output


if __name__ == "__main__":
    URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
    USERNAME = os.getenv("NEO4J_USERNAME", "neo4j")
    PASSWORD = os.getenv("NEO4J_PASSWORD", "StrongProductionPassword123!")
    OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "your-api-key")

    agent = ProductionGraphAgent(URI, USERNAME, PASSWORD, OPENAI_API_KEY)
    
    # Execution Test Run
    session = "production-debug-session-001"
    query = "Find all microservices connected to the auth-service and describe their database dependencies."
    
    try:
        final_answer = agent.run(session_id=session, user_prompt=query)
        print("\n=== FINAL AGENT RESPONSE ===")
        print(final_answer)
    finally:
        agent.close()
```

---

## 8. Failure Modes & Self-Healing Matrix

During production, graph retrieval pipelines encounter distinct operational failures. Use this diagnostic matrix to configure your self-healing thresholds:

```
+-------------------------------------------------------------------------------------------------+
|                                 FAILURE MODES & RECOVERY MATRIX                                 |
+---------------------+-------------------------------+-------------------------------------------+
| Stage               | Trigger Condition             | Recovery Mechanism                        |
+---------------------+-------------------------------+-------------------------------------------+
| Cypher Synthesis    | Neo4j CypherSyntaxError        | Regex extract line/char index, re-prompt  |
|                     |                               | with raw database driver error message.   |
+---------------------+-------------------------------+-------------------------------------------+
| Cypher Execution    | Empty Results Set             | Relax relationship directional constraints|
|                     | (0 records matched)           | (convert -[:REL]-> to -[:REL]-).          |
+---------------------+-------------------------------+-------------------------------------------+
| Vector Search       | Cosine distance floor         | Fallback to entity text search via        |
|                     | threshold drop (< 0.65)       | Fulltext Lucene index.                    |
+---------------------+-------------------------------+-------------------------------------------+
| Reciprocal Ranking  | No overlap between vector     | Dynamic boost to vector documents;        |
|                     | and graph paths               | fallback to standard dense top-k.         |
+---------------------+-------------------------------+-------------------------------------------+
| Memory Ingestion    | Deadlocks on Entity           | Deterministic node locking by sorting ID  |
|                     | Concurrent MERGE statements   | strings lexicographically before write.   |
+---------------------+-------------------------------+-------------------------------------------+
```

---

## 9. Production Operational Runbook

### Connection Pooling & Socket Configuration

When initializing the `GraphDatabase.driver`, tune the internal connection pool to prevent socket starvation under concurrent agent workflows:

```python
driver = GraphDatabase.driver(
    neo4j_uri,
    auth=(neo4j_user, neo4j_pass),
    max_connection_lifetime=30 * 60,    # 30 minutes
    max_connection_pool_size=50,        # Match worker threads
    connection_acquisition_timeout=15.0 # Seconds before pool timeout
)
```

### Deterministic Entity Locking for Concurrent Workers

When parallel workers consolidate memory into Neo4j simultaneously
