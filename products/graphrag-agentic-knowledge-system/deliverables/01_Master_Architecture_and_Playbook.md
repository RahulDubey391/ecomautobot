# Module 1: Graph-Augmented Agentic Memory Architecture

This playbook provides the architectural foundations, data models, entity-resolution algorithms, and hybrid retrieval patterns required to deploy autonomous AI agents backed by a stateful Knowledge Graph (KG) and vector memory layer.

---

## 1. Architectural Blueprint & Memory Taxonomies

Stateless Large Language Models (LLMs) fail at long-horizon multi-turn execution because vector-only Retrieval-Augmented Generation (RAG) suffers from semantic drift, lack of relational context, and an inability to perform deterministic graph traversals. To achieve zero-hallucination execution, autonomous agents require a dual-tier memory system: **Episodic Memory** (append-only, time-indexed execution logs) and **Semantic Memory** (deduplicated, consolidated knowledge graphs).

```
                      +---------------------------------------+
                      |             User / Tool Call          |
                      +-------------------+-------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |         Agent Core Context Engine     |
                      +---------+-------------------+---------+
                                |                   |
     Episodic Ingestion Trace   |                   | Hybrid Query (Vector + Graph)
                                v                   v
  +-------------------------------------+   +------------------------------------+
  |      Tier 1: Episodic Memory        |   |      Tier 2: Semantic Memory       |
  |  - Temporal Logs (:Episode)         |   |  - Entity-Relationship Graph       |
  |  - Step Observations (:Observation) |   |  - Disambiguated Concepts (:Entity)|
  |  - Execution Traces (:Action)       |   |  - Typed Directed Relations        |
  +------------------+------------------+   +------------------+-----------------+
                     |                                         |
                     +--------------------+--------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |        Neo4j Enterprise Engine        |
                      |  - HNSW Dense Vector Indices (1536d)  |
                      |  - Native Label & Pointer Traversals  |
                      |  - Point-in-Time Temporal Indices     |
                      +---------------------------------------+
```

### Memory Taxonomy Comparison

| Dimension | Episodic Memory | Semantic Memory | Procedural Memory |
| :--- | :--- | :--- | :--- |
| **Storage Primitive** | Graph Nodes (`:Episode`, `:Observation`) with UTC timestamps. | Labeled Property Graph (`:Entity`-[`:RELATION`]->`:Entity`). | Hardcoded workflows, tool signatures, Cypher templates. |
| **Index Strategy** | B-tree on `timestamp`, cosine vector on `content`. | HNSW vector on `canonical_name` + text index on properties. | In-code enums, JSONSchema catalogs. |
| **Update Frequency**| Write-heavy; continuous append per agent cycle. | Read-heavy; background consolidation & entity resolution. | Static or deploy-time updates. |
| **Retention Policy**| Sliding window (e.g., 30 days) -> compressed to semantic. | Permanent (with validity flags like `is_active` or bi-temporal). | Immutable during runtime. |
| **Primary Query API**| Temporal windowing: `MATCH (e:Episode) WHERE e.time > $t` | Graph traversal: Cypher 2-hop traversals with semantic filters. | Function calling registration. |

---

## 2. Graph Data Modeling & Schema Design

Production agentic memory requires an explicit schema in Neo4j. The schema decouples what happened (*Episodic*) from what is true (*Semantic*).

```
  (:AgentSession)
        |
        v [HAS_EPISODE]
    (:Episode) ----[PRECEDES]----> (:Episode)
        |
        v [CONTAINS_OBSERVATION]
   (:Observation)
        |
        v [EXTRACTED_ENTITY]
     (:Entity) ---------[TYPED_RELATION {valid_from, valid_to}]---------> (:Entity)
```

### Production Cypher DDL (Neo4j 5.x+)

Execute this script directly to initialize constraints, uniqueness rules, and dense vector indexes.

```cypher
// Ensure unique entity identities
CREATE CONSTRAINT unique_entity_id IF NOT EXISTS
FOR (e:Entity) REQUIRE e.id IS UNIQUE;

CREATE CONSTRAINT unique_canonical_name IF NOT EXISTS
FOR (e:Entity) REQUIRE e.canonical_name IS UNIQUE;

// Ensure unique episodic tracing
CREATE CONSTRAINT unique_episode_id IF NOT EXISTS
FOR (ep:Episode) REQUIRE ep.id IS UNIQUE;

CREATE CONSTRAINT unique_session_id IF NOT EXISTS
FOR (s:AgentSession) REQUIRE s.session_id IS UNIQUE;

// Search indices for temporal tracking
CREATE INDEX episode_timestamp IF NOT EXISTS
FOR (ep:Episode) ON (ep.timestamp);

CREATE INDEX entity_type_lookup IF NOT EXISTS
FOR (e:Entity) ON (e.type);

// Dense Vector Index for Semantic Entities (OpenAI text-embedding-3-small / ada-002)
CREATE VECTOR INDEX entity_vector_index IF NOT EXISTS
FOR (e:Entity) ON (e.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};

// Dense Vector Index for Episodic Observations
CREATE VECTOR INDEX episode_vector_index IF NOT EXISTS
FOR (o:Observation) ON (o.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};
```

---

## 3. Deterministic Entity Resolution & Disambiguation Pipeline

Agents encounter variations of the same real-world entity (e.g., "AWS Lambda", "Lambda", "Amazon Lambda Serverless"). Vector search alone links them inconsistently. 

The Entity Resolution Pipeline uses a deterministic two-stage architecture:
1. **Candidate Retrieval**: Fast Cosine Vector search + Levenshtein fuzzy string matching.
2. **Disambiguation & Merging**: Structured LLM evaluation returning strict JSON to decide whether to merge, alias, or create a new node.

```
Incoming Mention
       │
       ▼
1. Candidate Search (HNSW Index: top_k=5, score > 0.82)
       │
       ├─► [Match Found] ──► Return Canonical Node ID
       │
       └─► [Ambiguous / Low Confidence (0.65 - 0.82)]
                 │
                 ▼
       2. LLM Disambiguation (Pydantic Schema)
                 │
                 ├─► MERGE_EXISTING ──► Update aliases & properties
                 │
                 └─► CREATE_NEW     ──► Generate UUID, embed, insert
```

### Disambiguation System Prompt

```jinja2
You are an expert Data Engine responsible for Knowledge Graph Entity Canonicalization.
Your task is to determine if a newly extracted entity mention refers to an existing entity in our Knowledge Graph or represents a distinct, new entity.

Target Extracted Entity:
- Name: {{ extracted_name }}
- Type: {{ extracted_type }}
- Context: {{ extracted_context }}

Existing Candidate Entities from Knowledge Graph:
{{ candidates_json }}

Decision Rules:
1. Return MERGE if the extracted entity refers unequivocally to an existing candidate despite naming variations or abbreviations.
2. Return CREATE if the entity is semantically distinct, even if names overlap (e.g., Apple the tech company vs. apple the fruit).
3. Do not assume relationships; only resolve identity.

Output MUST be a single, valid JSON object matching this schema:
{
  "action": "MERGE" | "CREATE",
  "matched_entity_id": "<ID of matched candidate if MERGE, else null>",
  "confidence_score": <float between 0.0 and 1.0>,
  "reasoning": "<concise justification>"
}
```

### Complete Implementation: Python Entity Resolver

```python
import json
from typing import List, Optional, Dict, Any
from pydantic import BaseModel, Field
from neo4j import GraphDatabase
import openai

class ResolutionDecision(BaseModel):
    action: str = Field(description="Action to take: 'MERGE' or 'CREATE'")
    matched_entity_id: Optional[str] = Field(default=None, description="The ID of the candidate node if merging")
    confidence_score: float = Field(description="Confidence score between 0.0 and 1.0")
    reasoning: str = Field(description="Rationale for canonicalization decision")

class EntityResolver:
    def __init__(self, neo4j_uri: str, auth: tuple, openai_api_key: str):
        self.driver = GraphDatabase.driver(neo4j_uri, auth=auth)
        self.client = openai.OpenAI(api_key=openai_api_key)

    def close(self):
        self.driver.close()

    def get_embedding(self, text: str) -> List[float]:
        response = self.client.embeddings.create(
            input=text,
            model="text-embedding-3-small"
        )
        return response.data[0].embedding

    def find_candidates(self, embedding: List[float], top_k: int = 3) -> List[Dict[str, Any]]:
        query = """
        CALL db.index.vector.queryNodes('entity_vector_index', $top_k, $embedding)
        YIELD node, score
        RETURN node.id AS id, node.canonical_name AS canonical_name, node.type AS type, 
               node.description AS description, score
        """
        with self.driver.session() as session:
            result = session.run(query, top_k=top_k, embedding=embedding)
            return [record.data() for record in result]

    def resolve_entity(self, name: str, entity_type: str, context: str) -> str:
        embedding = self.get_embedding(name)
        candidates = self.find_candidates(embedding, top_k=3)

        # High-confidence exact vector threshold bypass
        if candidates and candidates[0]["score"] > 0.94:
            return candidates[0]["id"]

        # If candidates exist within ambiguity window, use LLM disambiguation
        if candidates and candidates[0]["score"] > 0.70:
            prompt = f"""
            Target Extracted Entity:
            - Name: {name}
            - Type: {entity_type}
            - Context: {context}

            Candidates:
            {json.dumps(candidates, indent=2)}
            """
            
            response = self.client.chat.completions.create(
                model="gpt-4o",
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": "You resolve entity identity for a Knowledge Graph. Output JSON only."},
                    {"role": "user", "content": prompt}
                ],
                temperature=0.0
            )
            
            decision = ResolutionDecision.model_validate_json(response.choices[0].message.content)
            
            if decision.action == "MERGE" and decision.matched_entity_id:
                # Append alias if not identical
                with self.driver.session() as session:
                    session.run(
                        """
                        MATCH (e:Entity {id: $id})
                        SET e.aliases = apoc.coll.toSet(coalesce(e.aliases, []) + $new_alias)
                        """,
                        id=decision.matched_entity_id,
                        new_alias=name
                    )
                return decision.matched_entity_id

        # Create new node
        new_id = f"ent_{name.lower().replace(' ', '_')}"
        with self.driver.session() as session:
            session.run(
                """
                MERGE (e:Entity {id: $id})
                ON CREATE SET 
                    e.canonical_name = $name,
                    e.type = $type,
                    e.description = $context,
                    e.embedding = $embedding,
                    e.aliases = [$name],
                    e.created_at = datetime()
                """,
                id=new_id,
                name=name,
                type=entity_type,
                context=context,
                embedding=embedding
            )
        return new_id
```

---

## 4. Hybrid Dense-Retrieval + Cypher Traversal Engine

Vector-only lookups drop structural context. Pure graph traversals miss fuzzy matches. Production GraphRAG pairs both:

1. **Phase 1: Dense Retrieval** finds entry-point entity nodes (seeds).
2. **Phase 2: Cypher Graph Traversal** walks typed paths $k$-hops out from seeds to pull deterministic relational context.
3. **Phase 3: Hybrid Scoring & Reranking** scores the union of vector distance and graph centrality.

```
 Query: "What infrastructure components interact with the Payment Service?"
                               │
               Vector Search on :Entity(embedding)
                               │
            Seed Node: (:Entity {id: "svc_payment"})
                               │
                 Cypher Deterministic Traversal
            MATCH (seed)-[r:DEPENDS_ON|CONNECTS_TO*1..2]-(target)
                               │
      Graph Structural Context (Subgraphs, Edge Types, Edge Metadata)
                               │
                 LLM Synthesis with Rich Context
```

### Hybrid Engine Implementation

```python
from typing import List, Dict, Any
from neo4j import GraphDatabase
import openai

class HybridGraphRetriever:
    def __init__(self, neo4j_uri: str, auth: tuple, openai_api_key: str):
        self.driver = GraphDatabase.driver(neo4j_uri, auth=auth)
        self.client = openai.OpenAI(api_key=openai_api_key)

    def close(self):
        self.driver.close()

    def get_embedding(self, text: str) -> List[float]:
        response = self.client.embeddings.create(
            input=text,
            model="text-embedding-3-small"
        )
        return response.data[0].embedding

    def hybrid_retrieve(self, query_text: str, top_k_seeds: int = 3, max_hops: int = 2) -> Dict[str, Any]:
        query_vector = self.get_embedding(query_text)

        cypher_query = f"""
        // Step 1: Find vector seed nodes
        CALL db.index.vector.queryNodes('entity_vector_index', $top_k, $embedding) 
        YIELD node AS seed, score AS similarity_score
        
        // Step 2: Traverse variable hops along typed relationships
        OPTIONAL MATCH path = (seed)-[rel:DEPENDS_ON|INTEGRATES_WITH|OWNS|PRECEDES*1..{max_hops}]-(target:Entity)
        
        // Step 3: Collect entities, relationships, and distinct context paths
        WITH seed, similarity_score, rel, target, path
        RETURN 
            seed.canonical_name AS seed_name,
            similarity_score,
            collect(DISTINCT {{
                source: startNode(last(relationships(path))).canonical_name,
                relation: type(last(relationships(path))),
                target: endNode(last(relationships(path))).canonical_name,
                properties: properties(last(relationships(path)))
            }}) AS structural_edges,
            collect(DISTINCT target.canonical_name) AS neighbor_entities
        ORDER BY similarity_score DESC
        """

        with self.driver.session() as session:
            result = session.run(cypher_query, top_k=top_k_seeds, embedding=query_vector)
            records = [record.data() for record in result]

        return {
            "query": query_text,
            "subgraphs": records
        }
```

---

## 5. Multi-Hop Reasoning Topologies & Context Assembly

Dumping raw Cypher dumps or JSON blobs directly into the context window wastes tokens and degrades reasoning. You must transform graph traversals into a linear, dependency-ordered narrative:

```
Nodes (Knowledge State) -> Explicit Relations (Fact Triples) -> Temporal Assertions (State Changes)
```

### Production Context Assembly Prompt

This system prompt consumes the hybrid graph results, enforces zero hallucinations, and instructs the agent to traverse multi-hop relations systematically.

```jinja2
You are an advanced reasoning agent backed by an enterprise knowledge graph memory.
Answer the user's operational inquiry using ONLY the provided verified graph facts below.
If the graph facts do not contain the answer, state that explicitly. Do not assume or extrapolate.

=================== KNOWLEDGE GRAPH CONTEXT ===================
{% for subgraph in subgraphs %}
[Seed Entity: {{ subgraph.seed_name }} (Similarity: {{ "%.3f"|format(subgraph.similarity_score) }})]
Relationships:
{% for edge in subgraph.structural_edges %}
  - ({{ edge.source }}) -[:{{ edge.relation }}]-> ({{ edge.target }})
    Metadata: {{ edge.properties | tojson }}
{% endfor %}
Direct Connections: {{ subgraph.neighbor_entities | join(", ") }}
{% endfor %}
==============================================================

Execution Protocol:
1. Multi-Hop Step: Trace path connections sequentially (e.g., A connects to B, which relies on C).
2. Cite all relationship types when asserting a link between entities.
3. If an edge contains a `valid_to` or temporal timestamp, verify that the relation is not expired.
4. Synthesize a concise, fact-dense resolution.

User Query:
{{ user_query }}
```

---

## 6. End-to-End Execution Trace

Here is a full integration showing how the memory manager updates episodic memory, resolves new entities, runs hybrid retrieval, and answers a query:

```python
import os
from neo4j import GraphDatabase
import openai

# Configuration constants
NEO4J_URI = "neo4j://localhost:7687"
NEO4J_AUTH = ("neo4j", "ProductionPassword123!")
OPENAI_KEY = os.getenv("OPENAI_API_KEY", "sk-proj-demo")

def run_pipeline():
    resolver = EntityResolver(NEO4J_URI, NEO4J_AUTH, OPENAI_KEY)
    retriever = HybridGraphRetriever(NEO4J_URI, NEO4J_AUTH, OPENAI_KEY)

    print("[1] Ingesting & Resolving Entities into Semantic Graph...")
    ent_id_1 = resolver.resolve_entity(
        name="Auth Service", 
        entity_type="Microservice", 
        context="Handles user identity and OAuth2 authentication tokens."
    )
    ent_id_2 = resolver.resolve_entity(
        name="Redis Session Store", 
        entity_type="Database", 
        context="In-memory cache for fast session key validations."
    )

    # Establish explicit edge in Neo4j
    with resolver.driver.session() as session:
        session.run(
            """
            MATCH (a:Entity {id: $src}), (b:Entity {id: $dst})
            MERGE (a)-[r:DEPENDS_ON {protocol: 'RESP', latency_budget: '5ms'}]->(b)
            """,
            src=ent_id_1, dst=ent_id_2
        )
    print(f"Entities linked: {ent_id_1} -[:DEPENDS_ON]-> {ent_id_2}")

    print("\n[2] Executing Hybrid Query Traversal...")
    user_query = "What data store does the identity system rely on?"
    retrieval_output = retriever.hybrid_retrieve(user_query, top_k_seeds=2, max_hops=1)
    
    print(f"Discovered Subgraphs: {len(retrieval_output['subgraphs'])}")
    for sg in retrieval_output['subgraphs']:
        print(f" Seed: {sg['seed_name']} | Score: {sg['similarity_score']:.4f}")
        for edge in sg['structural_edges']:
            print(f"   -> [{edge['source']}] --{edge['relation']}--> [{edge['target']}]")

    resolver.close()
    retriever.close()

if __name__ == "__main__":
    run_pipeline()
```

---

## 7. Production Verification & Operational Checklist

Before promoting this Graph-Augmented Agentic Memory architecture to production, run through this checklist to verify reliability, prevent unbounded graph growth, and enforce security policies:

| Step | Component | Verification Rule / Metric | Critical Action |
| :--- | :--- | :--- | :--- |
| **01** | **Index Health** | `SHOW VECTOR INDEXES YIELD state` | Ensure state is `ONLINE` and population percentage is 100%. |
| **02** | **Latency SLA** | Dense Vector Seed lookup $\le 15\text{ms}$; 2-hop traversal $\le 45\text{ms}$. | Constrain traversal depths with hard execution limits (e.g., `max_hops: 2`). Never run open traversals like `-[*]->`. |
| **03** | **Memory Pruning** | Episodic Memory Compaction Job. | Schedule an hourly APOC task to compress `:Observation` nodes older than 30 days into summary `:Entity` states. |
| **04** | **Entity Resolution** | Precision $\ge 98\%$ on ambiguous mentions. | Maintain an active blocklist of generic entities ("Data", "System", "API") to prevent supernode creation. |
| **05** | **Supernode Risk** | Maximum degree per node $< 5,000$ edges. | Track entity degrees using `apoc.node.degree(node)`. If high-degree nodes exist, partition by type or sub-domain. |
| **06** | **Isolation** | Tenant Separation in Multi-Tenant Deployments. | Enforce composite labels (e.g., `:Entity:TenantA`) or row-level security using property checks on all queries: `WHERE seed.tenant_id = $tenant_id`. |
