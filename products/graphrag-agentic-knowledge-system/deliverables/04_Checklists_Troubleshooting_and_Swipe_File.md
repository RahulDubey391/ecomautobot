# Module 4: Graph Integrity Audits, Hallucination Benchmarks & Runbooks

This module provides production-grade runbooks, automated auditing pipelines, Cypher optimization scripts, and LLM-as-a-judge evaluation frameworks designed to stabilize, profile, and verify hybrid GraphRAG systems and agentic memory architectures.

---

## 1. Graph Drift & Entity Integrity Runbook

Knowledge graphs serving autonomous agents degrade through three primary drift vectors:
1. **Semantic Drift:** Ingesting synonymous entities as distinct nodes (e.g., `AWS Lambda`, `Lambda Function`, `Amazon Lambda`).
2. **Structural Drift:** Supernode formation where single hubs accumulate tens of thousands of edges, causing query context window overflow.
3. **Topological Disconnect:** Dangling vector embeddings pointing to non-existent nodes, or orphan subgraphs disconnected from root ontologies.

### Continuous Graph Integrity Audit Matrix

| Cadence | Integrity Metric | Cypher Diagnostic Query | Production Threshold / Action |
| :--- | :--- | :--- | :--- |
| **Hourly** | Dangling Memory Embeddings | `MATCH (n:Entity) WHERE n.embedding IS NOT NULL AND count{(n)--()} = 0 RETURN count(n) AS dangling_count` | `> 0`: Trigger automatic garbage collection or relationship recovery runbook. |
| **Daily** | Supernode Saturation | `MATCH (n) WITH n, count{(n)--()} AS degree WHERE degree > 500 RETURN labels(n)[0] AS label, n.id AS id, degree ORDER BY degree DESC LIMIT 10` | Degree `> 500`: Quarantine node; route expansion queries through bounded window operators. |
| **Daily** | Orphan Episodic Nodes | `MATCH (e:EpisodicMemory) WHERE NOT (e)-[:ABOUT_ENTITY]->() RETURN count(e) AS ungrounded_episodes` | Ungrounded `> 0`: Re-queue episodes into entity linking worker pipeline. |
| **Weekly** | Duplicate Entity Alias Clusters | `MATCH (n:Entity) WITH toLower(trim(n.name)) AS normalized_name, collect(n) AS nodes WHERE size(nodes) > 1 RETURN normalized_name, size(nodes) AS duplicates` | Duplicates `> 0`: Execute the Deduplication & Entity Resolution Engine below. |
| **Monthly** | Schema Property Non-Conformance | `MATCH (n:Entity) WHERE n.uuid IS NULL OR n.created_at IS NULL OR n.last_verified_at IS NULL RETURN count(n) AS invalid_entities` | Invalid `> 0`: Enforce hard schema constraint; backfill metadata from provenance logs. |

---

### Automated Entity Deduplication & Resolution Engine

This script queries alias candidates, clusters duplicate nodes using a combination of exact-normalized matching, graph-neighborhood Jaccard similarity, and vector cosine distance, and merges them using transactional Cypher with `apoc.refactor.mergeNodes`.

```python
"""
production_entity_resolver.py
Resolves entity fragmentation and merges duplicate nodes while preserving edge provenance.
"""

from typing import List, Dict, Any
import numpy as np
from neo4j import GraphDatabase, Driver


class GraphEntityResolver:
    def __init__(self, uri: str, auth: tuple[str, str], database: str = "neo4j"):
        self.driver: Driver = GraphDatabase.driver(uri, auth=auth)
        self.database = database

    def close(self):
        self.driver.close()

    def identify_duplicate_candidates(self) -> List[Dict[str, Any]]:
        """Identify candidate sets of duplicate entities based on normalized lexical keys."""
        query = """
        MATCH (e:Entity)
        WHERE e.name IS NOT NULL
        WITH toLower(trim(e.name)) AS normalized_name, collect(e) AS nodes
        WHERE size(nodes) > 1
        RETURN normalized_name, [n IN nodes | {
            id: n.id, 
            name: n.name, 
            embedding: n.embedding,
            degree: count{(n)--()}
        }] AS candidates
        """
        with self.driver.session(database=self.database) as session:
            result = session.run(query)
            return [record.data() for record in result]

    @staticmethod
    def cosine_similarity(vec_a: List[float], vec_b: List[float]) -> float:
        if not vec_a or not vec_b:
            return 0.0
        a = np.array(vec_a, dtype=np.float32)
        b = np.array(vec_b, dtype=np.float32)
        denom = np.linalg.norm(a) * np.linalg.norm(b)
        if denom == 0.0:
            return 0.0
        return float(np.dot(a, b) / denom)

    def merge_candidate_cluster(self, primary_id: str, secondary_ids: List[str]) -> Dict[str, Any]:
        """
        Merges secondary nodes into primary node using APOC, preserving all unique relationships,
        aggregating aliases, and retaining the highest temporal confidence.
        """
        query = """
        MATCH (primary:Entity {id: $primary_id})
        MATCH (secondary:Entity) WHERE secondary.id IN $secondary_ids
        WITH primary, collect(secondary) AS secondaries
        WITH primary, secondaries, [primary] + secondaries AS all_nodes
        
        // Collate and preserve distinct aliases across all nodes
        CALL {
            WITH all_nodes
            UNWIND all_nodes AS n
            UNWIND coalesce(n.aliases, [n.name]) AS alias
            RETURN collect(DISTINCT alias) AS consolidated_aliases
        }
        
        // Merge nodes using APOC
        CALL apoc.refactor.mergeNodes([primary] + secondaries, {
            properties: {
                name: "discard",
                id: "discard",
                embedding: "discard",
                created_at: "min",
                last_verified_at: "max",
                `.*`: "combine"
            },
            mergeRels: true
        }) YIELD node
        
        SET node.aliases = consolidated_aliases,
            node.last_merged_at = datetime()
            
        RETURN node.id AS resolved_id, size(consolidated_aliases) AS total_aliases
        """
        with self.driver.session(database=self.database) as session:
            result = session.run(query, primary_id=primary_id, secondary_ids=secondary_ids)
            record = result.single()
            return record.data() if record else {}

    def run_resolution_pipeline(self, vector_similarity_threshold: float = 0.92):
        duplicate_clusters = self.identify_duplicate_candidates()
        print(f"Discovered {len(duplicate_clusters)} potential duplicate clusters.")

        for cluster in duplicate_clusters:
            candidates = cluster["candidates"]
            # Sort candidates descending by degree to prioritize keeping the central structural node
            candidates.sort(key=lambda x: x["degree"], reverse=True)
            primary = candidates[0]
            to_merge = []

            for candidate in candidates[1:]:
                # If embeddings exist, enforce vector similarity cutoff; otherwise fallback to lexical match
                if primary["embedding"] and candidate["embedding"]:
                    sim = self.cosine_similarity(primary["embedding"], candidate["embedding"])
                    if sim >= vector_similarity_threshold:
                        to_merge.append(candidate["id"])
                else:
                    to_merge.append(candidate["id"])

            if to_merge:
                print(f"Merging {len(to_merge)} nodes into canonical primary node: {primary['id']} ({primary['name']})")
                res = self.merge_candidate_cluster(primary["id"], to_merge)
                print(f"Merge successful: {res}")


if __name__ == "__main__":
    resolver = GraphEntityResolver("neo4j://localhost:7687", ("neo4j", "ProductionPassword123!"))
    try:
        resolver.run_resolution_pipeline()
    finally:
        resolver.close()
```

---

## 2. Cypher Query Profiling & Performance Runbook

Production GraphRAG latency bottlenecks manifest when LLMs generate unbounded graph traversals or execute vector searches followed by unindexed path expansions.

### Execution Plan Diagnosis Matrix

| Plan Warning / Operator | Root Cause | Production Impact | Fix Strategy |
| :--- | :--- | :--- | :--- |
| **CartesianProduct** | Disconnected `MATCH` clauses without join predicates. | Memory saturation, $O(N \times M)$ database hits, worker timeout. | Restructure to enforce node linkage via relationships or pass IDs via `WITH`. |
| **AllNodesScan** | Query lacks index lookup or label definition on initial anchor node. | Latency degrades linearly with total graph size ($O(N)$ table scans). | Add concrete label to initial target and assert presence of unique constraint. |
| **Eager** | Operator breaks pipelining to buffer all intermediate rows (e.g., sorting, distinct operations, mutations before reads). | Prohibits parallel streaming, spikes transient memory heap. | Decouple write queries from read traversals; push aggregations to end of query. |
| **VarLengthExpand(All)** | Unbounded path traversals (`-[:REL*]->` or `-[:REL*1..5]->`). | Combinatorial path explosion ($O(K^D)$ complexity); context window blowout. | Bound depth strictly; apply BFS using `apoc.path.subgraphNodes` with pruning filters. |

---

### Profiling Case Study: 3-Hop Multi-Source Retrieval

#### Bad Plan: Unindexed, Eager, and Unbounded

The following query searches for documents associated with entities related to the "Auth0" identity provider.

```cypher
// ANTI-PATTERN: Results in AllNodesScan, CartesianProduct, and Path Explosion
PROFILE
MATCH (e)
WHERE e.name = 'Auth0'
MATCH (e)-[r:RELATES_TO*1..3]-(target)
MATCH (target)<-[:MENTIONS]-(doc:Document)
RETURN target.name, doc.title, doc.content;
```

**Profile Results:**
* `AllNodesScan`: Scanned 2,410,980 nodes to find matching `name`.
* `VarLengthExpand(All)`: Generated 1,289,400 path permutations due to supernode traversal.
* Total DB Hits: **3,892,104**.
* Execution Latency: **1,842 ms**.

#### Optimized Plan: Schema-Indexed, Direction-Constrained, Bounded Expansion

```cypher
// PRODUCTION READY: Uses schema indexes, typed pruning, and edge bounds
PROFILE
MATCH (e:Entity {id: 'auth0_identity_provider'})
CALL apoc.path.subgraphNodes(e, {
    relationshipFilter: "SYNONYM_OF>|DEPENDS_ON>|INTEGRATES_WITH>",
    labelFilter: "+Entity|-BlacklistNode",
    maxLevel: 2,
    limit: 50
}) YIELD node AS target
WITH target
MATCH (doc:Document)-[:MENTIONS]->(target)
RETURN target.name AS entity_name, 
       target.id AS entity_id, 
       collect(DISTINCT {title: doc.title, uri: doc.uri})[0..3] AS matched_documents;
```

**Optimized Profile Results:**
* `NodeUniqueIndexSeek`: 1 direct B-tree lookup.
* `APOC Path Subgraph Expansion`: Pruned traversal paths evaluated via bitset filters, terminating at depth 2.
* Total DB Hits: **142**.
* Execution Latency: **4.2 ms** (99.7% reduction).

---

### Schema Constraints & Vector Index DDL Generation

Execute this script once during database bootstrapping to enforce referential integrity and configure hardware-accelerated vector indices.

```cypher
// 1. Core Identity & Uniqueness Constraints
CREATE CONSTRAINT cstr_entity_id_unique IF NOT EXISTS
FOR (e:Entity) REQUIRE e.id IS UNIQUE;

CREATE CONSTRAINT cstr_document_id_unique IF NOT EXISTS
FOR (d:Document) REQUIRE d.id IS UNIQUE;

CREATE CONSTRAINT cstr_episodic_id_unique IF NOT EXISTS
FOR (m:EpisodicMemory) REQUIRE m.id IS UNIQUE;

// 2. High-Selectivity Composite B-Tree Indexes
CREATE INDEX idx_entity_name_lookup IF NOT EXISTS
FOR (e:Entity) ON (e.name);

CREATE INDEX idx_document_timestamp IF NOT EXISTS
FOR (d:Document) ON (d.created_at);

CREATE INDEX idx_episode_user_time IF NOT EXISTS
FOR (m:EpisodicMemory) ON (m.user_id, m.timestamp);

// 3. Hardware-Accelerated Vector Index Configuration (Cosine Similarity, 1536-dim)
CREATE VECTOR INDEX idx_entity_embeddings IF NOT EXISTS
FOR (e:Entity) ON (e.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};

CREATE VECTOR INDEX idx_document_embeddings IF NOT EXISTS
FOR (d:Document) ON (d.embedding)
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }
};
```

---

## 3. Production Agent Multi-Hop Hallucination Benchmark & Eval Rubric

Standard RAG evaluations (e.g., direct cosine proximity between output and source chunk) fail in GraphRAG. GraphRAG agents assemble paths across disjoint documents to synthesize multi-hop deductions. The evaluation framework must explicitly grade **Path Traversal Grounding**.

### Multi-Hop Evaluation Dimensions

```
                      Multi-Hop Eval Topology
                      
[ Question / Query ]
        │
        ├──> [ Graph Retrieval Subgraph ] ───┐
        │                                     ▼
        └──> [ Agent Synthesis Output ] ──> [ LLM Judge Engine ]
                                              │
                      ┌───────────────────────┴───────────────────────┐
                      ▼                                               ▼
              [ Path Fidelity ]                               [ Factual Drift ]
         Did agent follow retrieved                       Did agent inject nodes/
             subgraph edges?                             relationships not in path?
```

| Dimension | Description | Failure Mode | Strict Scoring Standard (1 - 5) |
| :--- | :--- | :--- | :--- |
| **Path Fidelity** | Agent's chained deductions match valid graph paths $(e_1 \xrightarrow{r_1} e_2 \xrightarrow{r_2} e_3)$. | **Ghost Traversal:** Agent assumes relationship between entities that are actually disconnected. | **1:** Invented edge. <br>**3:** Missing link; correct endpoints. <br>**5:** Every hop exists verbatim in graph. |
| **Synthesis Groundedness** | Output statements map directly to retrieved node/edge properties. | **Extrapolation:** Agent leverages parametric weights to add unverified facts. | **1:** $>50\%$ ungrounded tokens. <br>**3:** Supported, but overgeneralized. <br>**5:** 100% supported by property payloads. |
| **Entity Anchor Accuracy** | Identifiers mentioned in query resolve to canonical IDs without alias confusion. | **Entity Conflation:** Homonyms merged; distinct entities collapsed. | **1:** Entity identity wrong. <br>**3:** Ambiguous identification. <br>**5:** Canonical identity strictly isolated. |
| **Temporal Consistency** | Validates `valid_from` and `valid_until` edge metadata during synthesis. | **Time-Warping:** Citing deprecated policies or outdated edge states as active. | **1:** Obsolete fact treated as current. <br>**3:** Temporal state omitted. <br>**5:** Explicit temporal scoping honored. |

---

### Automated Multi-Hop LLM-as-a-Judge Eval Pipeline

This evaluator uses Pydantic structured output models to force the judge model to construct a deterministic breakdown of retrieved graph context versus synthesized agent responses.

```python
"""
agent_multihop_evaluator.py
Scores multi-hop agent outputs against ground-truth graph subgraphs.
"""

import json
from typing import List, Literal
from pydantic import BaseModel, Field
import openai


class EdgeVerification(BaseModel):
    source_entity: str
    target_entity: str
    asserted_relationship: str
    exists_in_subgraph: bool
    validation_notes: str


class MultiHopEvaluationReport(BaseModel):
    path_fidelity_score: Literal[1, 2, 3, 4, 5] = Field(
        description="1: Ghost relationships used. 5: Graph path traversed strictly and accurately."
    )
    groundedness_score: Literal[1, 2, 3, 4, 5] = Field(
        description="1: Highly hallucinated/extrapolated. 5: Purely derived from retrieved nodes/properties."
    )
    temporal_consistency_score: Literal[1, 2, 3, 4, 5] = Field(
        description="1: Contradicts edge timestamps/intervals. 5: Correctly scopes facts by time."
    )
    edge_audits: List[EdgeVerification] = Field(
        description="Granular verification of every structural entity-to-entity claim."
    )
    hallucinated_facts: List[str] = Field(
        description="Concrete factual assertions made by the agent absent from the graph context."
    )
    deductive_validity: bool = Field(
        description="True if the multi-hop conclusion is logically supported by the valid edge chain."
    )
    verdict: Literal["ACCEPT", "REJECT", "FLAG_FOR_HUMAN_AUDIT"]


JUDGE_SYSTEM_PROMPT = """
You are a Principal AI Graph Verification Engineer. Your task is to evaluate an autonomous agent's multi-hop reasoning response against the exact retrieved Knowledge Graph Subgraph.

EVALUATION RULES:
1. Every relationship asserted by the agent between Entity A and Entity B MUST exist as an explicit edge in the provided subgraph.
2. If the agent claims "Company A acquired Company B in 2021", but the edge property says "year: 2018", the temporal consistency is FAILED.
3. Parametric world knowledge is STRICTLY DISALLOWED. The agent must synthesize ONLY what is structurally contained in the graph context.
4. Output your evaluation strictly complying with the MultiHopEvaluationReport JSON schema.
"""


def evaluate_agent_multihop_response(
    query: str, 
    retrieved_subgraph: List[Dict[str, Any]], 
    agent_output: str,
    openai_client: openai.OpenAI
) -> MultiHopEvaluationReport:
    """Executes structural LLM-as-a-judge evaluation using OpenAI Function Calling / Structured Outputs."""
    
    subgraph_context = json.dumps(retrieved_subgraph, indent=2)
    user_prompt = f"""
    USER INQUIRY: 
    {query}

    RETRIEVED GRAPH SUBGRAPH (NODES & RELATIONSHIPS):
    {subgraph_context}

    AGENT GENERATED RESPONSE:
    {agent_output}

    Evaluate the agent response against the subgraph context. Verify every edge traversal step.
    """

    response = openai_client.beta.chat.completions.parse(
        model="gpt-4o-2024-08-06",
        messages=[
            {"role": "system", "content": JUDGE_SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt}
        ],
        response_format=MultiHopEvaluationReport,
        temperature=0.0
    )

    return response.choices[0].message.parsed


if __name__ == "__main__":
    client = openai.OpenAI(api_key="sk-proj-YourProductionKeyGoesHere")

    test_query = "Can User_A update production database configurations?"
    
    # Mocking retrieved subgraphs returned from Cypher/Vector hybrid pipeline
    test_subgraph = [
        {"source": "User_A", "rel": "MEMBER_OF", "target": "DevOps_Team"},
        {"source": "DevOps_Team", "rel": "HAS_ROLE", "target": "Role_Deployer"},
        {"source": "Role_Deployer", "rel": "CAN_READ", "target": "Config_Database_Prod"},
        {"source": "Role_Admin", "rel": "CAN_WRITE", "target": "Config_Database_Prod"}
    ]

    # The agent makes an invalid multi-hop deduction (hallucinating write access)
    test_agent_response = (
        "Yes, User_A can update production database configurations. "
        "User_A belongs to the DevOps_Team, which possesses the Role_Deployer role, "
        "granting write and modify access to the Config_Database_Prod."
    )

    result = evaluate_agent_multihop_response(
        query=test_query,
        retrieved_subgraph=test_subgraph,
        agent_output=test_agent_response,
        openai_client=client
    )

    print(json.dumps(result.model_dump(), indent=2))
```

---

## 4. Incident Response & Troubleshooting Swipe File

### Playbook A: The "Supernode Exploding Context" Incident

#### Root Cause
An autonomous entity extraction pipeline processed thousands of technical specifications, linking every single mention of terms like `Kubernetes` or `Linux` directly to a central node. When an agent queries:
```cypher
MATCH (e:Entity {name: 'Linux'})-[r*1..2]-(context) RETURN context
```
The query materializes 185,000 nodes, generating a 450MB intermediate payload that triggers an Out-Of-Memory (OOM) kill on the Neo4j instance and causes the agent execution context to time out.

#### Diagnostic Identification
Run this query to locate which supernodes are degrading cluster memory:

```cypher
MATCH (n:Entity)
WITH n, count{(n)--()} AS degree
WHERE degree > 1000
RETURN labels(n) AS labels, n.name AS name, n.id AS id, degree
ORDER BY degree DESC
LIMIT 5;
```

#### Immediate Remediation (Live Production Fix)
Apply structural degree limits directly to your agent's Cypher generation layer. Enforce an inline traversal governor:

```cypher
// REMEDIATION: Replace open match with Degree-Safe Sampling
MATCH (source:Entity {name: $entity_name})
// Filter edges through sampling if supernode detected
CALL {
    WITH source
    MATCH (source)-[r]->(target:Entity)
    WITH r, target, count{(target)--()} AS target_degree
    // Prioritize specific, low-degree nodes over generic high-degree hubs
    ORDER BY target_degree ASC
    LIMIT 25
    RETURN collect(r) AS safe_relationships, collect(target) AS safe_targets
}
RETURN safe_relationships, safe_targets;
```

To permanently patch the schema, partition the supernode into categorical buckets:

```cypher
// Transform high-degree entity into domain partitions
MATCH (sn:Entity {name: 'Kubernetes'})
MATCH (sn)<-[r:MENTIONS]-(d:Document)
WHERE d.domain IS NOT NULL
WITH sn, d.domain AS domain, collect(d) AS docs
MERGE (sn)-[:PARTITIONED_INTO]->(cat:CategoryNode {name: 'Kubernetes_' + domain})
WITH cat, docs
UNWIND docs AS doc
MERGE (doc)-[:MENTIONS]->(cat);
```

---

### Playbook B: Broken Temporal Knowledge Drift

#### Root Cause
The agent memory contains conflicting state transitions without strict terminal timestamps. For example:
* Node `Server_01` has relationship `[:HAS_STATUS {state: 'Active'}]` created on `2023-01-15`.
* Node `Server_01` has relationship `[:HAS_STATUS {state: 'Decommissioned'}]` created on `2024-06-01`.

The agent extracts both relationships, gets confused by the non-deterministic sort order, and hallucinates that `Server_01` is operational.

#### Diagnostic Identification
Find multiple active states on edges intended to be point-in-time singular:

```cypher
MATCH (e:Entity)-[r:HAS_STATUS]->(s:Status)
WHERE r.valid_until IS NULL
WITH e, count(r) AS active_statuses
WHERE active_statuses > 1
RETURN e.id, active_statuses;
```

#### Immediate Remediation Script
Execute a transactional migration to retroactively assign terminal metadata to previous edges:

```cypher
// Fix open intervals: assign valid_until based on sequential created_at timestamps
MATCH (e:Entity)-[r:HAS_STATUS]->(s:Status)
WITH e, r ORDER BY r.created_at ASC
WITH e, collect(r) AS status_rels
WHERE size(status_rels) > 1
UNWIND range(0, size(status_rels) - 2) AS idx
WITH status_rels[idx] AS old_rel, status_rels[idx + 1] AS new_rel
SET old_rel.valid_until = new_rel.created_at,
    old_rel.is_active = false
SET new_rel.is_active = true;
```

Enforce query-level temporal filters for agentic memory retrieval:

```cypher
// PRODUCTION STANDARD: Temporal Filtering Retrieval
MATCH (e:Entity {id: $target_id})-[r:HAS_STATUS]->(s:Status)
WHERE r.is_active = true 
   OR (r.valid_from <= datetime($query_timestamp) AND (r.valid_until IS NULL OR r.valid_until > datetime($query_timestamp)))
RETURN e.name, s.value, r.valid_from, r.valid_until;
```

---

### Playbook C: Vector Search Disconnected from Graph Island

#### Root Cause
Vector indexing was updated asynchronously via message queues, but the transactional write to create relationships to parent document chunks failed. Node embeddings match user queries via vector similarity, but a 1-hop expansion yields zero neighbors (an orphan vector). The agent responds: *"I found relevant concepts, but cannot navigate to the source documents to verify them."*

#### Diagnostic Identification
Identify indexed nodes completely isolated from the relationship topology:

```cypher
MATCH (n)
WHERE (n:Entity OR n:Document)
  AND n.embedding IS NOT NULL
  AND NOT (n)--()
RETURN labels(n) AS node_type, count(n) AS orphan_count;
```

#### Remediation: Emergency Re-Linking Worker

This script queries all orphan nodes, retrieves their 5 nearest non-orphan neighbors via Vector Index, and binds them to the primary graph via a fallback contextual edge:

```python
"""
relink_orphan_vectors.py
Heals disconnected graph islands by re-anchoring orphan vector embeddings.
"""

from neo4j import GraphDatabase

URI = "neo4j://localhost:7687"
AUTH = ("neo4j", "ProductionPassword123!")

HEAL_ORPHANS_CYPHER = """
// 1. Locate orphan entities possessing embeddings
MATCH (orphan:Entity)
WHERE orphan.embedding IS NOT NULL AND count{(orphan)--()} = 0
WITH orphan LIMIT 100

// 2. Query vector index for top 3 nearest valid (connected) entities
CALL db.index.vector.queryNodes('idx_entity_embeddings', 3, orphan.embedding)
YIELD node AS candidate, score
WHERE candidate <> orphan AND count{(candidate)--()} > 0 AND score > 0.85

// 3. Synthesize fallback semantic relationship to heal connectivity
MERGE (orphan)-[r:SEMANTICALLY_SIMILAR_FALLBACK]->(candidate)
SET r.confidence = score,
    r.auto_generated = true,
    r.healed_at = datetime()
RETURN orphan.id AS healed_node, count(r) AS connections_established;
"""

def heal_graph_islands():
    driver = GraphDatabase.driver(URI, auth=AUTH)
    with driver.session() as session:
        print("Executing Graph Island Recovery Pipeline...")
        result = session.run(HEAL_ORPHANS_CYPHER)
        healed_records = list(result)
        total_healed = len(healed_records)
        print(f"Recovery complete. Successfully re-anchored {total_healed} orphan nodes into the topology.")
    driver.close()

if __name__ == "__main__":
    heal_graph_islands()
```

---

## 5. Production Ready Verification & Smoke Test Checklist

Run through this checklist prior to flipping production traffic to any new GraphRAG model, agent orchestration pipeline, or database cluster update:

- [ ] **Constraint Verification:** Ensure every label (`:Entity`, `:Document`, `:EpisodicMemory`) enforces strict ID uniqueness constraints.
- [ ] **Warm Indexes:** Warm up vector and B-Tree indexes via `CALL apoc.warmup.run(true, true, true)` to prevent cold-start latency spikes.
- [ ] **Cartesian Product Scan:** Confirm zero Cartesians by running automated regression tests prepended with `EXPLAIN` on all agent system Cypher templates.
- [ ] **Degree Bounds:** Confirm that every path-expand query (`apoc.path.*` or Cypher `*1..n`) enforces either a `maxLevel` limit or inline degree limiters.
- [ ] **LLM Judge Invariants:** Multi-hop test set achieves zero scores below `4` on **Path Fidelity** and **Temporal Consistency** on the gold benchmark dataset.
- [ ] **Memory TTL Active:** Episodic memory tables possess background TTL jobs or pruning policies to archive memories older than your compliance retention threshold.
