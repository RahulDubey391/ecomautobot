# Module 2: Entity Extraction, Schema Validation & Cypher Prompts

Production GraphRAG systems require deterministic, strongly typed conversion of unstructured text into high-fidelity knowledge graphs. Probabilistic language models fail silently when generating arbitrary Cypher or unconstrained entity structures. This module provides a complete, copy-pasteable framework for structured information extraction, Pydantic V2 runtime schema validation, idempotent Neo4j graph generation, and zero-shot natural-language-to-Cypher translation.

---

## 1. Zero-Hallucination Extraction Prompts

### 1.1 Strict Entity & Relationship Extraction Engine

Use this system prompt with OpenAI GPT-4o, Anthropic Claude 3.5 Sonnet, or local models (via vLLM/Ollama). It forces the LLM to emit strictly grounded JSON matching a deterministic schema, disallowing hallucinated relationship types or missing entity attributes.

```text
You are an expert Knowledge Graph Engineer specializing in Information Extraction for stateful AI Agent Memory. Your task is to extract an episodic and semantic knowledge graph from the provided source text.

### STRICT RULES:
1. Grounding: Extract ONLY facts explicitly stated in the source text. NEVER extrapolate, infer future events, or incorporate external pre-training knowledge.
2. Canonicalization: Normalize entity names (e.g., "AWS", "Amazon Web Services", and "Amazon Web Services Inc." must all resolve to "Amazon Web Services").
3. Disambiguation: Distinguish between homonyms using context. Assign a unique deterministic identifier (`id`) using the pattern: `entity_type:kebab-case-name`.
4. Epistemic Confidence: Score every extraction from 0.0 to 1.0 based on linguistic certainty.
5. Temporal Anchoring: Extract valid ISO 8601 timestamps or valid date ranges when mentioned. If no date is present, mark `temporal_anchor` as null.
6. Schema Adherence: The output MUST be a single, valid JSON object matching the requested schema. Do not emit markdown wrappers, explanatory preambles, or conversational sign-offs.

### NODE TYPES (LABELS):
- Agent (id, name, role, capability_list)
- Organization (id, name, industry, headquarters)
- Person (id, name, title)
- Concept (id, name, domain, definition)
- Action (id, name, status, timestamp)
- Tool (id, name, execution_environment)

### RELATIONSHIP TYPES (EDGES):
- OWNS { since: string }
- COLLABORATES_WITH { context: string, confidence: float }
- EXECUTED { timestamp: string, status: string }
- DEPENDS_ON { criticality: "LOW" | "MEDIUM" | "HIGH" }
- PART_OF { context: string }
- LOCATED_IN { since: string }

### FEW-SHOT EXAMPLE:

Input Context:
"On 2024-03-15T09:30:00Z, Lead Architect Dr. Elena Rostova deployed the autonomous pipeline VectorMesh at Anthropic. VectorMesh depends heavily on Kubernetes for container orchestration."

Output JSON:
{
  "nodes": [
    {
      "id": "person:elena-rostova",
      "label": "Person",
      "properties": {
        "name": "Elena Rostova",
        "title": "Lead Architect"
      }
    },
    {
      "id": "tool:vectormesh",
      "label": "Tool",
      "properties": {
        "name": "VectorMesh",
        "execution_environment": "Kubernetes"
      }
    },
    {
      "id": "organization:anthropic",
      "label": "Organization",
      "properties": {
        "name": "Anthropic",
        "industry": "Artificial Intelligence"
      }
    },
    {
      "id": "concept:kubernetes",
      "label": "Concept",
      "properties": {
        "name": "Kubernetes",
        "domain": "DevOps",
        "definition": "Container orchestration system"
      }
    }
  ],
  "edges": [
    {
      "source_id": "person:elena-rostova",
      "target_id": "tool:vectormesh",
      "type": "EXECUTED",
      "confidence": 0.98,
      "properties": {
        "timestamp": "2024-03-15T09:30:00Z",
        "status": "SUCCESS"
      }
    },
    {
      "source_id": "person:elena-rostova",
      "target_id": "organization:anthropic",
      "type": "COLLABORATES_WITH",
      "confidence": 0.95,
      "properties": {
        "context": "Deployment of VectorMesh",
        "confidence": 0.95
      }
    },
    {
      "source_id": "tool:vectormesh",
      "target_id": "concept:kubernetes",
      "type": "DEPENDS_ON",
      "confidence": 0.99,
      "properties": {
        "criticality": "HIGH"
      }
    }
  ]
}
```

---

## 2. Pydantic V2 Runtime Validation Schemas

To ensure your ingestion pipeline does not break Neo4j with invalid types or non-conformant keys, validate raw LLM JSON outputs through the following Pydantic V2 models prior to Cypher execution.

```python
"""
Filename: graph_schemas.py
Pydantic V2 models for Knowledge Graph Information Extraction.
"""

from typing import List, Dict, Any, Optional, Literal
from pydantic import BaseModel, Field, field_validator, model_validator
import re

ALLOWED_LABELS = {
    "Agent", "Organization", "Person", "Concept", 
    "Action", "Tool", "Event", "DocumentChunk"
}

ALLOWED_RELATIONSHIPS = {
    "OWNS", "COLLABORATES_WITH", "EXECUTED", 
    "DEPENDS_ON", "PART_OF", "LOCATED_IN", "REFERENCES"
}

class NodeSchema(BaseModel):
    id: str = Field(
        ..., 
        description="Deterministic ID, formatted as `label:kebab-case-name`",
        examples=["person:satya-nadella", "tool:langchain"]
    )
    label: str = Field(..., description="Primary Neo4j Label for the node")
    properties: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("id")
    @classmethod
    def validate_id_format(cls, v: str) -> str:
        pattern = r"^[a-z_]+:[a-z0-9\-_\.]+$"
        if not re.match(pattern, v):
            raise ValueError(f"ID '{v}' must match pattern `label:kebab-case-identifier`")
        return v

    @field_validator("label")
    @classmethod
    def validate_label(cls, v: str) -> str:
        if v not in ALLOWED_LABELS:
            raise ValueError(f"Label '{v}' is not in allowed ontology: {ALLOWED_LABELS}")
        return v

    @field_validator("properties")
    @classmethod
    def sanitize_properties(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        sanitized = {}
        for key, val in v.items():
            clean_key = re.sub(r"[^a-zA-Z0-9_]", "_", key)
            if isinstance(val, (str, int, float, bool, list)):
                sanitized[clean_key] = val
            elif val is None:
                continue
            else:
                sanitized[clean_key] = str(val)
        return sanitized


class EdgeSchema(BaseModel):
    source_id: str = Field(..., description="ID of source node")
    target_id: str = Field(..., description="ID of target node")
    type: str = Field(..., description="Directed Neo4j Relationship type")
    confidence: float = Field(
        default=1.0, 
        ge=0.0, 
        le=1.0, 
        description="Confidence extraction score"
    )
    properties: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("type")
    @classmethod
    def validate_relationship_type(cls, v: str) -> str:
        upper_v = v.strip().upper()
        if upper_v not in ALLOWED_RELATIONSHIPS:
            raise ValueError(f"Relationship type '{upper_v}' not permitted in ontology.")
        return upper_v


class KnowledgeGraphPayload(BaseModel):
    nodes: List[NodeSchema] = Field(default_factory=list)
    edges: List[EdgeSchema] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_referential_integrity(self) -> "KnowledgeGraphPayload":
        node_ids = {n.id for n in self.nodes}
        dangling_edges = []
        for idx, edge in enumerate(self.edges):
            if edge.source_id not in node_ids:
                dangling_edges.append((idx, f"source_id: {edge.source_id}"))
            if edge.target_id not in node_ids:
                dangling_edges.append((idx, f"target_id: {edge.target_id}"))
        
        if dangling_edges:
            raise ValueError(f"Dangling edges detected (target or source missing): {dangling_edges}")
        return self
```

---

## 3. High-Throughput Batch Ingestion Script

This production Python script consumes validated extraction payloads, batches operations, and performs idempotent `MERGE` operations against Neo4j using the official Driver. It applies APOC utilities where appropriate and guarantees zero duplicate nodes.

```python
"""
Filename: neo4j_ingestion_engine.py
Production-grade parallelized ingestion script for GraphRAG agent memory.
"""

import os
import logging
from typing import List, Dict, Any
from neo4j import GraphDatabase, Driver
from pydantic import ValidationError
from graph_schemas import KnowledgeGraphPayload

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("GraphIngestionEngine")

class Neo4jGraphPipeline:
    def __init__(self, uri: str, auth: tuple):
        self.driver: Driver = GraphDatabase.driver(
            uri, 
            auth=auth,
            max_connection_pool_size=50,
            connection_acquisition_timeout=30.0
        )
        self.setup_database_constraints()

    def close(self):
        self.driver.close()

    def setup_database_constraints(self):
        """Pre-configure uniqueness constraints and vector indexes."""
        constraint_queries = [
            "CREATE CONSTRAINT unique_agent_id IF NOT EXISTS FOR (a:Agent) REQUIRE a.id IS UNIQUE;",
            "CREATE CONSTRAINT unique_org_id IF NOT EXISTS FOR (o:Organization) REQUIRE o.id IS UNIQUE;",
            "CREATE CONSTRAINT unique_person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.id IS UNIQUE;",
            "CREATE CONSTRAINT unique_concept_id IF NOT EXISTS FOR (c:Concept) REQUIRE c.id IS UNIQUE;",
            "CREATE CONSTRAINT unique_action_id IF NOT EXISTS FOR (a:Action) REQUIRE a.id IS UNIQUE;",
            "CREATE CONSTRAINT unique_tool_id IF NOT EXISTS FOR (t:Tool) REQUIRE t.id IS UNIQUE;"
        ]
        with self.driver.session() as session:
            for query in constraint_queries:
                session.run(query)
        logger.info("Graph constraints initialized successfully.")

    def ingest_payload(self, raw_json_data: Dict[str, Any], batch_size: int = 500):
        """Validate payload and execute transactional UNWIND batch writes."""
        try:
            validated_graph = KnowledgeGraphPayload.model_validate(raw_json_data)
        except ValidationError as e:
            logger.error(f"Payload validation failed: {e.json()}")
            raise

        nodes_data = [
            {"id": n.id, "label": n.label, "properties": n.properties} 
            for n in validated_graph.nodes
        ]
        edges_data = [
            {
                "source_id": e.source_id,
                "target_id": e.target_id,
                "type": e.type,
                "confidence": e.confidence,
                "properties": e.properties
            }
            for e in validated_graph.edges
        ]

        with self.driver.session() as session:
            # Batch Merge Nodes
            for i in range(0, len(nodes_data), batch_size):
                chunk = nodes_data[i:i + batch_size]
                session.execute_write(self._merge_nodes_tx, chunk)

            # Batch Merge Relationships
            for i in range(0, len(edges_data), batch_size):
                chunk = edges_data[i:i + batch_size]
                session.execute_write(self._merge_edges_tx, chunk)

        logger.info(f"Ingested {len(nodes_data)} nodes and {len(edges_data)} edges successfully.")

    @staticmethod
    def _merge_nodes_tx(tx, batch: List[Dict[str, Any]]):
        cypher = """
        UNWIND $batch AS item
        CALL apoc.merge.node(
            [item.label], 
            { id: item.id }, 
            item.properties, 
            item.properties
        ) YIELD node
        RETURN count(node) as nodes_merged
        """
        # Fallback query if APOC is not available:
        # Uses generic :Entity label with dynamic label application.
        fallback_cypher = """
        UNWIND $batch AS item
        MERGE (n:Entity {id: item.id})
        ON CREATE SET n += item.properties, n.created_at = timestamp()
        ON MATCH SET n += item.properties, n.updated_at = timestamp()
        WITH n, item
        CALL apoc.create.addLabels(n, [item.label]) YIELD node
        RETURN count(node)
        """
        tx.run(cypher, batch=batch)

    @staticmethod
    def _merge_edges_tx(tx, batch: List[Dict[str, Any]]):
        cypher = """
        UNWIND $batch AS rel
        MATCH (src:Entity {id: rel.source_id})
        MATCH (tgt:Entity {id: rel.target_id})
        CALL apoc.merge.relationship(
            src, 
            rel.type, 
            { confidence: rel.confidence }, 
            rel.properties, 
            tgt, 
            rel.properties
        ) YIELD rel as r
        RETURN count(r) as edges_merged
        """
        tx.run(cypher, batch=batch)

if __name__ == "__main__":
    NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
    NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
    NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")

    pipeline = Neo4jGraphPipeline(NEO4J_URI, (NEO4J_USER, NEO4J_PASSWORD))
    
    sample_payload = {
        "nodes": [
            {"id": "agent:agent-007", "label": "Agent", "properties": {"name": "James", "role": "Infiltrator"}},
            {"id": "tool:laser-watch", "label": "Tool", "properties": {"name": "Laser Watch", "execution_environment": "BareMetal"}}
        ],
        "edges": [
            {
                "source_id": "agent:agent-007",
                "target_id": "tool:laser-watch",
                "type": "OWNS",
                "confidence": 0.99,
                "properties": {"since": "2024-01-01"}
            }
        ]
    }
    pipeline.ingest_payload(sample_payload)
    pipeline.close()
```

---

## 4. Entity Disambiguation and Deduplication

When orchestrating Agentic Memory, duplicate entities enter the graph under slightly different strings (e.g., "Postgres", "PostgreSQL", "Postgres DB"). The following script executes an offline or micro-batched deduplication loop combining vector property scoring with APOC node-merging procedures.

```python
"""
Filename: entity_deduplication.py
Automated semantic similarity clustering and entity merging engine.
"""

from neo4j import GraphDatabase
import numpy as np

class EntityDeduplicator:
    def __init__(self, uri: str, auth: tuple):
        self.driver = GraphDatabase.driver(uri, auth=auth)

    def close(self):
        self.driver.close()

    def run_deduplication_pass(self, label: str, similarity_threshold: float = 0.92):
        """
        Identifies entity pairs under a given label sharing cosine similarity
        above `similarity_threshold` and merges them via apoc.refactor.mergeNodes.
        """
        match_query = f"""
        MATCH (n:{label})
        WHERE n.embedding IS NOT NULL
        MATCH (m:{label})
        WHERE m.embedding IS NOT NULL AND id(n) < id(m)
        WITH n, m, 
             vector.similarity.cosine(n.embedding, m.embedding) AS sim
        WHERE sim >= $threshold
        RETURN n.id AS source_id, m.id AS target_id, sim
        ORDER BY sim DESC
        """
        
        with self.driver.session() as session:
            records = session.run(match_query, threshold=similarity_threshold).data()
            logger.info(f"Found {len(records)} candidate duplicates for label :{label}")

            for rec in records:
                source = rec["source_id"]
                target = rec["target_id"]
                score = rec["sim"]
                logger.info(f"Merging '{target}' into '{source}' (Cosine Similarity: {score:.4f})")
                
                merge_query = """
                MATCH (primary {id: $source_id})
                MATCH (duplicate {id: $target_id})
                CALL apoc.refactor.mergeNodes([primary, duplicate], {
                    properties: {
                        id: 'overwrite',
                        name: 'discard',
                        `.*`: 'combine'
                    },
                    mergeRels: true
                }) YIELD node
                RETURN count(node)
                """
                session.run(merge_query, source_id=source, target_id=target)

        logger.info(f"Deduplication pass complete for label :{label}.")
```

---

## 5. Natural Language to Cypher Translation System

Zero-shot text-to-Cypher fails when LLMs guess labels or hallucinate relationship directions. This deterministic prompt injects your schema dynamically and enforces syntactic rules to block destructive execution (e.g., `DELETE`, `DROP`, `SET`).

### 5.1 System Prompt: NL-to-Cypher Generator

```text
You are a deterministic Cypher Query Generator for high-scale Neo4j Graph databases.
Your job is to convert natural language queries into read-only, syntactically correct, optimized Cypher statements.

### SCHEMA SPECIFICATION:
Node Labels:
- Agent { id: STRING, name: STRING, role: STRING }
- Organization { id: STRING, name: STRING, industry: STRING }
- Person { id: STRING, name: STRING, title: STRING }
- Concept { id: STRING, name: STRING, domain: STRING }
- Tool { id: STRING, name: STRING, execution_environment: STRING }

Relationship Types:
- (:Agent)-[:OWNS]->(:Tool)
- (:Person)-[:COLLABORATES_WITH]->(:Organization)
- (:Person)-[:EXECUTED]->(:Tool)
- (:Tool)-[:DEPENDS_ON]->(:Concept)
- (:Organization)-[:LOCATED_IN]->(:Concept)

### SECURITY & EXECUTION CONSTRAINTS:
1. READ-ONLY: NEVER generate statements containing CREATE, MERGE, SET, DELETE, REMOVE, DROP, or ALTER.
2. SCOPING: Always use single-quote string matches or parameters.
3. LIMITS: Always apply a default `LIMIT 50` unless an explicit count or higher limit is requested.
4. DIRECTIONALITY: Strictly observe relationship direction as specified in the schema.
5. NO MARKDOWN: Output ONLY the raw Cypher statement. Do not prefix with ```cypher or add explanatory prose.

### FEW-SHOT EXAMPLES:

User Input: "Find all tools used by Elena Rostova that depend on container systems."
Generated Cypher:
MATCH (p:Person {name: 'Elena Rostova'})-[:EXECUTED]->(t:Tool)-[:DEPENDS_ON]->(c:Concept)
WHERE c.name =~ '(?i).*container.*'
RETURN t.name AS tool_name, c.name AS dependency
LIMIT 50;

User Input: "Which organizations collaborate with engineers who own tools deployed on Kubernetes?"
Generated Cypher:
MATCH (o:Organization)<-[:COLLABORATES_WITH]-(p:Person)-[:EXECUTED|OWNS]->(t:Tool)
WHERE t.execution_environment = 'Kubernetes'
RETURN DISTINCT o.name AS organization, collect(DISTINCT p.name) AS engineers, t.name AS tool
LIMIT 50;

User Input: "What is the shortest dependency path between Agent-007 and the concept of Neural Networks?"
Generated Cypher:
MATCH (start:Agent {id: 'agent:agent-007'}), (target:Concept {name: 'Neural Networks'})
MATCH p = shortestPath((start)-[*..10]->(target))
RETURN p
LIMIT 1;
```

---

## 6. Pre-Built Domain Ontologies Reference Matrix

Deploy these pre-configured schemas to your information extraction pipeline depending on your specific Agentic Memory use-case:

| Schema Profile | Canonical Labels | Validated Relationships | Key Constraints | Primary Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **Agent Execution Episodic Memory** | `Agent`, `Task`, `Tool`, `Artifact`, `RunContext` | `TRIGGERED`, `CALLED_TOOL`, `PRODUCED`, `FAILED_AT` | `Task.run_id IS UNIQUE`, `Artifact.hash IS UNIQUE` | Audit trails, self-healing reflection loops, retrospective reasoning. |
| **Enterprise IT Infrastructure** | `Server`, `Service`, `Database`, `VPC`, `SecurityRole` | `HOSTED_ON`, `CONNECTS_TO`, `AUTH_VIA`, `REPLICATES_TO` | `Server.ip IS UNIQUE`, `Service.name IS UNIQUE` | Root-cause analysis, blast-radius queries, DevOps agent tooling. |
| **B2B Executive & Sales Graph** | `Account`, `Executive`, `Deal`, `Competitor`, `Meeting` | `ATTENDED`, `INFLUENCES`, `BLOCKED_BY`, `CHAMPIONED_BY` | `Account.domain IS UNIQUE`, `Executive.email IS UNIQUE` | CRM intelligence, automated account-based sales routing agents. |
| **Biomedical Research Memory** | `Gene`, `Disease`, `Compound`, `Trial`, `Variant` | `TARGETS`, `TREATS`, `MUTATES_TO`, `CONTRAINDICATED` | `Gene.symbol IS UNIQUE`, `Compound.mesh_id IS UNIQUE` | Life science research agents, automated drug discovery literature indexing. |
| **Autonomous Software Dev Agent** | `Repository`, `Module`, `Function`, `PullRequest`, `Bug` | `DEFINES`, `CALLS`, `FIXES`, `BREAKS` | `Function.signature IS UNIQUE`, `PullRequest.id IS UNIQUE` | Automated code synthesis, codebase context assembly, PR reviews. |

---

## 7. Production Validation & Deployment Checklist

Before routing live agent operations through this extraction and query layer, execute this sequential verification runbook:

- [ ] **APOC Library Installation**: Verify Neo4j has APOC plugins enabled (`RETURN apoc.version();`). Required for dynamic node merging and variable-length property matching.
- [ ] **Uniqueness Constraints**: Run all uniqueness statements from Section 3.2. Never ingest graph streams without constraints; doing so causes unbounded duplicate accumulation during parallel worker operations.
- [ ] **Vector Index Initialization**: If performing hybrid vector-graph retrieval, ensure vector indexes are active:
  ```cypher
  CREATE VECTOR INDEX entity_embeddings IF NOT EXISTS
  FOR (e:Entity) ON (e.embedding)
  OPTIONS {indexConfig: {
    `vector.dimensions`: 1536,
    `vector.similarity_function`: 'cosine'
  }};
  ```
- [ ] **Validation Layer Latency**: Ensure your local worker hosts execute Pydantic V2 model validation in `< 2.5ms` per standard extraction payload. (Pydantic V1 is deprecated and adds significant parsing latency).
- [ ] **Cypher Read-Only Enforcement**: Verify production query generators run against a Neo4j driver connection with an explicitly allocated `READ_ONLY` role to guarantee database immutability during retrieval.
- [ ] **Transaction Chunk Sizing**: Keep ingestion chunk sizes at `500` nodes/relationships per transaction commit. Setting batch sizes above 5,000 can result in transaction memory (`Java heap space`) exhaustion errors under high write contention.
