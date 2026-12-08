# Production GraphRAG & Agentic Memory Starter Kit

This repository provides a production-grade blueprint for building autonomous AI agents with stateful long-term memory, knowledge graphs, and hybrid Neo4j vector retrieval.

## Architecture Highlights
- **Hybrid Vector + Graph Retrieval**: Direct vector index semantic matching on nodes combined with multi-hop Cypher traversal for deterministic contextual expansion.
- **Episodic & Semantic Dual-Store**: Agent actions and user prompts are committed as immutable `Episode` nodes linked to evolving `Entity` subgraphs.
- **Deterministic Grounding**: Eliminates hallucinations by generating prompt contexts restricted to grounded topological subgraphs.

---

## Prerequisites
- **Docker & Docker Compose** (for running local Neo4j 5.x)
- **Python 3.10+**

---

## Quickstart

### 1. Spin up Neo4j with Vector Support
```bash
docker compose up -d
```
Wait ~15 seconds for Neo4j to be healthy. The web console is accessible at `http://localhost:7474` (User: `neo4j`, Password: `graphragpassword`).

### 2. Environment Setup
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run the GraphRAG & Agentic Memory Pipeline
```bash
python src/main.py
```

### 4. Inspect Knowledge Graph
Open `http://localhost:7474`, log in, and run this Cypher query to visualize the memory graph:
```cypher
MATCH (e:Episode)-[r:INVOLVES]->(n:Entity)
RETURN e, r, n
LIMIT 50;
```
