import os
from typing import Any, Dict, List, Optional
from neo4j import GraphDatabase, Driver


class Neo4jGraphStore:
    def __init__(self,
                 uri: Optional[str] = None,
                 user: Optional[str] = None,
                 password: Optional[str] = None):
        self.uri = uri or os.getenv("NEO4J_URI", "bolt://localhost:7687")
        self.user = user or os.getenv("NEO4J_USER", "neo4j")
        self.password = password or os.getenv("NEO4J_PASSWORD", "graphragpassword")
        self.driver: Driver = GraphDatabase.driver(self.uri, auth=(self.user, self.password))

    def close(self):
        self.driver.close()

    def init_schema(self, vector_dimensions: int = 1536):
        """Initialize constraints and Neo4j vector index."""
        with self.driver.session() as session:
            # Uniqueness constraints
            session.run("CREATE CONSTRAINT unique_entity_name IF NOT EXISTS FOR (e:Entity) REQUIRE e.name IS UNIQUE;")
            session.run("CREATE CONSTRAINT unique_episode_id IF NOT EXISTS FOR (ep:Episode) REQUIRE ep.id IS UNIQUE;")
            
            # Native Vector Index for Entities
            query = f"""
            CREATE VECTOR INDEX entity_embeddings IF NOT EXISTS
            FOR (e:Entity) ON (e.embedding)
            OPTIONS {{
              indexConfig: {{
                `vector.dimensions`: {vector_dimensions},
                `vector.similarity_function`: 'cosine'
              }}
            }}
            """
            session.run(query)

    def upsert_entity(self, name: str, entity_type: str, summary: str, embedding: List[float]):
        query = """
        MERGE (e:Entity {name: $name})
        SET e.type = $type,
            e.summary = $summary,
            e.embedding = $embedding,
            e.updated_at = timestamp()
        RETURN e.name as name
        """
        with self.driver.session() as session:
            session.run(query, name=name, type=entity_type, summary=summary, embedding=embedding)

    def upsert_relation(self, source_name: str, target_name: str, rel_type: str, context: str = ""):
        safe_rel = "".join(ch for ch in rel_type.upper().replace(" ", "_") if ch.isalnum() or ch == '_') or "RELATED_TO"
        query = f"""
        MATCH (a:Entity {{name: $source}})
        MATCH (b:Entity {{name: $target}})
        MERGE (a)-[r:{safe_rel}]->(b)
        SET r.context = $context,
            r.updated_at = timestamp()
        """
        with self.driver.session() as session:
            session.run(query, source=source_name, target=target_name, context=context)

    def store_episode(self, episode_id: str, prompt: str, response: str, involved_entities: List[str]):
        query = """
        MERGE (ep:Episode {id: $episode_id})
        SET ep.prompt = $prompt,
            ep.response = $response,
            ep.timestamp = timestamp()
        WITH ep
        UNWIND $involved_entities AS entity_name
        MATCH (e:Entity {name: entity_name})
        MERGE (ep)-[:INVOLVES]->(e)
        """
        with self.driver.session() as session:
            session.run(query, episode_id=episode_id, prompt=prompt, response=response, involved_entities=involved_entities)

    def hybrid_vector_graph_search(self, query_embedding: List[float], top_k: int = 3, max_hops: int = 2) -> List[Dict[str, Any]]:
        """
        Performs vector search to find seed nodes, then traverses multi-hop
        neighborhood to construct deterministic GraphRAG context.
        """
        query = f"""
        CALL db.index.vector.queryNodes('entity_embeddings', $top_k, $query_embedding)
        YIELD node AS seed, score
        MATCH path = (seed)-[r*1..{max_hops}]-(neighbor:Entity)
        WITH seed, score, neighbor, relationships(path) AS rels
        UNWIND rels AS rel
        RETURN DISTINCT
            seed.name AS seed_name,
            seed.summary AS seed_summary,
            score AS similarity_score,
            type(rel) AS relationship,
            startNode(rel).name AS source,
            endNode(rel).name AS target,
            neighbor.name AS neighbor_name,
            neighbor.summary AS neighbor_summary
        ORDER BY score DESC
        LIMIT 25
        """
        results = []
        with self.driver.session() as session:
            cursor = session.run(query, top_k=top_k, query_embedding=query_embedding)
            for record in cursor:
                results.append(record.data())
        return results
