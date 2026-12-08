import sys
import json
from src.graph_store import Neo4jGraphStore
from src.agent_memory import AgenticMemoryManager, KnowledgeTriple


def main():
    print("===========================================================")
    print(" Production GraphRAG & Agentic Memory Starter Kit ")
    print("===========================================================")

    try:
        store = Neo4jGraphStore()
        memory = AgenticMemoryManager(store)
        print("[✓] Connected to Neo4j and initialized vector constraints.")
    except Exception as e:
        print(f"[!] Failed to connect to Neo4j: {e}")
        print("    Make sure docker compose is running: `docker compose up -d`")
        sys.exit(1)

    print("\n--- 1. Ingesting Semantic Knowledge Subgraph ---")
    entities = [
        ("AuthService", "Service", "Handles OAuth2 authentication and JWT issuance"),
        ("BillingService", "Service", "Processes Stripe webhooks and generates invoices"),
        ("UserDatabase", "Database", "PostgreSQL cluster storing user credentials and tenants"),
        ("PaymentGateway", "ExternalSystem", "External payment processor API integration"),
        ("Incident_204", "Incident", "Authentication failure spike caused by DB connection pool exhaustion")
    ]

    triples = [
        KnowledgeTriple(subject="AuthService", relation="DEPENDS_ON", object="UserDatabase", context="Queries user salt & credentials"),
        KnowledgeTriple(subject="BillingService", relation="DEPENDS_ON", object="PaymentGateway", context="Executes credit card authorizations"),
        KnowledgeTriple(subject="BillingService", relation="CALLS", object="AuthService", context="Validates incoming API bearer tokens"),
        KnowledgeTriple(subject="Incident_204", relation="AFFECTED", object="AuthService", context="AuthService latency climbed to 4200ms"),
        KnowledgeTriple(subject="Incident_204", relation="ROOT_CAUSE_IN", object="UserDatabase", context="Exceeded max pool connections during peak promo")
    ]

    memory.ingest_knowledge(entities, triples)
    print(f"[✓] Ingested {len(entities)} entities and {len(triples)} relationships into knowledge graph.")

    print("\n--- 2. Recording Episodic Agent Memory ---")
    ep_id = memory.record_episode(
        prompt="Check why the billing service failed to charge user subscriptions.",
        response="Investigated BillingService token validation timeouts traced to Incident_204 in AuthService.",
        referenced_entities=["BillingService", "AuthService", "Incident_204"]
    )
    print(f"[✓] Recorded Episode ID: {ep_id} linked to active domain entities.")

    print("\n--- 3. Hybrid GraphRAG Retrieval (Vector Entrypoint + Topology Traversal) ---")
    test_query = "What infrastructure components were impacted during the authentication database outage?"
    print(f"User Query: '{test_query}'")

    retrieval_result = memory.recall_context(test_query, top_k=2)

    print("\n[Retrieved Subgraph Context for Zero-Hallucination Prompt]")
    print("Entities identified via vector search:")
    for ent in retrieval_result["entities_found"]:
        print(f"  * {ent}")

    print("\nTopological Grounding Facts (Multi-hop relations):")
    print(retrieval_result["grounding_graph"])

    print("\n--- 4. Synthesizing Final Grounded Agent Payload ---")
    agent_prompt_payload = {
        "system_instruction": "Answer the query ONLY using the provided deterministic knowledge graph facts. Do not hallucinate external context.",
        "graph_grounding": retrieval_result["grounding_graph"],
        "user_query": test_query
    }
    print(json.dumps(agent_prompt_payload, indent=2))

    store.close()
    print("\n[✓] GraphRAG verification run complete.")


if __name__ == "__main__":
    main()
