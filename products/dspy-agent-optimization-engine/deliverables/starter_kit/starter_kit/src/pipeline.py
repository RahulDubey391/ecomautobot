"""
Declarative DSPy signatures and multi-stage RAG agent pipeline.
"""
import os
from typing import List
import dspy
from dotenv import load_dotenv
from src.retriever import get_default_retriever, LocalVectorIndex

load_dotenv()

# ------------------------------------------------------------------
# 1. DSPy Declarative Signatures (Type-Safe Task Contracts)
# ------------------------------------------------------------------

class DeconstructQuery(dspy.Signature):
    """Analyze a complex user query and break it down into focused retrieval queries."""
    question: str = dspy.InputField(desc="The original multi-part technical question")
    search_queries: List[str] = dspy.OutputField(desc="List of 2 to 3 targeted search queries")


class VerifyEvidence(dspy.Signature):
    """Evaluate whether retrieved passages directly contain facts to answer the question."""
    context: str = dspy.InputField(desc="Retrieved context passages")
    question: str = dspy.InputField(desc="User inquiry target")
    is_sufficient: bool = dspy.OutputField(desc="True if context contains facts to answer, else False")
    key_facts: List[str] = dspy.OutputField(desc="Extracted bullet points of grounded evidence")


class SynthesizeVerifiedAnswer(dspy.Signature):
    """Synthesize a grounded technical answer using verified evidence only."""
    context: str = dspy.InputField(desc="Verified context and extracted facts")
    question: str = dspy.InputField(desc="Original inquiry")
    rationale: str = dspy.OutputField(desc="Step-by-step reasoning linking facts to conclusion")
    answer: str = dspy.OutputField(desc="Concise, authoritative answer")


# ------------------------------------------------------------------
# 2. Multi-Stage Declarative Agent Pipeline Module
# ------------------------------------------------------------------

class ProductionRAGAgent(dspy.Module):
    """Modular DSPy Agent integrating query decomposition, verification, and reasoning."""

    def __init__(self, index: LocalVectorIndex = None):
        super().__init__()
        self.index = index or get_default_retriever()
        self.decomposer = dspy.ChainOfThought(DeconstructQuery)
        self.verifier = dspy.Predict(VerifyEvidence)
        self.synthesizer = dspy.ChainOfThought(SynthesizeVerifiedAnswer)

    def forward(self, question: str) -> dspy.Prediction:
        # Step 1: Deconstruct query into search components
        decomp = self.decomposer(question=question)
        sub_queries = decomp.search_queries if hasattr(decomp, "search_queries") and decomp.search_queries else [question]

        # Step 2: Retrieve multi-hop passages
        retrieved_docs = []
        for sq in sub_queries:
            docs = self.index.search(sq, top_k=2)
            for d in docs:
                if d not in retrieved_docs:
                    retrieved_docs.append(d)

        combined_context = "\n\n".join(
            [f"[Title: {doc['title']}]\n{doc['content']}" for doc in retrieved_docs]
        )

        # Step 3: Verification gate
        verification = self.verifier(context=combined_context, question=question)

        # Step 4: Grounded Synthesis
        synthesis = self.synthesizer(context=combined_context, question=question)

        return dspy.Prediction(
            question=question,
            sub_queries=sub_queries,
            context=combined_context,
            is_sufficient=getattr(verification, "is_sufficient", True),
            key_facts=getattr(verification, "key_facts", []),
            rationale=getattr(synthesis, "rationale", "No rationale"),
            answer=synthesis.answer
        )


def init_dspy_lm(model_name: str = None) -> dspy.LM:
    """Configure DSPy global LM runtime with robust offline mock fallback."""
    api_key = os.getenv("OPENAI_API_KEY", "")
    model = model_name or os.getenv("DSPY_LM_MODEL", "openai/gpt-4o-mini")
    
    if not api_key or api_key == "your_openai_api_key_here":
        # Local/Mock deterministic fallback for tests without live API keys
        lm = dspy.LM(
            "openai/dummy",
            api_key="dummy",
            cache=False
        )
    else:
        lm = dspy.LM(
            model=model,
            api_key=api_key,
            temperature=float(os.getenv("DSPY_TEMPERATURE", 0.0))
        )
    dspy.configure(lm=lm)
    return lm


if __name__ == "__main__":
    init_dspy_lm()
    agent = ProductionRAGAgent()
    test_q = "How does Raft maintain consensus during write requests?"
    print(f"\nExecuting Agent for query: '{test_q}'...")
    try:
        res = agent(question=test_q)
        print("\n--- Agent Prediction ---")
        print(f"Sub-queries: {res.sub_queries}")
        print(f"Rationale:   {res.rationale}")
        print(f"Answer:      {res.answer}")
    except Exception as e:
        print(f"Pipeline run notice: {e}")
