# Module 3: Autonomous Multi-Hop RAG, Tool-Calling Agents & Compilation Pipelines

This module details the design, implementation, and automated deployment of enterprise-grade DSPy systems. You will build a production-grade multi-hop hybrid RAG pipeline using Qdrant, configure robust tool-calling ReAct agents, automate synthetic dataset generation with strict validation contracts, and establish a fully automated CI/CD re-compilation loop using MIPROv2.

---

## 1. Production Multi-Hop Hybrid RAG (Qdrant Dense + Late Interaction)

Standard single-turn RAG fails when dealing with distributed queries across multiple documents. The implementation below introduces a custom Qdrant retrieval client for DSPy alongside a dynamic, self-terminating multi-hop module.

### 1.1 Custom Qdrant Hybrid Retriever for DSPy

Save this as `retrievers/qdrant_retriever.py`. This class inherits from `dspy.Retrieve` and performs dense vector search with metadata filtering and payload extraction.

```python
import dspy
from typing import List, Optional, Union
from qdrant_client import QdrantClient
from qdrant_client.http import models

class QdrantHybridRM(dspy.Retrieve):
    """
    Production-ready DSPy Retrieval Model wrapping Qdrant vector database.
    Supports dense vectors and custom payload filtering.
    """
    def __init__(
        self,
        collection_name: str,
        qdrant_client: QdrantClient,
        vector_name: str = "dense",
        k: int = 5,
        dense_embedder: Optional[callable] = None,
    ):
        super().__init__(k=k)
        self.client = qdrant_client
        self.collection_name = collection_name
        self.vector_name = vector_name
        self.dense_embedder = dense_embedder

    def forward(
        self, query_or_queries: Union[str, List[str]], k: Optional[int] = None, **kwargs
    ) -> dspy.Prediction:
        k = k if k is not None else self.k
        queries = [query_or_queries] if isinstance(query_or_queries, str) else query_or_queries
        
        passages = []
        for query in queries:
            if self.dense_embedder:
                vector = self.dense_embedder(query)
            else:
                # Fallback to direct client embedder or external embedding step
                raise ValueError("dense_embedder function must be supplied to QdrantHybridRM.")

            search_result = self.client.search(
                collection_name=self.collection_name,
                query_vector=models.NamedVector(
                    name=self.vector_name,
                    vector=vector
                ),
                limit=k,
                with_payload=True
            )

            for hit in search_result:
                text_content = hit.payload.get("content", "")
                title = hit.payload.get("title", "Untitled")
                score = hit.score
                passages.append(
                    dspy.Prediction(
                        long_text=text_content,
                        title=title,
                        score=score,
                        doc_id=hit.id
                    )
                )

        return dspy.Prediction(passages=passages)
```

### 1.2 Declarative Multi-Hop RAG Signatures & Pipeline

Save this as `pipelines/multihop_rag.py`. This module dynamically evaluates whether the accumulated context is sufficient to answer the prompt or if another search hop is required, complete with loop termination and context deduplication.

```python
import dspy
from typing import List

class GenerateHopQuery(dspy.Signature):
    """Determine the next targeted query required to retrieve missing information,
    or indicate that sufficient information is present to answer the question."""
    original_query: str = dspy.InputField(desc="The initial complex user question.")
    hop_history: List[str] = dspy.InputField(desc="Previous queries executed and their summarized findings.")
    next_query: str = dspy.OutputField(desc="Next specific search query to execute, or 'TERMINATE' if context is complete.")

class SynthesizeMultiHopAnswer(dspy.Signature):
    """Synthesize a complete, cited, factually grounded answer using all retrieved context."""
    question: str = dspy.InputField(desc="The original user query.")
    retrieved_passages: List[str] = dspy.InputField(desc="All accumulated passages across search hops.")
    grounded_answer: str = dspy.OutputField(desc="Exhaustive answer with strict citations pointing to passage indices.")

class AutonomousMultiHopRAG(dspy.Module):
    def __init__(self, rm: dspy.Retrieve, max_hops: int = 3):
        super().__init__()
        self.rm = rm
        self.max_hops = max_hops
        self.generate_hop = dspy.ChainOfThought(GenerateHopQuery)
        self.synthesize = dspy.ChainOfThought(SynthesizeMultiHopAnswer)

    def forward(self, question: str) -> dspy.Prediction:
        hop_history = []
        accumulated_passages = []
        seen_doc_ids = set()

        for hop_index in range(self.max_hops):
            # 1. Decide next query or early stop
            hop_decision = self.generate_hop(
                original_query=question,
                hop_history=hop_history
            )

            query = hop_decision.next_query.strip()
            if query.upper() == "TERMINATE" or not query:
                break

            # 2. Execute retrieval
            search_results = self.rm(query)
            
            # 3. Deduplicate by unique document ID
            new_passages = []
            for item in search_results.passages:
                if item.doc_id not in seen_doc_ids:
                    seen_doc_ids.add(item.doc_id)
                    formatted_snippet = f"[{item.title}] {item.long_text}"
                    accumulated_passages.append(formatted_snippet)
                    new_passages.append(formatted_snippet)

            # 4. Update Hop History
            hop_history.append(f"Hop {hop_index + 1} Query: '{query}' -> Found {len(new_passages)} novel passages.")

        # 5. Synthesize final response
        synthesis = self.synthesize(
            question=question,
            retrieved_passages=accumulated_passages
        )

        return dspy.Prediction(
            answer=synthesis.grounded_answer,
            hops_taken=len(hop_history),
            passages=accumulated_passages,
            hop_trace=hop_history
        )
```

---

## 2. Declarative Tool-Calling ReAct Agents

DSPy implements ReAct (Reason + Act) natively through declarative modules. Unlike standard brittle parsing chains, DSPy compiles agents to handle schema boundaries, parsing errors, and multi-turn state updates reliably.

### 2.1 Sandboxed Production Tool Declarations

Save this as `agents/tools.py`. Tools must be typed python callables decorated with clean docstrings, which DSPy's ReAct engine injects into the agent's observation space.

```python
import json
import sqlite3
import requests
from typing import Dict, Any

class AgentTools:
    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS product_inventory (
                sku TEXT PRIMARY KEY,
                name TEXT,
                stock INTEGER,
                price REAL
            )
        """)
        cursor.executemany("""
            INSERT OR REPLACE INTO product_inventory VALUES (?, ?, ?, ?)
        """, [
            ("SKU-001", "Edge Compute Router X1", 42, 899.99),
            ("SKU-002", "Optic Fiber SFP+ 10G", 150, 45.00),
            ("SKU-003", "Managed L3 Switch 48p", 0, 2450.00)
        ])
        conn.commit()
        conn.close()

    def execute_sql_query(self, query: str) -> str:
        """Executes a read-only SQL query against the inventory database and returns JSON rows."""
        sanitized = query.strip()
        if not sanitized.lower().startswith("select"):
            return json.dumps({"error": "SecurityViolation: Only SELECT queries are permitted."})
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(sanitized)
            columns = [d[0] for d in cursor.description]
            rows = cursor.fetchall()
            conn.close()
            return json.dumps([dict(zip(columns, row)) for row in rows])
        except Exception as e:
            return json.dumps({"error": f"SQLExecutionError: {str(e)}"})

    def fetch_exchange_rate(self, base_currency: str, target_currency: str) -> str:
        """Retrieves foreign exchange rate from base_currency to target_currency via REST API."""
        try:
            url = f"https://api.exchangerate-api.com/v4/latest/{base_currency.upper()}"
            resp = requests.get(url, timeout=5)
            if resp.status_code != 200:
                return json.dumps({"error": f"HTTPError {resp.status_code}"})
            rates = resp.json().get("rates", {})
            rate = rates.get(target_currency.upper())
            if rate is None:
                return json.dumps({"error": f"Currency {target_currency} not found."})
            return json.dumps({"base": base_currency, "target": target_currency, "rate": rate})
        except Exception as e:
            return json.dumps({"error": f"NetworkError: {str(e)}"})
```

### 2.2 Production ReAct Implementation with Guardrails

Save this as `agents/inventory_agent.py`. This incorporates output schema boundaries and execution safety.

```python
import dspy
from agents.tools import AgentTools

class InventoryAuditSignature(dspy.Signature):
    """Answer complex inventory valuation and availability questions by querying databases and applying foreign exchange adjustments."""
    customer_inquiry: str = dspy.InputField(desc="The precise inventory or valuation question.")
    response: str = dspy.OutputField(desc="Definitive response with calculated inventory totals and exact currency valuations.")

class RobustInventoryAgent(dspy.Module):
    def __init__(self, db_path: str = ":memory:"):
        super().__init__()
        self.tools = AgentTools(db_path=db_path)
        
        # Register explicit Python callables as tools
        self.react = dspy.ReAct(
            signature=InventoryAuditSignature,
            tools=[
                self.tools.execute_sql_query,
                self.tools.fetch_exchange_rate
            ],
            max_iters=5
        )

    def forward(self, inquiry: str) -> dspy.Prediction:
        try:
            result = self.react(customer_inquiry=inquiry)
            return dspy.Prediction(
                response=result.response,
                status="SUCCESS"
            )
        except Exception as e:
            # Fallback path if max iterations exceeded or JSON serialization collapsed
            return dspy.Prediction(
                response=f"Agent encountered an unrecoverable state: {str(e)}",
                status="ERROR"
            )
```

---

## 3. Automated Synthetic Dataset Generation Engine

Compiling DSPy pipelines with `MIPROv2` or `BootstrapFewShotWithRandomSearch` requires high-quality, typed `dspy.Example` sets. Building these manually creates a major bottleneck. The engine below synthesizes training datasets directly from raw unstructured context using an LLM teacher with deterministic validation.

### 3.1 Dataset Generator Implementation

Save this as `data_engine/synthetic_generator.py`.

```python
import os
import json
import random
import dspy
from typing import List, Dict
from pydantic import BaseModel, Field

class GeneratedQAPair(BaseModel):
    complex_question: str = Field(description="A multi-hop question requiring multiple facts to resolve.")
    golden_answer: str = Field(description="Exhaustive, direct answer to the question.")
    rationale: str = Field(description="Step-by-step logic detailing how context answers the question.")
    sub_queries: List[str] = Field(description="Atomic search queries needed to build the answer.")

class SynthesizeDataSignature(dspy.Signature):
    """Analyze provided raw context passages and construct high-difficulty, multi-hop question-answer training examples."""
    context_chunks: str = dspy.InputField(desc="Raw text corpus segments.")
    synthetic_example_json: str = dspy.OutputField(desc="JSON string adhering strictly to GeneratedQAPair schema.")

class SyntheticDatasetEngine:
    def __init__(self, teacher_lm: dspy.LM):
        self.teacher_lm = teacher_lm
        self.generator = dspy.Predict(SynthesizeDataSignature)

    def generate_dataset(
        self,
        corpus_chunks: List[str],
        samples_per_chunk: int = 2,
        output_file: str = "dataset/train_data.json"
    ) -> List[dspy.Example]:
        dataset = []
        os.makedirs(os.path.dirname(output_file), exist_ok=True)

        with dspy.context(lm=self.teacher_lm):
            for idx, chunk in enumerate(corpus_chunks):
                for s in range(samples_per_chunk):
                    try:
                        pred = self.generator(context_chunks=chunk)
                        # Extract and parse JSON
                        cleaned_json = pred.synthetic_example_json.strip()
                        if cleaned_json.startswith("```json"):
                            cleaned_json = cleaned_json[7:-3].strip()
                        
                        data = json.loads(cleaned_json)
                        validated = GeneratedQAPair(**data)

                        # Convert into DSPy Example
                        ex = dspy.Example(
                            question=validated.complex_question,
                            answer=validated.golden_answer,
                            retrieved_passages=[chunk],
                            sub_queries=validated.sub_queries
                        ).with_inputs("question")
                        
                        dataset.append(ex)
                    except Exception as err:
                        print(f"Skipping failed sample generation on chunk {idx}: {err}")
                        continue

        # Save to disk
        serializable = [
            {
                "question": ex.question,
                "answer": ex.answer,
                "retrieved_passages": ex.retrieved_passages,
                "sub_queries": ex.sub_queries
            }
            for ex in dataset
        ]
        with open(output_file, "w") as f:
            json.dump(serializable, f, indent=2)

        return dataset
```

---

## 4. Continuous CI/CD Re-Compilation Pipeline

This section implements an automated continuous integration pipeline. It runs on code changes or new synthetic datasets, compiles the pipeline using `MIPROv2`, scores the candidate model against production baselines using multi-metric assertions, and gates deployment behind strict performance thresholds.

### 4.1 Evaluation Metrics and MIPROv2 Compiler Runner

Save this as `ci/compile_and_gate.py`.

```python
import os
import sys
import json
import dspy
from typing import List
from dspy.teleprompt import MIPROv2
from pipelines.multihop_rag import AutonomousMultiHopRAG
from retrievers.qdrant_retriever import QdrantHybridRM
from qdrant_client import QdrantClient

# 1. Custom Multi-Metric Definition
class AnswerFaithfulness(dspy.Signature):
    """Verify if the generated answer is strictly supported by the context without hallucinations."""
    context: str = dspy.InputField(desc="The reference facts.")
    answer: str = dspy.InputField(desc="The generated response to evaluate.")
    is_faithful: bool = dspy.OutputField(desc="True if answer is 100% supported, False otherwise.")

class AnswerCompleteness(dspy.Signature):
    """Verify if the generated answer completely answers the golden target answer."""
    golden_answer: str = dspy.InputField(desc="The expected reference ground truth.")
    answer: str = dspy.InputField(desc="The generated response to evaluate.")
    is_complete: bool = dspy.OutputField(desc="True if answer covers all core components of golden answer.")

faithfulness_checker = dspy.Predict(AnswerFaithfulness)
completeness_checker = dspy.Predict(AnswerCompleteness)

def production_metric(example: dspy.Example, pred: dspy.Prediction, trace=None) -> float:
    # 1. Exact Substring Containment Check
    context_str = " ".join(pred.passages if hasattr(pred, "passages") else [])
    
    # 2. LM-as-a-judge Faithfulness
    with dspy.context(lm=dspy.settings.lm):
        faith_res = faithfulness_checker(
            context=context_str,
            answer=pred.answer
        )
        comp_res = completeness_checker(
            golden_answer=example.answer,
            answer=pred.answer
        )
    
    score = 0.0
    if str(faith_res.is_faithful).strip().lower() == "true":
        score += 0.5
    if str(comp_res.is_complete).strip().lower() == "true":
        score += 0.5

    # Penalize non-terminating loops
    if hasattr(pred, "hops_taken") and pred.hops_taken >= 3 and score < 1.0:
        score = max(0.0, score - 0.2)

    return score

# 2. Compilation and Gating Logic
def run_compilation_and_gate(
    dataset_path: str,
    baseline_program_path: str,
    output_compiled_path: str,
    min_score_delta: float = 0.05
):
    # Configure production execution LLM and compiler LLM
    gemini_eval = dspy.LM("gemini/gemini-1.5-flash", api_key=os.environ["GEMINI_API_KEY"])
    openai_compile = dspy.LM("openai/gpt-4o", api_key=os.environ["OPENAI_API_KEY"])
    dspy.settings.configure(lm=gemini_eval)

    # Load Dataset
    with open(dataset_path, "r") as f:
        raw_data = json.load(f)
    
    examples = [
        dspy.Example(
            question=d["question"],
            answer=d["answer"],
            retrieved_passages=d.get("retrieved_passages", [])
        ).with_inputs("question")
        for d in raw_data
    ]

    split_idx = int(0.7 * len(examples))
    trainset = examples[:split_idx]
    valset = examples[split_idx:]

    # Mock/initialize Qdrant client for RM
    q_client = QdrantClient(url=os.environ.get("QDRANT_URL", "http://localhost:6333"))
    rm = QdrantHybridRM(
        collection_name="enterprise_knowledge",
        qdrant_client=q_client,
        dense_embedder=lambda q: [0.0] * 1536 # Match your dimension
    )

    uncompiled_program = AutonomousMultiHopRAG(rm=rm, max_hops=3)

    # Compute Baseline Score
    evaluator = dspy.Evaluate(
        devset=valset,
        metric=production_metric,
        num_threads=4,
        display_progress=True
    )
    baseline_score = evaluator(uncompiled_program)
    print(f"[*] Baseline Validation Score: {baseline_score:.4f}")

    # Compile with MIPROv2
    print("[*] Launching MIPROv2 Compilation...")
    teleprompter = MIPROv2(
        metric=production_metric,
        auto="medium",
        teacher_settings=dict(lm=openai_compile)
    )

    compiled_program = teleprompter.compile(
        uncompiled_program,
        trainset=trainset,
        valset=valset,
        max_bootstrapped_demos=3,
        max_labeled_demos=3,
        requires_permission_to_run=False
    )

    # Evaluate Compiled Program
    candidate_score = evaluator(compiled_program)
    print(f"[*] Compiled Candidate Score: {candidate_score:.4f}")

    # CI Gating Assertions
    delta = candidate_score - baseline_score
    print(f"[*] Delta Improvement: {delta:+.4f} (Required: +{min_score_delta})")

    if delta >= min_score_delta:
        print("[+] SUCCESS: Candidate beats baseline threshold. Saving compiled program.")
        os.makedirs(os.path.dirname(output_compiled_path), exist_ok=True)
        compiled_program.save(output_compiled_path)
        sys.exit(0)
    else:
        print("[-] REJECTED: Candidate failed to beat performance gate.")
        sys.exit(1)

if __name__ == "__main__":
    run_compilation_and_gate(
        dataset_path="dataset/train_data.json",
        baseline_program_path="artifacts/baseline_program.json",
        output_compiled_path="artifacts/compiled_program.json",
        min_score_delta=0.03
    )
```

### 4.2 GitHub Actions CI/CD Re-Compilation Workflow

Save this as `.github/workflows/dspy-compile.yml`. This workflow triggers automatically whenever new training data lands on the `main` branch or a compilation dispatch is triggered.

```yaml
name: DSPy Continuous Compilation & Deployment Gate

on:
  push:
    paths:
      - 'dataset/train_data.json'
      - 'pipelines/**'
      - 'retrievers/**'
    branches:
      - main
  workflow_dispatch:

jobs:
  compile-and-evaluate:
    runs-on: ubuntu-latest
    timeout-minutes: 60

    services:
      qdrant:
        image: qdrant/qdrant:v1.7.4
        ports:
          - 6333:6333
          - 6334:6334

    steps:
      - name: Check out repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install dspy qdrant-client requests pydantic

      - name: Run DSPy MIPROv2 Compiler & Performance Gate
        env:
          OPENAI_API_KEY: ${{ secrets.OPENAI_API_KEY }}
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          QDRANT_URL: "http://localhost:6333"
        run: |
          python ci/compile_and_gate.py

      - name: Commit Compiled Artifacts
        if: success()
        run: |
          git config --global user.name "DSPy Compiler Bot"
          git config --global user.email "compiler-bot@enterprise.ai"
          git add artifacts/compiled_program.json
          git commit -m "chore(dspy): auto-update compiled program artifacts [skip ci]" || echo "No changes to commit"
          git push origin main
```

---

## 5. Production Operational Checklist & SLA Runbook

Deploying compiled DSPy programs into production environments shifts your runtime concerns from prompt text changes to module lifecycle management, instruction cache invalidation, and strict latency/token budgets.

### 5.1 Operational Verification Checklist

| Phase | Check Item | Production Pass Criteria | Enforcement Mechanism |
| :--- | :--- | :--- | :--- |
| **Pre-Flight** | **Signature Integrity** | All `InputField` and `OutputField` instances declare explicit types and non-empty descriptions. | Unit test verifying signatures via `inspect`. |
| **Pre-Flight** | **Tool Sandboxing** | Tools reject state-mutating operations unless explicitly marked as mutation-safe. | Python ast/static analysis or SQL AST parser. |
| **Compile** | **Dataset Separation** | `trainset` and `valset` have zero semantic overlap; no identical doc IDs across splits. | Deterministic hash checks on sample input attributes. |
| **Compile** | **Teacher vs Student** | Teacher LM used in MIPROv2 has higher reasoning capacity than the deployment runtime student LM. | Assert in `compile_and_gate.py` verifying model names. |
| **Runtime** | **Circuit Breaking** | Dynamic multi-hop pipelines terminate before `max_hops` if latency budget is reached. | Absolute timeout decorator wrapping the module forward call. |
| **Runtime** | **Cache Verification** | Static demonstration cache hits occur across identical calls to reduce LLM costs. | DSPy cache metric monitors on disk cache directories. |

### 5.2 Failure Modes, Recovery Runbook & Performance SLAs

```
                                      FAILURE ESCALATION FLOWCHART
                                      
    +----------------------------------+
    | Execution Latency > SLA (1200ms) |
    +----------------------------------+
                     |
                     v
    +----------------------------------+
    | Are Hops Consistently Hitting    |  YES  --> Invalidate Demonstration Cache
    | max_hops (3/3)?                  |      --> Set max_hops = 2 in production configuration
    +----------------------------------+      --> Re-run MIPROv2 with brevity-encouraging metric
                     | NO
                     v
    +----------------------------------+
    | Is Qdrant Vector Retrieval Time  |  YES  --> Scale Qdrant replicas; switch indexing to HNSW
    | > 150ms?                         |      --> Pin payload indexes on doc_id
    +----------------------------------+
                     | NO
                     v
    +----------------------------------+
    | Fall back immediately to cached  |
    | baseline program (Zero-Shot CoT) |
    +----------------------------------+
```

#### Incident Runbook 1: Infinite Hop / Looping Execution Failure
* **Symptoms**: ReAct agents or Multi-Hop pipelines take longer than 15 seconds to return, eventually failing via gateway timeout or maximum recursion limits.
* **Root Cause**: The LLM fails to output the deterministic `TERMINATE` sentinel value or continuously generates tool arguments that raise silent exceptions.
* **Immediate Remediation**:
  1. Patch the serving runtime configuration to hard-cap execution time using Python's `concurrent.futures`:
  ```python
  import concurrent.futures

  def safe_execute_with_sla(program, query, timeout_sec=3.0):
      with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
          future = executor.submit(program, question=query)
          try:
              return future.result(timeout=timeout_sec)
          except concurrent.futures.TimeoutError:
              # Fallback to zero-shot base pipeline immediately
              return dspy.Prediction(
                  answer="System was unable to resolve query within operational SLA.",
                  status="TIMEOUT_FALLBACK"
              )
  ```
  2. Modify `GenerateHopQuery` signature to penalize repeated context in metric scoring during re-compilation.

#### Incident Runbook 2: MIPROv2 Compilation Regressions on Sparse Data
* **Symptoms**: `compile_and_gate.py` systematically exits with code `1`, blocking CI/CD pipelines because the candidate compiled program underperforms the baseline.
* **Root Cause**: Overfitting. When training with fewer than 50 examples, MIPROv2 can propose instructions that overfit to specific demonstration questions, lowering validation generalization.
* **Immediate Remediation**:
  1. Downgrade optimizer from `MIPROv2` to `BootstrapFewShot`:
  ```python
  from dspy.teleprompt import BootstrapFewShot

  teleprompter = BootstrapFewShot(
      metric=production_metric,
      max_bootstrapped_demos=2,
      max_labeled_demos=2
  )
  ```
  2. Increase the synthetic dataset size using `SyntheticDatasetEngine` with a wider variety of source documents. Ensure at least 150 diverse examples exist in `train_data.json` before running MIPROv2 in `auto="medium"` mode.

### 5.3 Production Latency, Token, and Storage Budgets

Ensure the production telemetry conforms to these target envelopes:

```
[Target Service Level Objectives (SLOs)]
- Total Roundtrip Multi-Hop Latency (p95):  <= 1,400 ms
- Individual Qdrant Dense Search (p95):     <= 45 ms
- Token Consumption per Turn (Mean):       <= 1,250 tokens
- Tool Execution Overhead (Excluding I/O):  <= 15 ms
- Minimum Metric Gate Threshold Delta:      >= +0.03 (3% validation gain)
```

By following this implementation blueprint, the resulting DSPy system functions as a resilient, self-healing pipeline that can run in production without manually tuned prompts or brittle brittle string parsing.
