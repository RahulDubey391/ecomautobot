# Production DSPy Declarative Agent & Compiler Engine

This starter kit provides a production-grade DSPy agent implementation featuring declarative signatures, multi-stage retrieval-augmented reasoning, and automated teleprompter compilers (`BootstrapFewShot` / `MIPROv2`).

## Core Architecture Patterns

1. **Declarative Task Signatures (`src/pipeline.py`)**
   - Eliminates fragile text prompt engineering.
   - Replaces manual strings with type-annotated contracts: `DeconstructQuery`, `VerifyEvidence`, and `SynthesizeVerifiedAnswer`.
2. **Multi-Stage Grounded Pipeline (`ProductionRAGAgent`)**
   - Breaks queries into targeted search sub-queries.
   - Retrieves contextual chunks from an in-memory cosine index.
   - Uses DSPy verification assertions to prevent ungrounded hallucinations.
3. **Teleprompter Compilation Engine (`src/compile_and_eval.py`)**
   - Uses DSPy's automated teleprompters (`BootstrapFewShot`) to select high-performing reasoning demonstrations.
   - Tracks grounded token overlap metrics.
   - Serializes optimized agent programs to `.json` configurations.

---

## Quickstart

### Prerequisites
- Python 3.10+ installed.
- (Optional) An OpenAI API key or LiteLLM compatible provider key.

### 1. Install Dependencies
```bash
cd starter_kit
python -m venv venv
source venv/bin/activate   # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure Environment
```bash
cp .env.example .env
```
*Note: If no API key is specified, the system runs with a local mock adapter so you can verify the execution graph and tests offline without API charges.*

### 3. Run Inference on the Baseline Agent
```bash
python -m src.pipeline
```

### 4. Compile and Benchmark the Agent
Execute the compiler to evaluate the baseline, run automated prompt optimization over the training examples, and benchmark the results:
```bash
python -m src.compile_and_eval
```

---

## Verification & Next Steps
- **Inspect Compiled Artifacts**: Check `.dspy_cache/compiled_rag_agent.json` to inspect the generated few-shot traces and signatures synthesized by the teleprompter.
- **Swap Language Models**: Set `DSPY_LM_MODEL=anthropic/claude-3-5-sonnet` or `ollama/llama3` in `.env` to test multi-model portability without changing pipeline logic.
