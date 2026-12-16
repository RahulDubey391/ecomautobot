---
title: Stop Hardcoding Prompts: Compiling Self-Optimizing Agents with DSPy
published: true
tags: python, ai, machinelearning, programming
---

The dominant failure mode in enterprise LLM engineering is the **"Prompt-and-Pray" loop**. Developers write fragile, verbose system prompts, wrap them in string interpolation logic, and connect them with imperative chains. The moment model weights drift, context sizes shift, or you switch from `gpt-4o` to an open-source model like `Llama-3-70B`, the output schema shatters.

Borrowing abstractions from PyTorch, Stanford's DSPy refactors this paradigm. It separates the **logic of your program** (declarative modules and typed signatures) from the **mechanics of its optimization** (prompt text, in-context exemplars, and hyperparameter tuning).

Instead of manually tweaking prompt strings, you define input/output contracts, establish an automated evaluation metric, and let teleprompter compilers search the parameter space to maximize pipeline performance.

---

### 🛠️ 1. Define Strongly Typed Contracts with Signatures

In DSPy, you replace unstructured prompt templates with declarative signatures. A signature specifies *what* transformation needs to happen rather than *how* to prompt the model.

```python
import dspy

# Configure your language model
lm = dspy.LM('openai/gpt-4o-mini')
dspy.configure(lm=lm)

# Define the contract: Inputs, Outputs, and Constraints
class MultiHopFactChecking(dspy.Signature):
    """Verify claims by synthesizing context and deriving logical verification steps."""
    context = dspy.InputField(desc="Retrieved background passages and evidence")
    claim = dspy.InputField(desc="The factual assertion to validate")
    reasoning = dspy.OutputField(desc="Step-by-step logical cross-referencing")
    verdict = dspy.OutputField(desc="Must be exactly one of: SUPPORTED, REFUTED, NOT_ENOUGH_INFO")
```

This typed contract guarantees that your pipeline's downstream logic depends on static interfaces rather than ad-hoc string parsing.

---

### ⚡ 2. Implement Decoupled Modules with Chain of Thought

Next, build your execution graph inside a `dspy.Module`. DSPy modules are composable, parameterizable units that can wrap strategies like standard prediction, chain-of-thought, or multi-step tool execution (`ReAct`).

```python
class FactVerificationPipeline(dspy.Module):
    def __init__(self):
        super().__init__()
        # Wraps the signature with automatic chain-of-thought rationale generation
        self.verify = dspy.ChainOfThought(MultiHopFactChecking)

    def forward(self, context, claim):
        result = self.verify(context=context, claim=claim)
        return dspy.Prediction(
            reasoning=result.reasoning,
            verdict=result.verdict.strip().upper()
        )
```

At this stage, no prompt instructions or few-shot examples are hard-coded into the pipeline. The module is completely model-agnostic.

---

### 📌 3. Compile and Auto-Optimize with Teleprompters

The real power of DSPy emerges with **Teleprompters (Compilers)** such as `BootstrapFewShot` or `MIPROv2`. Compilers take a small set of labeled or unlabeled inputs, execute traces through your pipeline, evaluate the outputs against a metric function, and compile optimal instructions and few-shot demonstrations.

```python
from dspy.teleprompt import BootstrapFewShot

# 1. Define an explicit validation metric
def validate_verdict(gold, pred, trace=None):
    valid_labels = {"SUPPORTED", "REFUTED", "NOT_ENOUGH_INFO"}
    label_valid = pred.verdict in valid_labels
    label_correct = pred.verdict == gold.verdict
    return label_valid and label_correct

# 2. Instantiate training/validation sets
trainset = [
    dspy.Example(context="Apollo 11 landed in 1969.", claim="Humans walked on the Moon in 1969.", verdict="SUPPORTED").with_inputs("context", "claim"),
    dspy.Example(context="Water boils at 100C at sea level.", claim="Water freezes at 100C.", verdict="REFUTED").with_inputs("context", "claim"),
]

# 3. Compile the pipeline using automated exemplar synthesis
compiler = BootstrapFewShot(metric=validate_verdict, max_bootstrapped_demos=2)
compiled_pipeline = compiler.compile(FactVerificationPipeline(), trainset=trainset)

# 4. Execute the compiled agent with optimized prompts
response = compiled_pipeline(
    context="The James Webb Space Telescope operates at the second Lagrange point (L2).",
    claim="JWST is positioned in low Earth orbit."
)

print(f"Verdict: {response.verdict}")
print(f"Reasoning: {response.reasoning}")
```

During compilation, DSPy automatically discards failing paths, keeps demonstrations that produce verified outputs, and formats them into an optimized prompt prefix tailored to your target model's latent biases.

---

### 🚀 Production Deployment Checklist

When deploying compiled DSPy agents into production architectures:

1. **Decouple Metrics from Assertions**: Use lightweight boolean assertions during runtime (`dspy.Suggest` and `dspy.Assert`) to enforce schema rules, while reserving holistic scoring functions for offline compiler passes.
2. **Isolate Compiled Artifacts**: Save your compiled module state via `compiled_pipeline.save('artifacts/fact_checker.json')`. This allows you to load production-ready weights and exemplars in FastAPI or gRPC services without re-compiling at startup.
3. **Recompile Across Model Upgrades**: When migrating between model versions (e.g., from `gpt-4o-mini` to local `vLLM` inference engines), keep your module architecture unchanged and run MIPROv2 to synthesize prompt representations optimal for the new weights.

---

👉 *Looking to build self-optimizing pipelines and resilient multi-stage RAG systems in production? Check out the full **[DSPy Declarative Agent & Compiler Engine](https://pallavipanda.gumroad.com/l/dspy-agent-optimization-engine)** for production-ready architecture patterns, evaluation suites, and teleprompter implementations.*