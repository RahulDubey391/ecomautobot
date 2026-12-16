# Module 1: Declarative Agent Foundations & DSPy Core Architecture

The dominant failure mode in enterprise LLM engineering is the "Prompt-and-Pray" loop: developers write verbose, brittle system prompts, surround them with brittle string-formatting logic, chain them with imperative frameworks, and discover that a 0.01% drift in model weights or a minor change in user input collapses the system's output schema.

DSPy fundamentally shifts this paradigm. Borrowing directly from the abstractions of PyTorch, DSPy separates the **logic of your program** (declarative modules and typed signatures) from the **mechanics of its optimization** (prompt text, in-context exemplars, and model parameters). Instead of manually tweaking prompts, you define input/output contracts, define a quantitative evaluation metric, and allow automated teleprompters (compilers) to search the parameter space of prompt prefixes and dynamic few-shot demonstrations to systematically maximize that metric.

---

## 1. The Declarative Paradigm Shift

Traditional prompt engineering combines instructions, few-shot examples, retrieval context, and output parsing rules into unstructured string templates. DSPy refactors this architecture into modular, parameterizable computation graphs.

### Architectural Comparison: Imperative Pipelines vs. Declarative DSPy

| Architectural Dimension | Imperative Prompt Engineering (LangChain, Raw API Calls) | Declarative Agent Engineering (DSPy) |
| :--- | :--- | :--- |
| **Interface Definition** | Unstructured text strings; regex or JSON schema parsing forced via prompt hacking. | Strongly typed `dspy.Signature` classes with field descriptions, types, and constraints. |
| **Logic & Control Flow** | Monolithic prompt chains; hard-coded string templates containing embedded domain logic. | Decoupled `dspy.Module` pipelines (`Predict`, `ChainOfThought`, `ReAct`, custom graphs). |
| **Few-Shot Exemplar Selection** | Static few-shot lists hardcoded into templates; manual vector-similarity matching without validation. | Dynamic bootstrapping (`BootstrapFewShot`, `MIPROv2`) targeting verified traces that pass metric validation. |
| **Model Portability** | Extreme coupling. Moving from `gpt-4o` to `claude-3-5-sonnet` or an open-source model (`meta-llama/Llama-3-70B`) requires rewriting prompt tokens. | Model-agnostic signatures. The compiler re-compiles instructions and exemplars tailored to the target model's latent inductive biases. |
| **Optimization Vector** | Manual prompt tuning; intuitive trial-and-error; non-deterministic debugging. | Algorithmic optimization over discrete instruction spaces and exemplar selections driven by scalar/compound loss functions. |

### The Three Fallacies of Imperative Prompting

1. **The In-Context Instruction Fallacy**: Assuming an LLM will strictly obey negative constraints (e.g., `"Never output markdown ticks"`) as context length scales beyond 8,000 tokens.
2. **The Hardcoded Few-Shot Fallacy**: Manually selecting three "gold standard" examples. If an example possesses hidden latent features that trigger false-positive heuristics in your target LLM, you bake systematic bias into every downstream call.
3. **The Static Prompt Fallacy**: Assuming that an optimized prompt for model version $N$ remains optimal for model version $N+1$. Upstream model weight updates systematically break hand-tuned prompts; compiled programs simply require re-running an automated optimization pass.

---

## 2. DSPy Core Primitives: Signatures and Modules

### 2.1 Typed Signatures

A `Signature` in DSPy defines the functional contract of an LLM call: what inputs are required, what outputs must be returned, and the semantic intent of the transformation. 

Signatures can be defined inline using shorthand notation (`"question -> answer"`), but enterprise systems require class-based signatures with explicit metadata and validation rules via `dspy.InputField` and `dspy.OutputField`.

```python
import dspy
from typing import List
from pydantic import BaseModel, Field

class EntityExtractionSchema(BaseModel):
    name: str = Field(description="Normalized name of the legal entity or person")
    category: str = Field(description="Classification: ORG, PERSON, GOV, or PRODUCT")
    confidence_score: float = Field(description="Extraction confidence between 0.0 and 1.0", ge=0.0, le=1.0)

class RegulatoryComplianceAssessment(dspy.Signature):
    """Analyze enterprise operational actions against SEC and FINRA regulatory frameworks.
    Produces a risk classification score and structured entity disclosures."""

    context_dossier: str = dspy.InputField(
        prefix="REGULATORY_DOSSIER:",
        desc="Consolidated background facts, transactions, and corporate transcripts."
    )
    compliance_target: str = dspy.InputField(
        prefix="TARGET_REGULATION:",
        desc="The specific statutory code (e.g., FINRA Rule 2111, Sarbanes-Oxley Section 404)."
    )
    
    chain_of_custody_log: List[str] = dspy.OutputField(
        prefix="AUDIT_TRAIL:",
        desc="Chronological list of events identified in the dossier."
    )
    extracted_entities: List[EntityExtractionSchema] = dspy.OutputField(
        prefix="ENTITIES_DETECTED:",
        desc="Typed, schema-validated corporate and individual entities subject to the regulation."
    )
    non_compliance_severity: float = dspy.OutputField(
        prefix="RISK_INDEX:",
        desc="Calculated risk score from 0.0 (fully compliant) to 1.0 (egregious non-compliance)."
    )
    rationale: str = dspy.OutputField(
        prefix="LEGAL_ANALYSIS:",
        desc="Deep legal analysis citing specific sections within the dossier that ground the score."
    )
```

---

### 2.2 Built-in DSPy Modules

DSPy comes with production-tested execution modules that parameterize how an LLM processes a `Signature`.

```
                    +---------------------------+
                    |      dspy.Signature       |
                    | (Input and Output Fields) |
                    +---------------------------+
                                  |
         +------------------------+------------------------+
         |                        |                        |
         v                        v                        v
+------------------+    +--------------------+    +------------------+
|   dspy.Predict   |    | dspy.ChainOfThought|    |    dspy.ReAct    |
| Direct mapping;  |    | Inject dynamic     |    | Interleave tool  |
| zero reasoning   |    | latent reasoning   |    | execution with   |
| overhead.        |    | steps.             |    | thought loops.   |
+------------------+    +--------------------+    +------------------+
```

1. **`dspy.Predict`**: The atomic module. It maps the signature directly to an LLM prompt. It carries zero reasoning overhead and should only be used for deterministic classification, structured serialization, or non-complex semantic translation.
2. **`dspy.ChainOfThought`**: Automatically injects a dynamic reasoning step (`Reasoning: Let's think step by step in order to...`) *before* the output fields are populated. It intercepts the forward pass, forces the generation of an unconstrained scratchpad, and binds that scratchpad to the final output fields.
3. **`dspy.ReAct`**: Implements the Reasoning + Acting loop. It equips an LLM with external tools (Python callables), interleaving explicit thoughts, action emissions, tool executions, and observation injections until an exit condition or iteration limit is reached.
4. **`dspy.MultiChainComparison`**: Gathers $N$ candidate reasoning paths and responses generated by prior modules and performs a synthetic comparative consensus pass. It identifies factual overlap, resolves contradictions, and outputs a single calibrated result.

---

### 2.3 Custom Composite Modules: Enterprise Financial Auditor

The following production module implements a multi-stage audit system. It combines retrieval orchestration, chain-of-thought analysis, defensive consistency verification, and comparative synthesis.

```python
import dspy
from typing import List, Dict, Any

class ExtractAuditableClaims(dspy.Signature):
    """Deconstruct an enterprise financial report into discrete, auditable financial assertions."""
    report_text: str = dspy.InputField(desc="Raw text segment from an enterprise 10-K or 8-K filing.")
    extracted_claims: List[str] = dspy.OutputField(desc="Exhaustive list of direct financial and operational claims.")

class VerifyClaimAgainstEvidence(dspy.Signature):
    """Verify an explicit claim against an authoritative retrieved ledger statement."""
    claim: str = dspy.InputField(desc="A single auditable assertion.")
    ledger_evidence: str = dspy.InputField(desc="Verified raw financial records or ledger balances.")
    verdict: str = dspy.OutputField(desc="Status: SUPPORTED, REFUTED, or INSUFFICIENT_EVIDENCE.")
    discrepancy_delta: float = dspy.OutputField(desc="Numerical variance detected, 0.0 if perfectly matching.")
    justification: str = dspy.OutputField(desc="Technical analysis detailing why the evidence supports or refutes the claim.")

class EnterpriseFinancialAuditor(dspy.Module):
    def __init__(self, retrieval_engine: Any, max_claims: int = 5):
        super().__init__()
        self.retrieval_engine = retrieval_engine
        self.max_claims = max_claims
        
        # Sub-modules declared as instance attributes so the DSPy compiler
        # can register their signatures and recursively optimize them.
        self.claim_extractor = dspy.ChainOfThought(ExtractAuditableClaims)
        self.claim_verifier = dspy.ChainOfThought(VerifyClaimAgainstEvidence)
        self.synthesizer = dspy.MultiChainComparison(VerifyClaimAgainstEvidence)

    def forward(self, report_text: str) -> dspy.Prediction:
        # Step 1: Deconstruct filing into discrete components
        claims_result = self.claim_extractor(report_text=report_text)
        candidate_claims = claims_result.extracted_claims[:self.max_claims]
        
        audit_records = []
        overall_discrepancy = 0.0
        flagged_count = 0
        
        for claim in candidate_claims:
            # Step 2: Query authoritative ledger via retrieval engine
            retrieved_ledger_chunks = self.retrieval_engine(claim, k=2)
            evidence_str = "\n".join(retrieved_ledger_chunks)
            
            # Step 3: Run verification forward pass
            verification = self.claim_verifier(
                claim=claim,
                ledger_evidence=evidence_str
            )
            
            discrepancy = float(verification.discrepancy_delta or 0.0)
            overall_discrepancy += discrepancy
            
            if verification.verdict in ["REFUTED", "INSUFFICIENT_EVIDENCE"]:
                flagged_count += 1
                
            audit_records.append({
                "claim": claim,
                "verdict": verification.verdict,
                "discrepancy_delta": discrepancy,
                "justification": verification.justification,
                "reasoning": verification.reasoning
            })

        return dspy.Prediction(
            audit_records=audit_records,
            total_claims_audited=len(candidate_claims),
            total_discrepancy=overall_discrepancy,
            high_risk_flag=(flagged_count > 0 or overall_discrepancy > 10000.0)
        )
```

---

## 3. Quantitative Metric Engineering

A DSPy metric is not a passive logging function. It is a formal programmatic objective function that guides the compilation process. It evaluates an execution trace and maps it to a scalar value (typically $[0.0, 1.0]$) or a strict boolean flag.

```
       +-------------------------------------------------------------+
       |                     DSPy Compiler Engine                    |
       +-------------------------------------------------------------+
                                      |
                           Generates Hypothesis
                           (Traces / Candidates)
                                      |
                                      v
       +-------------------------------------------------------------+
       |                  dspy.Evaluation / Metric                   |
       |                                                             |
       |  metric(gold, pred, trace=None) -> float | bool             |
       |                                                             |
       |  +-------------------------------------------------------+  |
       |  |  Validation Mode: trace is None.                     |  |
       |  |  Evaluates end-to-end output against gold labels.      |  |
       |  +-------------------------------------------------------+  |
       |  |  Optimization Mode: trace is not None.               |  |
       |  |  Penalizes intermediate failures, tool misuse,        |  |
       |  |  hallucinations, and excessive latency.                |  |
       |  +-------------------------------------------------------+  |
       +-------------------------------------------------------------+
                                      |
                          Updates Prompt / Weights
                                      |
                                      v
       +-------------------------------------------------------------+
       |                 Optimal Compiled Pipeline                   |
       +-------------------------------------------------------------+
```

### 3.1 The Metric Execution Contract

A DSPy metric must implement the signature:
$$\text{metric}(\text{gold: Example}, \text{pred: Prediction}, \text{trace: Optional[Trace]} = \text{None}) \to \text{float} \mid \text{bool}$$

The `trace` parameter determines the execution context:
- **Evaluation Mode (`trace is None`)**: The system runs downstream validation. The metric assesses whether the final output satisfies end-to-end criteria.
- **Optimization Mode (`trace is not None`)**: The compiler is actively generating traces during search. If `trace` is provided, the metric can inspect intermediate steps, penalize structural failures, and ensure the agent solved the problem through valid reasoning rather than lucky hallucinations.

### 3.2 Production Metric: Multi-Dimensional Compound Scorer

In enterprise systems, single-metric evaluations (such as standard ROUGE or exact match) fail because agents often achieve high semantic similarity while hallucinating critical facts or violating runtime schema constraints. 

Use this production-grade, multi-dimensional compound metric that enforces:
1. Exact Schema Conformance
2. Hallucination Penalization via Context Grounding
3. Reasoning Path Quality (Scratchpad Length & Structure)
4. Target Semantic Alignment

```python
import json
import re
from typing import Optional, Any

def audit_quality_metric(gold: dspy.Example, pred: dspy.Prediction, trace: Optional[Any] = None) -> float:
    """
    Computes a deterministic, multi-dimensional quality score between 0.0 and 1.0.
    
    Weights Breakdown:
    - 0.30: Structural/Type Integrity (Does the prediction contain valid types/structures?)
    - 0.30: Fact Grounding (Are the cited facts physically present in the input context?)
    - 0.20: Reasoning Soundness (Did the module execute a non-vacuous chain of thought?)
    - 0.20: Core Answer Accuracy (Does verdict match gold criteria?)
    """
    score = 0.0
    
    # ---------------------------------------------------------
    # Dimension 1: Structural & Type Integrity (Weight: 0.30)
    # ---------------------------------------------------------
    structure_score = 0.0
    if hasattr(pred, "audit_records") and isinstance(pred.audit_records, list):
        if len(pred.audit_records) > 0:
            # Check fields inside records
            first_record = pred.audit_records[0]
            required_keys = {"claim", "verdict", "discrepancy_delta", "justification"}
            if isinstance(first_record, dict) and required_keys.issubset(first_record.keys()):
                if isinstance(first_record["discrepancy_delta"], (int, float)):
                    structure_score = 1.0
                else:
                    structure_score = 0.5
            else:
                structure_score = 0.3
    score += 0.30 * structure_score

    # ---------------------------------------------------------
    # Dimension 2: Fact Grounding & Anti-Hallucination (Weight: 0.30)
    # ---------------------------------------------------------
    grounding_score = 1.0
    # Context must contain claims made in the audit records
    report_source = gold.report_text.lower()
    
    if hasattr(pred, "audit_records") and isinstance(pred.audit_records, list):
        for record in pred.audit_records:
            claim_text = record.get("claim", "").lower()
            # Tokenize claim into significant words (> 4 chars)
            significant_tokens = [w for w in re.findall(r'\b\w+\b', claim_text) if len(w) > 4]
            if significant_tokens:
                matches = sum(1 for token in significant_tokens if token in report_source)
                ratio = matches / len(significant_tokens)
                if ratio < 0.60:  # More than 40% of tokens appear out of thin air
                    grounding_score -= (0.5 / max(1, len(pred.audit_records)))
                    
    grounding_score = max(0.0, grounding_score)
    score += 0.30 * grounding_score

    # ---------------------------------------------------------
    # Dimension 3: Reasoning Depth Verification (Weight: 0.20)
    # ---------------------------------------------------------
    reasoning_score = 0.0
    if hasattr(pred, "audit_records"):
        valid_reasoning_blocks = 0
        for record in pred.audit_records:
            reasoning = record.get("reasoning", "")
            # Ensure thought is not vacuous and contains minimum analysis tokens
            if reasoning and len(reasoning.split()) >= 15:
                valid_reasoning_blocks += 1
        if pred.audit_records:
            reasoning_score = valid_reasoning_blocks / len(pred.audit_records)
    score += 0.20 * reasoning_score

    # ---------------------------------------------------------
    # Dimension 4: Gold Standard Target Alignment (Weight: 0.20)
    # ---------------------------------------------------------
    accuracy_score = 0.0
    if hasattr(gold, "expected_risk_flag") and hasattr(pred, "high_risk_flag"):
        if gold.expected_risk_flag == pred.high_risk_flag:
            accuracy_score += 0.5
            
    if hasattr(gold, "min_expected_claims") and hasattr(pred, "total_claims_audited"):
        if pred.total_claims_audited >= gold.min_expected_claims:
            accuracy_score += 0.5
            
    score += 0.20 * accuracy_score

    # ---------------------------------------------------------
    # Compiler Hook Optimization Mode Tuning
    # ---------------------------------------------------------
    if trace is not None:
        # In optimization mode, aggressively punish structural failure
        # to prevent the teleprompter from selecting degenerate exemplars.
        if structure_score < 1.0:
            return 0.0
        # Heavily reward deterministic compliance
        return score

    return round(score, 4)
```

---

## 4. The Compiler Lifecycle & Teleprompter Taxonomy

In DSPy, an optimizer is known as a **Teleprompter**. Teleprompters are compiler algorithms that read your programmatic module, execute it against a training split using your metric, and systematically mutate the internal signatures and prompts.

```
+---------------------------------------------------------------------------------------------------+
|                                       DSPy Teleprompter Landscape                                  |
+---------------------------------------------------------------------------------------------------+
| Complexity | Teleprompter Optimizer             | Mechanism                                       |
| :---       | :---                               | :---                                            |
| LOW        | LabeledFewShot                     | Injects static, ground-truth examples.          |
|            | BootstrapFewShot                   | Traces program execution; keeps metric-verified |
|            |                                    | inputs/outputs as few-shot demos.               |
|            | BootstrapFewShotWithRandomSearch   | Explores permutations of bootstrapped traces    |
|            |                                    | across candidate pools.                         |
|            | COPRO                              | Generates and searches instruction text variants|
|            |                                    | via coordinate descent.                         |
| HIGH       | MIPROv2                            | Jointly optimizes instruction prefixes AND      |
|            |                                    | demonstration sets using Bayesian search.       |
+---------------------------------------------------------------------------------------------------+
```

### 4.1 Teleprompter Selection Matrix

| Teleprompter | Min Training Samples | Search Cost (LM Calls) | Modifies Instructions? | Synthesizes Demonstrations? | Primary Use-Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`LabeledFewShot`** | 5 | 0 (Deterministic) | No | No (Uses provided labels) | Baseline validation; establishes lower performance bound. |
| **`BootstrapFewShot`** | 10 | Low ($1\times \text{dataset}$) | No | Yes (Self-generated) | Zero-overhead cold start; quickly grounds multi-hop reasoning. |
| **`BootstrapFewShotWithRandomSearch`** | 30 | Medium ($15\text{--}50\times \text{dataset}$) | No | Yes (Prunes invalid traces) | High-reliability tasks with constrained context budgets. |
| **`COPRO`** | 50 | High ($30\text{--}100\times \text{dataset}$) | Yes (Prefix mutation) | No (Focuses on instruction prompts) | Complex reasoning where standard manual prompts underperform. |
| **`MIPROv2`** | 100+ | Very High ($50\text{--}200+\times \text{dataset}$) | Yes (Bayesian optimization) | Yes (Joint demonstration search) | Enterprise production pipelines requiring peak model performance. |

---

### 4.2 The Five Phases of the DSPy Compilation Lifecycle

```
[Phase 1: Instrumentation]
  │ Define Module, Signatures, and Metric. Instantiate target and teacher LMs.
  ▼
[Phase 2: Trace Bootstrapping]
  │ Execute module on training inputs. Filter traces where metric(gold, pred) == True.
  ▼
[Phase 3: Space Exploration (MIPROv2 / COPRO)]
  │ Synthesize instruction variants; propose dynamic combinations of few-shot traces.
  ▼
[Phase 4: Objective Evaluation & Selection]
  │ Evaluate candidates against validation split. Identify Pareto-optimal configuration.
  ▼
[Phase 5: Serialization & Deployment]
  │ Export compiled instructions and exemplars to JSON artifacts for versioned deployment.
```

1. **Instrumentation**: Define your pipeline cleanly as a `dspy.Module`, assign class-level typed `dspy.Signature`s, and establish your gold-standard evaluation set ($N=50\text{ to }200$ labeled inputs). Configure your primary execution `lm` and optional `teacher_lm`.
2. **Trace Bootstrapping**: The teleprompter executes your module's computation graph on the training inputs. Traces that trigger failure conditions or score below the metric threshold are discarded. Traces that pass the metric are collected into candidate demonstration pools.
3. **Space Exploration**: Advanced teleprompters (such as `MIPROv2`) analyze the collected candidate traces, generate prospective natural-language instructions for each signature, and assemble structural candidates that combine varying instruction prompts with different demonstration sets.
4. **Objective Evaluation**: Candidate configurations are systematically run against your validation set. Optimization algorithms (e.g., Tree-structured Parzen Estimators or random coordinate descent) home in on the configuration that maximizes your metric.
5. **Serialization**: The winning parameters—the optimized system instructions and the selected input/output trace exemplars—are serialized to an external JSON artifact using `.save()`. Your application loads this compiled profile into production using `.load()`, bypassing all manual prompt development.

---

## 5. End-to-End Enterprise Implementation Blueprint

The following production-ready script demonstrates the entire operational lifecycle: model configuration, modular pipeline declaration, dataset preparation, metric integration, pipeline compilation using `BootstrapFewShotWithRandomSearch`, assertion verification, and state serialization.

```python
#!/usr/bin/env python3
"""
Enterprise Declarative DSPy Pipeline: Triage & Root Cause Extraction Engine
Architecture: Two-stage Pipeline (Extractor -> Root Cause Analyzer)
Optimization: BootstrapFewShotWithRandomSearch
"""

import os
import dspy
from typing import List, Optional
from dspy.teleprompt import BootstrapFewShotWithRandomSearch

# ---------------------------------------------------------------------------
# Step 1: Model Runtime Configuration
# ---------------------------------------------------------------------------
# We configure a high-throughput runtime LM (e.g., GPT-4o-mini) and an advanced
# teacher LM for trace compilation (e.g., GPT-4o).
PRIMARY_LM_KEY = os.getenv("OPENAI_API_KEY", "sk-mock-key-for-local-analysis")

# Configure DSPy global settings
production_lm = dspy.LM('openai/gpt-4o-mini', api_key=PRIMARY_LM_KEY, temperature=0.0)
teacher_lm = dspy.LM('openai/gpt-4o', api_key=PRIMARY_LM_KEY, temperature=0.7)
dspy.settings.configure(lm=production_lm)

# ---------------------------------------------------------------------------
# Step 2: Signatures Definition
# ---------------------------------------------------------------------------
class ExtractSystemIncidents(dspy.Signature):
    """Parse unstructured production incident dump and isolate concrete component failures."""
    raw_logs: str = dspy.InputField(desc="Raw multi-service terminal and trace telemetry.")
    impacted_services: List[str] = dspy.OutputField(desc="List of fully-qualified service names.")
    observed_symptoms: List[str] = dspy.OutputField(desc="Specific anomalies observed in logs.")

class SynthesizeRootCauseAnalysis(dspy.Signature):
    """Generate high-conviction causal explanation linking symptoms to fundamental infrastructure defects."""
    impacted_services: List[str] = dspy.InputField(desc="List of failed components.")
    observed_symptoms: List[str] = dspy.InputField(desc="Parsed error indications.")
    root_cause_summary: str = dspy.OutputField(desc="Deterministic assessment of root cause.")
    remediation_command: str = dspy.OutputField(desc="Actionable shell/API command to resolve the failure.")
    severity_level: str = dspy.OutputField(desc="Classification: SEV1, SEV2, or SEV3.")

# ---------------------------------------------------------------------------
# Step 3: Composite Pipeline Definition
# ---------------------------------------------------------------------------
class DiagnosticTriageAgent(dspy.Module):
    def __init__(self):
        super().__init__()
        self.extractor = dspy.Predict(ExtractSystemIncidents)
        self.analyzer = dspy.ChainOfThought(SynthesizeRootCauseAnalysis)

    def forward(self, raw_logs: str) -> dspy.Prediction:
        # Step 1: Extract telemetry fields
        extraction = self.extractor(raw_logs=raw_logs)
        
        # Step 2: Analyze root cause with dynamic scratchpad
        analysis = self.analyzer(
            impacted_services=extraction.impacted_services,
            observed_symptoms=extraction.observed_symptoms
        )
        
        return dspy.Prediction(
            impacted_services=extraction.impacted_services,
            observed_symptoms=extraction.observed_symptoms,
            root_cause_summary=analysis.root_cause_summary,
            remediation_command=analysis.remediation_command,
            severity_level=analysis.severity_level,
            reasoning=analysis.reasoning
        )

# ---------------------------------------------------------------------------
# Step 4: Metric Design
# ---------------------------------------------------------------------------
def incident_triage_metric(gold: dspy.Example, pred: dspy.Prediction, trace: Optional[any] = None) -> float:
    """
    Validates structural validity, root-cause keyword matching, and remediation presence.
    """
    score = 0.0
    
    # 1. Structural Checks
    if not hasattr(pred, "impacted_services") or not hasattr(pred, "severity_level"):
        return 0.0
    
    # Severity must match pre-approved domain enum
    if pred.severity_level in ["SEV1", "SEV2", "SEV3"]:
        score += 0.20
        
    # 2. Golden Label Accuracy Matches
    if pred.severity_level == gold.expected_severity:
        score += 0.30
        
    # Check if target services were discovered
    services_found = set(pred.impacted_services)
    expected_services = set(gold.expected_services)
    if expected_services.issubset(services_found):
        score += 0.30
    elif len(services_found.intersection(expected_services)) > 0:
        score += 0.15
        
    # 3. Remediation Command Verification
    if hasattr(pred, "remediation_command") and len(pred.remediation_command.strip()) > 5:
        score += 0.20

    if trace is not None:
        # During search, penalize modules that completely miss target services
        if score < 0.50:
            return 0.0
            
    return round(score, 2)

# ---------------------------------------------------------------------------
# Step 5: Gold-Standard Dataset Preparation
# ---------------------------------------------------------------------------
def construct_datasets():
    trainset = [
        dspy.Example(
            raw_logs="ERROR auth-svc-prod [connection pool exhausted] after 3000ms. DB_FAIL postgres-node-03 timeout.",
            expected_services=["auth-svc-prod", "postgres-node-03"],
            expected_severity="SEV1"
        ).with_inputs("raw_logs"),
        dspy.Example(
            raw_logs="WARN cache-redis-01 memory pressure > 92%. Evicting transient tenant sessions.",
            expected_services=["cache-redis-01"],
            expected_severity="SEV2"
        ).with_inputs("raw_logs"),
        dspy.Example(
            raw_logs="INFO analytics-worker-2 heartbeat ping lost. SIGKILL invoked. Node restarting automatically.",
            expected_services=["analytics-worker-2"],
            expected_severity="SEV3"
        ).with_inputs("raw_logs"),
        dspy.Example(
            raw_logs="FATAL gateway-edge connection refused: payment-proxy-svc down. Socket hangup on port 443.",
            expected_services=["gateway-edge", "payment-proxy-svc"],
            expected_severity="SEV1"
        ).with_inputs("raw_logs")
    ]
    
    valset = [
        dspy.Example(
            raw_logs="CRITICAL postgres-node-03 disk I/O stalled. Read IOPS capped at 1000. auth-svc-prod queue backing up.",
