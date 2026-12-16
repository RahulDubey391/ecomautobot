# Module 4: Enterprise Serving, Cost Optimization & Production Audit Playbook

Deploying compiled DSPy programs into mission-critical infrastructure requires decoupling development-time compilation from production runtime execution. This playbook provides enterprise blueprints, auditing rubrics, telemetry checklists, fallback engines, and troubleshooting runbooks for running DSPy at scale.

---

## 1. Enterprise Serving Blueprint: High-Throughput FastAPI + Async vLLM/OpenAI

This production blueprint implements:
- Asynchronous concurrency control with request queue batching.
- Thread-safe LM switching via context-managed configuration.
- Separation of program loading from inference lifecycles.
- Structured Pydantic request/response validation.
- Prometheus metrics instrumentation.

### `server.py`

```python
import asyncio
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

import dspy
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Telemetry Definitions
# ---------------------------------------------------------------------------
REQUEST_LATENCY = Histogram(
    "dspy_request_latency_seconds",
    "End-to-end latency of DSPy pipeline execution",
    ["pipeline_name", "model_backend", "status"],
)
TOKEN_USAGE = Counter(
    "dspy_token_usage_total",
    "Total tokens consumed by DSPy calls",
    ["pipeline_name", "token_type"],
)
ASSERTION_FAILURES = Counter(
    "dspy_assertion_failures_total",
    "Total assertion and suggestion failures detected at runtime",
    ["pipeline_name", "assertion_type"],
)

# ---------------------------------------------------------------------------
# Typed DSPy Program Definition
# ---------------------------------------------------------------------------
class FinancialRiskSignature(dspy.Signature):
    """Analyze enterprise financial disclosures and extract structured exposure vectors."""
    context: str = dspy.InputField(desc="Raw SEC filing or earnings transcript text excerpts")
    query: str = dspy.InputField(desc="Target risk analysis question")
    reasoning: str = dspy.OutputField(desc="Step-by-step risk modeling rationale")
    risk_score: float = dspy.OutputField(desc="Float score strictly between 0.0 (safe) and 1.0 (critical)")
    exposure_flags: List[str] = dspy.OutputField(desc="Extracted high-risk categorical flags")


class ProductionRiskAnalyzer(dspy.Module):
    def __init__(self):
        super().__init__()
        self.analyzer = dspy.ChainOfThought(FinancialRiskSignature)

    def forward(self, context: str, query: str):
        result = self.analyzer(context=context, query=query)
        
        # Enforce boundary assertions natively inside the execution runtime
        dspy.Suggest(
            0.0 <= float(result.risk_score) <= 1.0,
            f"Risk score {result.risk_score} was outside standard bounds [0.0, 1.0]. Clamping required.",
            target_module=self.analyzer,
        )
        return result


# ---------------------------------------------------------------------------
# Global Application State & Thread-Safe Engine Management
# ---------------------------------------------------------------------------
class EngineManager:
    def __init__(self):
        self.program: Optional[ProductionRiskAnalyzer] = None
        self.primary_lm: Optional[dspy.LM] = None
        self.fallback_lm: Optional[dspy.LM] = None

    def initialize(self, compiled_program_path: str):
        # 1. Primary Engine: High-throughput local vLLM or OpenAI Compatible
        vllm_api_base = os.getenv("VLLM_API_BASE", "http://vllm-service.inference.svc.cluster.local:8000/v1")
        vllm_model = os.getenv("VLLM_MODEL", "meta-llama/Meta-Llama-3.1-70B-Instruct")
        
        self.primary_lm = dspy.LM(
            model=f"openai/{vllm_model}",
            api_base=vllm_api_base,
            api_key=os.getenv("VLLM_API_KEY", "EMPTY"),
            temperature=0.0,
            max_tokens=1500,
            cache=True,
        )

        # 2. Secondary Engine: Elastic Commercial Fallback
        self.fallback_lm = dspy.LM(
            model="openai/gpt-4o-mini",
            api_key=os.getenv("OPENAI_API_KEY"),
            temperature=0.0,
            max_tokens=1500,
            cache=True,
        )

        # 3. Instantiate and load compiled states
        self.program = ProductionRiskAnalyzer()
        if os.path.exists(compiled_program_path):
            self.program.load(compiled_program_path)
        else:
            raise RuntimeError(f"Critical: Compiled DSPy artifact missing at {compiled_program_path}")


engine_manager = EngineManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    compiled_path = os.getenv("DSPY_ARTIFACT_PATH", "./artifacts/risk_analyzer_mipro_v2.json")
    engine_manager.initialize(compiled_program_path=compiled_path)
    yield


app = FastAPI(
    title="DSPy Enterprise Serving Core",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# API Contracts
# ---------------------------------------------------------------------------
class RiskAnalysisRequest(BaseModel):
    context: str = Field(..., min_length=50, max_length=15000)
    query: str = Field(..., min_length=10, max_length=1000)


class RiskAnalysisResponse(BaseModel):
    reasoning: str
    risk_score: float
    exposure_flags: List[str]
    backend_used: str
    execution_time_ms: float


# ---------------------------------------------------------------------------
# Execution Endpoints
# ---------------------------------------------------------------------------
@app.post("/v1/analyze-risk", response_model=RiskAnalysisResponse)
async def analyze_risk(payload: RiskAnalysisRequest):
    start_time = time.perf_counter()
    backend_identifier = "primary_vllm"
    
    loop = asyncio.get_running_loop()

    def run_dspy_inference(lm_instance: dspy.LM):
        with dspy.settings.context(lm=lm_instance):
            return engine_manager.program(context=payload.context, query=payload.query)

    try:
        # Execute non-blocking call on Primary Backend
        prediction = await loop.run_in_executor(None, run_dspy_inference, engine_manager.primary_lm)
    except Exception as primary_error:
        # Fallback Trigger
        backend_identifier = "fallback_gpt4o_mini"
        ASSERTION_FAILURES.labels(pipeline_name="risk_analyzer", assertion_type="primary_backend_crash").inc()
        try:
            prediction = await loop.run_in_executor(None, run_dspy_inference, engine_manager.fallback_lm)
        except Exception as fallback_error:
            REQUEST_LATENCY.labels(pipeline_name="risk_analyzer", model_backend="all", status="error").observe(
                time.perf_counter() - start_time
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Inference failure across all clusters: {str(fallback_error)}",
            )

    elapsed_time_ms = (time.perf_counter() - start_time) * 1000
    REQUEST_LATENCY.labels(
        pipeline_name="risk_analyzer",
        model_backend=backend_identifier,
        status="success"
    ).observe(elapsed_time_ms / 1000)

    # Normalize response output
    try:
        parsed_score = float(prediction.risk_score)
        parsed_score = max(0.0, min(1.0, parsed_score))
    except (ValueError, TypeError):
        parsed_score = 0.5  # Deterministic fail-safe default

    raw_flags = prediction.exposure_flags
    parsed_flags = raw_flags if isinstance(raw_flags, list) else [str(raw_flags)]

    return RiskAnalysisResponse(
        reasoning=str(prediction.reasoning),
        risk_score=parsed_score,
        exposure_flags=parsed_flags,
        backend_used=backend_identifier,
        execution_time_ms=round(elapsed_time_ms, 2),
    )


@app.get("/metrics")
async def metrics():
    return JSONResponse(content=generate_latest().decode("utf-8"), media_type="text/plain")


@app.get("/healthz")
async def health():
    if engine_manager.program is None:
        raise HTTPException(status_code=503, detail="DSPy Engine Uninitialized")
    return {"status": "healthy", "version": "1.0.0"}
```

---

## 2. Token Budget & Latency Audit Rubric

Optimizing a DSPy pipeline requires accounting for the multi-stage token overhead generated by intermediate reasoning, few-shot demonstration selection, dynamic assertion retries, and compilation routines like MIPROv2.

### Token & Cost Accounting Matrix

| Pipeline Stage | Prompt Tokens (Avg) | Completion Tokens (Avg) | Invocations per User Request | Multiplier Drivers | Optimization Control |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Vanilla CoT Baseline** | 450 | 250 | 1.0x | User Context Length | Basic Truncation / Compression |
| **Compiled Pipeline (BootstrapFewShot)** | 1,850 | 320 | 1.0x | Number of injected Demos ($k=4$) | Strict demo pruning; set `max_labeled_demos=2` |
| **MIPROv2 Auto-Prompted** | 1,400 | 280 | 1.0x | Extended system instructions | Compress prefix instructions with LLMLingua |
| **Assertion Failure Retries** | 2,400 | 350 | Up to 3.0x | Retry loops via `dspy.Assert` | Switch assertions to non-backtracking `dspy.Suggest` |
| **Multi-Stage RAG (Retrieve -> Read)** | 3,800 | 600 | 2.0x (Query Gen + Synthesis) | Top-$k$ chunks passed to Context | Reranking via cross-encoder; reduce chunk $k$ from 8 to 3 |

### Cost Allocation Formulas

1. **Inference Cost Per Single Execution ($C_{\text{infer}}$):**
   $$C_{\text{infer}} = (T_{\text{prompt}} \times P_{\text{input}}) + (T_{\text{comp}} \times P_{\text{output}})$$
   *Where $P_{\text{input}}$ and $P_{\text{output}}$ are dollar rates per token.*

2. **Assertion Retry Tax Escalation ($C_{\text{retry}}$):**
   $$C_{\text{retry}} = C_{\text{base}} + \sum_{i=1}^{N_{\text{retries}}} \left( (T_{\text{base\_prompt}} + i \cdot T_{\text{feedback}}) \times P_{\text{input}} + T_{\text{comp\_retry}} \times P_{\text{output}} \right)$$
   *An unchecked assertion backtracking limit (`max_backtracks=3`) incurs up to 4.2× cost escalation compared to a single-pass failure.*

3. **Compilation Overhead Calculation (MIPROv2 Budget Target):**
   $$T_{\text{compilation\_budget}} = M_{\text{candidates}} \times N_{\text{eval\_set}} \times S_{\text{stages}} \times (T_{\text{in}} + T_{\text{out}})$$
   *Example: 20 prompt candidates $\times$ 150 evaluation samples $\times$ 2 pipeline stages $\times$ 2,000 avg tokens = 12,000,000 tokens during offline compilation.*

### Prefix Caching Optimization Protocol (vLLM & OpenAI)

DSPy injects static few-shot demonstrations and dynamically generated system instructions. If the demonstration ordering changes between requests, your prefix cache drops to 0% hit rate, causing time-to-first-token (TTFT) degradation.

```
WRONG (Breaks Cache):
[System Instructions] -> [Dynamic Query-Specific Demo A] -> [Dynamic Query-Specific Demo B] -> [User Query]

CORRECT (Optimizes Prefix Cache):
[Static System Instructions] -> [Fixed Demonstrations 1..K] -> [Variable User Context] -> [Target Query]
```

#### Cache Optimization Checklist
1. **Disable runtime demonstration shuffling**: Ensure few-shot demonstration selectors are sorted deterministically by static identifier:
   ```python
   # Enforce deterministic order in compiled teleprompter programs
   compiled_program.candidate_programs[0].demos.sort(key=lambda x: str(x.inputs))
   ```
2. **Align Token Boundaries on 16/64 Byte Blocks**: For local vLLM instances using PagedAttention, ensure the system prompt + demo block length aligns with chunk boundaries (`block_size=16` or `block_size=32`).
3. **OpenAI Automatic Cache Anchoring**: Ensure the shared prefix exceeds 1,024 tokens. If your compiled prompt is 950 tokens, pad the static instruction text with enterprise policy guidelines to push it past 1,024 tokens, activating OpenAI's 50% discount on cached inputs.

---

## 3. Model & Prompt Drift Detection Checklists

DSPy programs abstract away raw prompt strings, making them vulnerable to silent failures: signature hallucination drift, semantic degradation, and schema misalignment. Run these audit protocols continuously.

```
                                 DRIFT AUDIT TIMELINE
 [Continuous Metric Stream]    [Every 24 Hours]           [Weekly Optimization]
 ──────────────────────────    ────────────────           ─────────────────────
   Assertion Failure Spikes  →   Validate Signature   →     Run Candidate Evaluator
   Latency Divergence Check      Adherence Matrices         Trigger MIPROv2 Re-Compile
```

### Pre-Flight Deployment Checklist

- [ ] **Artifact Serialization Match**: Verify the production environment loads an exact JSON artifact compiled using the matching DSPy package version (prevent `pickle` or schema desync).
- [ ] **Signature Contract Validation**: Confirm that all OutputFields parse properly when mocked with raw markdown text, escaped JSON strings, and trailing tokens.
- [ ] **Assertion Ceiling Enforcement**: Validate that every instance of `dspy.Assert` has an explicitly bounded `max_backtracks <= 2`.
- [ ] **Fallback LM Registration**: Confirm secondary API fallback credentials and network egress paths resolve under isolated simulation.
- [ ] **Zero-Shot Regression Checkpoint**: Run evaluation against a held-out test split of 50 ground-truth examples. The compiled program must outperform the zero-shot uncompiled baseline by at least $15\%$ on target metrics before canary release.

### Real-Time Telemetry & Drift Audit Checklist

- [ ] **Signature Adherence Monitoring**:
  - Alert trigger: Schema parsing failure $> 0.5\%$ over a 15-minute rolling window.
  - Alert trigger: Output fields contain default string dumps or truncated trailing brackets (`]`, `}`).
- [ ] **Assertion & Suggestion Rejection Rate**:
  - Alert trigger: `dspy.Suggest` failure frequency shifts upward by $> 5\%$ against historical baseline.
  - Remediation: Pipeline has entered out-of-distribution (OOD) query space; spin up automated routing to fallback models.
- [ ] **Context Ratio Tracking**:
  - Compute: Ratio of $\frac{T_{\text{prompt}}}{T_{\text{completion}}}$.
  - Alert trigger: Ratio shifts downward by $> 20\%$, signaling that retrieval modules are returning empty contexts or truncating context blocks.
- [ ] **Prediction Entropy / Confidence Drift**:
  - Measure CoT reasoning character length.
  - Alert trigger: CoT average character length drops below 50 characters, indicating the model is bypassing Chain-of-Thought reasoning steps.

### Re-Compilation Trigger Protocol

Re-compilation through MIPROv2 or BootstrapFewShot is resource-intensive. Initiate re-compilation *only* when the following conditions are met:

```python
def should_trigger_recompilation(
    rolling_accuracy_7d: float,
    baseline_accuracy: float,
    assertion_failure_rate_24h: float,
    new_labeled_samples_available: int
) -> bool:
    """
    Evaluates whether an active DSPy program in production should be
    scheduled for offline MIPROv2 re-compilation.
    """
    # Criterion 1: Significant statistical performance degradation
    performance_drop = (baseline_accuracy - rolling_accuracy_7d) >= 0.05
    
    # Criterion 2: Structural failure or hallucination surge
    structural_instability = assertion_failure_rate_24h >= 0.08
    
    # Criterion 3: Sufficient newly vetted ground-truth data available
    sufficient_data = new_labeled_samples_available >= 250
    
    if (performance_drop or structural_instability) and sufficient_data:
        return True
    return False
```

---

## 4. Production Fallback Routing & Circuit Breaker Swipe File

This module implements a dynamic fallback router with an integrated circuit breaker. It manages local inference limits, cascades down to external cloud providers, and enforces back-off periods when assertion retries fail repeatedly.

```python
import enum
import logging
import time
from typing import Any, Callable, Dict, Optional
import dspy

logger = logging.getLogger("DSPyCircuitBreaker")
logger.setLevel(logging.INFO)


class CircuitState(enum.Enum):
    CLOSED = "CLOSED"      # Normal Operation: Primary Engine Active
    OPEN = "OPEN"          # Tripped: Route immediately to Fallback Engine
    HALF_OPEN = "HALF_OPEN"# Testing Primary: Route single probe request


class ProductionCircuitBreakerException(Exception):
    """Raised when both primary and fallback engines are non-functional."""
    pass


class ResilientDSPyRouter(dspy.Module):
    """
    Wraps a compiled DSPy program with circuit-breaker protection,
    graceful degradation across heterogeneous LMs, and assertive fail-safes.
    """
    def __init__(
        self,
        program: dspy.Module,
        primary_lm: dspy.LM,
        secondary_lm: dspy.LM,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 60.0,
    ):
        super().__init__()
        self.program = program
        self.primary_lm = primary_lm
        self.secondary_lm = secondary_lm
        
        # Circuit Breaker Mechanics
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout_seconds
        self.failure_count = 0
        self.state = CircuitState.CLOSED
        self.last_state_change = time.time()

    def _update_state(self):
        now = time.time()
        if self.state == CircuitState.OPEN:
            if (now - self.last_state_change) > self.recovery_timeout:
                logger.warning("Circuit breaker entering HALF_OPEN state. Probing primary engine.")
                self.state = CircuitState.HALF_OPEN
                self.last_state_change = now

    def record_success(self):
        if self.state == CircuitState.HALF_OPEN:
            logger.info("Probe succeeded. Resetting circuit breaker to CLOSED.")
            self.state = CircuitState.CLOSED
            self.failure_count = 0
            self.last_state_change = time.time()

    def record_failure(self):
        self.failure_count += 1
        self.last_state_change = time.time()
        if self.failure_count >= self.failure_threshold:
            logger.error(f"Failure threshold ({self.failure_threshold}) reached. Opening circuit breaker.")
            self.state = CircuitState.OPEN

    def forward(self, **kwargs) -> dspy.Prediction:
        self._update_state()
        
        # Branch 1: Try Primary Engine if CLOSED or HALF_OPEN
        if self.state in (CircuitState.CLOSED, CircuitState.HALF_OPEN):
            try:
                with dspy.settings.context(lm=self.primary_lm):
                    result = self.program(**kwargs)
                    self.record_success()
                    return result
            except Exception as exc:
                logger.error(f"Primary engine failure encountered: {str(exc)}")
                self.record_failure()
                if self.state == CircuitState.HALF_OPEN:
                    self.state = CircuitState.OPEN
                # Fall through to Secondary Engine
        
        # Branch 2: Fallback Engine Route
        logger.warning("Routing request through secondary fallback engine.")
        try:
            with dspy.settings.context(lm=self.secondary_lm):
                result = self.program(**kwargs)
                return result
        except Exception as secondary_exc:
            logger.critical(f"Secondary engine failed as well: {str(secondary_exc)}")
            raise ProductionCircuitBreakerException(
                "Cascading failure: All configured DSPy backends failed to execute."
            ) from secondary_exc
```

### Complete Usage Example: Resilient Multi-Hop Pipeline

```python
# Setup Backends
local_vllm = dspy.LM(
    model="openai/meta-llama/Meta-Llama-3.1-8B-Instruct",
    api_base="http://localhost:8000/v1",
    api_key="EMPTY"
)

fallback_openai = dspy.LM(
    model="openai/gpt-4o-mini",
    api_key="sk-proj-prod-live-tokens"
)

class FactCheckSignature(dspy.Signature):
    claim: str = dspy.InputField()
    verdict: bool = dspy.OutputField()
    supporting_evidence: str = dspy.OutputField()

class PipelineCore(dspy.Module):
    def __init__(self):
        super().__init__()
        self.cot = dspy.ChainOfThought(FactCheckSignature)
    
    def forward(self, claim: str):
        return self.cot(claim=claim)

# Wrap inside Router
raw_pipeline = PipelineCore()
resilient_pipeline = ResilientDSPyRouter(
    program=raw_pipeline,
    primary_lm=local_vllm,
    secondary_lm=fallback_openai,
    failure_threshold=3,
    recovery_timeout_seconds=30.0
)

# Execution safe from infrastructure failures
response = resilient_pipeline(claim="DSPy decouples programmatic structure from model weights.")
print(response.verdict)
```

---

## 5. Root Cause Troubleshooting Runbook

This runbook resolves the five most common fatal errors encountered when running compiled DSPy pipelines under enterprise production workloads.

### Diagnostic & Resolution Matrix

| Problem | Root Cause | Diagnostic Command / Log Signature | Immediate Remediation |
| :--- | :--- | :--- | :--- |
| **1. Assertion Recursion Limit Exceeded** | `dspy.Assert` conditions are mathematically or semantically impossible for the chosen LM to satisfy within `max_backtracks`. | `dspy.primitives.assertions.DSPyAssertionError: Assertion failed ... Backtracking attempts exhausted.` | 1. Replace catastrophic `dspy.Assert` with soft `dspy.Suggest`.<br>2. Expand field descriptions to guide the model on failure.<br>3. Set `max_backtracks=1` to limit retry costs. |
| **2. MIPROv2 Context Explosion** | Optimization injected excessively verbose demonstrations and system instructions, overflowing context limits during production traffic. | `openai.BadRequestError: This model's maximum context length is 8192 tokens. However, your requests resulted in 8940 tokens.` | 1. Load compiled JSON artifact and prune demonstration count.<br>2. Re-compile using strict length constraints:<br>`teleprompter = MIPROv2(max_bootstrapped_demos=2, max_labeled_demos=2)`. |
| **3. Concurrent Thread Context Leakage** | Calling `dspy.settings.configure(lm=...)` globally inside an async route handler overrides the engine for concurrent requests. | Asynchronous traffic cross-talk; User A receives responses generated by User B's contextual configurations. | Stop using `dspy.settings.configure` in request cycles. Use `with dspy.settings.context(lm=req_lm):` context managers explicitly on every thread execution. |
| **4. Pydantic Output Hallucination / Parse Failure** | Typed signature parsing fails because the model outputs markdown blocks, preamble text, or unescaped quotes. | `dspy.primitives.predict.TemplateException: Failed to parse field ... into type <class 'pydantic.main.BaseModel'>` | Set `dspy.OutputField(desc="Raw valid JSON object ONLY. Do not wrap in markdown or backticks.")`<br>Add a fallback adapter inside the prediction mapping layer. |
| **5. vLLM Prefix Cache Thrashing** | Dynamic demonstration ordering destroys KV-cache reuse, causing TTFT spikes from 50ms to 2400ms under load. | vLLM engine log: `Prefix cache hit rate: 0.0%`<br>Sudden P99 latency spikes on identical query lengths. | Enforce deterministic sort ordering on the compiled demonstration list before starting the FastAPI serving container (see code snippet below). |

---

### Production Fix Scripts

#### Fixing Thread Leakage in High-Throughput Scenarios

```python
# BAD: Alters global runtime state across running coroutines
@app.post("/bad-predict")
async def bad_predict(query: str):
    dspy.settings.configure(lm=custom_tenant_lm) # Corrupts other threads
    return compiled_program(query=query)

# GOOD: Scopes configuration exclusively to the current execution thread
@app.post("/good-predict")
async def good_predict(query: str):
    loop = asyncio.get_running_loop()
    def _execute():
        with dspy.settings.context(lm=custom_tenant_lm):
            return compiled_program(query=query)
    return await loop.run_in_executor(None, _execute)
```

#### Enforcing Prefix Cache Stabilization

Run this repair script on the serialized compiled artifact prior to placing it into production object storage:

```python
import json
import sys

def stabilize_compiled_artifact(artifact_path: str, output_path: str):
    """
    Enforces deterministic few-shot demo ordering in compiled DSPy programs
    to maximize vLLM and OpenAI KV-cache hits.
    """
    with open(artifact_path, "r") as f:
        data = json.load(f)

    modified = False
    for key, value in data.items():
        # Check if the dictionary key corresponds to a predictor containing demos
        if isinstance(value, dict) and "demos" in value:
            demos = value["demos"]
            if isinstance(demos, list) and len(demos) > 1:
                # Deterministically sort demos by string representation of inputs
                demos.sort(key=lambda item: json.dumps(item.get("inputs", {}), sort_keys=True))
                value["demos"] = demos
                modified = True

    with open(output_path, "w") as f:
        json.dump(data, f, indent=2, sort_keys=True)
    
    print(f"Prefix cache stabilization applied: {modified}. Artifact written to {output_path}")

if __name__ == "__main__":
    if len(sys.argv) > 2:
        stabilize_compiled_artifact(sys.argv[1], sys.argv[2])
    else:
        print("Usage: python fix_cache.py <input_artifact.json> <stabilized_artifact.json>")
```

---

## 6. High-Concurreny Stress Verification Runbook

Run this diagnostic benchmark prior to opening production ports to ensure your combined DSPy program, FastAPI runtime, and local vLLM instance hold up under concurrent multi-stage execution without deadlocks:

```bash
# 1. Warm up the local vLLM prefix cache
curl -X POST http://localhost:8080/v1/analyze-risk \
  -H "Content-Type: application/json" \
  -d '{
    "context": "Item 1A. Risk Factors. The Company operates in highly competitive markets exposed to international regulatory instability, commodity volatility, and foreign exchange fluctuations.",
    "query": "What are the primary operational risks identified?"
  }'

# 2. Run concurrent stress benchmark using Apache Bench or wrk (50 concurrent connections, 500 requests)
wrk -t4 -c50 -d30s -s - http://localhost:8080/v1/analyze-risk <<EOF
wrk.method = "POST"
wrk.body   = '{"context": "Item 1A. Risk Factors. The Company operates in highly competitive markets exposed to international regulatory instability, commodity volatility, and foreign exchange fluctuations.", "query": "What are the primary operational risks identified?"}'
wrk.headers["Content-Type"] = "application/json"
EOF

# 3. Check assertion failures and cache health during test run
curl -s http://localhost:8080/metrics | grep -E "dspy_assertion_failures_total|dspy_request_latency_seconds_count"
```

If throughput drops below target thresholds during the
