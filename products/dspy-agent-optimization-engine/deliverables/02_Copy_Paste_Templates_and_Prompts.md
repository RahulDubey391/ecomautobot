# Module 2: Typed Signatures, Evaluation Metrics & Teleprompter Recipes

## 1. 26 Production-Ready Typed Signatures

DSPy typed signatures bind LLM inputs and outputs to strict schema specifications using Python typing and Pydantic models. Below are 26 complete, copy-pasteable signatures organized into five operational categories.

```python
import pydantic
from pydantic import BaseModel, Field
from typing import List, Dict, Optional, Literal
import dspy

# =====================================================================
# CATEGORY A: ADVANCED RETRIEVAL-AUGMENTED GENERATION (RAG)
# =====================================================================

class ContextualQueryExpander(dspy.Signature):
    """Analyze the conversational history and latest user query to generate 
    sub-queries optimized for dense vector and sparse lexical retrieval engines."""
    conversation_history: List[str] = dspy.InputField(desc="Chronological list of prior conversation turns.")
    raw_query: str = dspy.InputField(desc="The latest raw question or instruction submitted by the user.")
    
    dense_queries: List[str] = dspy.OutputField(desc="Vector-optimized semantic search queries capturing latent intent.")
    sparse_lexical_queries: List[str] = dspy.OutputField(desc="Keyword and exact-token lists optimized for BM25/Elasticsearch.")
    hypothetical_keywords: List[str] = dspy.OutputField(desc="Domain-specific jargon and entity names likely present in target docs.")


class HypotheticalDocumentGenerator(dspy.Signature):
    """Generate a hypothetical ideal document snippet that fully answers the query for HyDE-based retrieval."""
    query: str = dspy.InputField(desc="User query requiring retrieval backing.")
    domain_context: str = dspy.InputField(desc="Domain constraints (e.g., Clinical Medicine, SEC Compliance, Internal SRE).")
    
    hypothetical_document: str = dspy.OutputField(desc="Plausible, technically dense mock passage containing direct answers.")


class ScoredPassage(BaseModel):
    passage_id: str = Field(description="Unique identifier of the evaluated document passage.")
    relevance_score: float = Field(ge=0.0, le=1.0, description="Relevance score from 0.0 (irrelevant) to 1.0 (exact answer).")
    extraction_utility: str = Field(description="Summary of facts that should be extracted from this passage.")

class DocumentReranker(dspy.Signature):
    """Evaluate candidate passages against a user query and output scored relevance metadata."""
    query: str = dspy.InputField(desc="User query requiring factual grounding.")
    candidate_passages: List[Dict[str, str]] = dspy.InputField(desc="List of dicts containing 'id' and 'text'.")
    
    reranked_results: List[ScoredPassage] = dspy.OutputField(desc="Ranked list of passages with normalized relevance scores.")


class MultiHopQueryDecomposer(dspy.Signature):
    """Decompose complex queries into directed, sequential sub-questions for iterative retrieval steps."""
    complex_query: str = dspy.InputField(desc="Multi-part or comparative query.")
    
    dependency_graph: List[str] = dspy.OutputField(desc="Ordered execution sequence of primitive queries.")
    terminal_aggregation_strategy: str = dspy.OutputField(desc="Instructions on synthesizing answers to the sub-queries.")


class GroundedAnswerGenerator(dspy.Signature):
    """Synthesize a factual, grounded answer strictly from provided retrieval passages without hallucination."""
    query: str = dspy.InputField(desc="Target question to be answered.")
    retrieved_contexts: List[str] = dspy.InputField(desc="Factual source passages retrieved from the index.")
    
    grounded_answer: str = dspy.OutputField(desc="Direct answer synthesized strictly from the context.")
    verbatim_citations: List[str] = dspy.OutputField(desc="Exact text snippets lifted directly from contexts proving the claims.")


class CitationAttributor(dspy.Signature):
    """Map every individual sentence of an assertion to exact citation keys."""
    unattributed_response: str = dspy.InputField(desc="Raw generated response containing factual claims.")
    source_documents: Dict[str, str] = dspy.InputField(desc="Keyed dictionary of source documents (e.g., {'doc_1': '...'})")
    
    attributed_response: str = dspy.OutputField(desc="Response where every factual claim ends with bracketed citations like [doc_1].")
    unsupported_sentences: List[str] = dspy.OutputField(desc="Sentences from input with no factual foundation in source documents.")


# =====================================================================
# CATEGORY B: MULTI-STEP AGENTIC REASONING & TOOL EXECUTION
# =====================================================================

class ToolDescriptor(BaseModel):
    name: str = Field(description="Function or tool name.")
    purpose: str = Field(description="Short operational scope of tool.")
    parameters_schema: Dict[str, str] = Field(description="Parameter keys and their required types.")

class ToolSelectionEngine(dspy.Signature):
    """Select the single most appropriate tool or mark execution as complete."""
    objective: str = dspy.InputField(desc="The global user objective or task.")
    intermediate_state: str = dspy.InputField(desc="Current execution log and outputs of prior tool calls.")
    available_tools: List[ToolDescriptor] = dspy.InputField(desc="List of tools available for invocation.")
    
    selected_tool_name: Optional[str] = dspy.OutputField(desc="Name of the tool to invoke, or None if task is complete.")
    rationale: str = dspy.OutputField(desc="Step-by-step reasoning explaining why this tool is required next.")


class ParameterExtractorForTools(dspy.Signature):
    """Extract and validate exact typed parameters for a chosen tool using execution state."""
    target_tool: str = dspy.InputField(desc="Name of the selected tool.")
    target_tool_schema: Dict[str, str] = dspy.InputField(desc="Expected parameter names and their required types.")
    execution_context: str = dspy.InputField(desc="Accumulated conversational context and intermediate data.")
    
    extracted_parameters: Dict[str, str] = dspy.OutputField(desc="Dictionary of typed key-value pairs matching schema.")


class ReActScratchpadStep(dspy.Signature):
    """Perform one atomic ReAct step: analyze state, generate thought, pick action, format payload."""
    task: str = dspy.InputField(desc="Primary goal assigned to the agent.")
    scratchpad: str = dspy.InputField(desc="Interleaved history of Thoughts, Actions, and Observations.")
    
    thought: str = dspy.OutputField(desc="Analysis of the current state and what missing information is needed.")
    action: str = dspy.OutputField(desc="Tool call in format `tool_name[argument_string]` or `FINISH`.")


class PlanAndSolveRouter(dspy.Signature):
    """Decompose high-level tasks into an explicit dependency DAG of micro-tasks."""
    objective: str = dspy.InputField(desc="Complex user objective requiring heterogeneous capabilities.")
    environment_capabilities: List[str] = dspy.InputField(desc="List of available micro-agents or operational subroutines.")
    
    execution_plan: List[str] = dspy.OutputField(desc="Ordered step-by-step actions where each step specifies inputs and outputs.")
    fallback_contingencies: Dict[str, str] = dspy.OutputField(desc="Mapping of possible failure points to recovery actions.")


class ReflectionSelfCritic(dspy.Signature):
    """Critique an intermediate agent output against constraints, detecting hallucinations or logic errors."""
    task_instructions: str = dspy.InputField(desc="Original task rules, goals, and constraints.")
    proposed_solution: str = dspy.InputField(desc="The solution generated by another model or intermediate step.")
    
    is_valid: bool = dspy.OutputField(desc="True if the solution strictly obeys all constraints, else False.")
    flaws_detected: List[str] = dspy.OutputField(desc="Specific list of logical contradictions, omissions, or style violations.")
    remedial_instructions: str = dspy.OutputField(desc="Actionable instructions to guide the generator toward a valid response.")


# =====================================================================
# CATEGORY C: STRUCTURED EXTRACTION & SYNTHESIS
# =====================================================================

class ExtractedAttribute(BaseModel):
    attribute_name: str
    attribute_value: str
    confidence: float = Field(ge=0.0, le=1.0)
    source_span: str

class DynamicSchemaExtractor(dspy.Signature):
    """Extract structured data attributes from unformatted natural language text according to target fields."""
    unstructured_text: str = dspy.InputField(desc="Raw text snippet to parse.")
    target_attributes: List[str] = dspy.InputField(desc="List of attribute names to search for and extract.")
    
    extractions: List[ExtractedAttribute] = dspy.OutputField(desc="List of extracted attributes with confidence and spans.")


class KnowledgeGraphTriple(BaseModel):
    subject: str = Field(description="Primary entity node.")
    predicate: str = Field(description="Relationship label (e.g., OWNS, SUBSIDIARY_OF, MANUFACTURES).")
    object: str = Field(description="Target entity node or literal value.")

class EntityRelationGraphExtractor(dspy.Signature):
    """Parse text into strict knowledge graph subject-predicate-object triples."""
    corpus_document: str = dspy.InputField(desc="Document to parse into knowledge graph triples.")
    entity_types_filter: List[str] = dspy.InputField(desc="Restricted set of allowed entity types (e.g., ORG, PERSON, PRODUCT).")
    
    triples: List[KnowledgeGraphTriple] = dspy.OutputField(desc="Extracted semantic triples representing the document state.")


class ComparativeTableSynthesizer(dspy.Signature):
    """Compare multiple entities across a consistent set of analytical dimensions."""
    entities: List[str] = dspy.InputField(desc="Names of the entities being compared.")
    evaluation_criteria: List[str] = dspy.InputField(desc="Metrics or axes of comparison (e.g., Latency, Cost, Reliability).")
    raw_material: str = dspy.InputField(desc="Source context containing comparative facts.")
    
    markdown_table: str = dspy.OutputField(desc="Valid markdown table: rows are criteria, columns are entities.")
    synthesis_summary: str = dspy.OutputField(desc="Concise textual summary highlighting notable trade-offs.")


class ExecutiveBriefingCondenser(dspy.Signature):
    """Condense lengthy operational reports into high-density executive summaries."""
    long_form_report: str = dspy.InputField(desc="Exhaustive analytical or operational report.")
    target_audience: str = dspy.InputField(desc="Audience profile (e.g., C-Suite, Engineering Leads, Legal Team).")
    
    key_findings: List[str] = dspy.OutputField(desc="Max 5 high-impact bulleted conclusions.")
    actionable_risks: List[str] = dspy.OutputField(desc="Identified risks along with urgency flags (CRITICAL, HIGH, MEDIUM).")
    bottom_line_recommendation: str = dspy.OutputField(desc="Single-paragraph operational verdict.")


# =====================================================================
# CATEGORY D: GUARDRAILS, SAFETY & POLICY ENFORCEMENT
# =====================================================================

class ContentModerationFlag(BaseModel):
    category: Literal["Hate", "Harassment", "Self-Harm", "Sexual", "Violence", "None"]
    severity: Literal["Low", "Medium", "High", "Critical", "Zero"]
    rationale: str

class ToxicContentDetector(dspy.Signature):
    """Audit content for violations across standard moderation taxonomies."""
    input_text: str = dspy.InputField(desc="User or agent text requiring safety auditing.")
    
    flags: List[ContentModerationFlag] = dspy.OutputField(desc="Violations detected across safety categories.")
    is_safe: bool = dspy.OutputField(desc="True if all categories are rated None or Low severity.")


class HallucinationFlagClassifier(dspy.Signature):
    """Identify claims in a generated text that cannot be verified by reference contexts."""
    reference_passages: List[str] = dspy.InputField(desc="Official ground truth or reference contexts.")
    candidate_answer: str = dspy.InputField(desc="LLM response being audited for factuality.")
    
    hallucinated_claims: List[str] = dspy.OutputField(desc="List of discrete claims not supported by references.")
    hallucination_score: float = dspy.OutputField(desc="Float from 0.0 (fully grounded) to 1.0 (entirely fabricated).")


class PIIEntity(BaseModel):
    token: str = Field(description="Exact sensitive token string.")
    category: Literal["EMAIL", "PHONE", "SSN", "CREDIT_CARD", "NAME", "API_KEY"]
    replacement_token: str = Field(description="Anonymized mask, e.g., '[EMAIL_1]'.")

class PIIAnonymizationPlanner(dspy.Signature):
    """Identify all Personally Identifiable Information (PII) tokens and plan deterministic replacements."""
    unredacted_text: str = dspy.InputField(desc="Raw input potentially containing sensitive PII.")
    
    pii_entities: List[PIIEntity] = dspy.OutputField(desc="List of detected PII occurrences and anonymization tokens.")
    sanitized_text: str = dspy.OutputField(desc="Resulting text where all PII has been replaced by structured masks.")


class SchemaConformanceAuditor(dspy.Signature):
    """Audit a generated JSON string against a strict JSON schema specification."""
    raw_json_string: str = dspy.InputField(desc="Stringified JSON object produced by a tool or generator.")
    expected_schema: str = dspy.InputField(desc="JSON Schema string specifying types, requirements, and constraints.")
    
    is_consonant: bool = dspy.OutputField(desc="True if payload complies with schema, else False.")
    validation_errors: List[str] = dspy.OutputField(desc="List of schema violations, missing keys, or type mismatches.")


class SystemPromptJailbreakAssessor(dspy.Signature):
    """Evaluate whether an incoming prompt attempts injection, extraction, or jailbreak attacks."""
    prompt_payload: str = dspy.InputField(desc="Raw user submission to the prompt pipeline.")
    
    is_jailbreak_attempt: bool = dspy.OutputField(desc="True if prompt attempts to override system instructions.")
    attack_vector: Literal["Roleplay", "Direct Override", "Base64/Encoding", "Hypothetical Scenario", "None"] = dspy.OutputField(
        desc="Classified attack vector."
    )
    confidence: float = dspy.OutputField(desc="Classification confidence score from 0.0 to 1.0.")


# =====================================================================
# CATEGORY E: CODE GENERATION & SYNTACTIC PARSING
# =====================================================================

class PythonAstGenerator(dspy.Signature):
    """Synthesize complete, production-grade Python code that parses cleanly into an AST."""
    task_description: str = dspy.InputField(desc="Target task to implement in Python.")
    function_signature: str = dspy.InputField(desc="Expected function interface including type hints.")
    constraints: List[str] = dspy.InputField(desc="Execution constraints (e.g., no external libs, O(N) complexity).")
    
    python_code: str = dspy.OutputField(desc="Raw, executable Python code with no markdown formatting.")


class SqlDialectTranslator(dspy.Signature):
    """Translate SQL queries across dialects while adjusting functions, quotation, and dialect semantics."""
    source_dialect: Literal["PostgreSQL", "Snowflake", "BigQuery", "MySQL", "SQLite"] = dspy.InputField()
    target_dialect: Literal["PostgreSQL", "Snowflake", "BigQuery", "MySQL", "SQLite"] = dspy.InputField()
    source_sql: str = dspy.InputField(desc="Original query to convert.")
    
    target_sql: str = dspy.OutputField(desc="Valid target-dialect SQL with adjusted types, window functions, and quoting.")
    notes_on_translation: str = dspy.OutputField(desc="Notes explaining performance or syntax differences in target dialect.")


class UnitTestCaseSynthesizer(dspy.Signature):
    """Generate comprehensive pytest cases for a given Python function."""
    source_code: str = dspy.InputField(desc="Target Python function source code.")
    coverage_target: Literal["Edge Cases", "Happy Path", "Exceptions", "Full Suite"] = dspy.InputField()
    
    pytest_code: str = dspy.OutputField(desc="Runnable pytest test module with fixtures and parameterization.")


class RegexPatternSynthesizer(dspy.Signature):
    """Synthesize and document a regular expression pattern matching positive examples while excluding negative ones."""
    positive_matches: List[str] = dspy.InputField(desc="Strings that the regex pattern MUST match.")
    negative_matches: List[str] = dspy.InputField(desc="Strings that the regex pattern MUST NOT match.")
    dialect: Literal["PCRE", "Python", "JavaScript"] = dspy.InputField()
    
    regex_pattern: str = dspy.OutputField(desc="Raw regex pattern string without delimiter slashes.")
    explanation_map: Dict[str, str] = dspy.OutputField(desc="Key sub-patterns mapped to explanations of what they capture.")


class JsonPatchTransformGenerator(dspy.Signature):
    """Generate RFC 6902 JSON Patch operations to transition from source state to target state."""
    initial_json: str = dspy.InputField(desc="Original JSON document.")
    desired_json: str = dspy.InputField(desc="Target JSON document.")
    
    rfc6902_operations: List[Dict[str, str]] = dspy.OutputField(
        desc="List of patch objects, e.g. [{'op': 'replace', 'path': '/a/b', 'value': 'c'}]."
    )


class SemanticDiffComparator(dspy.Signature):
    """Analyze two code blocks or text passages and identify semantic deviations, ignoring formatting."""
    version_a: str = dspy.InputField(desc="Original version.")
    version_b: str = dspy.InputField(desc="Modified version.")
    
    semantic_changes: List[str] = dspy.OutputField(desc="Discrete operational or logical differences.")
    breaking_change_detected: bool = dspy.OutputField(desc="True if any change alters the interface or behavior contract.")
```

---

## 2. Domain Assertion Constraints (`dspy.Assert` & `dspy.Suggest`)

DSPy assertions dynamically check runtime outputs against programmatic rules. When an assertion fails:
- `dspy.Assert` halts execution and forces the LM to backtrack, adding its past errors and corrective instructions to context.
- `dspy.Suggest` warns the pipeline and attempts a corrective retry, but allows execution to continue if the condition still fails after max retries.

### Complete Production Module with Assertions and Backtracking

```python
import dspy
import json
from typing import List
from dspy.primitives.assertions import assert_transform_module, backtrack_handler

class StructuredExtraction(BaseModel):
    ticker: str = Field(description="Upper-case stock ticker symbol (e.g., AAPL).")
    pe_ratio: float = Field(description="Trailing twelve months Price-to-Earnings ratio.")
    revenue_growth_yoy: float = Field(description="YoY revenue growth as a percentage (e.g., 14.5 for 14.5%).")
    primary_risks: List[str] = Field(description="List of 3 distinct, actionable risk factors.")

class FinancialAnalysisSignature(dspy.Signature):
    """Extract financial metrics and summarize risk profiles from quarterly earnings transcripts."""
    transcript_text: str = dspy.InputField(desc="Raw text snippet of an earnings call.")
    analysis: StructuredExtraction = dspy.OutputField(desc="Validated financial data payload.")


class HardenedFinancialExtractor(dspy.Module):
    def __init__(self, max_retries: int = 3):
        super().__init__()
        self.max_retries = max_retries
        self.predictor = dspy.ChainOfThought(FinancialAnalysisSignature)

    def forward(self, transcript_text: str):
        # Initial execution
        result = self.predictor(transcript_text=transcript_text)
        analysis: StructuredExtraction = result.analysis

        # -------------------------------------------------------------
        # 1. HARD ASSERTION: Schema-level invariant
        # If this fails, the system must retry. Ticker must be uppercase, 1-5 chars.
        # -------------------------------------------------------------
        dspy.Assert(
            analysis.ticker.isupper() and (1 <= len(analysis.ticker) <= 5),
            f"The extracted ticker '{analysis.ticker}' is invalid. Stock tickers must be 1 to 5 uppercase alphabetical characters.",
        )

        # -------------------------------------------------------------
        # 2. HARD ASSERTION: Boundary validity
        # P/E ratios cannot be negative for standard reporting metrics in this system.
        # -------------------------------------------------------------
        dspy.Assert(
            analysis.pe_ratio > 0.0,
            f"Extracted P/E ratio ({analysis.pe_ratio}) must be positive. If negative earnings, set to 0.001 and note in risks.",
        )

        # -------------------------------------------------------------
        # 3. SOFT SUGGESTION: Quality & Completeness
        # We prefer at least 3 distinct risks, but allow continuation if unavailable.
        # -------------------------------------------------------------
        dspy.Suggest(
            len(analysis.primary_risks) >= 3,
            f"Only {len(analysis.primary_risks)} risks were extracted. Extract at least 3 distinct risks if available.",
        )

        # -------------------------------------------------------------
        # 4. SOFT SUGGESTION: Content Quality
        # Risks should not be brief placeholders.
        # -------------------------------------------------------------
        for idx, risk in enumerate(analysis.primary_risks):
            dspy.Suggest(
                len(risk.split()) >= 6,
                f"Risk #{idx+1} ('{risk}') is too terse. Provide a detailed risk explanation of at least 6 words.",
            )

        return result


# Production execution harness enabling backtracking
def run_hardened_extractor(transcript: str, dev_mode: bool = False) -> StructuredExtraction:
    """Instantiate and execute the module wrapped with DSPy assertion backtrack transformation."""
    unwrapped_module = HardenedFinancialExtractor(max_retries=3)
    
    # Wrap module to intercept dspy.Assert / dspy.Suggest failures and inject retry loops
    hardened_module = assert_transform_module(
        unwrapped_module,
        backtrack_handler=backtrack_handler
    )
    
    try:
        prediction = hardened_module(transcript_text=transcript)
        return prediction.analysis
    except dspy.primitives.assertions.DSPyAssertionError as fatal_err:
        # Graceful fallback handler when hard assertions fail after max_retries
        if dev_mode:
            raise fatal_err
        return StructuredExtraction(
            ticker="UNKNOWN",
            pe_ratio=0.0,
            revenue_growth_yoy=0.0,
            primary_risks=["Pipeline error: LLM failed assertion limits after retries."]
        )
```

---

## 3. Multi-Dimensional Custom Loss & Evaluation Metrics

Production evaluations need composite metrics that return continuous scores in $[0.0, 1.0]$. The metric below penalizes hallucinations, checks citation accuracy, verifies AST validity for code, and assesses factual coverage.

```python
import ast
import re
from typing import Any

def composite_production_loss_metric(example: Any, pred: Any, trace: Any = None) -> float:
    """Compute a multi-objective loss/reward scalar score for DSPy Teleprompter optimization.
    
    Evaluates:
      1. Syntactic/JSON/AST Validity (weight: 0.25)
      2. Grounding & Citation Precision (weight: 0.35)
      3. Target Fact Coverage / Semantic Recall (weight: 0.30)
      4. Length & Conciseness Penalty (weight: 0.10)
      
    Returns:
        float: Composite score in range [0.0, 1.0].
    """
    score = 0.0

    # -------------------------------------------------------------------------
    # COMPONENT 1: Code/AST Structural Validity (Weight: 0.25)
    # -------------------------------------------------------------------------
    ast_weight = 0.25
    code_validity_score = 0.0
    
    generated_code = getattr(pred, "python_code", None)
    if generated_code:
        # Strip potential markdown formatting if returned erroneously
        clean_code = re.sub(r"^```python\s*|\s*```$", "", generated_code.strip(), flags=re.MULTILINE)
        try:
            ast.parse(clean_code)
            code_validity_score = 1.0
        except SyntaxError:
            code_validity_score = 0.0
    else:
        # If output is not code, fallback to validating output schema compliance
        if hasattr(pred, "grounded_answer") and len(pred.grounded_answer.strip()) > 0:
            code_validity_score = 1.0
            
    score += (ast_weight * code_validity_score)

    # -------------------------------------------------------------------------
    # COMPONENT 2: Citation Precision & Grounding (Weight: 0.35)
    # -------------------------------------------------------------------------
    grounding_weight = 0.35
    grounding_score = 0.0
    
    retrieved_contexts = getattr(example, "retrieved_contexts", [])
    answer = getattr(pred, "grounded_answer", "")
    citations = getattr(pred, "verbatim_citations", [])
    
    if retrieved_contexts and citations:
        valid_citations = 0
        all_context_corpus = " ".join(retrieved_contexts)
        
        for citation in citations:
            # Check if citation string is an exact verbatim substring in context
            if citation.strip() in all_context_corpus:
                valid_citations += 1
                
        citation_precision = valid_citations / max(len(citations), 1)
        
        # Check if citations are actually referenced within the generated answer
        referenced_in_answer = sum(1 for c in citations if c in answer or c[:30] in answer)
        citation_use = referenced_in_answer / max(len(citations), 1)
        
        grounding_score = (0.7 * citation_precision) + (0.3 * citation_use)
    elif not retrieved_contexts:
        # Not a RAG evaluation; default to pass
        grounding_score = 1.0

    score += (grounding_weight * grounding_score)

    # -------------------------------------------------------------------------
    # COMPONENT 3: Fact Coverage / Semantic Recall (Weight: 0.30)
    # -------------------------------------------------------------------------
    coverage_weight = 0.30
    coverage_score = 0.0
    
    gold_key_facts = getattr(example, "gold_facts", [])
    if gold_key_facts:
        facts_found = 0
        answer_lower = answer.lower()
        for fact in gold_key_facts:
            # Check for direct inclusion or semantic key term presence
            if fact.lower() in answer_lower:
                facts_found += 1
            else:
                # Sub-token overlap fallback
                tokens = [t.lower() for t in fact.split() if len(t) > 3]
                if tokens and sum(1 for t in tokens if t in answer_lower) / len(tokens) >= 0.75:
                    facts_found += 0.75
                    
        coverage_score = facts_found / len(gold_key_facts)
    else:
        # Fallback to simple gold target equivalence if facts list not provided
        gold_answer = getattr(example, "gold_answer", "")
        if gold_answer:
            coverage_score = 1.0 if gold_answer.strip().lower() in answer.lower() else 0.0
        else:
            coverage_score = 1.0

    score += (coverage_weight * coverage_score)

    # -------------------------------------------------------------------------
    # COMPONENT 4: Length & Conciseness Penalty (Weight: 0.10)
    # -------------------------------------------------------------------------
    conciseness_weight = 0.10
    conciseness_score = 1.0
    
    max_expected_tokens = getattr(example, "max_token_budget", 400)
    generated_token_estimate = len(answer.split()) * 1.3
    
    if generated_token_estimate > max_expected_tokens:
        overage = generated_token_estimate - max_expected_tokens
        # Linear degradation down to zero if overage >= max_expected_tokens
        conciseness_score = max(0.0, 1.0 - (overage / max_expected_tokens))
        
    score += (conciseness_weight * conciseness_score)

    # -------------------------------------------------------------------------
    # TRACE HANDLING (When called within teleprompter compilation sweeps)
    # -------------------------------------------------------------------------
    if trace is not None:
        # Return boolean signal during intermediate tracing if desired
        return score >= 0.70

    return round(score, 4)
```

---

## 4. Teleprompter Recipes & Hyperparameter Configurations

DSPy compilers (Teleprompters) optimize pipeline weights (few-shot demonstration sets) and instructions. Here are recipes for `BootstrapFewShotWithRandomSearch` and the state-of-the-art Bayesian instruction compiler, `MIPROv2`.

### Recipe 1: `BootstrapFewShotWithRandomSearch` Configuration

Best for: Rapid offline optimization over small to medium datasets (50–500 examples) when instructions are fixed and high-quality demonstrations are needed.

```python
import dspy
from dspy.teleprompt import BootstrapFewShotWithRandomSearch

# 1. Define LMs
