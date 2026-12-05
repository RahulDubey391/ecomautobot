---
title: Building an LLM Creative Pipeline: Automating Ad Copy with Claude and Pydantic
published: true
tags: ai, python, automation, saas
---

Most marketing automation scripts fail at a fundamental engineering boundary: platform constraints and qualitative nuance. 

When developers hook an LLM up to an ad account, the default approach is usually a naive zero-shot prompt like `"Write 10 Meta ad headlines for my SaaS."`. The result is unusable corporate fluff. Worse, when generating Google Responsive Search Ads (RSAs), LLMs routinely violate the strict 30-character headline limit, breaking API deployments.

To build a resilient ad automation pipeline, you need a deterministic extraction engine that consumes raw customer feedback, extracts psychological triggers, and outputs strictly validated payloads.

Here is how to design a production-grade creative generation pipeline using Claude 3.5 Sonnet and Python.

---

### 1. Ingest Raw Qualitative Research via XML

LLMs perform significantly better when qualitative customer feedback (such as Zendesk tickets, G2 reviews, or Reddit threads) is isolated from your system instructions. Claude handles XML natively, making it resilient against context leakage.

Structure your input payload by categorizing raw reviews before passing them to the model:

```xml
<customer_research>
  <unfiltered_reviews>
    <review rating="1">
      Setup took 4 hours. Documentation was missing the webhook payload signature verification.
    </review>
    <review rating="5">
      Finally replaced our fragile Zapier webhooks with a single unified queue. Saved our weekend on-call.
    </review>
  </unfiltered_reviews>
  <target_awareness_stage>Problem-Aware</target_awareness_stage>
</customer_research>
```

By passing actual verbatim phrases inside XML tags, you prevent Claude from inventing generic pain points.

---

### 2. Enforce Strict Platform Constraints with Pydantic

Google Ads will reject headlines exceeding 30 characters. Meta feed hooks require pattern interrupts within the first 125 characters. Instead of hoping the LLM respects your prompt, enforce schema constraints programmatically using Anthropic's tool use (structured outputs) with Pydantic.

```python
import os
from anthropic import Anthropic
from pydantic import BaseModel, Field, field_validator

client = Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])

class GoogleRSAHeadline(BaseModel):
    headline: str = Field(description="Direct headline for Google Search ad")

    @field_validator("headline")
    def validate_length(cls, v):
        if len(v) > 30:
            raise ValueError(f"Headline '{v}' exceeds 30 characters ({len(v)})")
        return v

class CreativeMatrix(BaseModel):
    meta_pattern_interrupt: str = Field(description="3-second hook for Meta Reels/Feed")
    google_headlines: list[GoogleRSAHeadline] = Field(max_items=5)
    objection_counter: str = Field(description="Direct refutation of technical friction")

response = client.messages.create(
    model="claude-3-5-sonnet-20241022",
    max_tokens=1024,
    temperature=0.2,
    tools=[{
        "name": "submit_ad_matrix",
        "description": "Save structured ad assets to campaign staging",
        "input_schema": CreativeMatrix.model_json_schema()
    }],
    tool_choice={"type": "tool", "name": "submit_ad_matrix"},
    messages=[
        {
            "role": "user",
            "content": "Extract a high-converting ad matrix from our research data. Target developer pain points."
        }
    ]
)

matrix_data = response.content[0].input
print(matrix_data)
```

Setting `temperature=0.2` and using Pydantic validators ensures your output can be piped directly into the Google Ads API or Meta Marketing API without manual review.

---

### 3. Map Copy to Schwartz Awareness Levels

High-performing creative relies on Eugene Schwartz’s 5 Stages of Awareness: *Unaware, Problem-Aware, Solution-Aware, Product-Aware, and Most Aware*.

A common mistake is generating product-aware copy ("Try our webhook queue tool today") for top-of-funnel programmatic search or cold Meta traffic. Encode awareness level requirements directly into your pipeline instructions:

* **Problem-Aware (Meta Cold):** Hook on the visceral frustration (e.g., *"Still debugging failed webhook payloads at 2 AM?"*).
* **Solution-Aware (Google Search):** Focus on architectural paradigms (e.g., *"Replace Fragile Polling API"* — exactly 28 characters).
* **Product-Aware (Retargeting):** Zero in on technical objections, implementation timelines, and security compliance.

---

### Scaling the Architecture

Once your extraction pipeline is validated, you can wire it to scheduled Cron jobs or webhook listeners on your review aggregator to continuously populate your staging ad groups.

If you want a production-ready blueprint that expands on this architecture, check out **[The Claude Ad Automation System](https://rahuldubey15.gumroad.com/l/claude-ad-automation-system)** ($19).

It includes:
- **45+ creative iteration frameworks** covering Meta, Google Search, Performance Max, and YouTube.
- **Production API scripts** and structured JSON/XML prompt schemas to build programmatic copy pipelines.
- **Copy matrices & objection handlers** mapped across all 5 Schwartz awareness stages to eliminate subjective ad brainstorming.

Whether you are an indie hacker scaling self-serve conversions or an engineer automating marketing workflows for your team, having a deterministic pipeline turns creative generation into reliable software.