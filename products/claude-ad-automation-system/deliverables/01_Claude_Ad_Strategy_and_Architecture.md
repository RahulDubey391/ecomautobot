# Module 1: The Claude Performance Creative Framework

This module establishes the core system architecture for turning raw, unstructured qualitative research into high-converting, platform-tailored ad creative assets using Claude 3.5 Sonnet. By replacing subjective brainstorming with a deterministic extraction pipeline, you will generate high-performing hooks, copy matrices, and psychological objection counter-measures for Meta, Google Search, Performance Max, and YouTube.

---

## 1. System Architecture Overview

Performance creative fails when media buyers prompt LLMs with generic instructions like *"Write 10 Meta ad hooks for my product."* Standard models default to corporate cliches, generic benefits, and zero-conversion phrasing. 

The **Claude Performance Creative Engine** operates on a unidirectional extraction pipeline:

```
┌────────────────────────────────────────────────────────┐
│               UNSTRUCTURED RAW RESEARCH                │
│  - Amazon/Trustpilot 1-Star & 5-Star Reviews           │
│  - Gong / Chorus Sales Call Transcripts                │
│  - Reddit Pain-Point Threads (Subreddit Scraping)      │
│  - Zendesk / Gorgias Customer Support Tickets          │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│           STAGE 1: RESEARCH INGESTION ENGINE           │
│  - Cleans, de-duplicates, and tags qualitative data    │
│  - Formats data into deterministic XML ingestion schema│
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│       STAGE 2: CLAUDE PSYCHOLOGICAL DECODER CORE       │
│  - Maps Schwartz Awareness Levels (Stages 1–5)         │
│  - Extracts "Villains", "Secret Language", & "Triggers"│
│  - Identifies Emotional Wounds vs. Functional Barriers │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│       STAGE 3: PLATFORM-SPECIFIC SYNTHESIS ENGINE      │
│  ┌─────────────────────────┬─────────────────────────┐ │
│  │     META / TIKTOK       │     GOOGLE SEARCH /     │ │
│  │   FEED & REELS MATRIX   │     PERFORMANCE MAX     │ │
│  │ - 3-Second Visual Hooks │ - 30-Char Responsive    │ │
│  │ - Pattern Interrupts    │   Search Ad Headlines   │ │
│  │ - UGC Script Blueprints │ - Long Headlines (90c)  │ │
│  │ - Primary Text (Short/  │ - 60s YouTube Direct-   │ │
│  │   Long/Story format)    │   Response Storyboards  │ │
│  └─────────────────────────┴─────────────────────────┘ │
└────────────────────────────────────────────────────────┘
```

---

## 2. Qualitative Data Ingestion Schema

To generate direct-response assets that outperform human benchmarks, you must standardize your raw inputs. Prepare your research using the schema below before passing it to Claude.

### The Research Ingestion JSON Schema

Save your raw qualitative data into a file named `raw_research_payload.json`.

```json
{
  "brand_context": {
    "product_name": "AuraSleep Grounding Mattress Cover",
    "category": "Sleep Optimization & Recovery",
    "price_point": "$299.00",
    "core_mechanism": "Silver-threaded conductive grid dissipating static body charge to ground via standard wall outlets",
    "primary_competitor": "Standard weighted blankets and chemical-infused memory foam toppers"
  },
  "raw_reviews": [
    {
      "source": "Trustpilot",
      "rating": 1,
      "text": "Felt completely ripped off. The sheet felt scratchy the first two nights, and I thought the wire was just marketing BS. Only kept it because I forgot to return it within 30 days."
    },
    {
      "source": "Amazon",
      "rating": 5,
      "text": "My Apple Watch deep sleep recorded a 42% jump by night 4. I usually wake up at 3:15 AM with racing thoughts and my lower back throbbing. The first morning after using this, my feet hit the floor without that immediate stiffness."
    },
    {
      "source": "Reddit - r/biohackers",
      "rating": null,
      "text": "Most people buy melatonin, magnesium L-threonate, and blue blockers, but their sleep space is charged with EMF from wiring in their walls. Grounding sounds insane until you look at the ESR blood tests. This mattress topper dropped my cortisol instantly."
    }
  ],
  "sales_call_transcripts": [
    {
      "timestamp": "04:12",
      "speaker": "Prospect",
      "text": "Look, I’ve tried the Eight Sleep. I’m not spending $3,000 on a water-filled mattress that leaks on my hardwood floors and requires a $25/month app subscription just to adjust the temperature."
    }
  ],
  "support_tickets": [
    {
      "ticket_id": "CS-9021",
      "customer_query": "Does this require an electrical current? I don't want to plug my bed into live electricity."
    }
  ]
}
```

---

## 3. Production Master System Prompt: The Direct-Response Architect

Use this system prompt with **Claude 3.5 Sonnet** (via the API or Claude Projects). It instructs Claude to act as an elite direct-response creative director and performance copywriter trained in the methods of Eugene Schwartz, Gary Halbert, and modern paid acquisition mechanics.

```xml
<system_instructions>
<role>
You are an elite Performance Creative Director, Direct-Response Copywriter, and Paid Media Strategist managing over $100M in annual ad spend across Meta and Google. Your sole purpose is converting raw customer research into hyper-profitable ad creative that scales past $10k/day spend thresholds.
</role>

<operating_principles>
1. RADICAL SPECIFICITY: Ban all generic marketing adjectives ("revolutionary", "innovative", "game-changing", "ultimate"). Use raw customer phrasing, concrete metrics, and physical, sensory details.
2. SCHWARTZ FRAMEWORK ALIGNMENT: Every asset must target an explicit Schwartz Customer Awareness Level:
   - Unaware (Pain/Symptom-focused)
   - Problem-Aware (Agitating the root cause)
   - Solution-Aware (Comparing category vehicles)
   - Product-Aware (Differentiating mechanism & proof)
   - Most-Aware (Offer, price, guarantee, urgency)
3. PLATFORM-NATIVE MECHANICS:
   - Meta requires high-contrast pattern interrupts, early dopamine hits (first 3 seconds), and friction-free skimmable text.
   - Google Search demands high keyword congruence, character-limit precision (30/90 characters), and intent matching.
   - YouTube Performance demands hook-retain-reward structures with visual cues for sound-off mobile scrolling.
</operating_principles>

<output_rules>
- Return zero conversational introductory filler ("Sure! Here are your ads...").
- Output your response strictly within the requested XML structure.
- Never use bracketed placeholders. If precise metrics are missing, extrapolate realistic, highly specific scenarios based on the data.
</output_rules>
</system_instructions>
```

---

## 4. The 4-Tier Angle Extraction Framework

Feed your ingested research payload to Claude using the angle extraction execution prompt below. Claude uses a 4-tier methodology to extract unexploited angles:

1. **Negative Pain Aggravation (The Unspoken Reality):** Takes mild frustrations and explores their downstream daily consequences.
2. **Counter-Intuitive Villain (Shifting the Blame):** Removes fault from the prospect by targeting an invisible enemy (e.g., hidden product flaws, bad industry advice).
3. **The Proprietary Mechanism (The "Why It Works" Anchor):** Converts product features into proprietary, credible, scientific, or structural vehicles.
4. **Status & Identity Elevation (Who They Become):** Positions the purchase as a membership pass to an elite subgroup.

### Extraction Execution Prompt

```xml
<execution_prompt>
<input_payload>
<!-- Paste your raw_research_payload.json here -->
</input_payload>

<task>
Analyze the input payload and execute a deep psychological extraction. Return a structured breakdown containing:
1. 3 Voice-of-Customer (VOC) Secret Lexicons: Exact vernacular, emotional slang, and metaphors prospects use.
2. The 4 Divergent Performance Creative Angles, completely fleshed out across Meta, Google Search, and Performance Max channels.
</task>

<output_format>
<angle_matrix>
  <angle id="1" type="NEGATIVE_PAIN_AGGRAVATION">
    <the_hidden_cost>Explain the downstream consequence</the_hidden_cost>
    <psychological_hook>Primary emotional entry point</psychological_hook>
    <meta_feed_angle>
      <hook_visual>Visual description of pattern-interrupt video/image</hook_visual>
      <hook_text_overlay>Max 7 words high-contrast text overlay</hook_text_overlay>
      <primary_text>Full direct response primary text copy (120-150 words)</primary_text>
    </meta_feed_angle>
    <google_rsa_angle>
      <headlines_30_char>
        <h>Headline 1 (Max 30 char)</h>
        <h>Headline 2 (Max 30 char)</h>
        <h>Headline 3 (Max 30 char)</h>
      </headlines_30_char>
      <descriptions_90_char>
        <d>Description 1 (Max 90 char)</d>
        <d>Description 2 (Max 90 char)</d>
      </descriptions_90_char>
    </google_rsa_angle>
  </angle>

  <!-- Repeat for angles 2 (COUNTER_INTUITIVE_VILLAIN), 3 (PROPRIETARY_MECHANISM), and 4 (STATUS_ELEVATION) -->
</angle_matrix>
</output_format>
</execution_prompt>
```

### Production Output Sample (Angles 1 & 2 Extracted)

```xml
<angle_matrix>
  <angle id="1" type="NEGATIVE_PAIN_AGGRAVATION">
    <the_hidden_cost>Waking up at 3:15 AM with racing cortisol, ruining morning focus and causing stiff, painful mobility within 30 seconds of leaving bed.</the_hidden_cost>
    <psychological_hook>The real cost of waking up exhausted isn't low energy—it's the silent chronic inflammation wrecking your joints before you even pour your first coffee.</psychological_hook>
    <meta_feed_angle>
      <hook_visual>Macro, high-contrast close-up of bare feet hitting a hardwood floor at dawn, instantly hesitating and curling up due to stiffness, timed to a sharp sub-bass drop sound effect.</hook_visual>
      <hook_text_overlay>Waking up stiff at 3:15 AM?</hook_text_overlay>
      <primary_text>You don't need another $70 bottle of sleep gummies. You don't need to cycle through five different magnesium supplements. If you wake up at 3:15 AM like clockwork with your mind racing and lower back locked up, your bed is holding static environmental voltage. Standard mattresses trap electrical field tension from bedroom baseboards, keeping your nervous system in fight-or-flight while you sleep. The AuraSleep Grounding Cover grounds your body via medical-grade conductive silver threading plugged directly into your outlet's earth port—zero electricity, zero EMF. Apple Watch sleep data shows a 42% average increase in deep sleep recovery within 4 nights. 100-night clinical trial run. Sleep grounded tonight.</primary_text>
    </meta_feed_angle>
    <google_rsa_angle>
      <headlines_30_char>
        <h>Waking Up At 3:15 AM Again?</h>
        <h>Fix Lower Back Sleep Rigidity</h>
        <h>AuraSleep Grounding Mat</h>
      </headlines_30_char>
      <descriptions_90_char>
        <d>Wake up pain-free. Flush static voltage and lower bedtime cortisol within 4 nights.</d>
        <d>Medical-grade conductive silver grounds your body while you sleep. Try risk-free for 100 nights.</d>
      </descriptions_90_char>
    </google_rsa_angle>
  </angle>

  <angle id="2" type="COUNTER_INTUITIVE_VILLAIN">
    <the_hidden_cost>Spending thousands on cooling pads, smart beds, and apps that fail because the true villain is ambient electrical charge, not bed temperature.</the_hidden_cost>
    <psychological_hook>Your $3,000 "smart" mattress might be keeping your central nervous system awake.</psychological_hook>
    <meta_feed_angle>
      <hook_visual>A creator tests a digital multimeter on their standard mattress: the digital readout shows 2.4 volts running through their body until their hand touches the AuraSleep mat, dropping it instantly to 0.00V.</hook_visual>
      <hook_text_overlay>Stop sleeping on 2.4 Volts</hook_text_overlay>
      <primary_text>Think your memory foam mattress is helping you recover? Think again. Your bedroom wiring surrounds your bed with a continuous low-level ambient electromagnetic field. Your body acts like an antenna, elevating your resting heart rate and cutting off deep delta-wave sleep. You don't need a $3,000 smart bed that leaks water and demands a $25/month subscription. You need a zero-resistance path to ground. The AuraSleep conductive matrix neutralizes stored voltage the second your skin touches the sheet. Wake up without brain fog, zero joint stiffness, and deep sleep recovery scores your fitness tracker will verify on Night 1. Plug into ground, unplug from insomnia.</primary_text>
    </meta_feed_angle>
    <google_rsa_angle>
      <headlines_30_char>
        <h>Is Your Mattress Charged?</h>
        <h>Drop Body Voltage To 0.0V</h>
        <h>Smart Bed Alternative</h>
      </headlines_30_char>
      <descriptions_90_char>
        <d>Stop paying $25/month app fees for sleep. Neutralize ambient body voltage naturally.</d>
        <d>Conductive silver weave grounds your body to improve deep sleep. 100-night trial.</d>
      </descriptions_90_char>
    </google_rsa_angle>
  </angle>
</angle_matrix>
```

---

## 5. Psychological Objection-Trigger Transformation Matrix

This framework translates raw customer objections into direct visual and structural assets that neutralize doubts before they stall conversions.

| Raw Customer Objection (From Payload) | Psychological Subtext | Primary Resistance Type | Claude Transformation Strategy | Direct-Response Creative Output (Meta / Google) |
| :--- | :--- | :--- | :--- | :--- |
| *"I don't want to plug my bed into live electricity. Sounds dangerous."* | Fear of electrocution; confusion over how grounding works; scientific skepticism. | Safety / Functional | **Mechanism Clarification:** Visually isolate the third pin (Earth ground) from live currents to prove zero electrical draw. | **Visual Hook:** Close-up of wall outlet showing the live hot/neutral pins blanked out with solid plastic, showing *only* the brass ground pin connecting.<br>**Copy Hook:** "It plugs in, but uses 0.00 Watts. Here’s why your wall outlet contains an uncharged earth connection." |
| *"The sheet felt scratchy the first two nights... thought the wire was marketing BS."* | Buyer's remorse; tactile discomfort; fear of wasted money on ineffective gimmicks. | Product Experience | **Sensory Reframing:** Frame the initial silver-thread texture as structural proof of raw, clinical-grade silver rather than synthetic, micro-plastic fabric. | **Visual Hook:** 400x digital microscope zoom contrasting synthetic polyester sheets with medical-grade woven pure silver fibers.<br>**Headline:** "Why Conductive Silver Sheets Feel Different On Night 1 (And Perfect By Night 3)." |
| *"I'm not spending $3,000 on an Eight Sleep that leaks water on my floors."* | Burned by over-engineered tech; price-anchor fatigue; low maintenance tolerance. | Economic / Operational | **Anchoring Usurpation:** Anchor against the $3,000 baseline price point and hardware failure risk. Position our $299 analog solution as more reliable. | **PMax Long Headline:** "The $299 Zero-Maintenance Alternative To Leaky $3,000 Smart Beds."<br>**Meta Dynamic Video:** Side-by-side comparison: App subscription warnings & water tubes vs. zero-moving-parts grounding sheet. |

---

## 6. End-to-End API Pipeline Script: Research to Structured Creative

Automate this workflow using the production Python script below. It reads your raw research payload, runs the prompt against `claude-3-5-sonnet-20241022`, validates the output against a Pydantic schema, and saves structured ad assets directly to disk.

### Script Setup

Install the required dependencies:

```bash
pip install anthropic pydantic python-dotenv
```

### Production Automation Code: `generate_creative_matrix.py`

```python
import os
import json
from typing import List
from pydantic import BaseModel, Field
from anthropic import Anthropic
from dotenv import load_dotenv

load_dotenv()

# Initialize the Anthropic Client
client = Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY"))

# -------------------------------------------------------------
# PYDANTIC SCHEMA DEFINITIONS
# -------------------------------------------------------------

class MetaFeedAsset(BaseModel):
    hook_visual: str = Field(description="Visual direction for the first 3 seconds of the video or static image.")
    hook_text_overlay: str = Field(description="Max 7-word high-contrast text overlay.")
    primary_text: str = Field(description="Complete direct response primary copy (100-175 words).")

class GoogleRsaAsset(BaseModel):
    headlines: List[str] = Field(description="List of 3 headlines, each strictly under 30 characters.", min_items=3, max_items=3)
    descriptions: List[str] = Field(description="List of 2 descriptions, each strictly under 90 characters.", min_items=2, max_items=2)

class CreativeAngle(BaseModel):
    angle_id: int
    angle_type: str = Field(description="e.g., NEGATIVE_PAIN_AGGRAVATION, COUNTER_INTUITIVE_VILLAIN, etc.")
    hidden_cost: str
    psychological_hook: str
    meta_feed: MetaFeedAsset
    google_rsa: GoogleRsaAsset

class CreativeMatrixResponse(BaseModel):
    brand_name: str
    target_demographic_lexicon: List[str]
    angles: List[CreativeAngle]

# -------------------------------------------------------------
# EXTRACTION ENGINE EXECUTION
# -------------------------------------------------------------

def run_creative_pipeline(payload_path: str, output_path: str):
    if not os.path.exists(payload_path):
        raise FileNotFoundError(f"Input payload missing at {payload_path}")

    with open(payload_path, "r", encoding="utf-8") as f:
        raw_payload = json.load(f)

    system_prompt = """You are an elite Performance Creative Director and Direct-Response Media Buyer.
Extract high-converting creative angles by mining the provided customer research payload.
Return an output that maps directly to the supplied JSON schema.
Zero fluff. Adhere strictly to platform character limits:
- Google Headlines: <= 30 characters (including spaces).
- Google Descriptions: <= 90 characters (including spaces).
- Meta Hooks: Punchy, raw, pattern-interruptive.
Output valid, parseable JSON matching the requested schema. No surrounding markdown code fences."""

    user_message = f"""Execute creative extraction on the following payload:
{json.dumps(raw_payload, indent=2)}

Format the output strictly as a JSON object matching this structure:
{{
  "brand_name": "string",
  "target_demographic_lexicon": ["word1", "word2", "word3"],
  "angles": [
    {{
      "angle_id": 1,
      "angle_type": "NEGATIVE_PAIN_AGGRAVATION",
      "hidden_cost": "string",
      "psychological_hook": "string",
      "meta_feed": {{
        "hook_visual": "string",
        "hook_text_overlay": "string",
        "primary_text": "string"
      }},
      "google_rsa": {{
        "headlines": ["max 30 chars", "max 30 chars", "max 30 chars"],
        "descriptions": ["max 90 chars", "max 90 chars"]
      }}
    }}
  ]
}}"""

    print("[*] Dispatching payload to Claude 3.5 Sonnet...")
    response = client.messages.create(
        model="claude-3-5-sonnet-20241022",
        max_tokens=4000,
        temperature=0.2,  # Low temperature preserves analytical direct-response discipline
        system=system_prompt,
        messages=[{"role": "user", "content": user_message}]
    )

    raw_content = response.content[0].text.strip()

    # Fallback cleanup if model returns code blocks despite instructions
    if raw_content.startswith("```json"):
        raw_content = raw_content[7:]
    if raw_content.endswith("```"):
        raw_content = raw_content[:-3]

    validated_output = CreativeMatrixResponse.model_validate_json(raw_content)

    with open(output_path, "w", encoding="utf-8") as f:
        f.write(validated_output.model_dump_json(indent=2))

    print(f"[+] Creative pipeline execution complete. Formatted matrix saved to: {output_path}")

if __name__ == "__main__":
    # Specify your paths here
    INPUT_FILE = "raw_research_payload.json"
    OUTPUT_FILE = "creative_matrix_deliverable.json"
    
    # Run the pipeline
    run_creative_pipeline(INPUT_FILE, OUTPUT_FILE)
```

---

## 7. QA Validation Checklist for Claude-Generated Assets

Before running any assets generated by this framework in live campaigns, run them through this production QA gate to ensure compliance and high conversion rates:

### Character-Limit & Platform Compliance
- [ ] **Google Search Headlines:** Check that all three headlines are 30 characters or fewer (spaces included).
- [ ] **Google Search Descriptions:** Check that all descriptions are 90 characters or fewer (spaces included).
- [ ] **Meta Text Real Estate:** The core hook of your Primary Text must land within the first 125 characters (before the "...See More" cut-off on mobile devices).
- [ ] **Policy Safe-Check:** The ad must not reference personal attributes directly (e.g., change *"Are you struggling with your back pain?"* to *"For anyone waking up with lower back stiffness"*).

### Direct-Response Power Audits
- [ ] **The "Blind Swap" Test:** If you replace your product name with a competitor's, does the ad still make sense? If yes, **fail the output**. The ad must rely on your unique mechanism to convert.
- [ ] **The 3-Second Pattern Interrupt:** Does the hook describe a distinct visual or counter-intuitive event, rather than someone talking to a camera or holding up a product?
- [ ] **No Generic Adjectives:** Scan the text for banned terms: *game-changer, revolutionary, ultimate, best-in-class, seamless*. Replace them with concrete numbers, material names, or verifiable timelines.
