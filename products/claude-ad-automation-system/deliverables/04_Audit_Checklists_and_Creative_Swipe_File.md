# Module 4: Ad Fatigue Diagnostics, Compliance Rubrics & Swipes

Creative fatigue is the single greatest driver of rising Customer Acquisition Costs (CAC) across Meta and Google Ads. When auction algorithms repeatedly serve the same creative hooks to the same audience pockets, First-Time Impression Ratios collapse, frequency spikes, Click-Through Rates (CTR) degrade, and the auction penalizes your bids.

This module provides the complete programmatic infrastructure to audit, diagnose, iterate, and protect your creative engine:
1. **The Systematic Creative Fatigue Diagnostic Engine** (metric matrices, thresholds, and automated remediation prompts).
2. **The Production Meta & Google Policy Compliance Auditor** (a Claude-powered compliance gateway that scans text against platform guidelines and rewrites violations without sacrificing direct-response punch).
3. **The 50-Element Direct-Response Creative Swipe Architecture** (50 modular direct-response frameworks spanning Hooks, Agitations, Mechanisms, Proof, and Offers).
4. **The Creative Auto-Refresh Script** (an end-to-end Python pipeline leveraging Claude to convert fatigue signals into fresh iteration batches).

---

## 1. The Systematic Creative Fatigue Diagnostic Engine

Do not guess whether an ad is fatigued. Creative fatigue leaves specific mathematical footprints across auction metrics before ROAS crashes.

### Creative Fatigue Metric Matrix

| Metric | Target Baseline | Warning Threshold | Critical Fatigue Trigger | Operational Meaning |
| :--- | :--- | :--- | :--- | :--- |
| **First-Time Impression Ratio (FTIR)** | > 75% | 50% - 74% | < 45% | The platform is trapped recycling impressions within the same audience cohort. |
| **Trailing 7-Day Frequency (Account Level)** | 1.0 - 1.4 | 1.5 - 2.2 | > 2.5 | Audience saturation at current budget levels; requires creative or horizontal scale. |
| **Outbound CTR (Link Click)** | > 1.20% | 0.80% - 1.19% | > 25% drop from 14-day baseline | Creative no longer hooks attention or creates sufficient curiosity/intent to click. |
| **Cost Per Unique Outbound Click (CPUOC)** | Account Baseline | +15% to +29% drift | ≥ +30% drift over 5 days | Auction penalty: lower algorithmic relevance requires higher clearing bids. |
| **Conversion Rate (CVR: Click-to-Lead/Purchase)** | Funnel Baseline | -10% to -24% drop | ≥ -25% drop over 7 days | Disconnect growing between fatigued creative messaging and landing page expectations. |
| **Cost Per Acquisition (CPA / CPL)** | Target KPI | +10% to +24% above target | ≥ +25% above target (3-day sustained) | Terminal fatigue: ad is mathematically burning budget. Kill or iterate immediately. |

### Algorithmic Decision Tree

```
[Daily Metric Extraction]
       │
       ▼
Is CPA > Target CPA by ≥ 25% over 3 days?
       ├── NO  ──► Check FTIR & CPUOC
       │             ├── FTIR > 50% & CPUOC Stable ──► STATUS: HEALTHY (Scale 10-15%)
       │             └── FTIR < 50% OR CPUOC +20%   ──► STATUS: EARLY FATIGUE (Prep Iteration Batch)
       │
       └── YES ──► Check Outbound CTR Drift
                     ├── CTR Drop < 15% (CTR Stable, CVR Collapsed)
                     │     └── DIAGNOSIS: Funnel/Offer/Site Issue (Audit Destination Page)
                     │
                     └── CTR Drop ≥ 25% (CTR Collapsed, Frequency > 2.4)
                           └── DIAGNOSIS: Terminal Creative Fatigue
                                 ├── Action 1: Kill original ad ID or reduce spend by 50%
                                 ├── Action 2: Trigger Claude Hook Swap Workflow
                                 └── Action 3: Deploy New Angle Matrix to Broad Audience
```

### Production Prompt: Claude Ad Fatigue Diagnostic Engine

Use this system prompt to process ad set performance data. Paste raw CSV or JSON exports directly into Claude to receive immediate operational directives.

```markdown
SYSTEM:
You are an elite Growth Lead and Media Buyer specializing in Meta Ads Manager and Google Ads auction mechanics. Your objective is to ingest granular creative performance data, evaluate it against strict fatigue diagnostic rubrics, and output precise, prioritized operational commands (Kill, Iterate, Hold, Scale).

You evaluate performance against the following hierarchical rules:
1. Terminal Fatigue: Frequency (7d) > 2.3, Outbound CTR down ≥ 25% vs 14d baseline, CPA up ≥ 25% vs target. Action: KILL & ITERATE.
2. Hook Fatigue: CTR down ≥ 20%, but Conversion Rate (CVR) on site remains stable or high. Action: SWAP HOOK (keep body/landing page).
3. Body/Offer Fatigue: CTR is stable/high, but CVR dropped ≥ 30% and CPA increased. Action: RETARGETING REFRESH or LP PIVOT.
4. Scale Phase: FTIR > 60%, Frequency < 1.8, CPA <= Target, CTR stable. Action: SCALE BUDGET 15% EVERY 48 HOURS.

Format your response strictly as valid markdown with three sections:
1. Executive Summary Table (Ad ID, Status, Primary Root Cause, Direct Action)
2. Granular Creative Diagnostic Analysis (Technical breakdown of each flagged creative)
3. Iteration Directives for Creative Team (Exact hooks, visuals, or copy components to generate next)

USER:
Target Metrics:
- Target CPA: $45.00
- Target Outbound CTR: 1.40%

Here is the 14-day vs 3-day performance export for our top spenders:

Ad_ID: Meta_Static_089
Format: Single Image (Quote Card)
Targeting: Broad US (18-65+)
Spend (Last 3 Days): $3,450
Baseline 14-Day Metrics: Outbound CTR: 1.62% | CPA: $41.20 | Frequency: 1.34 | CVR: 4.8%
Last 3-Day Metrics: Outbound CTR: 0.98% | CPA: $61.80 | Frequency: 2.81 | CVR: 4.6% | FTIR: 38%

Ad_ID: Meta_Video_UGC_014
Format: 9:16 UGC Video (Problem/Solution)
Targeting: Broad US (18-65+)
Spend (Last 3 Days): $5,120
Baseline 14-Day Metrics: Outbound CTR: 1.85% | CPA: $38.50 | Frequency: 1.45 | CVR: 5.2% | Thumbstop Rate (3s): 34%
Last 3-Day Metrics: Outbound CTR: 1.78% | CPA: $54.20 | Frequency: 1.72 | CVR: 2.9% | Thumbstop Rate (3s): 33% | FTIR: 68%

Ad_ID: Meta_Video_UGC_022
Format: 9:16 UGC Video (Founder Story)
Targeting: Broad US (18-65+)
Spend (Last 3 Days): $2,100
Baseline 14-Day Metrics: Outbound CTR: 1.10% | CPA: $44.00 | Frequency: 1.20 | CVR: 3.9% | Thumbstop Rate (3s): 22%
Last 3-Day Metrics: Outbound CTR: 0.72% | CPA: $68.00 | Frequency: 1.95 | CVR: 3.8% | Thumbstop Rate (3s): 14% | FTIR: 51%

Run the systematic fatigue audit and output operational directives now.
```

---

## 2. Automated Meta & Google Compliance Rubrics & Prompts

Ad account bans and rejected ads destroy algorithmic optimization history. Meta and Google enforce strict automated natural language processing (NLP) filters. Claude can act as an automated pre-flight compliance gateway, checking copy against platform policies while maintaining conversion intent.

### Policy Risk Reference Guide

| Policy Area | High-Risk Trigger Words / Patterns | Algorithmic Consequence | Compliant Conversion-Focused Alternative |
| :--- | :--- | :--- | :--- |
| **Personal Attributes (Meta 19.4)** | "Are you tired of being overweight?", "Struggling with debt?", "Do you have diabetes?" | Instant ad rejection; repeated flags trigger ad account suspension. | Focus exclusively on the third person, testimonials, or objective mechanisms: "The metabolic shift helping women over 40 regain energy." |
| **Unrealistic / Time-Bound Claims** | "Lose 20lbs in 14 days", "Make $10,000 this weekend", "Cure your anxiety permanently." | Permanent page restriction; algorithmic shadowbanning of ad domain. | Process-driven language: "The 3-phase nutritional framework engineered for sustainable weight loss without extreme caloric deficits." |
| **Negative Self-Perception** | Before/After split screens, zoomed-in photos of cellulite/wrinkles/belly fat, shaming copy. | Rejection, CPM penalty (5x increase via auction penalty bid multiplier). | Aspiration, lifestyle integration, macro shots of product, conceptual graphics, or timeline progress logs without extreme split contrasts. |
| **Misleading Promises / Guarantees** | "100% Guaranteed results or we pay you $500", "Risk-free miracle breakthrough." | Flagged under Deceptive Practices (Google & Meta). Merchant Center bans. | "Backed by our 60-day satisfaction policy. Try it completely on our terms." |
| **Clickbait / Sensationalism** | "You won't BELIEVE what happened next", "Doctors hate this one simple trick..." | Lower algorithmic relevance score; immediate CPM surcharge; ad throttling. | Value-led intrigue: "Why 84% of traditional routines fail the bioavailability test (and the science behind the fix)." |

### The Production Compliance Guardian System Prompt

This prompt scans raw ad copy, identifies platform policy risks, issues a compliance score, and provides compliant, production-ready rewrites.

```markdown
SYSTEM:
You are an expert Ad Compliance Officer and Direct-Response Copy Chief with dual expertise in Meta Advertising Standards, Google Ads Policies, and high-converting direct-response sales copy.

Your role is to rigorously audit ad copy submissions against platform policies, calculate a Risk Exposure Score, and produce fully compliant, high-converting alternative drafts.

POLICY CHECKLIST TO ENFORCE:
1. Meta Personal Attributes Policy: Disallow copy asserting or implying direct personal attributes (race, religion, age, sexual orientation, disability, medical condition, financial status). "Are you..." or "Do you suffer from..." must be eliminated.
2. Sensational/Misleading Claims: Flag any unverified health, financial, or timeline promises ("cured in 7 days", "guaranteed $5,000/mo"). All claims must be anchored in process, routine, or real customer experiences.
3. Before/After & Body Image Constraints: Disallow negative self-image framing, hyper-fixation on flaws, or unscientific transformations.
4. Google Misleading Content & Clickbait: Eliminate deceptive teasers, hyperbolic claims ("miracle", "secret trick"), and unsupported superlatives ("#1 best in the universe").

AUDIT EXECUTION WORKFLOW:
1. Parse the submitted copy sentence by sentence.
2. Flag every single phrase that risks algorithmic review flags or human moderation rejection.
3. Assign a Risk Score:
   - 0-19: LOW (Safe to run immediately)
   - 20-49: MODERATE (Borderline; runs risk of flagged accounts or dynamic penalty CPMs)
   - 50-100: CRITICAL (Guaranteed rejection or account risk; do NOT submit to Meta/Google)
4. For every flagged element, specify:
   - Exact offending phrase
   - Platform policy section violated
   - Mechanism of violation (why the NLP scraper flags it)
5. Generate three Compliant Direct-Response Alternatives that maintain high click-through velocity:
   - Option A (Aggressive Direct Response): Maximum compliant punch, heavy curiosity, aggressive proof.
   - Option B (Mechanism & Science Angle): Educates on the "why" and process to bypass claims triggers.
   - Option C (Story & First-Person Case Study): Uses compliant third-person storytelling or quote structure.

Output strictly formatted valid Markdown.

USER:
Platform: Meta Ads
Industry: Health & Longevity / Weight Loss Supplement
Target Market: Men and Women 45-65

Raw Copy Submission to Audit:
"Are you struggling with stubborn belly fat that just won't budge no matter how little you eat? 

If you're over 45, your metabolism is broken. Big Pharma wants you to believe it's your fault, but the truth is your body is trapped in starvation mode. 

Doctors don't want you to know about this simple bedtime ritual that dissolves 2 pounds of visceral fat every 48 hours while you sleep. Guaranteed results in 14 days or your money back. 

Stop being ashamed of your body when you look in the mirror. Click below to watch the free video before it gets taken down by corporate censors."
```

---

## 3. The 50-Element Direct-Response Creative Swipe Architecture

To iterate rapidly without starting from scratch, use this modular 50-element taxonomy. Every high-converting ad is an assembly of five sequential components:

$$\text{Winning Ad} = \text{Hook (H)} + \text{Problem Agitation (P)} + \text{Mechanism Reveal (M)} + \text{Social Proof Stack (S)} + \text{CTA Offer (C)}$$

Select one element from each category below to construct dozens of compliant, psychologically sound ad variants.

```
       ┌─────────────────────────────────────────────────────────────┐
       │                HIGH-CONVERTING AD STRUCTURE                 │
       └─────────────────────────────────────────────────────────────┘
                                      │
         ┌──────────────┬─────────────┼──────────────┬─────────────┐
         ▼              ▼             ▼              ▼             ▼
    [01-10] Hooks  [11-20] Agit.  [21-30] Mech.  [31-40] Proof  [41-50] CTAs
    Visual/Audio   Pain & Cost    The Scientific  Validation &  Frictionless
    Interrupt      of Inaction    Differentiator  De-risking    Action Drivers
```

### Category 1: Hook Archetypes (Elements 01–10)

#### 01. The Counter-Intuitive Truth
* **Hook Archetype:** Challenging widely accepted dogma with a contrarian statement.
* **Psychological Trigger:** Cognitive dissonance; stops mindless scrolling.
* **Visual Brief (Meta Video/Static):** Text overlay with high contrast: red highlighter over black background. Creator holding common industry solution and shaking their head.
* **Copy Template:** "Stop doing `[COMMON PRACTICE]`. It’s actually making your `[DESIRED OUTCOME]` 2x harder. Here’s why..."
* **Headline:** "Why `[COMMON PRACTICE]` Fails (The Science)"

#### 02. The Micro-Segment Callout
* **Hook Archetype:** Hyper-specific audience qualification via niche conditions.
* **Psychological Trigger:** Self-identification and extreme relevance.
* **Visual Brief:** Split screen: Left side shows a person looking frustrated at a screen/calendar/scale; Right side shows the specific target identifier in bold text.
* **Copy Template:** "If you are a `[EXACT NICHE ROLE]` who is currently dealing with `[SPECIFIC DAILY PAIN]`, do not scroll past this."
* **Headline:** "Built Strictly for `[TARGET NICHE]`"

#### 03. The Direct Confession / Vulnerability Lead
* **Hook Archetype:** First-person insider revelation.
* **Psychological Trigger:** Authenticity, breaking the commercial barrier.
* **Visual Brief:** Handheld front-facing iPhone video, no studio lighting, casual clothing, natural background (car, kitchen, home office).
* **Copy Template:** "I spent `[TIME / CAPITAL AMOUNT]` testing every `[INDUSTRY SOLUTION]` on the market. Only one actually moved the needle without `[COMMON HEADACHE]`."
* **Headline:** "What Nobody Tells You About `[TOPIC]`"

#### 04. The Physical Demonstration of Failure
* **Hook Archetype:** Visual proof of conventional options breaking or underperforming.
* **Psychological Trigger:** Visceral demonstration over verbal assertion.
* **Visual Brief:** Macro side-by-side test showing Product A breaking, dissolving improperly, or failing under stress versus the client's product succeeding effortlessly.
* **Copy Template:** "Watch what happens when you put `[CONVENTIONAL SOLUTION]` under `[TEST CONDITION]`. Shocking, right?"
* **Headline:** "The `[EXPERIMENT]` Test Revealed"

#### 05. The Institutional Warning / Exposing the Industry
* **Hook Archetype:** Insider peeling back the curtain on hidden industry tactics.
* **Psychological Trigger:** Us vs. Them tribalism; protective curiosity.
* **Visual Brief:** Green screen background displaying a redacted industry invoice, patent document, or research report.
* **Copy Template:** "Most `[INDUSTRY PLAYERS]` rely on you not knowing the difference between `[SUBSTANCE A]` and `[SUBSTANCE B]`."
* **Headline:** "The Hidden Cost of `[STANDARD OPTION]`"

#### 06. The "Stop Scrolling If" Threshold Hook
* **Hook Archetype:** Hard exclusion criteria.
* **Psychological Trigger:** Fear of missing out paired with reverse psychology.
* **Visual Brief:** Talent raises their hand directly toward the lens, stopping the viewer physically, accompanied by a dynamic stop-sign sound effect.
* **Copy Template:** "Stop scrolling if you haven't fixed your `[CRITICAL METRIC/PROBLEM]` for Q3 yet."
* **Headline:** "Read This Before You Spend Another Dollar on `[CATEGORY]`"

#### 07. The Timeline Acceleration Hook
* **Hook Archetype:** Speed and velocity comparison.
* **Psychological Trigger:** Urgency and desire for efficiency.
* **Visual Brief:** Stopwatch graphic or side-by-side calendar comparison: Month 1 vs Month 12.
* **Copy Template:** "What took our team 6 months to build can now be deployed in your system in under 45 minutes."
* **Headline:** "Cut Your `[PROCESS]` Time by 80%"

#### 08. The Negative Metric Question
* **Hook Archetype:** Highlighting an unnoticed performance leak.
* **Psychological Trigger:** Loss aversion (people will fight harder to avoid loss than gain benefits).
* **Visual Brief:** Screen recording showing a dashboard with red negative trendlines or falling charts.
* **Copy Template:** "How much `[RESOURCE: REVENUE/TIME/HEALTH]` is your current `[INEFFICIENT PROCESS]` quietly costing you every week?"
* **Headline:** "The Hidden Drain on Your `[KEY ASSET]`"

#### 09. The Direct Objection Confrontation
* **Hook Archetype:** Addressing the single biggest customer skepticism upfront.
* **Psychological Trigger:** Radical transparency dismantles sales resistance.
* **Visual Brief:** Screenshot of a negative customer comment or cynical question placed directly in the center of the frame.
* **Copy Template:** "'`[INSERT SKEPTICAL OBJECTION]`' We get this comment daily. Here is our direct response and the raw data behind it."
* **Headline:** "Is It Actually Worth The Money?"

#### 10. The Algorithmic Pattern Interrupt
* **Hook Archetype:** Completely unexpected visual or auditory context break.
* **Psychological Trigger:** Novelty response; forces focus.
* **Visual Brief:** Dropping an object unexpectedly, a completely silent first 2 seconds, or an upside-down orientation that flips right-side up.
* **Copy Template:** "Forget everything you have been told about optimizing `[GOAL]`. Here is the actual math."
* **Headline:** "This Changes Everything About `[TOPIC]`"

---

### Category 2: Problem Agitations (Elements 11–20)

* **11. The Treadmill Effect:** "You keep working longer hours, but the net revenue line stays entirely flat because your operational leverage is zero."
* **12. The Band-Aid Tax:** "Every software patch, freelance hire, and temporary fix you deploy is just compounding your tech debt."
* **13. The Opportunity Cost Bleed:** "While you spend 4 hours a day manually managing `[TASK]`, your primary competitor is automating distribution and eating your market share."
* **14. The Silent Degradation:** "You don't notice the gradual decline until one day your margins are down 40% and your cost per acquisition has doubled."
* **15. The Expert Confusion Trap:** "One guru says run Broad, another says hyper-target lookalikes, and your agency just keeps burning budget while blaming the algorithm."
* **16. The Burnout Horizon:** "You started this business for freedom, but now you have created an unyielding 80-hour-a-week operational prison."
* **17. The Compounding Inefficiency:** "A 5% breakdown at the hook level results in a 40% drop in downstream sales page conversions."
* **18. The False Hope Cycle:** "You test a new agency, see an initial spike for 4 days, and then watch the performance decay right back to baseline."
* **19. The Invisible Bottleneck:** "Your landing page isn't the problem. Your offer isn't the problem. The breakdown is happening in the first 3 seconds of attention capture."
* **20. The Scalability Wall:** "Manual input cannot solve an exponential volume problem. Without systematic creative automation, you cannot scale past `[TARGET REVENUE]`."

---

### Category 3: Mechanism Reveals (Elements 21–30)

* **21. The Proprietary Engine:** "The Tri-Vector Creative Matrix: Deconstructing ads into dynamic modules (Hook, Retention Engine, and Conversion Offer) that adapt independently."
* **22. The Biological Root-Cause:** "Targeting the cellular bioavailability bottleneck rather than flooding the stomach with unabsorbable synthetic compounds."
* **23. The Algorithmic Inversion:** "Feeding the Meta auction high-retention structural variants to force the algorithm to assign lower ad bids."
* **24. The Closed-Loop Feedback Architecture:** "A real-time API connection between post-purchase data and prompt generation, engineering creative out of verified customer purchases."
* **25. The Frictionless Framework:** "Stripping away 7 unnecessary conversion steps down to a single-click identity verification workflow."
* **26. The 80/20 Efficiency Lever:** "Isolating the single operational variable responsible for 80% of downstream conversion friction."
* **27. The Predictive Latency Layer:** "Auditing metrics on a 72-hour moving average instead of waiting for attribution windows to close."
* **28. The Modular Creative Assembly Line:** "Producing 32 distinct angle iterations from a single source video script using structured semantic permutations."
* **29. The Micro-Commitment Pathway:** "Converting prospects through low-friction micro-decisions rather than forcing high-friction immediate commitments."
* **30. The Self-Correcting Funnel:** "Dynamic parameter routing that detects decaying engagement and automatically shifts traffic to alternative creative routes."

---

### Category 4: Social Proof Stacks (Elements 31–40)

* **31. The Raw Metric Screenshot Stack:** "No curated testimonials—just raw, unedited screenshots of client analytics dashboards showing 3.4x ROAS over 90 days."
* **32. The Enterprise Case Cohort:** "How 42 enterprise brands across 12 verticals implemented this exact system to deploy 500+ compliant variations monthly."
* **33. The Skeptic Turned Advocate:** "'I was convinced this was another overhyped tool. 14 days later, our blended CAC dropped from $84 to $39.' — Sarah L., Head of Acquisition."
* **34. The High-Volume Stress Test:** "Tested across $14,000,000 in tracked ad spend over the last 180 days with zero policy rejections or account shutdowns."
* **35. The Industry Veteran Endorsement:** "Recommended by 3 of the top performance media buyers handling eight-figure direct-to-consumer budgets."
* **36. The Unsolicited Community Consensus:** "Pasting 8 unprompted Slack and Discord messages from real community members showing their live campaign results."
* **37. The Scientific Validation Study:** "Subjected to third-party split testing against traditional agency manual workflows across 1,200 unique ad sets."
* **38. The Before/After Unit Economics:** "Before: $112 CPA, 1.1x ROAS, 10 days to launch a creative. After: $41 CPA, 3.2x ROAS, 20 minutes to launch."
* **39. The Retention Proof Metric:** "94% of media buyers who deploy this automated workflow continue using it across their entire client portfolio past 12 months."
* **40. The High-Stakes Turnaround:** "How a brand facing account shutdown scaled spend from $500/day to $10,000/day in 6 weeks while maintaining profitability."

---

### Category 5: Frictionless CTAs & Closers (Elements 41–50)

* **41. The Zero-Friction Test Drive:** "Click below to copy the complete workflow directly into your workspace. Deploy your first batch in under 15 minutes."
* **42. The Direct Resource Download:** "Tap 'Learn More' to download the 50-Element Swipe File and the Python Compliance Script instantly. No sales calls."
* **43. The Cost of Inaction Close:** "You can spend another 3 weeks manually writing copy that gets flagged by Meta, or you can automate compliant generation today. Tap below."
* **44. The De-risked Satisfaction Guarantee:** "Try the full system for 30 days. If it doesn't reduce your creative production time by at least 70%, request a complete refund."
* **45. The Limited Operational Cohort:** "We limit each onboarded cohort to ensure private infrastructure bandwidth. Reserve your seat before access closes for Q3."
* **46. The Low-Ticket Impulse Bridge:** "Get the complete master system today for less than the cost of a single freelancer writing one bad ad script."
* **47. The Direct Action Directives:** "1. Click the link below. 2. Paste your offer parameters. 3. Watch Claude spit out 20 compliant ad variations in 60 seconds."
* **48. The Strategic Crossroad:** "You have two choices: Continue paying rising acquisition costs on fatigued ads, or install a systematic creative pipeline right now."
* **49. The Instant Access Unlock:** "Unlock instant access to the prompt repositories, compliance auditors, and swipe databases immediately upon checkout."
* **50. The Straightforward Invitation:** "If you are ready to scale your media buying with automated workflows, tap 'Get Started' and let's build."

---

## 4. Automated Creative Refresh API Orchestrator

The following complete Python script connects directly to the Anthropic API. It monitors ad performance metrics, flags ads experiencing creative fatigue based on defined mathematical thresholds, and prompts Claude 3.5 Sonnet to automatically generate a replacement iteration batch targeting the exact failure point.

### Prerequisites

```bash
pip install anthropic pandas
```

### Production Script: `creative_refresh_orchestrator.py`

```python
import os
import json
from typing import Dict, List, Any
import anthropic

# Configure Anthropic Client
client = anthropic.Anthropic(
    api_key=os.environ.get("ANTHROPIC_API_KEY", "your-api-key-here")
)

# Operational Fatigue Thresholds
THRESHOLDS = {
    "max_frequency_7d": 2.2,
    "min_ftir": 0.45,             # First-Time Impression Ratio
    "max_ctr_drop_pct": 20.0,      # Drop relative to baseline
    "max_cpa_increase_pct": 25.0,  # Increase relative to baseline
}

SYSTEM_PROMPT = """You are an elite Direct-Response Copy Chief and Creative Strategist.
Your job is to read ad fatigue diagnostic reports and produce exact, high-performing replacement copy variations.
Focus on solving the specific point of failure (Hook Fatigue, Mechanism Confusion, Offer Friction).
Ensure 100% compliance with Meta and Google advertising standards:
- NO direct personal attributes or 'Are you...' formulations
- NO unrealistic timeframes or unsupported superlatives
- Heavy focus on mechanisms, clear value propositions, curiosity-driven hooks, and concrete benefits.

Always output strictly valid JSON matching the requested schema. Do not include markdown code block formatting in your output."""


def evaluate_ad_fatigue(ad_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Evaluates an ad against statistical fatigue thresholds.
    Returns a diagnostic report dictionary.
    """
    baseline = ad_data["baseline_14d"]
    recent = ad_data["recent_3d"]
    
    ctr_drop = ((baseline["ctr"] - recent["ctr"]) / baseline["ctr"]) * 100
    cpa_increase = ((recent["cpa"] - baseline["cpa"]) / baseline["cpa"]) * 100
    frequency = recent["frequency"]
    ftir = recent["ftir"]
    
    is_fatigued = False
    fatigue_type = "NONE"
    reasons = []
    
    if cpa_increase >= THRESHOLDS["max_cpa_increase_pct"]:
        if ctr_drop >= THRESHOLDS["max_ctr_drop_pct"] and frequency >= THRESHOLDS["max_frequency_7d"]:
            is_fatigued = True
            fatigue_type = "TERMINAL_CREATIVE_FATIGUE"
            reasons.append(f"CTR dropped {ctr_drop:.1f}% and Frequency reached {frequency}")
        elif ctr_drop >= THRESHOLDS["max_ctr_drop_pct"]:
            is_fatigued = True
            fatigue_type = "HOOK_FATIGUE"
            reasons.append(f"CTR dropped {ctr_drop:.1f}%, but frequency is controlled")
        else:
            is_fatigued = True
            fatigue_type = "BODY_OFFER_FATIGUE"
            reasons.append(f"CPA up {cpa_increase:.1f}% despite stable click volume")
            
    if ftir < THRESHOLDS["min_ftir"]:
        reasons.append(f"FTIR critically low ({ftir * 100:.1f}%) - audience saturated")
        if not is_fatigued and cpa_increase > 15.0:
            is_fatigued = True
            fatigue_type = "AUDIENCE_SATURATION"

    return {
        "ad_id": ad_data["ad_id"],
        "is_fatigued": is_fatigued,
        "fatigue_type": fatigue_type,
        "reasons": reasons,
        "metrics": {
            "ctr_drop_pct": round(ctr_drop, 2),
            "cpa_increase_pct": round(cpa_increase, 2),
            "current_frequency": frequency,
            "current_ftir": ftir
        },
        "original_creative": ad_data["creative"]
    }
