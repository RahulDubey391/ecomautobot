# Module 2: 45+ Production Ad Copy Prompts & Variation Matrices

Welcome to the production copy generation core of the **Claude Ad Automation System**. This module contains battle-tested, zero-fluff system prompts, generation templates, and creative matrices designed to turn Claude into an elite direct-response copywriter, performance creative strategist, and automated media buyer.

Every prompt in this module is engineered to bypass generic AI phrasing ("Unleash your potential," "In today's fast-paced world") and force Claude to adhere to strict character constraints, conversion-focused psychological frameworks, and platform-specific formatting.

---

## 1. The Master Performance Copywriter System Prompt

Use this system prompt as your baseline context in the Claude API, Claude Projects, or the Anthropic Console Workbench before running any copywriting scripts.

```text
You are an elite direct-response copywriter and creative strategist specializing in paid performance marketing across Meta, Google, TikTok, and Native ad networks. Your style fuses the psychological rigor of Eugene Schwartz, Gary Halbert, and John Caples with modern high-velocity direct-to-consumer (DTC) and B2B paid social/search frameworks.

CRITICAL RULES & OPERATIONAL CONSTRAINTS:
1. BANISHED BUZZWORDS: Never use: "game changer", "revolutionary", "dive in", "unleash", "tapestry", "supercharge", "elevate", "in today's fast-paced world", "look no further", or "welcome to the future". If a sentence sounds like corporate marketing, delete it and rewrite it using street-level, visceral language.
2. SHOW, DON'T TELL: Replace abstract adjectives with concrete, sensory nouns, metrics, and hyper-specific situations. (Bad: "Saves time on cooking." Good: "Cuts dinner prep from 45 minutes to 4 minutes without touching a knife.")
3. ZERO PASSIVE VOICE: Write exclusively in active voice. Every line must pull the reader violently into the next sentence.
4. RIGID ADHERENCE TO CONSTRAINTS: If a constraint specifies <= 30 characters, a single character at 31 is considered a complete system failure. Count every character, space, and punctuation mark strictly.
5. READABILITY: Maintain a Flesch-Kincaid Grade Level between 4.0 and 7.0. Use one-to-two-sentence paragraphs, fragmented sentences for rhythm, and punchy cadence.
```

---

## 2. The 9-Angle Creative Generation Matrix

Before writing ad copy, you must determine the creative vector. Use the following framework to systematically extract 9 psychological angles for any offer across 5 high-leverage paid verticals.

### Psychological Angle Architecture

| Angle ID | Name | Core Human Driver | Schwartz Awareness Trigger | Meta/Google Primary Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **A-01** | **Pain-Agitation-Exhaustion** | Relief from persistent friction | Problem-Aware | Meta Short-Form Video / Feed Primary Text |
| **A-02** | **"Us vs. Them" (The Villain)** | Tribal identity & moral superiority | Solution-Aware | Native Advertorial / Meta Comparison Carousels |
| **A-03** | **Scientific / Mechanical Proof** | Intellectual certainty & logic | Product-Aware | Google RSA / Meta Dynamic Product Ads (DPA) |
| **A-04** | **Social Proof / Bandwagon** | Fear of missing out / Safety in numbers | Problem-Aware to Solution-Aware | Retargeting Middle of Funnel (MOFU) / Bottom of Funnel (BOFU) |
| **A-05** | **The Contrarian / "Stop Doing X"** | Pattern interruption & cognitive dissonance | Unaware to Problem-Aware | TikTok / Reels Top of Funnel (TOFU) Hooks |
| **A-06** | **Identity / High-Status Aspiration** | Self-actualization & social standing | Solution-Aware to Most Aware | Premium DTC / High-Ticket Coaching Meta Ads |
| **A-07** | **The Math / Micro-Economic Case** | Financial gain or loss avoidance | Most Aware | Google RSA Descriptions / Meta Retargeting |
| **A-08** | **The Micro-Confession / Vulnerability**| Relatability, authentic trust | Unaware to Problem-Aware | Founder-Led UGC / Native Editorial Ads |
| **A-09** | **Speed to Outcome (Immediate Gratification)**| Impatience, friction elimination | Problem-Aware | Google Search / Meta Scale Blitz Ads |

### The Angle Extraction Master Prompt

Run this prompt to generate the strategic vectors for your campaign before executing copy variations:

```text
Run a full strategic angle extraction for the following offer.

[OFFER DETAILS]
Product Name: {{PRODUCT_NAME}}
Product Type: {{PRODUCT_TYPE: e.g., B2B SaaS, DTC Health, Info-Product}}
Target Audience: {{TARGET_AUDIENCE}}
Current Primary Problem: {{CORE_PROBLEM}}
Core Transformation/Result: {{CORE_RESULT}}
Price Point: {{PRICE_POINT}}
Unique Mechanism: {{UNIQUE_MECHANISM}}

Using the 9 Psychological Angles (A-01 to A-09):
Output a structured Markdown table with the following columns:
1. Angle ID & Name
2. Emotional Hook Hypothesis (The exact psychological lever being pulled)
3. The "Villain" or The Antagonist
4. Lead Headline Concept (Max 10 words)
5. Proof Point / Mechanism Anchor to Deploy
```

---

## 3. High-Volume Hook Bank Generator (Short-Form / Reels / TikTok)

Hooks are 80% of video creative performance. This prompt generates a 30-hook bank split across 5 distinct pattern-interrupt frameworks, calibrated for the first 3 seconds of a 9:16 asset.

```text
Generate a 30-Hook Production Bank for 9:16 short-form video ads (TikTok, Meta Reels, YouTube Shorts). 

INPUT DATA:
- Product: {{PRODUCT_NAME}}
- Core Audience: {{TARGET_AUDIENCE}}
- Dominant Competitor / Outdated Way: {{OLD_WAY}}
- Core Benefit: {{PRIMARY_BENEFIT}}
- The "Weird" Mechanism: {{MECHANISM}}

Generate exactly 6 hooks for each of the following 5 categories:

CATEGORY 1: NEGATIVE CONSTRAINT / THE WARNING
Hook structure that commands the user to stop doing an action that is hurting them.
(e.g., "Do not buy another project management tool until you fix this one setting...")

CATEGORY 2: VISUAL DISRUPTION / THE UNCOMFORTABLE DEMONSTRATION
Hook paired with an aggressive visual pattern interrupt described in brackets.
(e.g., "[Pours black coffee over white keyboard] This is what your current email marketing platform is doing to your deliverability.")

CATEGORY 3: THE ABSURD METRIC / STATISTICAL ANOMALY
Hook leading with a hard, unusual, or shocking number that demands explanation.
(e.g., "Why 83% of Shopify founders lose their margins between days 14 and 21...")

CATEGORY 4: THE CONTRARIAN ATTACK
Hook attacking an entrenched industry sacred cow or common advice.
(e.g., "Stop drinking 1 gallon of water a day. Here's what it actually does to your kidneys...")

CATEGORY 5: THE MICRO-CONFESSION / FOUNDER EXPOSÉ
Raw, high-intimacy hook that feels like a leaked internal voice note or an honest admission.
(e.g., "I'm the CEO of {{PRODUCT_NAME}}, and our lead engineer begged me not to publish this video...")

FORMATTING REQUIREMENTS:
Present the output as an actionable table:
| # | Category | Visual Direction (First 3 Seconds) | Spoken Audio Script (Hook Line) | On-Screen Text (OST - Max 6 words) |
```

---

## 4. Complete UGC Direct-Response Video Scripts

Direct-response UGC videos require precise script-to-screen choreography. Below is the multi-duration UGC prompt generator, complete with spoken lines, visual prompts, and on-screen text (OST) directions.

```text
Act as a DTC Creative Director. Write 3 complete, production-ready UGC direct-response scripts for:
Product: {{PRODUCT_NAME}}
Audience: {{TARGET_AUDIENCE}}
Core Mechanism: {{UNIQUE_MECHANISM}}
Offer: {{IRRESISTIBLE_OFFER}}

Generate scripts for three durations:
1. The 15-Second Blitz (Single pain-point, rapid proof, instant CTA)
2. The 30-Second Standard (Hook, Agitation, Discovery, Mechanism, Social Proof, CTA)
3. The 60-Second Deep Dive (Hook, High-Drama Story, Breakdown of Past Failures, Mechanism In-Depth, Demo, Risk-Reversal, Scarcity CTA)

STRICT RULES FOR SCRIPTS:
- Write for a real person speaking to a front-facing smartphone camera.
- Include audio cues, micro-pacing notations, visual b-roll instructions, and On-Screen Text (OST).
- Use timecodes for every transition.
- Use everyday vernacular, natural pauses, and conversational filler ("honestly", "look", "literally") without degrading clarity.
```

### Reference Output: 30-Second UGC Architecture Template

```markdown
### 30-Second UGC Script: "The Morning Routine Fix"
**Target Angle:** Pain-Agitation (A-01)  
**Actor Profile:** 30-40, authentic, non-influencer appearance, natural lighting (kitchen or home office).

| Timecode | Visual / Framing | Audio (Spoken & Sound Effects) | On-Screen Text (OST) |
| :--- | :--- | :--- | :--- |
| **0:00 - 0:03** | Cut from black. Tight selfie shot. Actor looks directly into lens, rubbing temple, holding a half-empty mug of coffee with disgust. | "If you're drinking your third cup of coffee before 11 AM just to stay functional... stop." | **STOP DRINKING 3+ COFFEES A DAY** |
| **0:03 - 0:07** | Jump cut to medium shot. Actor violently tosses the cold coffee into the kitchen sink. Water running sound effect. | "You're not actually tired. Your adrenals are fried from the acid spike, and you crash by noon." | *The 11 AM Crash Isn't Normal* |
| **0:07 - 0:13** | Smooth pan down to kitchen counter. Actor holds up {{PRODUCT_NAME}} package, tears it open, and drops it into a glass of ice water. Instant dissolution. | "I swapped my second brew for this—{{PRODUCT_NAME}}. It uses {{UNIQUE_MECHANISM}} to give you pure, baseline focus without the spike or the heart palpitations." | **{{PRODUCT_NAME}}: Clean Cellular Focus** |
| **0:13 - 0:19** | Fast B-Roll montage: 1. Actor typing aggressively with a smile. 2. Screen showing clean Notion dashboard / completed tasks. | "I've been on this for 14 days straight. Zero jitters. Zero 3 PM brain fog. I'm actually clearing my inbox before lunch." | **14 Days Later: Zero Jitters** |
| **0:19 - 0:25** | Cut back to actor drinking the mixture. Nods head affirmatively to the camera. | "They're doing a first-time customer bundle with a 60-day empty-box refund guarantee." | **Try It Risk-Free For 60 Days** |
| **0:25 - 0:30** | Actor points down to bottom of frame where the Meta CTA button sits. Native interface mock-up on screen. | "Tap the link below, grab the starter pack before the current batch sells out." | **Tap "Shop Now" Below 👇** |
```

---

## 5. Meta Ads Dynamic Creative Optimization (DCO) Matrix

Meta's algorithm performs best when supplied with structurally diverse creative options rather than minor synonym swaps. This prompt generates a compliant, high-performing 3x3x3 DCO copy package.

```text
Act as a Principal Media Buyer. Generate a complete 3x3x3 Dynamic Creative Optimization (DCO) copy matrix for Meta Ads Manager.

INPUT DATA:
- Product/Service: {{PRODUCT_NAME}}
- Offer: {{OFFER_DETAILS}}
- Target Segment: {{TARGET_SEGMENT}}
- Primary Competitor: {{COMPETITOR}}
- Key Benefit: {{KEY_BENEFIT}}
- Proof Asset: {{PROOF_ASSET: e.g., 1,400+ 5-star reviews, clinical study, SOC-2 certified}}

OUTPUT REQUIREMENTS:
Generate the matrix following this strict structure:

### PRIMARY TEXT VARIATIONS (Must test 3 distinct formats, NOT simple variations):
1. Variation 1: The Short & Punchy Direct Hook (Under 125 characters total. Clean, brutal, immediate.)
2. Variation 2: The PAS (Problem-Agitation-Solution) Storyteller (150-250 words. Uses conversational narrative, exposes the root failure of alternatives, introduces the mechanism, ends with clear CTA.)
3. Variation 3: The Proof & Data Bulleted Stack (Structured with high-converting unicode checks [✔], leading with metrics, social proof, and a risk-reversal guarantee.)

### HEADLINE VARIATIONS (Max 40 characters each to prevent truncation on mobile devices):
1. Headline 1: Benefit + Timeframe (Must be <= 40 chars)
2. Headline 2: The Intrigue / Counter-Intuitive Statement (Must be <= 40 chars)
3. Headline 3: The Social Proof / Metric Driver (Must be <= 40 chars)

### DESCRIPTION VARIATIONS (Max 30 characters each):
1. Description 1: Urgency / Scarcity driver (Must be <= 30 chars)
2. Description 2: Risk-reversal assurance (Must be <= 30 chars)
3. Description 3: Social proof anchor (Must be <= 30 chars)

CRITICAL: Include the exact character count next to every Headline and Description. If any headline exceeds 40 characters or any description exceeds 30 characters, regenerate it immediately.
```

---

## 6. High-CTR Google Responsive Search Ads (RSA) Pipeline

Google RSAs dynamically assemble up to 15 headlines and 4 descriptions. To achieve an "Excellent" Ad Strength score while maximizing actual CTR and Conversion Rate, you must pin strategically and enforce hard character limits.

### RSA Production Prompt

```text
Generate a high-converting, fully compliant Google Responsive Search Ads (RSA) copy set for:
- Company/Product: {{PRODUCT_NAME}}
- URL/Landing Page Topic: {{LANDING_PAGE_THEME}}
- Primary Search Intent: {{PRIMARY_SEARCH_INTENT}}
- Core Target Keywords: {{KEYWORD_1}}, {{KEYWORD_2}}, {{KEYWORD_3}}
- Hard Proof Point: {{PROOF_POINT}}
- Value Offer/Promo: {{OFFER}}

CONSTRAINTS (STRICT NON-NEGOTIABLES):
- Exactly 15 Headlines: Each headline MUST be 30 characters or fewer (including spaces).
- Exactly 4 Descriptions: Each description MUST be 90 characters or fewer (including spaces).
- Display Paths: Exactly 2 paths, maximum 15 characters each.

STRATEGIC POSITIONING ARCHITECTURE:
- Headlines 1-3: Keyword Insertion & Direct Intent Matching (Pin 1 Candidates)
- Headlines 4-7: Unique Mechanism & Value Proposition (Pin 2 Candidates)
- Headlines 8-10: Social Proof, Credentials & Awards (Pin 2/3 Candidates)
- Headlines 11-13: Risk-Reversal, Pricing & Offers (Pin 3 Candidates)
- Headlines 14-15: Direct Action/Urgent CTA (Pin 3 Candidates)

- Description 1: Problem + Agitation + Unique Mechanism (Pin 1 Candidate)
- Description 2: Value Stack + Offer + Social Proof (Pin 2 Candidate)
- Description 3: Direct Feature/Benefit Matrix + CTA
- Description 4: Overcoming Primary Objection + Guarantee

OUTPUT FORMAT:
Provide the output in a markdown table containing:
Position | Asset Type | Copy Draft | Character Count (Target / Actual) | Strategic Purpose | Recommended Pin
```

### Reference RSA Output Template

```markdown
| Position | Asset Type | Copy Draft | Char Count | Strategic Purpose | Recommended Pin |
| :--- | :--- | :--- | :--- | :--- | :--- |
| H01 | Headline | B2B Lead Automation Tool | 25 / 30 | Exact Intent Matching | Pin 1 |
| H02 | Headline | Automate Your B2B Outbound | 27 / 30 | Action Keyword Intent | Pin 1 |
| H03 | Headline | {KeyWord:Lead Gen Software} | 26 / 30 | Dynamic Keyword Insertion | Pin 1 |
| H04 | Headline | 10x Pipeline In 30 Days | 23 / 30 | Speed-To-Value Promise | Pin 2 |
| H05 | Headline | Native Clay & Claude Sync | 26 / 30 | Unique Integration Mech | Pin 2 |
| H06 | Headline | Zero Manual Prospecting | 24 / 30 | Agitation Elimination | Pin 2 |
| H07 | Headline | AI Data Enrichment Engine | 26 / 30 | Technical Mechanism | Pin 2 |
| H08 | Headline | Rated 4.9/5 by 800+ Devs | 24 / 30 | Social Proof Metrics | Unpinned |
| H09 | Headline | Used by Snowflake & Stripe | 27 / 30 | Enterprise Authority | Unpinned |
| H10 | Headline | SOC-2 Type II Certified | 24 / 30 | Trust & Compliance | Unpinned |
| H11 | Headline | Try 14 Days Completely Free | 28 / 30 | Risk Reversal | Pin 3 |
| H12 | Headline | No Credit Card Required | 24 / 30 | Friction Elimination | Pin 3 |
| H13 | Headline | Plans Start at $49/mo | 21 / 30 | Price Transparency | Pin 3 |
| H14 | Headline | Start Your Free Trial Today | 28 / 30 | Standard Hard CTA | Pin 3 |
| H15 | Headline | See Live Interactive Demo | 26 / 30 | Low-Commitment CTA | Pin 3 |
| D01 | Description | Stop wasting 20+ hours weekly on bad leads. Automate enriched outreach in 3 clicks. | 85 / 90 | Problem / Time Pain | Pin 1 |
| D02 | Description | Rated #1 G2 platform for outbound pipeline. Start your 14-day zero-risk trial now. | 83 / 90 | Proof / Offer Stack | Pin 2 |
| D03 | Description | Verified mobile numbers, real-time trigger events & auto-CRM sync. See pricing today. | 86 / 90 | Feature Density / Value | Unpinned |
| D04 | Description | No contracts. No onboarding fees. Set up your first pipeline in under 15 minutes. | 82 / 90 | Objection Killer / Speed| Unpinned |

**Display Paths:**
- Path 1: `Outbound` (8/15 chars)
- Path 2: `Automation` (10/15 chars)
```

---

## 7. Long-Form Native Advertorial & Listicle Engine

Native ad networks (Taboola, Outbrain) and pre-sale bridge pages require editorial framing that feels like a third-party journalistic review or objective investigative report.

```text
Act as an elite native advertising copywriter who produces high-converting bridge pages and advertorials for direct-response networks.

INPUT:
- Product: {{PRODUCT_NAME}}
- Core Transformation: {{TRANSFORMATION}}
- Target Demographic: {{TARGET_DEMO}}
- Target Problem: {{TARGET_PROBLEM}}
- Leading Competitor / Traditional Alternative: {{OLD_SOLUTION}}
- Price: {{PRICE}} with {{OFFER}}

TASK:
Write a complete, high-converting 800-to-1,200-word native advertorial. 
Adopt the persona of an investigative lifestyle and technology journalist publishing an independent breakdown on an editorial hub (e.g., "Consumer Tech Insider" or "Health Trends Digest").

STRUCTURE REQUIRED:
1. Editorial Pre-Headline: Category identification & publication timestamp styling.
2. The Hook Headline: Journalistic headline designed for high native CTR.
3. Subheadline: Explaining the controversy or surprising discovery.
4. The Incident/Trigger: The author's personal experience or investigative origin story dealing with the widespread problem.
5. Why The "Standard Advice" Fails: Exposing the fundamental flaw of {{OLD_SOLUTION}}.
6. The Discovery: How the author encountered {{PRODUCT_NAME}} and the science behind {{UNIQUE_MECHANISM}}.
7. The 14-Day Test: A structured, day-by-day or week-by-week objective journal entry documenting clear metrics and changes.
8. The Catch / Downsides: 2-3 minor, realistic complaints that elevate credibility (e.g., "It sells out frequently," "Packaging is minimalist").
9. Final Verdict & How to Get It: Direct transition into the risk-free offer, scarcity warning, and distinct button CTA.

STYLE CONSTRAINTS:
- Do not sound like a sales page. Sound like a curious, skeptical writer who was converted into a genuine advocate.
- Use native sub-headings every 150 words.
- Insert production notes in brackets indicating where candid photos, infographics, or proof assets must be placed.
```

---

## 8. Creative Iteration Engine: The Transmuter Prompt

When you have a winning ad, you shouldn't write a new ad from scratch. You should transmute the winning core mechanism into alternative angles and distribution formats.

```text
You are an expert creative iteration engine. Take this single winning ad copy control and transmute it across multiple media formats and angles.

[PASTE CONTROL COPY HERE]
{{WINNING_AD_COPY}}

TASKS:
Execute the following 5 transmutations while preserving the core selling proposition:

1. THE CONTRARIAN TRANSMUTATION (Flip the frame):
Take the core hook and rewrite it as an attack on what the prospect is currently doing. Frame the control's benefit as the inevitable result of abandoning a bad practice.

2. THE SKEPTIC'S TEARDOWN (Third-party frame):
Rewrite the copy from the perspective of an aggressive skeptic who tested this specifically to prove it was a scam, but was forced to admit the mechanism works.

3. THE "MATH ONLY" TRANSMUTATION (Analytical frame):
Strip out emotion. Rebuild the pitch purely on time, money, risk, ROI, and numerical leverage. Ideal for B2B decision-makers or logical analytical consumers.

4. THE 15-SECOND TIKTOK / REEL SCRIPT:
Condense the winning thesis into a high-energy, 45-word script designed for rapid video pacing.

5. THE 1-SENTENCE TEXT MESSAGE / RETARGETING AD:
Boil the core mechanism and offer into a single, punchy line under 140 characters suitable for SMS marketing or AdRoll dynamic retargeting.
```

---

## 9. Automated Copy QA & Ad Network Compliance Engine

Run this prompt on any ad copy before spending budget to guarantee it complies with Meta and Google advertising policies.

```text
Act as a strict Ad Network Policy Compliance Officer for Meta Ads, Google Ads, and TikTok Ads. 
Review the following ad copy draft for immediate policy flags, compliance risks, and performance bottlenecks.

[INPUT AD DRAFT]
{{AD_DRAFT_TEXT}}

TARGET PLATFORM: {{META / GOOGLE / TIKTOK}}
NICHE: {{SUPPLEMENTS / SAAS / WEALTH / FINTECH / E-COMMERCE}}

ANALYZE FOR THE FOLLOWING VIOLATIONS:
1. Meta Personal Attributes Policy (Rule Check): Does the copy assert or imply personal attributes, conditions, medical states, or financial statuses directly to the user (e.g., "Are you broke?", "Do you have diabetes?", "Are you struggling with depression?")?
2. Unrealistic Claims & Timeframes: Does the copy promise guaranteed outcomes within an arbitrary timeframe (e.g., "Lose 20lbs in 10 days", "Add $10k MRR by next Tuesday")?
3. Sensationalism & Clickbait: Are there exaggerated claims or bait-and-switch structures designed to deceive?
4. Capitalization & Punctuation: Are there repeated symbols, excessive all-caps, or deceptive UI text (e.g., "Click Here", fake play buttons)?

OUTPUT REQUIRED:
1. RISK SCORE: Rate overall compliance risk from 1 (Safe) to 10 (Guaranteed Account Ban).
2. RED FLAG LINES: Highlight exact phrases that pose policy risks and cite the specific network policy violated.
3. SAFE COMPLIANT REWRITES: Provide direct copy-paste replacements for every flagged line that preserve the emotional punch and conversion psychology while achieving 100% policy compliance.
```

---

## 10. Production Implementation Checklist: End-to-End Execution

Use this operational checklist to systematically deploy this module's copy assets inside your ad operations:

```markdown
### Pre-Flight Production Checklist
- [ ] 1. Base Context Setup: Upload the Master System Prompt (Section 1) into your Claude Project or API system instructions.
- [ ] 2. Angle Generation: Run the 9-Angle Extraction Matrix (Section 2) for your target SKU or service. Select the top 3 highest-potential angles.
- [ ] 3. Hook Development: Generate a 30-hook bank using Section 3. Pass the top 5 hooks to your UGC video creators or internal video editors.
- [ ] 4. Short-Form Scripting: Convert your winning hooks into 15s, 30s, and 60s scripts via the UGC Video Script Architecture (Section 4).
- [ ] 5. Meta DCO Construction: Generate a full 3x3x3 DCO copy package (Section 5). Verify character constraints (Headlines <= 40 chars, Descriptions <= 30 chars).
- [ ] 6. Google RSA Assembly: Generate 15 headlines and 4 descriptions using Section 6. Confirm pinned strategies (Pin 1: Keywords, Pin 2: Value/Proof, Pin 3: Offer/CTA).
- [ ] 7. Native / Advertorial Funnel: For cold-traffic scaling, generate an 800-word bridge page using the Native Advertorial framework (Section 7).
- [ ] 8. Policy & Compliance Audit: Pass all generated copy through the Compliance Engine (Section 9) before submitting campaigns to Meta or Google Ad Review.
- [ ] 9. Creative Transmutation: Take the first iteration that achieves a >2.0 ROAS or top-decile CTR, run it through the Transmuter Prompt (Section 8), and deploy 5 new creative variations immediately to stave off ad fatigue.
