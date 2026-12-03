# Module 2: High-Retention Claude 3.5 Prompts, Chaptering & Metadata Generator

Automated YouTube channels live or die on the first 30 seconds of video playback and the structural density of their narrative pacing. In an autonomous GitHub Actions pipeline, Claude 3.5 Sonnet operates not as a creative writer, but as a deterministic script compilation engine.

This module provides the complete, zero-placeholder prompt architecture required to transform raw topic strings into production-ready scripts, visual-asset download queries for Pexels/Pixabay, timed YouTube chapters, high-CTR thumbnail prompts, and algorithmic metadata.

---

## 1. Pipeline Architecture & JSON Schema Specification

To eliminate non-deterministic markdown formatting or conversational filler (`"Here is your script:"`), Claude 3.5 Sonnet must be executed with a system prompt that enforces strict JSON output adhering to a typed schema.

### End-to-End Claude Scripting Dataflow

```
+--------------------------------------------------------------+
| Input: Topic, Target Audience, Target Word Count (1800-2200) |
+--------------------------------------------------------------+
                               |
                               v
+--------------------------------------------------------------+
| Claude 3.5 Sonnet System Engine (Enforced JSON Mode)         |
| - Stage 1: Hook Matrix & Open-Loop Formulation               |
| - Stage 2: Narrative Beat Sheet Generation                   |
| - Stage 3: Sentence-Level Script with Pacing Tags            |
| - Stage 4: Visual Query Extraction (Pexels / Pixabay)        |
| - Stage 5: SEO Metadata & Timestamp Calculation              |
+--------------------------------------------------------------+
                               |
                               v
+--------------------------------------------------------------+
| Output: validated_payload.json                               |
| -> Audio Synthesizer (ElevenLabs/Edge-TTS)                   |
| -> Asset Fetcher (Pexels API/Pixabay API)                    |
| -> Video Renderer (FFmpeg Engine via GitHub Actions)         |
+--------------------------------------------------------------+
```

### Master Output JSON Schema

Every script generation task in your pipeline must validate against this exact JSON schema:

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "YouTubeAutomatedPayload",
  "type": "object",
  "required": [
    "metadata",
    "thumbnail",
    "chapters",
    "timeline"
  ],
  "properties": {
    "metadata": {
      "type": "object",
      "required": ["title_options", "selected_title", "description", "tags", "pinned_comment"],
      "properties": {
        "title_options": { "type": "array", "items": { "type": "string" }, "minItems": 5 },
        "selected_title": { "type": "string" },
        "description": { "type": "string" },
        "tags": { "type": "array", "items": { "type": "string" }, "minItems": 15, "maxItems": 30 },
        "pinned_comment": { "type": "string" }
      }
    },
    "thumbnail": {
      "type": "object",
      "required": ["overlay_text_options", "midjourney_prompt", "flux_prompt", "composition_notes"],
      "properties": {
        "overlay_text_options": { "type": "array", "items": { "type": "string" }, "minItems": 3 },
        "midjourney_prompt": { "type": "string" },
        "flux_prompt": { "type": "string" },
        "composition_notes": { "type": "string" }
      }
    },
    "chapters": {
      "type": "array",
      "items": {
        "type": "object",
        "required": ["timestamp", "title"],
        "properties": {
          "timestamp": { "type": "string", "pattern": "^[0-9]{2}:[0-9]{2}$" },
          "title": { "type": "string" }
        }
      }
    },
    "timeline": {
      "type": "array",
      "items": {
        "type": "object",
        "required": [
          "scene_id",
          "target_duration_seconds",
          "narration_text",
          "visual_queries_pexels",
          "visual_queries_pixabay",
          "onscreen_text",
          "audio_pacing"
        ],
        "properties": {
          "scene_id": { "type": "integer" },
          "target_duration_seconds": { "type": "number" },
          "narration_text": { "type": "string" },
          "visual_queries_pexels": { "type": "array", "items": { "type": "string" }, "minItems": 2 },
          "visual_queries_pixabay": { "type": "array", "items": { "type": "string" }, "minItems": 2 },
          "onscreen_text": { "type": "string" },
          "audio_pacing": { "type": "string", "enum": ["rapid", "authoritative", "deliberate", "dramatic_pause"] }
        }
      }
    }
  }
}
```

---

## 2. Core Prompt Engine: Master System Prompt

Store this prompt in your GitHub Actions runner as an environment variable or external asset (`prompts/system_script_engine.txt`). It instructs Claude to act as a strict retention engineer.

```text
You are the scriptwriting engine of an automated media production pipeline. Your job is to generate a comprehensive YouTube video package based on a user-provided topic, target audience, and target length (8 to 12 minutes, roughly 1800-2200 words).

RULES OF ENGAGEMENT:
1. OUTPUT: Return strictly valid JSON conforming to the defined schema. No conversational preamble, no markdown ticks before or after the JSON, no post-script notes.
2. SCRIPT PACING: Use an average speaking rate of 150 words per minute (2.5 words per second). A 1800-word script corresponds to 720 seconds (12 minutes).
3. NARRATIVE RETENTION DYNAMICS:
   - Hook (0:00 - 0:45): Never say "Welcome back to the channel" or "In this video we will discuss". Start IN MEDIA RES. Create an immediate open loop, state the stakes, and present an unexpected contradiction.
   - Micro-Loops: Open loops must be introduced every 90 seconds and resolved only after a new loop has been initiated.
   - Pacing: Sentences must average between 9 and 14 words. Eliminate passive voice. Maximize punchy, cadence-varying sentences.
   - Retention Reset (every 120-180 seconds): Shift the tone, present a counter-narrative, or introduce an unexpected visual/intellectual pivot to re-engage dropping attention spans.
4. ASSET SEARCH EXTRACTION:
   - Visual search queries MUST NOT use abstract ideas. Do NOT search "economy collapse" or "digital technology".
   - Use concrete, filmable, physical nouns and verbs: "container ship docking aerial view", "stock trader looking at multiple red monitors stressed", "hands counting hundred dollar bills macro".
5. OUTPUT INTEGRITY:
   - Every single field of the JSON schema must be fully populated.
   - Do NOT abbreviate scenes with ellipses or write "continue pattern for scene 5-20". Provide every individual scene from scene_id: 1 through scene_id: N.
```

---

## 3. The 25+ Battle-Tested Claude Prompts Matrix

This collection is broken down into specialized pipeline stages. Each prompt is parameterized for seamless string interpolation in Python or Node.js GitHub Actions scripts.

### Category A: High-Stakes Hook Generators (Prompts 1–5)

#### Prompt 1: The Negative Contrast Hook
```text
Topic: {{TOPIC}}
Target Audience: {{AUDIENCE}}

Generate a 45-second high-retention video hook using the Negative Contrast Formula.
Structure:
1. [0-10s]: A universally accepted belief about {{TOPIC}} stated vividly.
2. [10-25s]: The catastrophic reality or hidden metric proving that belief false.
3. [25-35s]: The specific mechanism responsible for this divergence.
4. [35-45s]: The open loop: What happens to the viewer if they do not understand this mechanism before [specific event/timeline].

Output raw JSON containing:
{
  "hook_narration": "Full narration text...",
  "word_count": 0,
  "estimated_duration_seconds": 0.0,
  "primary_visual_anchor": "Concrete visual description",
  "onscreen_hook_title": "Max 4 words"
}
```

#### Prompt 2: The Quantified Catastrophe Hook
```text
Topic: {{TOPIC}}
Specific Metric/Number: {{METRIC_OR_DOLLAR_VALUE}}

Generate a 40-second hook centered on a massive, quantifiable failure.
Requirements:
- Open with the exact numerical figure (dollars lost, hours wasted, systems collapsed) within the first 3 seconds.
- Connect that macro catastrophe directly to the individual viewer's daily reality.
- Explicitly introduce an asymmetrical stakes statement ("While 99% looked at X, the actual collapse occurred inside Y").
- Establish the video promise: by minute 8, the viewer will possess the structural blueprint to circumvent this.

Output as JSON matching:
{
  "hook_narration": "...",
  "pacing": "rapid",
  "b_roll_queries": ["query1", "query2"]
}
```

#### Prompt 3: The Historical Anomaly Hook
```text
Topic: {{TOPIC}}
Historical Parallel: {{HISTORICAL_EVENT}}

Write a 45-second hook comparing a modern technological or financial anomaly to {{HISTORICAL_EVENT}}.
Directives:
- First sentence drops the viewer directly into the historical event's climax without introductory exposition.
- Transition into the modern {{TOPIC}} by identifying the single identical variable shared between both events.
- Close on an unresolved mystery: the fatal error made then that is being repeated right now.
- Output text must be under 115 words total.
```

#### Prompt 4: The Insider Confession Hook
```text
Topic: {{TOPIC}}
Target Industry: {{INDUSTRY}}

Generate a 35-second hook written from the perspective of an industry whistleblower or system engineer.
Directives:
- Sentence 1: "There is an unwritten rule inside {{INDUSTRY}} that no executive will state publicly on camera."
- State the systemic lie maintained for commercial benefit.
- Reveal the hidden variable that outsiders consistently miss.
- Terminate with an urgent directive: "Before this protocol changes permanently, you need to see the raw numbers."
```

#### Prompt 5: The Paradoxical Pattern Interrupt
```text
Topic: {{TOPIC}}
Common Goal: {{AUDIENCE_GOAL}}

Generate a 30-second pattern-interrupt hook.
Directives:
- State why executing the most popular advice for {{AUDIENCE_GOAL}} guarantees the inverse outcome.
- Cite an unintuitive counter-example that broke the conventional model.
- Lock in retention by promising the exact three-stage mechanism that inverts the failure rate.
```

---

### Category B: 8-Minute Retention & Narrative Pacing Prompts (Prompts 6–10)

#### Prompt 6: The 45-Second Narrative Beat Engine
```text
Current Scene Index: {{SCENE_INDEX}}
Scene Concept: {{BEAT_OBJECTIVE}}
Previous Context: {{PREVIOUS_SCENE_SUMMARY}}

Generate a single 45-second retention beat (approximately 110-120 words).
Structure strictly as:
- Beat A (15s): Concrete evidence/data point advancing {{BEAT_OBJECTIVE}}.
- Beat B (20s): Deepening tension / the secondary friction point that makes resolution difficult.
- Beat C (10s): The bridge sentence that leads directly into the next logical beat without sounding like a transition.
Strict avoidance: Never use words like "furthermore", "in conclusion", "next up", or "now let's look at".
```

#### Prompt 7: The Cognitive Retention Reset
```text
Video Runtime Elapsed: {{ELAPSED_MINUTES}} minutes.
Current Retention Risk: High (Audience fatigue zone).

Generate an 80-word narrative reset for {{TOPIC}}.
Requirements:
1. Radically alter sentence length: write three consecutive 3-word sentences.
2. Directly address the viewer's implicit objection or skepticism: "At this point, you're probably asking yourself..."
3. Introduce a surprising, visually concrete analogy that reframes the preceding 3 minutes of technical detail.
```

#### Prompt 8: The Open-Loop Interlock
```text
Current Subtopic Being Closed: {{CURRENT_TOPIC}}
Next Subtopic Being Introduced: {{NEXT_TOPIC}}

Write an interlocking narrative bridge of exactly 45 words.
Constraint: You must reveal the solution to {{CURRENT_TOPIC}}, but show that this exact solution accidentally triggers the crisis of {{NEXT_TOPIC}}. The loop must not close; it must transfer momentum.
```

#### Prompt 9: The Data-to-Drama Translator
```text
Raw Technical Data Point: {{DATA_POINT}}
Abstract Concept: {{ABSTRACT_CONCEPT}}

Transform this technical data into a gripping narrative segment of 120 words.
Rules:
- Eliminate academic phrasing.
- Turn the data into a physical object, collision, or human-scale transaction.
- Create high-stakes friction: identify who wins, who loses, and the tangible cost of inaction.
```

#### Prompt 10: The High-Stakes Climax & Resolution
```text
Topic: {{TOPIC}}
Core Premise: {{CORE_PREMISE}}

Write the final 90 seconds (220 words) of the video script.
Directives:
1. Synthesize the 3 main arguments into an actionable, cohesive mental model.
2. Avoid generic summaries or motivational clichés.
3. End with an unresolved strategic question that compels the viewer to comment their perspective.
4. Integrate an organic, native Call-to-Action to subscribe that is linked directly to tracking this unresolved problem in future updates.
```

---

### Category C: Dynamic Asset & Visual Search Generators (Prompts 11–15)

The video assembly engine (FFmpeg) depends on literal, high-density search terms to download footage via API. Abstract search queries return black screens or unrelated stock videos.

| Query Target | Incorrect Query (Abstract) | Correct Query (Physical / Concrete) |
| :--- | :--- | :--- |
| Inflation | `inflation destroying wealth` | `hands holding burning hundred dollar bill close up` |
| Cloud Computing | `cloud scalability architecture` | `server rack blinking green lights server room slow push` |
| Productivity | `focus and time efficiency` | `stopwatch ticking on wooden desk macro lens` |
| Geopolitics | `global trade relations collapse` | `cargo freight ship stuck in canal aerial drone` |

#### Prompt 11: The Concrete Stock Footage Query Extractor
```text
Narration Segment: "{{NARRATION_SEGMENT}}"
Duration: {{DURATION_SECONDS}} seconds

You are an automated B-roll asset scout. Extract exactly 4 non-overlapping stock footage search queries:
- 2 queries optimized for the Pexels Video API.
- 2 queries optimized for the Pixabay Video API.

Rules:
1. Queries must consist of 2 to 4 physical words maximum.
2. Use ONLY tangible objects, camera angles, lighting conditions, or concrete actions.
3. Zero adjectives like "amazing", "bad", "sad", "innovative".
4. Append physical modifiers: "close up", "aerial", "time lapse", "macro", "tracking shot".

Output format:
{
  "pexels_queries": ["query 1", "query 2"],
  "pixabay_queries": ["query 1", "query 2"]
}
```

#### Prompt 12: Archival / Historical Asset Finder
```text
Historical Context: "{{HISTORICAL_TEXT}}"

Extract 3 queries optimized for finding public domain archival footage or Wikimedia Commons imagery.
Focus on:
- Primary documents, historical patents, signatures, microfilms.
- Specific named locations or military operations with physical date tags (e.g., "aircraft assembly plant 1944 interior").
```

#### Prompt 13: Conceptual Metaphor Visualizer
```text
Abstract Idea: "{{ABSTRACT_IDEA}}"

Generate 3 visually arresting, literal physical metaphors to depict this concept without using digital screens or talking heads.
Example: For "market liquidity crisis", use "water draining out of an industrial pipe high speed".
Provide the exact Pexels video search strings for each metaphor.
```

#### Prompt 14: On-Screen Dynamic Graphic Directives
```text
Narration Text: "{{NARRATION_SEGMENT}}"

Extract the critical data point or phrase that must be rendered as an on-screen text overlay (lower third or center card) by FFmpeg.
Rules:
- Maximum length: 4 words or 1 numerical data point.
- Specify animation styling: "kinetic_pop", "typewriter", "red_stat_flash".
```

#### Prompt 15: Background Ambience & SFX Directive Engine
```text
Narration Mood: "{{MOOD}}"
Scene Type: {{SCENE_TYPE}}

Generate an audio directive object for this scene:
{
  "background_music_tempo_bpm": 0,
  "background_music_key": "minor/neutral/major",
  "sfx_cue": "whoosh / sub_bass_drop / film_projector / paper_slide / none",
  "ducking_level_percent": 15
}
```

---

### Category D: Algorithmic SEO & Chaptering Automation (Prompts 16–20)

#### Prompt 16: Math-Exact YouTube Chapter Calculator
```text
Input Timeline Array:
{{TIMELINE_JSON_ARRAY}}

Calculate YouTube description chapters based strictly on the cumulative word count of the narration.
Calculation Rules:
- Rate of speech: Exactly 150 words per minute (2.5 words per second).
- Chapter 1 MUST begin at "00:00" with the title "Hook" or introductory phrasing.
- Minimum chapter length: 60 seconds (150 words).
- Titles must be retention-optimized (contain high-interest verbs and curiosity gaps, max 30 characters).

Output format:
00:00 - The [X] Delusion
01:45 - How [Y] Failed Silently
04:12 - The Hidden System Exposed
07:30 - The Only Functional Alternative
```

#### Prompt 17: Algorithmic High-CTR Title Matrix
```text
Topic: {{TOPIC}}
Core Conflict: {{CORE_CONFLICT}}

Generate 10 YouTube Titles designed to trigger algorithmic exploration across Suggested and Browse features.
Apply these 5 psychological title frameworks (2 variants per framework):
1. The Warning / Structural Threat ("Why You Must Never [X]")
2. The Quantitative Inversion ("How 1 Small Variable Lost $[Y]")
3. The Secret Mechanism ("The System [Entity] Doesn't Want You Using")
4. The Post-Mortem ("How [Entity] Quietly Collapsed")
5. The Definitive Counter-Intuitive Statement ("[X] is Dead. Do This Instead.")

Rules:
- Maximum 60 characters per title (prevent mobile truncation).
- Zero clickbait that violates script premise. Every title must be defended by the script text.
- Capitalize according to standard title casing.
```

#### Prompt 18: Semantic SEO Description Architect
```text
Title: {{SELECTED_TITLE}}
Key Concepts: {{KEY_CONCEPTS_ARRAY}}
Chapters Block: {{CHAPTERS_BLOCK}}

Generate a semantic search-engine-optimized description.
Structure:
1. Hook Paragraph (1-3 sentences, max 250 characters): Integrate the primary keyword cluster naturally in the first 2 lines for search preview indexation.
2. Narrative Synopsis (150 words): Break down the video's core thesis using secondary LSI (Latent Semantic Indexing) keywords without keyword stuffing.
3. Timestamp Block: Insert the exact chapter list provided.
4. Relevant Contextual Links Placeholder: Standard clean formatting.
5. Algorithmic Query Clusters (3 natural questions answered in the video).
```

#### Prompt 19: High-Relevance Semantic Tag Extractor
```text
Title: {{SELECTED_TITLE}}
Description: {{DESCRIPTION}}

Generate an array of exactly 25 search tags.
Composition requirements:
- 5 broad match keywords (e.g., "technology", "finance").
- 10 targeted topic keywords (e.g., "cloud computing infrastructure", "supply chain optimization").
- 10 long-tail specific search phrases (e.g., "why container shipping rates collapsed in 2024").
Format strictly as a valid JSON array of strings: ["tag1", "tag2", ...]
```

#### Prompt 20: Engagement & Retention Pinned Comment
```text
Title: {{SELECTED_TITLE}}
Script Core Conflict: {{CORE_CONFLICT}}

Generate a high-converting pinned comment designed to drive comments and viewer debate.
Rules:
- Ask a polarizing, non-generic question about the video's core conflict.
- Present two clearly distinct, intellectually viable viewpoints (Viewpoint A vs Viewpoint B).
- Keep total length under 60 words.
- Tone: Objective analytical host.
```

---

### Category E: Thumbnail Composition & Visual Generative Prompts (Prompts 21–25)

The thumbnail image must be visually generated via Midjourney v6 or Flux.1 API inside your automated workflow. Claude must generate precise spatial layouts, lighting parameters, and overlay copy.

#### Prompt 21: Midjourney v6 Photorealistic Asset Directive
```text
Topic: {{TOPIC}}
Selected Title: {{SELECTED_TITLE}}

Generate an optimized Midjourney v6 prompt for a YouTube thumbnail background image.
Formula:
[Subject with intense focal clarity] + [Physical setting with deep visual contrast] + [Cinematic lighting setup] + [Depth of field directive] + [Aspect ratio and engine flags]

Hard rules:
- Must state: "Minimalist composition, left-third empty negative space for text overlay".
- Must specify lighting: "directional rim lighting, moody atmospheric background, volumetric shadows".
- End with exact flags: "--ar 16:9 --style raw --v 6.0 --stop 95".
- Zero text inside the image.

Output format:
{
  "midjourney_prompt": "string",
  "focal_subject": "string",
  "text_placement_zone": "left-third"
}
```

#### Prompt 22: Flux.1 Minimalist Narrative Thumbnail Prompt
```text
Topic: {{TOPIC}}
Core Metaphor: {{CORE_METAPHOR}}

Generate a prompt for Flux.1 Schnell / Dev.
Focus:
- Hyper-clean, cinematic, high visual hierarchy.
- Two distinct objects interacting under high visual tension.
- Clean color separation (e.g., cold tungsten blue against industrial safety orange).
- Strict visual simplicity to guarantee readability at 100x56 pixel mobile thumbnail resolution.
```

#### Prompt 23: 3-Word High-CTR Overlay Text Formulator
```text
Title: {{SELECTED_TITLE}}
Thumbnail Concept: {{THUMBNAIL_CONCEPT}}

Generate 5 distinct 2-to-3-word high-impact overlay text options for the thumbnail graphic.
Requirements:
- Never repeat words already present in the title.
- Complement the title by adding an emotional trigger or curiosity gap.
- Must use short, visual words that fit on one line in ultra-bold sans-serif font.
- Examples of acceptable styling: "IT'S OVER.", "THE SILENT CRASH", "THEY LIED.", "SYSTEM SHUTDOWN".
```

#### Prompt 24: High-Contrast Color Palette & Layout Matrix
```text
Topic Niche: {{NICHE}} (e.g., Tech Post-Mortem, Finance Collapse, Geopolitics)

Generate the thumbnail design parameters for downstream image manipulation tools (ImageMagick / PIL):
{
  "background_color_hex": "#0F0F0F",
  "accent_color_hex": "#FF3B30",
  "text_color_hex": "#FFFFFF",
  "font_family": "Montserrat Black / Impact",
  "contrast_ratio_check": "passed_aaa",
  "primary_element_anchor": "right_half",
  "text_anchor": "left_half_centered"
}
```

#### Prompt 25: A/B Split-Testing Thumbnail Variant Generator
```text
Original Visual Concept: {{ORIGINAL_CONCEPT}}
Original Title: {{SELECTED_TITLE}}

Generate 2 radically different thumbnail concepts for split-testing:
- Concept A (Character / Emotion Driven): Focus on human micro-expression, tension, and macro details.
- Concept B (Abstract Object / Data Driven): Focus on a singular, shocking physical object or graphical anomaly.

For each variant, provide the complete image generation prompt and the exact 3-word overlay text.
```

---

## 4. Master Chained Prompt Execution Engine

To run an automated 8-minute pipeline in a single CI/CD pass without manual intervention, use this single unified generation prompt. It synthesizes all preceding components into a single valid JSON payload.

### The Unified Production Script Engine Prompt

```text
You are the master automated pipeline engine. Generate the complete script, timeline, visual queries, metadata, and thumbnail configuration for an exhaustive, 8-to-10-minute high-retention YouTube video on the specified topic.

TOPIC: {{TOPIC}}
TARGET AUDIENCE: {{AUDIENCE}}
CHANNEL FOCUS: {{NICHE}}

REQUIREMENTS:
1. Total script length must be between 1800 and 2200 words.
2. You must break the video down into at least 15 distinct scenes in the timeline array.
3. Every single scene must have literal, physically filmable visual queries for Pexels and Pixabay.
4. Strict JSON adherence. Output MUST begin with '{' and end with '}'. No conversational elements.

JSON SCHEMA TO POPULATE:
{
  "metadata": {
    "title_options": ["5 distinct high-CTR title options"],
    "selected_title": "The single best title from the array",
    "description": "Full YouTube description including synopsis, timestamps, and contextual keywords",
    "tags": ["25 relevant search and topic tags"],
    "pinned_comment": "Discussion-sparking pinned comment"
  },
  "thumbnail": {
    "overlay_text_options": ["3 options of 2-3 words each"],
    "midjourney_prompt": "Photorealistic cinematic Midjourney v6 prompt with --ar 16:9",
    "flux_prompt": "Clean, high-contrast Flux prompt",
    "composition_notes": "Layout and negative space instructions"
  },
  "chapters": [
    { "timestamp": "00:00", "title": "Hook" }
  ],
  "timeline": [
    {
      "scene_id": 1,
      "target_duration_seconds": 45.0,
      "narration_text": "Complete, verbatim narration text for this scene...",
      "visual_queries_pexels": ["literal query 1", "literal query 2"],
      "visual_queries_pixabay": ["literal query 1", "literal query 2"],
      "onscreen_text": "Short overlay text or empty string",
      "audio_pacing": "rapid"
    }
  ]
}
```

---

## 5. Python Orchestrator: Headless CI/CD Integration

This production-grade script connects to the Anthropic API, executes the pipeline using `claude-3-5-sonnet-20241022`, parses and validates the structured output, and outputs the `validated_payload.json` artifact for downstream processing (audio generation and FFmpeg video assembly).

Save this script as `engine/generate_payload.py`.

```python
#!/usr/bin/env python3
"""
Autonomous YouTube Engine - Scripting & Payload Generator
Executes Claude 3.5 Sonnet to produce structured video generation artifacts.
"""

import os
import sys
import json
import re
import argparse
from typing import Dict, Any
from anthropic import Anthropic

SYSTEM_PROMPT = """You are the master automated pipeline engine. Generate the complete script, timeline, visual queries, metadata, and thumbnail configuration for an exhaustive, 8-to-10-minute high-retention YouTube video on the specified topic.

REQUIREMENTS:
1. Total script length must be between 1800 and 2200 words across all scenes combined.
2. Break down the script into 15 to 25 concrete, sequential scenes in the timeline array.
3. Every scene MUST contain non-abstract, concrete visual queries optimized for stock footage search APIs.
4. Output STRICT, VALID JSON ONLY. Do not prepend markdown formatting, do not wrap in ```json ticks, do not append commentary.
"""

USER_TEMPLATE = """TOPIC: {topic}
TARGET AUDIENCE: {audience}
CHANNEL FOCUS: {niche}

Generate the complete JSON payload matching this structural specification:
{{
  "metadata": {{
    "title_options": ["Variant 1", "Variant 2", "Variant 3", "Variant 4", "Variant 5"],
    "selected_title": "Chosen Title",
    "description": "Comprehensive YouTube description...",
    "tags": ["tag1", "tag2", "tag3", "tag4", "tag5", "tag6", "tag7", "tag8", "tag9", "tag10", "tag11", "tag12", "tag13", "tag14", "tag15"],
    "pinned_comment": "Pinned question"
  }},
  "thumbnail": {{
    "overlay_text_options": ["OVERLAY 1", "OVERLAY 2", "OVERLAY 3"],
    "midjourney_prompt": "Cinematic prompt --ar 16:9 --style raw --v 6.0",
    "flux_prompt": "Clean visual prompt",
    "composition_notes": "Layout directives"
  }},
  "chapters": [
    {{ "timestamp": "00:00", "title": "Introduction" }}
  ],
  "timeline": [
    {{
      "scene_id": 1,
      "target_duration_seconds": 30.0,
      "narration_text": "Narration text here...",
      "visual_queries_pexels": ["query
