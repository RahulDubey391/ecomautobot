import json
import re
import time
from typing import Any, Dict, List, Optional
import requests
from .config import get_gemini_api_key, get_gemini_model


class GeminiGeneratorError(Exception):
    """Raised when Gemini API generation fails."""


class GeminiContentGenerator:
    """Autonomous Gemini-powered digital product ideator, copywriter, and deliverable author."""

    API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"
    FALLBACK_MODELS = [
        "gemini-2.5-flash",
        "gemini-2.0-flash",
        "gemini-2.0-flash-lite",
        "gemini-1.5-flash",
        "gemini-1.5-pro",
    ]

    def __init__(self, api_key: Optional[str] = None, model: Optional[str] = None):
        self.api_key = api_key or get_gemini_api_key()
        if not self.api_key:
            raise GeminiGeneratorError(
                "Missing GEMINI_API_KEY. Set GEMINI_API_KEY in GitHub Actions Secrets, .env, or CREDS.txt."
            )
        preferred = model or get_gemini_model()
        discovered = self._discover_models()
        base_list = [preferred] + discovered + self.FALLBACK_MODELS
        self.models: List[str] = []
        for m in base_list:
            if m and m not in self.models:
                self.models.append(m)

    def _discover_models(self) -> List[str]:
        """Query the Gemini API for available flash/pro models supporting generateContent."""
        try:
            resp = requests.get(f"{self.API_BASE}?key={self.api_key}", timeout=15)
            if not resp.ok:
                return []
            models_data = resp.json().get("models", [])
            supported = []
            for m in models_data:
                methods = m.get("supportedGenerationMethods", [])
                name = m.get("name", "").replace("models/", "")
                if "generateContent" in methods and "gemini" in name and "vision" not in name and "tts" not in name and "image" not in name:
                    supported.append(name)
            # Prioritize flash models for speed & quota
            flash_models = [m for m in supported if "flash" in m]
            other_models = [m for m in supported if "flash" not in m]
            return flash_models + other_models
        except Exception:
            return []

    def _call_gemini(
        self,
        prompt: str,
        system_instruction: str = "",
        response_mime_type: str = "text/plain",
        temperature: float = 0.7,
        max_output_tokens: int = 8192,
    ) -> str:
        last_error: Optional[str] = None

        for model_name in self.models:
            url = f"{self.API_BASE}/{model_name}:generateContent?key={self.api_key}"
            payload: Dict[str, Any] = {
                "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                "generationConfig": {
                    "temperature": temperature,
                    "maxOutputTokens": max_output_tokens,
                    "responseMimeType": response_mime_type,
                },
            }
            if system_instruction:
                payload["systemInstruction"] = {
                    "parts": [{"text": system_instruction}]
                }

            for attempt in range(2):
                try:
                    resp = requests.post(url, json=payload, timeout=120)
                    if resp.status_code == 404:
                        last_error = f"404 Not Found ({model_name}): {resp.text[:200]}"
                        break
                    if resp.status_code == 429:
                        last_error = f"429 Quota/RateLimit ({model_name}): {resp.text[:200]}"
                        time.sleep(3 * (attempt + 1))
                        continue
                    if resp.status_code in (500, 502, 503, 504):
                        last_error = f"{resp.status_code} Server Error ({model_name}): {resp.text[:200]}"
                        time.sleep(3 * (attempt + 1))
                        continue
                    if not resp.ok:
                        last_error = f"{resp.status_code} ({model_name}): {resp.text[:300]}"
                        break
                    data = resp.json()
                    candidates = data.get("candidates", [])
                    if not candidates:
                        last_error = f"Empty candidates ({model_name}): {data}"
                        break
                    parts = candidates[0].get("content", {}).get("parts", [])
                    text = "".join(p.get("text", "") for p in parts).strip()
                    if text:
                        return text
                except Exception as exc:
                    last_error = f"{model_name}: {exc}"
                    time.sleep(2)

        raise GeminiGeneratorError(f"All Gemini models failed. Last error: {last_error}")

    @staticmethod
    def _parse_json_response(raw_text: str) -> Any:
        cleaned = raw_text.strip()
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            match = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", cleaned)
            if match:
                return json.loads(match.group(1))
            raise

    def ideate_trending_products(
        self,
        trend_reports: List[Dict[str, Any]],
        existing_slugs_and_names: List[str],
        count: int = 1,
    ) -> List[Dict[str, Any]]:
        """Analyze live Gumroad Discover trend signals and return `count` high-converting product blueprints."""
        system_instruction = (
            "You are an elite technical product strategist and top 0.1% Gumroad creator specializing strictly in "
            "AI Automation, Agentic AI, Data Engineering, and Data Lake / Lakehouse architectures. "
            "Every product MUST stick strictly to these AI & Data Engineering domains and include a real, "
            "hands-on runnable starter kit (codebase + project setup files) alongside the playbooks."
        )

        prompt = f"""Analyze the following market signals and our existing catalog.
Design {count} brand-new, high-demand **AI or Data Engineering** digital product(s) that do NOT overlap with our existing products.

STRICT DOMAIN CONSTRAINT:
Every product MUST belong to one of: AI Automation, Agentic AI, Data Engineering, or Data Lake / Lakehouse.
Do NOT generate generic productivity, coloring, or non-technical products.

EXISTING PRODUCTS (DO NOT DUPLICATE THESE TOPICS OR SLUGS):
{json.dumps(existing_slugs_and_names, indent=2)}

LIVE GUMROAD DISCOVER SIGNALS:
{json.dumps(trend_reports, indent=2)[:12000]}

Return a JSON array of {count} product blueprint object(s). Each object MUST strictly follow this JSON structure:
[
  {{
    "slug": "url-friendly-kebab-case-slug-max-45-chars",
    "name": "Clear, Specific Product Title (Vary naming; avoid repeating 'Vault' or '50+ Blueprints')",
    "price_cents": 1500,
    "category": "software",
    "custom_summary": "1-sentence punchy value proposition shown directly under the price on Gumroad.",
    "tags": ["short tag 1", "short tag 2", "max 18 chars each", "ai prompts", "automation", "productivity", "saas", "templates", "workflows", "indie hacker"],
    "hashtags": ["#Tag1", "#Tag2", "#Tag3", "#Tag4", "#Tag5", "#Tag6", "#Tag7", "#Tag8", "#Tag9", "#Tag10", "#Tag11", "#Tag12"],
    "visual_theme": {{
      "accent_hex": "#6366f1",
      "secondary_hex": "#06b6d4",
      "badge_text": "COMPLETE PLAYBOOK & TEMPLATES",
      "short_hook": "4-6 Word Bold Thumbnail Headline",
      "feature_pills": [
        "Copy-Paste Prompts & Workflows",
        "Production-Ready Templates",
        "Step-by-Step Implementation Guide"
      ]
    }},
    "modules": [
      {{
        "filename": "01_Master_Architecture_and_Playbook.md",
        "title": "Module 1: Complete Architecture & Core Playbook",
        "description": "Detailed explanation of frameworks, mental models, and step-by-step setup."
      }},
      {{
        "filename": "02_Copy_Paste_Templates_and_Prompts.md",
        "title": "Module 2: Ready-to-Use Templates, Prompts & Configurations",
        "description": "20+ copy-paste templates, exact prompts, or rule files."
      }},
      {{
        "filename": "03_Advanced_Workflows_and_Automations.md",
        "title": "Module 3: Advanced Workflows, Real-World Case Studies & Blueprints",
        "description": "End-to-end execution blueprints and automation pipelines."
      }},
      {{
        "filename": "04_Checklists_Troubleshooting_and_Swipe_File.md",
        "title": "Module 4: Master Checklists, Audit Rubrics & Reference Swipe File",
        "description": "Actionable checklists, verification rubrics, and quick-reference tables."
      }}
    ]
  }}
]
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.75,
        )
        parsed = self._parse_json_response(raw)
        if isinstance(parsed, dict):
            parsed = [parsed]
        return parsed[:count]

    def generate_sales_copy(self, blueprint: Dict[str, Any]) -> str:
        """Generate high-converting Markdown sales copy (`sales_copy.md`) for the Gumroad storefront."""
        system_instruction = (
            "You are a world-class direct-response copywriter for technical and creator digital products. "
            "Write clean, persuasive, high-converting Gumroad sales page copy in Markdown. "
            "Do NOT wrap the entire response in ```markdown code fences."
        )
        prompt = f"""Write the complete Gumroad storefront `sales_copy.md` for this digital product:

Product Name: {blueprint['name']}
Summary Hook: {blueprint['custom_summary']}
Price: ${blueprint.get('price_cents', 1900) / 100:.2f}
Category: {blueprint.get('category', 'software')}
Modules Included:
{json.dumps(blueprint.get('modules', []), indent=2)}

Structure the Markdown sales copy with:
1. `# {blueprint['name']}`
2. A bold 1-sentence transformation hook right at the top.
3. 2 short paragraphs agitating the problem of starting from scratch vs. having a battle-tested system.
4. `---` divider
5. `### What's Inside the Pack` — detailed bulleted breakdown of each of the 4 modules and specific tangible takeaways.
6. `---` divider
7. `### Who This Is Built For` — 3 to 4 specific buyer personas and how it saves them 20+ hours.
8. `---` divider
9. `### Instant Access & Formats Included` — highlight the **Runnable `starter_kit/` Codebase & Setup Files**, Styled HTML Handbook, Raw Markdown Templates, and Complete Release `.zip` Archive.
10. `---` divider
11. `### Quick FAQ & 30-Day Money-Back Guarantee` — include a 30-day no-questions-asked refund guarantee, commercial usage rights, and instant download FAQ.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.65,
        )
        raw = re.sub(r"^```(?:markdown|md)?\s*", "", raw.strip())
        raw = re.sub(r"\s*```$", "", raw.strip())
        return raw + "\n"

    def generate_starter_kit(self, blueprint: Dict[str, Any]) -> List[Dict[str, str]]:
        """Generate runnable starter kit codebase & project setup files for `deliverables/starter_kit/`."""
        system_instruction = (
            "You are a principal AI & Data Systems Engineer building a runnable starter kit codebase "
            "included inside a technical digital product. Write clean, realistic, well-structured project "
            "setup and source files (no TODOs or empty stubs) so engineers can immediately run and exercise "
            "the architecture locally."
        )
        prompt = f"""Create a hands-on runnable starter kit (`starter_kit/`) for this product:

Product: {blueprint.get('name', '')}
Summary: {blueprint.get('custom_summary', '')}
Category: {blueprint.get('category', 'software')}

Return a JSON array of 5 to 6 file objects, each with:
[
  {{
    "path": "relative/path/inside/starter_kit.ext",
    "content": "Complete, working file contents"
  }}
]

Include:
1. `README.md` (clear local quickstart, prerequisites, and how to run the exercises)
2. Project setup file (`requirements.txt` or `pyproject.toml` or `package.json`)
3. `.env.example` and/or `docker-compose.yml` / config YAML
4. 2 to 3 working source/script/SQL/pipeline files (e.g. `src/main.py`, `src/pipeline.py`, `sql/schema.sql`, or `workflows/agent.json`) that implement the core patterns from the product.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.5,
            max_output_tokens=8192,
        )
        parsed = self._parse_json_response(raw)
        if isinstance(parsed, dict):
            parsed = parsed.get("files") or [parsed]
        return [f for f in parsed if isinstance(f, dict) and f.get("path") and f.get("content")][:8]

    def generate_deliverable_module(
        self,
        blueprint: Dict[str, Any],
        module_spec: Dict[str, Any],
    ) -> str:
        """Generate a deep, comprehensive, production-grade Markdown deliverable guide for a module."""
        system_instruction = (
            "You are a senior practitioner and technical author creating a paid digital product deliverable. "
            "Never write shallow summaries or '[insert here]' placeholders. Write complete, exhaustive, "
            "copy-pasteable templates, concrete code/prompt blocks, tables, and step-by-step instructions "
            "that immediately justify the customer's purchase."
        )
        prompt = f"""Write the complete, exhaustive Markdown deliverable file `{module_spec['filename']}` for the paid digital product **{blueprint['name']}**.

Module Title: {module_spec['title']}
Module Focus: {module_spec['description']}
Overall Product Summary: {blueprint['custom_summary']}

Requirements:
- Must be 1,000 to 2,000+ words of dense, immediately actionable content.
- Include concrete copy-paste code blocks, system prompts, checklists, configuration templates, and Markdown tables.
- Use zero placeholders or generic filler — every template or prompt must be 100% complete and ready to use in production.
- Do NOT wrap the entire document in outer ```markdown fences; start directly with `# {module_spec['title']}`.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.6,
            max_output_tokens=8192,
        )
        raw = re.sub(r"^```(?:markdown|md)?\s*", "", raw.strip())
        raw = re.sub(r"\s*```$", "", raw.strip())
        return raw + "\n"

    def generate_starter_kit(self, blueprint: Dict[str, Any]) -> List[Dict[str, str]]:
        """Generate runnable starter kit codebase & project setup files for `deliverables/starter_kit/`."""
        system_instruction = (
            "You are a principal AI & Data Systems Engineer building a runnable starter kit codebase "
            "included inside a technical digital product. Write clean, realistic, well-structured project "
            "setup and source files (no TODOs or empty stubs) so engineers can immediately run and exercise "
            "the architecture locally."
        )
        prompt = f"""Create a hands-on runnable starter kit (`starter_kit/`) for this product:

Product: {blueprint.get('name', '')}
Summary: {blueprint.get('custom_summary', '')}
Category: {blueprint.get('category', 'software')}

Return a JSON array of 5 to 6 file objects, each with:
[
  {{
    "path": "relative/path/inside/starter_kit.ext",
    "content": "Complete, working file contents"
  }}
]

Include:
1. `README.md` (clear local quickstart, prerequisites, and how to run the exercises)
2. Project setup file (`requirements.txt` or `pyproject.toml` or `package.json`)
3. `.env.example` and/or `docker-compose.yml` / config YAML
4. 2 to 3 working source/script/SQL/pipeline files (e.g. `src/main.py`, `src/pipeline.py`, `sql/schema.sql`, or `workflows/agent.json`) that implement the core patterns from the product.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.5,
            max_output_tokens=8192,
        )
        parsed = self._parse_json_response(raw)
        if isinstance(parsed, dict):
            parsed = parsed.get("files") or [parsed]
        return [f for f in parsed if isinstance(f, dict) and f.get("path") and f.get("content")][:8]

    def generate_devto_post(
        self,
        blueprint: Dict[str, Any],
        buy_url: str,
        deliverable_snippet: str = "",
    ) -> Dict[str, Any]:
        """Generate a high-value educational Dev.to article with popular tags and a resource link (no price)."""
        system_instruction = (
            "You are a senior developer advocate and technical writer on Dev.to. "
            "Write genuinely useful, educational technical articles that solve a real engineering problem, "
            "include concrete code/config/workflow examples, and naturally link to the full resource at the end. "
            "Never write clickbait, never sound like an ad, and NEVER mention any price or dollar amount."
        )

        prompt = f"""Write a Dev.to article for this developer resource and return valid JSON.

Topic / Resource: {blueprint.get('name', '')}
Summary: {blueprint.get('custom_summary', '')}
Resource Link: {buy_url}
Existing Tags: {json.dumps(blueprint.get('tags', []))}
Sample Technical Excerpt (use real details from this):
{deliverable_snippet[:2500]}

Return a single JSON object with these exact keys:
{{
  "title": "Practical, developer-focused Dev.to article title (60-90 chars, not an ad)",
  "tags": ["tag1", "tag2", "tag3", "tag4"],
  "body_markdown": "Complete 500-800 word Markdown article with: (1) Hook & real technical problem, (2) 2-3 actionable patterns/code blocks/checklists readers can use immediately (use tasteful emojis like ⚡, 🛠️, 📌, 🚀 in headings/callouts for readability), (3) Natural CTA section at the end with 👉 linking to {buy_url} for the full templates and playbook."
}}

Strict Rules:
- Do NOT mention any price, dollar amount, '$', or 'free'/'paid' anywhere in the title or body.
- Exactly 4 tags.
- Lowercase alphanumeric ONLY (no spaces, no hyphens, no #). Always prioritize the highest-traffic, trending Dev.to tags matching the topic, such as: ai, programming, webdev, productivity, devops, typescript, python, dataengineering, opensource, tutorial, saas, machinelearning.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.7,
        )
        parsed = self._parse_json_response(raw)
        if not isinstance(parsed, dict):
            raise GeminiGeneratorError("Gemini returned non-object JSON for Dev.to post.")
        return parsed

    def generate_x_post(
        self,
        blueprint: Dict[str, Any],
        buy_url: str,
    ) -> str:
        """Generate an informational, eye-catching <= 270 char X post (no ad framing, no price)."""
        system_instruction = (
            "You are a senior engineer sharing crisp, eye-catching technical insights on X (Twitter). "
            "Do NOT write ads or sales copy. Lead with a genuinely useful, surprising, or actionable engineering "
            "fact/tip/pattern that makes developers stop scrolling, then casually invite them to check out the "
            "full templates/guide at the link. NEVER mention any price, dollar amount, or 'free'/'buy'/'get it for'. "
            "STRICT LIMIT: Total post MUST be 270 characters or fewer (including the URL and hashtags)."
        )

        prompt = f"""Write a single informational X (Twitter) post (MAX 270 characters total) inspired by this topic:

Topic: {blueprint.get('name', '')}
Core Insight / Context: {blueprint.get('custom_summary', '')}
Link: {buy_url}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:5])}

Requirements:
- Lead with an eye-catching technical insight, common mistake, or 2-3 mini bullet tips (value-first, NOT an ad).
- Use 2-3 tasteful, eye-catching emojis (e.g. ⚡, 🛠️, 📌, 👉) to make the hook, bullets, and link stand out.
- Naturally lure the reader to the link at the end (e.g., "👉 Full blueprints & templates:") followed by {buy_url}
- Include 3-4 of the most common, trending, high-reach hashtags mixing broad discovery tags (e.g. #AI, #Tech, #BuildInPublic, #IndieHackers, #DataEngineering) with niche tags (e.g. #AIAgents, #AgenticAI, #DataLakehouse, #CursorAI).
- Do NOT mention any price, '$', dollar amount, or sales words like 'buy', 'steal', 'discount', or 'free'.
- MUST be <= 275 characters total. Return ONLY the raw tweet text, no quotes or markdown fences.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.75,
        )
        tweet = raw.strip().strip('"').strip("'")
        if buy_url not in tweet:
            tweet = f"{tweet[:210].rstrip()} {buy_url}"
        if len(tweet) > 280:
            without_url = tweet.replace(buy_url, "").strip()
            max_prefix = 280 - len(buy_url) - 1
            tweet = f"{without_url[:max_prefix].rstrip()} {buy_url}"
        return tweet

    def generate_bluesky_post(
        self,
        blueprint: Dict[str, Any],
        buy_url: str,
    ) -> str:
        """Generate an informational, eye-catching <= 285 char Bluesky post (no ad framing, no price)."""
        system_instruction = (
            "You are a senior engineer sharing crisp, eye-catching technical insights on Bluesky. "
            "Do NOT write ads or sales copy. Lead with a genuinely useful engineering fact, pitfall, or "
            "2-3 mini bullet tips that make developers stop scrolling, then naturally bridge to the resource link "
            "and 2-3 hashtags. NEVER mention any price, dollar amount, '$', or 'free'/'paid'/'buy'. "
            "STRICT LIMIT: Total post MUST be 285 characters or fewer (including the URL and hashtags)."
        )

        prompt = f"""Write a single informational Bluesky post (MAX 285 characters total) inspired by this topic:

Topic: {blueprint.get('name', '')}
Core Insight / Context: {blueprint.get('custom_summary', '')}
Link: {buy_url}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:5])}

Requirements:
- Lead with an eye-catching technical insight, common mistake, or 2-3 mini bullet tips (value-first, NOT an ad).
- Use 2-3 tasteful, eye-catching emojis (e.g. ⚡, 🛠️, 📌, 👉) to make the hook, bullets, and link stand out.
- Naturally lure the reader to the link at the end (e.g., "👉 Full blueprints & templates:") followed by {buy_url}
- Include 3-4 of the most common, trending, high-reach hashtags mixing broad discovery tags (e.g. #AI, #Tech, #BuildInPublic, #OpenSource, #DataEngineering) with niche tags (e.g. #AIAgents, #AgenticAI, #DataLakehouse, #DevTools).
- Do NOT mention any price, '$', dollar amount, or sales words like 'buy', 'steal', 'discount', or 'free'.
- MUST be <= 295 characters total. Return ONLY the raw post text, no quotes or markdown fences.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.75,
        )
        post_text = raw.strip().strip('"').strip("'")
        if buy_url not in post_text:
            post_text = f"{post_text[:220].rstrip()} {buy_url}"
        if len(post_text) > 300:
            without_url = post_text.replace(buy_url, "").strip()
            max_prefix = 300 - len(buy_url) - 1
            post_text = f"{without_url[:max_prefix].rstrip()} {buy_url}"
        return post_text

    def generate_linkedin_post(
        self,
        blueprint: Dict[str, Any],
        buy_url: str,
    ) -> str:
        """Generate an informational, high-signal LinkedIn post with trending tags and resource link (no price)."""
        system_instruction = (
            "You are a senior AI & Data Systems Architect sharing practical engineering insights on LinkedIn. "
            "Write a clean, scannable, value-first LinkedIn post (NOT an ad). Lead with a sharp industry observation "
            "or architectural lesson, share 3-4 concrete technical bullets, and naturally invite readers to check out "
            "the full blueprints/templates at the link. NEVER mention any price, dollar amount, '$', or 'free'/'paid'/'buy'."
        )

        prompt = f"""Write an informational LinkedIn post (700-1,200 characters) inspired by this topic:

Topic: {blueprint.get('name', '')}
Context: {blueprint.get('custom_summary', '')}
Link: {buy_url}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:6])}

Requirements:
- Line 1-2: Eye-catching architectural hook or common production failure mode with a punchy emoji (e.g. ⚡ or 🚨).
- Body: 3-4 concise, high-value technical takeaways or patterns using clean emoji bullets (e.g. 🔹, 🛠️, ✅).
- CTA: Natural closing line with 👉 pointing to {buy_url} for the full templates and implementation blueprints.
- Footer: 4-5 common, trending LinkedIn hashtags (e.g. #AI #DataEngineering #AgenticAI #SoftwareArchitecture #Tech).
- Do NOT mention any price, '$', dollar amount, or sales words like 'buy', 'discount', or 'free'.
- Return ONLY the raw post text (no markdown code fences).
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.7,
        )
        post_text = raw.strip()
        if buy_url not in post_text:
            post_text = f"{post_text}\n\nFull blueprints & templates: {buy_url}"
        return post_text[:2900]




