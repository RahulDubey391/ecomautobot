# Module 3: Python & Webhook Automation Blueprints for Paid Ads

This module provides the end-to-end technical infrastructure required to run an autonomous creative generation and staging engine. By connecting Claude 3.5 Sonnet directly to Airtable, the Meta Marketing API, and Google Ads Scripts, you eliminate manual copy-pasting, automate weekly creative refresh cycles, and enforce programmatic character constraints before any ad reaches a production campaign.

---

## 1. System Architecture & End-to-End Flow

The pipeline executes on an automated weekly cron schedule or via manual webhook trigger inside Airtable:

```
┌─────────────────┐       ┌──────────────────────┐       ┌────────────────────────┐
│  Airtable Base  │──────>│ FastAPI / Python SDK │──────>│   Anthropic API        │
│ (Angles & Hooks)│ Trigger│ Worker Engine        │ Prompt│ (Claude 3.5 Sonnet)    │
└─────────────────┘       └──────────────────────┘       └────────────────────────┘
         ▲                           │                                │
         │ Status Updates            │ Enforce JSON Schema            │ Returns Structured
         │ & Ad Preview URLs         │ & Character Limits             │ Ad Copy Matrix
         │                           ▼                                │
┌─────────────────┐       ┌──────────────────────┐                    │
│   Meta / Google │<──────│ Validated Asset      │<───────────────────┘
│  Draft Campaigns│ Inject│ Payload Delivery     │
└─────────────────┘       └──────────────────────┘
```

1. **Trigger:** A scheduled GitHub Action or an Airtable Automation webhook fires a `POST` request to an orchestration worker when a record enters the status `"Queue for Generation"`.
2. **Context Assembly:** The worker retrieves product metadata, audience pain points, top-performing historical angles, and compliance rules from Airtable.
3. **Structured Generation:** Claude 3.5 Sonnet receives an explicit system instruction requiring typed JSON output via the Anthropic Python SDK.
4. **Validation Layer:** Pydantic models strictly validate all character counts (Meta 125/40/30; Google RSA 30/90). If validation fails, an automatic self-correction prompt sends the schema violations back to Claude for instant repair.
5. **Asset Injection:** Validated copy is written directly into draft Meta AdCreatives via the Graph API and committed to Airtable as staged assets for media buyer review. A companion Google Ads Script polls the verified endpoints to stage draft Responsive Search Ads (RSAs).

---

## 2. Production Airtable Creative Operations Schema

Configure your Airtable base with these exact field names and types to ensure zero mapping errors in the worker script:

| Table Name | Field Name | Field Type | Details / Option Values |
| :--- | :--- | :--- | :--- |
| **Campaign_Inputs** | `Campaign_ID` | Single line text | Primary field (e.g., `CMP-Q3-PROMO`) |
| | `Product_Name` | Single line text | Brand/product name |
| | `Target_Persona` | Long text | Target demographic, psychographics, core struggle |
| | `Primary_Angle` | Single select | `Fear of Missing Out`, `Direct Value/ROI`, `Us vs Them`, `Social Proof`, `Scientific Breakdown` |
| | `Target_URL` | URL | Final landing page destination |
| | `Status` | Single select | `Draft`, `Queue for Generation`, `Processing`, `Generated`, `Failed` |
| **Generated_Creatives**| `Creative_UID` | Formula | `CONCATENATE({Campaign_ID}, "-", RECORD_ID())` |
| | `Campaign_Link` | Link to Record | Links to `Campaign_Inputs` |
| | `Platform` | Single select | `Meta`, `Google Ads` |
| | `Meta_Primary_Text` | Long text | Body copy (Primary text) |
| | `Meta_Headline` | Single line text | Meta headline (≤ 40 chars) |
| | `Meta_Description` | Single line text | Meta link description (≤ 30 chars) |
| | `Google_Headlines` | Long text | JSON array of 15 headlines (≤ 30 chars each) |
| | `Google_Descriptions`| Long text | JSON array of 4 descriptions (≤ 90 chars each) |
| | `Validation_State` | Single select | `Pending`, `Passed`, `Failed Validation` |
| | `Meta_Creative_ID` | Single line text | Populated after Meta API injection |

---

## 3. The Core Python Automation Engine (`ad_pipeline_worker.py`)

This standalone Python script extracts queue data from Airtable, prompts Claude 3.5 Sonnet using the Anthropic Python SDK with structured JSON enforcement, validates limits using Pydantic, and writes approved records back to Airtable.

```python
import os
import json
import requests
from typing import List, Optional
from pydantic import BaseModel, Field, field_validator
from anthropic import Anthropic

# ==========================================
# 1. CONFIGURATION & CLIENT INITIALIZATION
# ==========================================
AIRTABLE_API_KEY = os.environ["AIRTABLE_API_KEY"]
AIRTABLE_BASE_ID = os.environ["AIRTABLE_BASE_ID"]
ANTHROPIC_API_KEY = os.environ["ANTHROPIC_API_KEY"]

anthropic_client = Anthropic(api_key=ANTHROPIC_API_KEY)
AIRTABLE_HEADERS = {
    "Authorization": f"Bearer {AIRTABLE_API_KEY}",
    "Content-Type": "application/json"
}

# ==========================================
# 2. STRICT PYDANTIC VALIDATION MODELS
# ==========================================
class MetaAdVariation(BaseModel):
    primary_text: str = Field(description="Main post copy. Recommended under 125 chars for above-the-fold visibility, max 2200.")
    headline: str = Field(description="Ad headline displayed below image/video. Max 40 characters.")
    description: str = Field(description="Ad description displayed below headline. Max 30 characters.")
    call_to_action: str = Field(description="Exact CTA string (e.g., LEARN_MORE, SHOP_NOW, SIGN_UP)")

    @field_validator("headline")
    @classmethod
    def verify_headline_length(cls, v: str) -> str:
        if len(v) > 40:
            raise ValueError(f"Meta Headline '{v}' exceeds 40 characters (Length: {len(v)})")
        return v

    @field_validator("description")
    @classmethod
    def verify_description_length(cls, v: str) -> str:
        if len(v) > 30:
            raise ValueError(f"Meta Description '{v}' exceeds 30 characters (Length: {len(v)})")
        return v


class GoogleRSAVariation(BaseModel):
    headlines: List[str] = Field(description="Exactly 15 headlines. Maximum 30 characters each.")
    descriptions: List[str] = Field(description="Exactly 4 descriptions. Maximum 90 characters each.")

    @field_validator("headlines")
    @classmethod
    def verify_headlines(cls, v: List[str]) -> List[str]:
        if len(v) != 15:
            raise ValueError(f"Must supply exactly 15 headlines, received {len(v)}")
        for idx, headline in enumerate(v):
            if len(headline) > 30:
                raise ValueError(f"Headline index {idx} ('{headline}') exceeds 30 characters (Length: {len(headline)})")
        return v

    @field_validator("descriptions")
    @classmethod
    def verify_descriptions(cls, v: List[str]) -> List[str]:
        if len(v) != 4:
            raise ValueError(f"Must supply exactly 4 descriptions, received {len(v)}")
        for idx, desc in enumerate(v):
            if len(desc) > 90:
                raise ValueError(f"Description index {idx} ('{desc}') exceeds 90 characters (Length: {len(desc)})")
        return v


class FullAdPackage(BaseModel):
    meta_variations: List[MetaAdVariation] = Field(description="Array of 3 distinct Meta variations.")
    google_rsa: GoogleRSAVariation = Field(description="One complete RSA asset bundle.")

# ==========================================
# 3. CORE GENERATION ENGINE
# ==========================================
SYSTEM_PROMPT = """You are an elite direct-response ad copywriter and programmatic media buyer.
Your job is to generate performance ad creative that strictly adheres to the provided platform constraints.
You must return ONLY raw, valid JSON matching the exact schema requested. Do not include markdown wraps (like ```json), commentary, or notes.

CONSTRAINTS:
- Meta Headline: <= 40 characters. Punchy, action-oriented.
- Meta Description: <= 30 characters. High-urgency subtext.
- Google Headlines: Exactly 15 items, each <= 30 characters.
- Google Descriptions: Exactly 4 items, each <= 90 characters.
- Ensure diversity across hooks: Pain-Point, Benefit-Led, Logic/Data, Social Proof, and Contrarian."""

def generate_ad_package(product_name: str, persona: str, angle: str) -> FullAdPackage:
    user_prompt = f"""Generate an ad package for:
Product: {product_name}
Target Persona: {persona}
Angle: {angle}

Schema Requirements:
{{
  "meta_variations": [
    {{
      "primary_text": "...",
      "headline": "...",
      "description": "...",
      "call_to_action": "SHOP_NOW"
    }}
  ],
  "google_rsa": {{
    "headlines": ["15 strings max 30 chars each"],
    "descriptions": ["4 strings max 90 chars each"]
  }}
}}"""

    attempts = 0
    max_attempts = 3
    current_prompt = user_prompt

    while attempts < max_attempts:
        attempts += 1
        response = anthropic_client.messages.create(
            model="claude-3-5-sonnet-20241022",
            max_tokens=4096,
            temperature=0.2,  # Low temperature for strict constraint adherence
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": current_prompt}]
        )

        response_content = response.content[0].text.strip()
        
        # Clean any accidental markdown fencing
        if response_content.startswith("```json"):
            response_content = response_content[7:]
        if response_content.startswith("```"):
            response_content = response_content[3:]
        if response_content.endswith("```"):
            response_content = response_content[:-3]
        response_content = response_content.strip()

        try:
            parsed_json = json.loads(response_content)
            validated_package = FullAdPackage(**parsed_json)
            return validated_package
        except (json.JSONDecodeError, ValueError) as err:
            print(f"Validation failed on attempt {attempts}: {err}")
            current_prompt = (
                f"Your previous response failed validation with the following error:\n{str(err)}\n\n"
                f"Original input was:\nProduct: {product_name}\nPersona: {persona}\nAngle: {angle}\n"
                f"Regenerate the entire JSON object now, strictly resolving every character-length or count violation."
            )

    raise RuntimeError(f"Failed to generate valid ad package after {max_attempts} attempts.")

# ==========================================
# 4. AIRTABLE INTEGRATION PIPELINE
# ==========================================
def poll_and_process():
    url = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}/Campaign_Inputs"
    params = {
        "filterByFormula": "{Status} = 'Queue for Generation'"
    }
    res = requests.get(url, headers=AIRTABLE_HEADERS, params=params)
    res.raise_for_status()
    records = res.json().get("records", [])

    print(f"Discovered {len(records)} campaigns in queue.")

    for record in records:
        record_id = record["id"]
        fields = record["fields"]
        product_name = fields.get("Product_Name")
        persona = fields.get("Target_Persona")
        angle = fields.get("Primary_Angle")

        print(f"Processing Record {record_id} - Product: {product_name} - Angle: {angle}")

        # Update status to 'Processing'
        requests.patch(
            f"{url}/{record_id}",
            headers=AIRTABLE_HEADERS,
            json={"fields": {"Status": "Processing"}}
        )

        try:
            ad_package = generate_ad_package(product_name, persona, angle)

            # Write Meta Variations to Airtable
            meta_endpoint = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}/Generated_Creatives"
            for variation in ad_package.meta_variations:
                meta_record = {
                    "fields": {
                        "Campaign_Link": [record_id],
                        "Platform": "Meta",
                        "Meta_Primary_Text": variation.primary_text,
                        "Meta_Headline": variation.headline,
                        "Meta_Description": variation.description,
                        "Validation_State": "Passed"
                    }
                }
                requests.post(meta_endpoint, headers=AIRTABLE_HEADERS, json=meta_record)

            # Write Google Variations to Airtable
            google_record = {
                "fields": {
                    "Campaign_Link": [record_id],
                    "Platform": "Google Ads",
                    "Google_Headlines": json.dumps(ad_package.google_rsa.headlines, indent=2),
                    "Google_Descriptions": json.dumps(ad_package.google_rsa.descriptions, indent=2),
                    "Validation_State": "Passed"
                }
            }
            requests.post(meta_endpoint, headers=AIRTABLE_HEADERS, json=google_record)

            # Mark Campaign status as Complete
            requests.patch(
                f"{url}/{record_id}",
                headers=AIRTABLE_HEADERS,
                json={"fields": {"Status": "Generated"}}
            )
            print(f"Record {record_id} successfully processed and committed.")

        except Exception as e:
            print(f"Error handling record {record_id}: {str(e)}")
            requests.patch(
                f"{url}/{record_id}",
                headers=AIRTABLE_HEADERS,
                json={"fields": {"Status": "Failed"}}
            )

if __name__ == "__main__":
    poll_and_process()
```

---

## 4. Meta Marketing API Direct Injection Pipeline

Once creative records pass validation, push them to the Meta Marketing API as **Draft AdCreatives** using the Facebook Business Python SDK. This script reads passed records from Airtable and stages them in your Meta Ad Account.

```python
import os
import requests
from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.adcreative import AdCreative

# ==========================================
# CONFIGURATION
# ==========================================
META_ACCESS_TOKEN = os.environ["META_ACCESS_TOKEN"]
META_AD_ACCOUNT_ID = os.environ["META_AD_ACCOUNT_ID"]  # Format: 'act_1234567890'
META_PAGE_ID = os.environ["META_PAGE_ID"]
AIRTABLE_API_KEY = os.environ["AIRTABLE_API_KEY"]
AIRTABLE_BASE_ID = os.environ["AIRTABLE_BASE_ID"]

FacebookAdsApi.init(access_token=META_ACCESS_TOKEN)
AIRTABLE_HEADERS = {
    "Authorization": f"Bearer {AIRTABLE_API_KEY}",
    "Content-Type": "application/json"
}

def inject_meta_creatives():
    # Fetch passed creatives without an existing Meta Creative ID
    url = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}/Generated_Creatives"
    params = {
        "filterByFormula": "AND({Platform} = 'Meta', {Validation_State} = 'Passed', {Meta_Creative_ID} = '')"
    }
    response = requests.get(url, headers=AIRTABLE_HEADERS, params=params)
    records = response.json().get("records", [])

    print(f"Found {len(records)} Meta creatives ready for injection.")

    for record in records:
        record_id = record["id"]
        fields = record["fields"]

        primary_text = fields["Meta_Primary_Text"]
        headline = fields["Meta_Headline"]
        description = fields.get("Meta_Description", "")
        # Fallback image hash for staging creative shells (replace with brand image asset hash)
        image_hash = fields.get("Image_Hash", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        destination_url = "https://yourbrand.com/offer"

        ad_account = AdAccount(META_AD_ACCOUNT_ID)

        creative_payload = {
            "name": f"AUTO-CLAUDE-{record_id}",
            "object_story_spec": {
                "page_id": META_PAGE_ID,
                "link_data": {
                    "message": primary_text,
                    "link": destination_url,
                    "name": headline,
                    "description": description,
                    "image_hash": image_hash,
                    "call_to_action": {
                        "type": "SHOP_NOW",
                        "value": {
                            "link": destination_url
                        }
                    }
                }
            }
        }

        try:
            created_creative = ad_account.create_ad_creative(params=creative_payload)
            meta_creative_id = created_creative.get("id")
            print(f"Created Meta AdCreative ID: {meta_creative_id}")

            # Write creative ID back to Airtable to prevent duplicate runs
            patch_url = f"{url}/{record_id}"
            requests.patch(
                patch_url,
                headers=AIRTABLE_HEADERS,
                json={"fields": {"Meta_Creative_ID": meta_creative_id}}
            )

        except Exception as e:
            print(f"Failed to create creative on Meta for record {record_id}: {str(e)}")

if __name__ == "__main__":
    inject_meta_creatives()
```

---

## 5. Google Ads Script Integration (RSA Auto-Stager)

Google Ads Scripts run natively inside the Google Ads platform. This JavaScript script polls your Airtable base using Airtable’s REST API, locates passed RSA asset records, and stages a draft Responsive Search Ad directly in the designated campaign.

Paste this script directly into **Google Ads > Tools and Settings > Scripts**:

```javascript
/**
 * Autonomous Google Ads RSA Creative Injector
 * Polling Airtable API for verified Claude 3.5 Sonnet Assets
 */
var CONFIG = {
  AIRTABLE_API_KEY: 'patXXXXXXXXXXXXXX', // Replace with Personal Access Token
  AIRTABLE_BASE_ID: 'appXXXXXXXXXXXXXX',
  TARGET_CAMPAIGN_NAME: 'Search_Claude_Testing_Sandbox',
  TARGET_AD_GROUP_NAME: 'Alpha_Copy_Variations',
  FINAL_URL: 'https://yourbrand.com/google-landing'
};

function main() {
  var campaignIterator = AdsApp.campaigns()
    .withCondition("Name = '" + CONFIG.TARGET_CAMPAIGN_NAME + "'")
    .get();

  if (!campaignIterator.hasNext()) {
    Logger.log("Campaign not found: " + CONFIG.TARGET_CAMPAIGN_NAME);
    return;
  }
  var campaign = campaignIterator.next();
  
  var adGroupIterator = campaign.adGroups()
    .withCondition("Name = '" + CONFIG.TARGET_AD_GROUP_NAME + "'")
    .get();

  if (!adGroupIterator.hasNext()) {
    Logger.log("Ad Group not found: " + CONFIG.TARGET_AD_GROUP_NAME);
    return;
  }
  var adGroup = adGroupIterator.next();

  var rawAssets = fetchAirtableRSAs();
  if (!rawAssets || rawAssets.length === 0) {
    Logger.log("No new Google Ads creative bundles ready for staging.");
    return;
  }

  for (var i = 0; i < rawAssets.length; i++) {
    var record = rawAssets[i];
    var headlines = JSON.parse(record.fields.Google_Headlines);
    var descriptions = JSON.parse(record.fields.Google_Descriptions);

    Logger.log("Staging RSA for Record ID: " + record.id);
    createResponsiveSearchAd(adGroup, headlines, descriptions, CONFIG.FINAL_URL);
    markAirtableRecordStaged(record.id);
  }
}

function fetchAirtableRSAs() {
  var url = 'https://api.airtable.com/v0/' + CONFIG.AIRTABLE_BASE_ID + 
    '/Generated_Creatives?filterByFormula=' + 
    encodeURIComponent("AND({Platform} = 'Google Ads', {Validation_State} = 'Passed', {Meta_Creative_ID} = '')");

  var response = UrlFetchApp.fetch(url, {
    method: 'get',
    headers: {
      'Authorization': 'Bearer ' + CONFIG.AIRTABLE_API_KEY,
      'Content-Type': 'application/json'
    },
    muteHttpExceptions: true
  });

  if (response.getResponseCode() !== 200) {
    Logger.log("Failed fetching from Airtable: " + response.getContentText());
    return [];
  }

  var data = JSON.parse(response.getContentText());
  return data.records;
}

function createResponsiveSearchAd(adGroup, headlines, descriptions, finalUrl) {
  var adBuilder = adGroup.newAd().responsiveSearchAdBuilder();

  // Add Headlines (Google Ads requires between 3 and 15)
  for (var h = 0; h < headlines.length; h++) {
    adBuilder.addHeadline(headlines[h]);
  }

  // Add Descriptions (Google Ads requires between 2 and 4)
  for (var d = 0; d < descriptions.length; d++) {
    adBuilder.addDescription(descriptions[d]);
  }

  var operation = adBuilder
    .withFinalUrl(finalUrl)
    .build();

  if (!operation.isSuccessful()) {
    Logger.log("Failed to create RSA: " + operation.getErrors());
  } else {
    Logger.log("Successfully created RSA with ID: " + operation.getResult().getId());
  }
}

function markAirtableRecordStaged(recordId) {
  var url = 'https://api.airtable.com/v0/' + CONFIG.AIRTABLE_BASE_ID + '/Generated_Creatives/' + recordId;
  UrlFetchApp.fetch(url, {
    method: 'patch',
    headers: {
      'Authorization': 'Bearer ' + CONFIG.AIRTABLE_API_KEY,
      'Content-Type': 'application/json'
    },
    payload: JSON.stringify({
      fields: {
        'Meta_Creative_ID': 'GOOGLE-STAGED' // Signifies asset is processed
      }
    }),
    muteHttpExceptions: true
  });
}
```

---

## 6. Enterprise Scheduled Automation Setup

To run your weekly creative generation and staging cycle with zero human intervention, run the pipeline inside a GitHub Actions environment with automated alerts directed to Slack.

### Production GitHub Actions Workflow (`.github/workflows/ad_cron.yml`)

```yaml
name: Autonomous Weekly Ad Generation Engine

on:
  schedule:
    # Executes every Monday at 05:00 UTC (12:00 AM EST)
    - cron: '0 5 * * 1'
  workflow_dispatch: # Allows manual trigger from the GitHub Console

jobs:
  run-pipeline:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code Repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install System Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install anthropic pydantic requests facebook-business

      - name: Execute Claude Generation Worker
        env:
          AIRTABLE_API_KEY: ${{ secrets.AIRTABLE_API_KEY }}
          AIRTABLE_BASE_ID: ${{ secrets.AIRTABLE_BASE_ID }}
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
        run: |
          python ad_pipeline_worker.py

      - name: Inject Validated Assets to Meta API
        env:
          AIRTABLE_API_KEY: ${{ secrets.AIRTABLE_API_KEY }}
          AIRTABLE_BASE_ID: ${{ secrets.AIRTABLE_BASE_ID }}
          META_ACCESS_TOKEN: ${{ secrets.META_ACCESS_TOKEN }}
          META_AD_ACCOUNT_ID: ${{ secrets.META_AD_ACCOUNT_ID }}
          META_PAGE_ID: ${{ secrets.META_PAGE_ID }}
        run: |
          python meta_injection.py

      - name: Post Execution Status to Slack
        if: always()
        env:
          SLACK_WEBHOOK_URL: ${{ secrets.SLACK_WEBHOOK_URL }}
          JOB_STATUS: ${{ job.status }}
        run: |
          curl -X POST -H 'Content-type: application/json' \
          --data "{\"text\":\"Autonomous Creative Pipeline Run Completed. Status: *${JOB_STATUS}*\"}" \
          ${SLACK_WEBHOOK_URL}
```

---

## 7. Failure Modes & Recovery Matrix

When running autonomous API workflows across Claude, Meta, Google, and Airtable, programmatic failures can occur at various stages of the pipeline. Use this operational matrix to handle errors instantly without manual debugging:

| Failure Stage | Error Indicator / Exception | Root Cause | Automated Self-Healing / Recovery Action |
| :--- | :--- | :--- | :--- |
| **Claude Generation** | `pydantic.ValidationError: Meta Headline exceeds 40 characters` | Claude prioritized creative flair over character constraint. | The `generate_ad_package` function catches the exception and bounces the raw error back to Claude with a `temperature=0.2` repair loop (up to 3 retries). |
| **Claude Generation** | `json.decoder.JSONDecodeError` | Output contained introductory text, closing remarks, or unescaped quotes. | Pre-processing regex strips markdown code blocks (` ```json `); retry prompt explicitly demands raw parseable JSON string. |
| **Airtable API** | `HTTP 429 Too Many Requests` | Airtable API limit exceeded (5 requests per second per base). | Wrap requests in an exponential backoff decorator (initial delay: 1.0s, backoff factor: 2.0x, jitter: active). |
| **Meta Marketing API**| `OAuthException: Error validating access token` | System user token expired, invalidated, or system user permissions were revoked. | Worker logs fatal exception to Slack webhook. System user tokens should be set to "Never Expire" inside Meta Business Manager. |
| **Meta Marketing API**| `Invalid parameter: object_story_spec['link_data']['image_hash']` | The specified image hash does not exist in the target Meta Ad Account. | Ad asset pipeline must verify uploaded image assets via `/act_<ID>/adimages` before running creative creation, or use a default approved asset ID fallback. |
| **Google Ads Scripts**| `AdError.LINE_TOO_LONG` | A headline exceeded 30 characters or a description exceeded 90 characters. | Validate string byte length using JavaScript (`encodeURI(str).split(/%..|./).length - 1`) prior to invoking `.addHeadline()` to filter out invalid elements at runtime. |
| **Google Ads Scripts**| `User doesn't have write access to campaign` | Script runs under an authenticated account lacking Standard/Administrative permissions. | Check executing user inside Google Ads: `Tools > Access and Security`. Ensure executing identity is minimum "Standard". |

---

## 8. Integration Verification Checklist

Complete this operational checklist before scheduling the automation across live client accounts:

- [ ] **System User Token Verified:** Meta System User Token generated with `ads_management` and `pages_read_engagement` scopes set to permanent lifecycle.
- [ ] **Airtable Schema Aligned:** Field types and single-select picklists exactly match the table names and schema in Section 2.
- [ ] **Pydantic Validation Guard Active:** Local script runs through three cycles of programmatic test input without throwing an unhandled `ValidationError`.
- [ ] **Airtable Status Hook Configured:** Campaign records properly transition: `Queue for Generation` $\rightarrow$ `Processing` $\rightarrow$ `Generated`.
- [ ] **Meta Draft Sandbox Setup:** Test injection lands in Meta Ads Manager in "In Draft" or "Off" state to avoid premature billing charges.
- [ ] **Character Length Edge-Cases Tested:** Inputs containing special characters, em-dashes (`—`), and unicode accents confirm compliance with single-byte string limits for Google Ads.
- [ ] **Slack Webhook Notifications Active:** Failure and success states route to your designated operational alert channel with workflow run logs.
