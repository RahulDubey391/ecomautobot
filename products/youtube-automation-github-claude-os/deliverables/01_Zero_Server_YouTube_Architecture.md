# Module 1: Zero-Server YouTube Pipeline Architecture & Setup

Running an automated media generation pipeline typically requires an always-on VPS, an orchestrator (such as Airflow or Celery), a task queue (such as Redis), and persistent block storage. For a faceless YouTube operation publishing 1 to 3 videos per week, this infrastructure introduces unnecessary recurring costs and maintenance overhead.

This module details how to repurpose **GitHub Actions (GHA)** standard runners as serverless, zero-cost video render nodes. By utilizing GitHub’s free compute tier (2,000 minutes/month on private repositories, or unlimited on public repositories) alongside static binary caching and automated OAuth refresh handshakes, you can build a resilient production engine capable of script generation, text-to-speech (TTS) synthesis, FFmpeg composition, and YouTube Data API v3 publishing without managing a single server.

---

## 1. System Topology & Compute Economics

GitHub Actions provides standard Linux runners running on Azure virtual machines with the following specifications:

| Resource | Free-Tier Standard Runner Specification | Pipeline Allocation & Constraints |
| :--- | :--- | :--- |
| **vCPU** | 2 cores (x86_64) | 1 core dedicated to audio/video encoding, 1 core for orchestration |
| **RAM** | 7 GB | ~1.5 GB allocated to Python runtime, ~3.5 GB for FFmpeg buffers |
| **Storage** | 14 GB SSD available disk space | Temp storage for raw audio (.wav), background video (.mp4), final output |
| **Execution Time** | 360 minutes (6 hours) per job | Long-form renders (8–12 min at 1080p) take ~6–9 minutes of total runtime |
| **Monthly Quota** | 2,000 minutes (private repository) | Supports **220+ short-form** or **40+ long-form** video builds per month |

### End-to-End Execution Flow

```
[ Scheduled Trigger: cron ] ---> (GitHub Actions Orchestrator)
                                            │
                                            ▼
                               [ Step 1: Cache Restoration ]
                               - Restore Pip dependencies
                               - Restore static FFmpeg 6.1 binary
                                            │
                                            ▼
                               [ Step 2: Content Generation ]
                               - Fetch niche prompt & trend
                               - Call Claude 3.5 Sonnet API
                               - Synthesize Voiceover (TTS)
                                            │
                                            ▼
                               [ Step 3: Headless Assembly ]
                               - Normalize audio with loudnorm
                               - FFmpeg 1080p x264/AAC composition
                                            │
                                            ▼
                               [ Step 4: Secure Publishing ]
                               - Refresh OAuth2 Access Token
                               - Chunked resumable upload to YouTube
                               - Write log artifact / Alert via Discord
```

---

## 2. Google Cloud Platform & YouTube Data API v3 Setup

The YouTube Data API v3 enforces an explicit OAuth 2.0 flow for uploading video content. Service accounts cannot upload directly to public/unlisted channels unless attached to a Google Workspace enterprise domain. To remain zero-cost, you will configure a standard GCP Project with an **OAuth 2.0 Desktop Application** credential set, extract an initial long-lived refresh token locally, and persist that token in GitHub Secrets.

### 2.1. GCP Console Configuration

1. Log in to the [Google Cloud Console](https://console.cloud.google.com/).
2. Create a new project: `autonomous-youtube-prod`.
3. In the left navigation, open **APIs & Services** > **Library**. Search for **YouTube Data API v3** and click **Enable**.
4. Navigate to **APIs & Services** > **OAuth consent screen**:
   * Choose User Type: **External**. Click **Create**.
   * App name: `Autonomous YouTube Engine`.
   * User support email: Select your Google account.
   * Developer contact information: Input your email address.
   * Click **Save and Continue**.
5. **Scopes Configuration**:
   * Click **Add or Remove Scopes**.
   * Manually add the following scopes:
     * `https://www.googleapis.com/auth/youtube.upload` (Upload YouTube videos)
     * `https://www.googleapis.com/auth/youtube.readonly` (View channel details to verify upload success)
   * Click **Update** > **Save and Continue**.
6. **Test Users Configuration**:
   * Under the "Test users" panel, add the specific Google account that owns the target YouTube channel.
   * *Critical Note:* While your app is in "Testing" mode, OAuth refresh tokens expire after 7 days **unless** your project is published to production. Since you are the only user, you can set the app to "In Production" under the OAuth consent screen to obtain permanent refresh tokens without completing the formal Google verification audit, provided your scopes are restricted to upload and readonly.
7. Navigate to **APIs & Services** > **Credentials**:
   * Click **+ Create Credentials** > **OAuth client ID**.
   * Application type: **Desktop app**.
   * Name: `gha-content-engine`.
   * Click **Create**.
   * Download the JSON file. Rename this file to `client_secrets.json`.

---

## 3. Headless OAuth Token Provisioning

GitHub Actions cannot present a GUI browser window for manual OAuth consent. You must complete the initial OAuth loop on a local development workstation to exchange the client secret for a persistent `refresh_token`.

### 3.1. Local Bootstrap Token Generator

Save the downloaded `client_secrets.json` into a local directory and run the following script.

```python
#!/usr/bin/env python3
"""
File: bootstrap_token.py
Description: Generates an initial long-lived OAuth refresh token locally.
Dependencies: google-auth-oauthlib google-api-python-client
"""

import json
import os
import sys
from google_auth_oauthlib.flow import InstalledAppFlow

SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.readonly"
]

def generate_tokens(secrets_file: str):
    if not os.path.exists(secrets_file):
        print(f"Error: Could not find '{secrets_file}'. Download it from the GCP Console.")
        sys.exit(1)

    flow = InstalledAppFlow.from_client_secrets_file(secrets_file, SCOPES)
    
    # Runs a local web server to handle redirect automatically
    credentials = flow.run_local_server(
        port=8080,
        prompt="consent",
        access_type="offline"
    )

    print("\n" + "="*80)
    print("SUCCESS: OAuth tokens retrieved successfully.")
    print("="*80)
    print("\nCopy the values below into your GitHub Repository Secrets:\n")
    print(f"YOUTUBE_CLIENT_ID:     {credentials.client_id}")
    print(f"YOUTUBE_CLIENT_SECRET: {credentials.client_secret}")
    print(f"YOUTUBE_REFRESH_TOKEN: {credentials.refresh_token}")
    print("\n" + "="*80)

if __name__ == "__main__":
    generate_tokens("client_secrets.json")
```

Run the script locally:

```bash
pip install google-auth-oauthlib google-api-python-client
python bootstrap_token.py
```

Authenticate with the Google account that manages your YouTube channel. When prompted by the browser warning screen ("Google hasn't verified this app"), click **Advanced** -> **Go to Autonomous YouTube Engine (unsafe)** and grant all requested scopes.

The script outputs three deterministic keys:
1. `YOUTUBE_CLIENT_ID`
2. `YOUTUBE_CLIENT_SECRET`
3. `YOUTUBE_REFRESH_TOKEN`

---

## 4. GitHub Repository Configuration & Secrets Provisioning

All sensitive keys, API tokens, and operational parameters must be stored within GitHub Encrypted Secrets.

### 4.1. Secret Architecture Matrix

| Secret Name | Description | Source |
| :--- | :--- | :--- |
| `ANTHROPIC_API_KEY` | Production API key for Claude 3.5 Sonnet script generation | Anthropic Console |
| `ELEVENLABS_API_KEY` | API Key for audio narration synthesis | ElevenLabs Dashboard |
| `ELEVENLABS_VOICE_ID` | Voice ID used for pipeline character consistency | ElevenLabs Voice Lab |
| `YOUTUBE_CLIENT_ID` | OAuth 2.0 Client Identifier | GCP Console (`client_secrets.json`) |
| `YOUTUBE_CLIENT_SECRET` | OAuth 2.0 Client Secret | GCP Console (`client_secrets.json`) |
| `YOUTUBE_REFRESH_TOKEN` | Permanent offline authorization grant | Output from `bootstrap_token.py` |
| `DISCORD_WEBHOOK_URL` | Operational alerting channel for build status & links | Discord Server Settings |

### 4.2. Automated Secrets Ingestion via GitHub CLI

Instead of manually clicking through the web interface, use the GitHub CLI (`gh`) to deploy the environment variables directly:

```bash
# Ensure you are logged into your repo
gh auth login

# Set pipeline API access secrets
gh secret set ANTHROPIC_API_KEY --body "sk-ant-api03-xxxx..."
gh secret set ELEVENLABS_API_KEY --body "xi-api-key-xxxx..."
gh secret set ELEVENLABS_VOICE_ID --body "pNInz6obpgDQGcFmaJgB"

# Set YouTube API access secrets
gh secret set YOUTUBE_CLIENT_ID --body "1029384756-xxxx.apps.googleusercontent.com"
gh secret set YOUTUBE_CLIENT_SECRET --body "GOCSPX-xxxx..."
gh secret set YOUTUBE_REFRESH_TOKEN --body "1//04xxxx..."

# Set operational notification secrets
gh secret set DISCORD_WEBHOOK_URL --body "https://discord.com/api/webhooks/xxxx/xxxx"
```

---

## 5. High-Performance Runner Optimization (FFmpeg & Dependency Caching)

The default package repository installation via `apt-get install ffmpeg` has two distinct disadvantages in continuous delivery contexts:
1. It downloads roughly 250 MB of shared libraries on every single run, wasting 45–90 seconds of runtime.
2. The bundled FFmpeg version on Ubuntu standard runners often lags behind stable upstream releases, missing modern hardware-agnostic optimizations for filters like `loudnorm` and `subtitles`.

To resolve this, we leverage static binaries downloaded directly from upstream and cache them permanently across runner executions using `@actions/cache`.

### 5.1. Static Binary Caching Logic

We fetch a release of FFmpeg (John Van Sickle static build architecture) and cache the extracted binary under `~/.local/bin`. The workflow checks for cache hits before performing any network fetches.

```yaml
- name: Cache FFmpeg Static Binary
  id: cache-ffmpeg
  uses: actions/cache@v4
  with:
    path: ~/.local/bin/ffmpeg
    key: ffmpeg-v6.1-linux-amd64

- name: Install FFmpeg Static (if cache miss)
  if: steps.cache-ffmpeg.outputs.cache-hit != 'true'
  run: |
    mkdir -p ~/.local/bin
    curl -sL https://johnvansickle.com/ffmpeg/releases/ffmpeg-release-amd64-static.tar.xz | tar -xJ --strip-components=1 -C ~/.local/bin
    chmod +x ~/.local/bin/ffmpeg
    chmod +x ~/.local/bin/ffprobe
```

### 5.2. Deterministic Pip Wheel Caching

To prevent dependency drift and reduce job runtime, pip cache directories are stored against an exact SHA-256 hash of your `requirements.txt`:

```yaml
- name: Set up Python 3.11
  uses: actions/setup-python@v5
  with:
    python-version: '3.11'
    cache: 'pip'
    cache-dependency-path: 'requirements.txt'

- name: Install Dependencies
  run: |
    python -m pip install --upgrade pip
    pip install -r requirements.txt
```

---

## 6. Headless OAuth Token Hydration Script

During workflow execution, the runner must consume the raw secrets, build an active Google API service instance, and automatically exchange the refresh token for a short-lived access token. 

This pure Python script wraps the Google Client Library to construct an authenticated YouTube API client directly in memory.

```python
# engine/youtube_auth.py
import json
import sys
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from googleapiclient.discovery import build

def get_authenticated_service(client_id: str, client_secret: str, refresh_token: str):
    """
    Constructs and returns an authorized YouTube API v3 service instance.
    Uses the provided refresh token to issue a fresh access token without user interaction.
    """
    if not all([client_id, client_secret, refresh_token]):
        raise ValueError("Missing critical OAuth authentication credentials.")

    creds = Credentials(
        token=None,  # Access token initialized as None; explicitly refreshed below
        refresh_token=refresh_token,
        token_uri="https://oauth2.googleapis.com/token",
        client_id=client_id,
        client_secret=client_secret,
        scopes=[
            "https://www.googleapis.com/auth/youtube.upload",
            "https://www.googleapis.com/auth/youtube.readonly"
        ]
    )

    # Force a token refresh to assert credential validity before invoking tasks
    request = Request()
    creds.refresh(request)

    if not creds.valid:
        raise PermissionError("Failed to validate OAuth credentials using the refresh token.")

    return build("youtube", "v3", credentials=creds)

if __name__ == "__main__":
    import os

    c_id = os.environ.get("YOUTUBE_CLIENT_ID")
    c_sec = os.environ.get("YOUTUBE_CLIENT_SECRET")
    r_tok = os.environ.get("YOUTUBE_REFRESH_TOKEN")

    print("[INFO] Attempting authentication handshake against Google APIs...")
    try:
        youtube = get_authenticated_service(c_id, c_sec, r_tok)
        channels_response = youtube.channels().list(mine=True, part="snippet").execute()
        title = channels_response["items"][0]["snippet"]["title"]
        print(f"[SUCCESS] Handshake complete. Target YouTube Channel: '{title}'")
    except Exception as e:
        print(f"[FATAL] Handshake failed: {str(e)}", file=sys.stderr)
        sys.exit(1)
```

---

## 7. Production Orchestration Workflow

The orchestration file ties the triggers, binary caching, content generation, and execution gates together. It includes a concurrency lock to prevent two scheduled workflows from running concurrently (which could lead to duplicate uploads or quota exhaustion).

Save this configuration into your repository at:
`.github/workflows/youtube_pipeline.yml`

```yaml
name: Autonomous Content Engine

on:
  schedule:
    # Trigger runs every Monday, Wednesday, and Friday at 14:00 UTC (10:00 AM EST)
    - cron: '0 14 * * 1,3,5'
  workflow_dispatch:
    inputs:
      dry_run:
        description: 'Run generation pipeline without uploading to YouTube'
        required: true
        type: boolean
        default: false
      custom_topic:
        description: 'Optional manual override for content niche topic'
        required: false
        type: string
        default: ''

# Prevent concurrent runs that could exceed API quotas
concurrency:
  group: production-youtube-pipeline
  cancel-in-progress: false

jobs:
  generate-and-publish:
    runs-on: ubuntu-latest
    timeout-minutes: 60

    steps:
      - name: Checkout Codebase
        uses: actions/checkout@v4
        with:
          fetch-depth: 1

      - name: Cache FFmpeg Static Binary
        id: cache-ffmpeg
        uses: actions/cache@v4
        with:
          path: ~/.local/bin/ffmpeg
          key: ffmpeg-v6.1-linux-amd64

      - name: Fetch and Install FFmpeg Static (On Cache Miss)
        if: steps.cache-ffmpeg.outputs.cache-hit != 'true'
        run: |
          mkdir -p ~/.local/bin
          curl -sL https://johnvansickle.com/ffmpeg/releases/ffmpeg-release-amd64-static.tar.xz | tar -xJ --strip-components=1 -C ~/.local/bin
          chmod +x ~/.local/bin/ffmpeg
          chmod +x ~/.local/bin/ffprobe

      - name: Inject Custom Binary Path
        run: echo "$HOME/.local/bin" >> $GITHUB_PATH

      - name: Validate FFmpeg Operational State
        run: |
          ffmpeg -version
          ffprobe -version

      - name: Set up Python 3.11 Runtime
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'
          cache-dependency-path: 'requirements.txt'

      - name: Install Python Package Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt

      - name: Run OAuth Pre-Flight Verification
        env:
          YOUTUBE_CLIENT_ID: ${{ secrets.YOUTUBE_CLIENT_ID }}
          YOUTUBE_CLIENT_SECRET: ${{ secrets.YOUTUBE_CLIENT_SECRET }}
          YOUTUBE_REFRESH_TOKEN: ${{ secrets.YOUTUBE_REFRESH_TOKEN }}
        run: python engine/youtube_auth.py

      - name: Execute Content Production Pipeline
        id: pipeline-run
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          ELEVENLABS_API_KEY: ${{ secrets.ELEVENLABS_API_KEY }}
          ELEVENLABS_VOICE_ID: ${{ secrets.ELEVENLABS_VOICE_ID }}
          YOUTUBE_CLIENT_ID: ${{ secrets.YOUTUBE_CLIENT_ID }}
          YOUTUBE_CLIENT_SECRET: ${{ secrets.YOUTUBE_CLIENT_SECRET }}
          YOUTUBE_REFRESH_TOKEN: ${{ secrets.YOUTUBE_REFRESH_TOKEN }}
          DRY_RUN: ${{ inputs.dry_run || false }}
          CUSTOM_TOPIC: ${{ inputs.custom_topic || '' }}
        run: |
          python engine/main_orchestrator.py

      - name: Persist Execution Logs and Artifacts
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: execution-artifacts-${{ github.run_id }}
          path: |
            output/run_report.json
            output/*.log
          retention-days: 14

      - name: Notify Discord Channel On Failure
        if: failure()
        env:
          DISCORD_WEBHOOK_URL: ${{ secrets.DISCORD_WEBHOOK_URL }}
        run: |
          curl -H "Content-Type: application/json" \
               -X POST \
               -d "{\"content\": \"🚨 **AUTONOMOUS ENGINE FAILURE**: Run ID #${{ github.run_id }} encountered a critical termination during execution. Check logs: https://github.com/${{ github.repository }}/actions/runs/${{ github.run_id }}\"}" \
               $DISCORD_WEBHOOK_URL
```

---

## 8. Requirements Manifest

Pin all required dependencies in your repository's root `requirements.txt`. Version pinning prevents unexpected breaking changes across runner spin-ups.

```text
# requirements.txt
anthropic==0.25.7
google-api-python-client==2.128.0
google-auth-httplib2==0.2.0
google-auth-oauthlib==1.2.0
requests==2.31.0
pydantic==2.7.1
ffmpeg-python==0.2.0
```

---

## 9. API Quota Management & Execution Budgets

YouTube Data API v3 enforces an operational quota ceiling of **10,000 units per calendar day** (resetting at midnight Pacific Time). Every API interaction incurs a cost against this budget.

### Quota Ledger

| Operation | Method / Scope | Cost (Units) | Daily Execution Limit |
| :--- | :--- | :--- | :--- |
| **Search Queries** | `youtube.search().list` | 100 units | Max 100 searches / day |
| **Channel Status** | `youtube.channels().list` | 1 unit | Practically unlimited |
| **Video Metadata Update** | `youtube.videos().update` | 50 units | Max 200 updates / day |
| **Video Binary Upload** | `youtube.videos().insert` | **1,600 units** | **Max 6 uploads / day** |

### Quota Safety Protocol

Because standard video uploads cost 1,600 units each, running a scheduled workflow that attempts multiple uploads or issues unoptimized search queries can exhaust your daily allowance. Follow these rules to protect your quota:

1. **Avoid In-Pipeline Search**: Do not use `youtube.search().list` inside your scheduled workflow to gather research data. Offload niche/topic research to static seeds, web scrapers, RSS feeds, or Claude 3.5 Sonnet directly.
2. **Handle Failure Gracefully**: If an upload fails midway through an HTTP transfer, verify the upload state using `youtube.videos().list(mine=True)` before blindly retrying, or you will burn another 1,600 units on the re-upload attempt.
3. **Isolate Test Runs**: Use `dry_run: true` on manual dispatches. This executes script generation, voice synthesis, and FFmpeg assembly locally on the runner, but skips the final `videos().insert` call, consuming 0 API quota units.

---

## 10. Operational Setup Checklist

Complete the following validation steps before turning on automated cron triggers:

- [ ] **GCP OAuth Consent App Set to "Production"**: Ensures the `refresh_token` does not expire after 7 days.
- [ ] **Scopes Verified**: Only `youtube.upload` and `youtube.readonly` are declared.
- [ ] **Local Bootstrap Completed**: `bootstrap_token.py` executed, outputting valid `client_id`, `client_secret`, and `refresh_token`.
- [ ] **GitHub Secrets Registered**: All 7 required secrets set using `gh secret set` or via the web console.
- [ ] **Local FFmpeg Pathing Tested**: Workflow points to cached static paths (`~/.local/bin`) instead of depending on system-wide `apt` dependencies.
- [ ] **Dry Run Validation**: Trigger the workflow via the GitHub UI with `dry_run: true`. Verify that the pipeline compiles the media file and exits without API errors.
- [ ] **Discord Failure Alert Tested**: Intentionally run an invalid command or provide a mock webhook to confirm that failures are caught and sent to your monitoring channel.
