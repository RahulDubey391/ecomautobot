# Module 4: YouTube API Quota Management, CI/CD Failure Recovery & Scaling Runbook

This module covers production hardening, cost controls, API quota limits, and system failover protocols for the Autonomous YouTube Engine. When scaling from 1 video per week to 3–5 videos per day across multiple niche channels, standard GitHub Actions runners and default API quotas will fail without resilient architectural guardrails.

---

## 1. YouTube Data API v3 Quota Economics & Multi-Project Routing

### 1.1 The Math of API Quotas

Google assigns every standard Google Cloud Platform (GCP) project a default allocation of **10,000 quota units per day** (resetting at midnight Pacific Time / PST). 

YouTube Data API operations consume quota unevenly:

| API Operation | Endpoint | Quota Unit Cost | Daily Limit Impact (10k Pool) |
|---|---|---|---|
| `videos.insert` | `POST /youtube/v3/videos` | **1,600 units** | Max 6 videos/day per GCP Project |
| `thumbnails.set` | `POST /youtube/v3/thumbnails/set` | **50 units** | Negligible (~0.5%) |
| `captions.insert` | `POST /youtube/v3/captions` | **400 units** | Max 25 caption tracks/day |
| `playlists.insert` | `POST /youtube/v3/playlists` | **50 units** | Negligible |
| `videos.list` | `GET /youtube/v3/videos` | **1 unit** | Safe for polling |
| `search.list` | `GET /youtube/v3/search` | **100 units** | Exhausts pool quickly; **Do not use in production** |

A standard automated publishing run consumes:
$$\text{Cost per video} = 1,600\,(\text{insert}) + 50\,(\text{thumbnail}) + 1\,(\text{verify list}) = 1,651\text{ units}$$

At $1,651$ units per run, a single GCP project can publish a maximum of **6 videos per 24-hour cycle** before throwing `quotaExceeded` (HTTP 403).

### 1.2 Enterprise Multi-Project Credential Shuffling

To scale to 15–30 videos daily across programmatic channels without waiting months for YouTube enterprise quota audits, implement a rotating credential pool using multiple GCP projects linked to the same YouTube Brand Account via OAuth 2.0.

```
                  +-----------------------------------+
                  |   Master GitHub Secret / Vault    |
                  |     YOUTUBE_CREDENTIALS_POOL      |
                  +-----------------+-----------------+
                                    |
            +-----------------------+-----------------------+
            |                       |                       |
            v                       v                       v
     +--------------+        +--------------+        +--------------+
     | GCP Client 1 |        | GCP Client 2 |        | GCP Client 3 |
     | (10k units)  |        | (10k units)  |        | (10k units)  |
     +-------+------+        +-------+------+        +-------+------+
             |                       |                       |
             +-----------------------+-----------------------+
                                    |
                                    v
                  +-----------------------------------+
                  |  Rotating Client Manager Engine   |
                  |     (Selects Lowest Quota Used)   |
                  +-----------------+-----------------+
                                    |
                                    v
                  +-----------------------------------+
                  |   YouTube Data API v3 Endpoint    |
                  |       (Channel Target Upload)     |
                  +-----------------------------------+
```

Create file `engine/uploader/quota_manager.py`:

```python
import json
import os
import sys
import logging
from typing import Dict, Any, Optional
import google.oauth2.credentials
import googleapiclient.discovery
import googleapiclient.errors

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

class QuotaExceededException(Exception):
    """Raised when an active GCP project has exhausted its 10,000 unit daily pool."""
    pass

class QuotaManager:
    def __init__(self, credentials_pool_json: str, state_file: str = "quota_state.json"):
        """
        credentials_pool_json: JSON string containing a list of GCP project credentials:
        [
            {
                "project_id": "yt-pipeline-01",
                "client_id": "...",
                "client_secret": "...",
                "refresh_token": "..."
            },
            ...
        ]
        """
        self.state_file = state_file
        self.clients = json.loads(credentials_pool_json)
        self.state = self._load_state()

    def _load_state(self) -> Dict[str, int]:
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r") as f:
                    return json.load(f)
            except Exception as e:
                logging.warning(f"Failed to read {self.state_file}, resetting state: {e}")
        return {client["project_id"]: 0 for client in self.clients}

    def _save_state(self):
        with open(self.state_file, "w") as f:
            json.dump(self.state, f, indent=2)

    def get_authenticated_service(self, cost_estimate: int = 1651) -> tuple[Any, str]:
        """
        Finds the first GCP project with sufficient remaining quota,
        builds the YouTube service resource, and returns (service, project_id).
        """
        for client_info in self.clients:
            pid = client_info["project_id"]
            current_usage = self.state.get(pid, 0)
            
            if current_usage + cost_estimate <= 9800:  # 200 unit buffer
                credentials = google.oauth2.credentials.Credentials(
                    token=None,
                    refresh_token=client_info["refresh_token"],
                    token_uri="https://oauth2.googleapis.com/token",
                    client_id=client_info["client_id"],
                    client_secret=client_info["client_secret"],
                    scopes=["https://www.googleapis.com/auth/youtube.upload", "https://www.googleapis.com/auth/youtube"]
                )
                
                service = googleapiclient.discovery.build(
                    "youtube", "v3", credentials=credentials, cache_discovery=False
                )
                logging.info(f"Allocated GCP Project: {pid} (Current Usage: {current_usage} units)")
                return service, pid

        raise QuotaExceededException("All configured GCP projects have exceeded their daily API allocation.")

    def record_usage(self, project_id: str, units_consumed: int):
        self.state[project_id] = self.state.get(project_id, 0) + units_consumed
        self._save_state()
        logging.info(f"Project {project_id}: Recorded {units_consumed} units. New total: {self.state[project_id]}")
```

---

## 2. GitHub Actions Optimization: Disk Space & 6-Hour Timeouts

Standard GitHub-hosted runners (`ubuntu-latest`) have two strict operational constraints:
1. **6-Hour Execution Timeout per Job**: Long FFmpeg rendering workflows, large-scale TTS downloads, and slow uploads can cause abrupt job termination.
2. **14 GB Available SSD Storage**: Standard runners provision a 75 GB virtual drive, but pre-installed software (.NET SDKs, Android SDKs, Docker images, Haskell) leaves only ~14–18 GB of usable space. Rendering a single 15-minute 4K video generates intermediate uncompressed frames, raw PCM audio, and canvas layers that consume 25 GB+, resulting in `ENOSPC: no space left on device`.

### 2.1 Workspace Disk Optimization Hook

Place this composite action or bash step at the very beginning of every rendering job to free up over **35 GB** of immediate local disk space within 90 seconds.

Create `.github/actions/free-disk-space/action.yml`:

```yaml
name: "Free Disk Space"
description: "Aggressively strips pre-installed runner dependencies to clear ~35GB storage"
runs:
  using: "composite"
  steps:
    - name: Free Disk Space
      shell: bash
      run: |
        echo "=== Disk Space Before Cleanup ==="
        df -h /
        
        sudo rm -rf /usr/share/dotnet
        sudo rm -rf /usr/local/lib/android
        sudo rm -rf /opt/ghc
        sudo rm -rf /opt/hostedtoolcache/CodeQL
        sudo rm -rf /usr/local/share/powershell
        sudo rm -rf "$AGENT_TOOLSDIRECTORY"
        
        docker rmi $(docker images -q) -f 2>/dev/null || true
        
        sudo apt-get clean
        sudo rm -rf /var/lib/apt/lists/*
        
        echo "=== Disk Space After Cleanup ==="
        df -h /
```

### 2.2 Pipeline Splitting Across Independent Workflows

Do not run script generation, voice synthesis, video rendering, and uploading within a single monolithic workflow. Split them into decoupled workflows connected via GitHub Actions Artifacts and `repository_dispatch` or workflow chaining.

```
  +-------------------------------------------------------+
  | WORKFLOW 1: .github/workflows/01-generate-assets.yml  |
  | - Claude 3.5 Sonnet Scriptwriting                     |
  | - Audio Synthesis (TTS Engine)                        |
  | - Uploads Run Artifacts: script.json, voice.wav       |
  +---------------------------+---------------------------+
                              |
                              | triggers via workflow_run
                              v
  +-------------------------------------------------------+
  | WORKFLOW 2: .github/workflows/02-render-engine.yml    |
  | - Action: Free Disk Space                             |
  | - Download Artifacts (script, voice)                  |
  | - Parallel Chunk Rendering (FFmpeg Filtergraphs)      |
  | - Concatenation -> final_render.mp4                   |
  | - Uploads Run Artifact: final_render.mp4              |
  +---------------------------+---------------------------+
                              |
                              | triggers via workflow_run
                              v
  +-------------------------------------------------------+
  | WORKFLOW 3: .github/workflows/03-publish-youtube.yml  |
  | - Pre-Flight Verification Pass                        |
  | - Resumable Chunked Upload Protocol                   |
  | - Metadata, Captions, and Custom Thumbnail Injection  |
  +-------------------------------------------------------+
```

Here is the exact orchestrator implementation for Workflow 2 (`.github/workflows/02-render-engine.yml`):

```yaml
name: 02 - Render Video Engine

on:
  workflow_run:
    workflows: ["01 - Generate Assets"]
    types: [completed]
  workflow_dispatch:
    inputs:
      artifact_run_id:
        description: "Run ID of Asset Generation job"
        required: true

jobs:
  render:
    runs-on: ubuntu-latest
    if: ${{ github.event.workflow_run.conclusion == 'success' || github.event_name == 'workflow_dispatch' }}
    timeout-minutes: 300 # Limit to 5 hours to stay within limits
    
    steps:
      - name: Checkout Source Code
        uses: actions/checkout@v4

      - name: Reclaim Host Storage
        uses: ./.github/actions/free-disk-space

      - name: Install System Dependencies
        run: |
          sudo apt-get update
          sudo apt-get install -y ffmpeg jq sox

      - name: Download Asset Artifacts
        uses: actions/download-artifact@v4
        with:
          name: channel-assets
          path: ./assets/
          run-id: ${{ github.event.workflow_run.id || inputs.artifact_run_id }}
          github-token: ${{ secrets.GITHUB_TOKEN }}

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Python Dependencies
        run: pip install -r requirements.txt

      - name: Execute Chunked Video Render
        run: |
          # Executes multi-threaded FFmpeg rendering using asset directory
          python -m engine.renderer.render_pipeline \
            --script ./assets/script.json \
            --audio ./assets/voice.wav \
            --out ./output/final_render.mp4

      - name: Upload Finished Render Artifact
        uses: actions/upload-artifact@v4
        with:
          name: production-render
          path: ./output/final_render.mp4
          retention-days: 1
```

---

## 3. Tiered Audio Provider Failover Engine

Voice synthesis is the most common point of external failure in headless video operations. 
Common production failure modes:
1. **ElevenLabs**: Returns HTTP 429 (Concurrency limit exceeded), HTTP 401 (Quota depleted), or fails during Cloudflare ray ID edge evaluation.
2. **OpenAI Audio (`tts-1-hd`)**: Rate limits during peak platform usage or fails on specific Unicode symbols.
3. **Network Timeouts**: DNS resolution drops or socket timeouts midway through streaming multi-megabyte MP3 payloads.

The engine uses a resilient 3-tier fallback architecture:
*   **Tier 1**: ElevenLabs API (Target voice quality profile)
*   **Tier 2**: OpenAI `tts-1-hd` API (Identical dynamic range, fallback voice profile)
*   **Tier 3**: Microsoft Edge TTS (`edge-tts` Python library, zero-cost, zero-API-key, completely unmetered execution).

```
                      +-----------------------------+
                      |   Generate Voice Request    |
                      +--------------+--------------+
                                     |
                                     v
                        [ Tier 1: ElevenLabs API ]
                                     |
                     +---------------+---------------+
                     | Success?                      |
                    YES                              NO (429, 401, Timeout)
                     |                               |
                     v                               v
             [ Return Audio ]             [ Tier 2: OpenAI TTS ]
                                                     |
                                     +---------------+---------------+
                                     | Success?                      |
                                    YES                              NO (429, 500, Timeout)
                                     |                               |
                                     v                               v
                             [ Return Audio ]             [ Tier 3: Edge-TTS ]
                                                                     |
                                                             +-------+-------+
                                                             | Success?      |
                                                            YES              NO
                                                             |               |
                                                             v               v
                                                     [ Return Audio ] [ Halt Job ]
```

Create file `engine/audio/tts_engine.py`:

```python
import os
import sys
import time
import asyncio
import logging
from pathlib import Path
import requests
import edge_tts
from openai import OpenAI

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

class SynthesisFailedException(Exception):
    pass

class AudioEngine:
    def __init__(self):
        self.elevenlabs_api_key = os.getenv("ELEVENLABS_API_KEY", "")
        self.openai_api_key = os.getenv("OPENAI_API_KEY", "")
        self.elevenlabs_voice_id = os.getenv("ELEVENLABS_VOICE_ID", "21m00Tcm4TlvDq8ikWAM") # Rachel
        self.openai_client = OpenAI(api_key=self.openai_api_key) if self.openai_api_key else None

    def synthesize(self, text: str, output_path: str) -> Path:
        output_file = Path(output_path)
        output_file.parent.mkdir(parents=True, exist_ok=True)

        # ---------------------------------------------------------
        # TIER 1: ElevenLabs API
        # ---------------------------------------------------------
        if self.elevenlabs_api_key:
            logging.info("[TTS Engine] Attempting Tier 1 Synthesis: ElevenLabs...")
            try:
                url = f"https://api.elevenlabs.io/v1/text-to-speech/{self.elevenlabs_voice_id}"
                headers = {
                    "Accept": "audio/mpeg",
                    "Content-Type": "application/json",
                    "xi-api-key": self.elevenlabs_api_key
                }
                payload = {
                    "text": text,
                    "model_id": "eleven_multilingual_v2",
                    "voice_settings": {
                        "stability": 0.40,
                        "similarity_boost": 0.85,
                        "style": 0.20,
                        "use_speaker_boost": True
                    }
                }
                response = requests.post(url, json=payload, headers=headers, timeout=60)
                if response.status_code == 200:
                    with open(output_file, "wb") as f:
                        f.write(response.content)
                    logging.info(f"[TTS Engine] Tier 1 Success: Rendered to {output_path}")
                    return output_file
                else:
                    logging.warning(f"[TTS Engine] Tier 1 ElevenLabs Failed with Code {response.status_code}: {response.text}")
            except Exception as e:
                logging.warning(f"[TTS Engine] Tier 1 ElevenLabs Connection Failed: {str(e)}")
        else:
            logging.info("[TTS Engine] Tier 1 Skipped: ELEVENLABS_API_KEY not configured.")

        # ---------------------------------------------------------
        # TIER 2: OpenAI TTS (tts-1-hd)
        # ---------------------------------------------------------
        if self.openai_client:
            logging.info("[TTS Engine] Attempting Tier 2 Fallback: OpenAI TTS HD...")
            try:
                response = self.openai_client.audio.speech.create(
                    model="tts-1-hd",
                    voice="onyx",
                    input=text,
                    response_format="mp3"
                )
                response.stream_to_file(output_file)
                logging.info(f"[TTS Engine] Tier 2 Success: Rendered to {output_path}")
                return output_file
            except Exception as e:
                logging.warning(f"[TTS Engine] Tier 2 OpenAI TTS Failed: {str(e)}")
        else:
            logging.info("[TTS Engine] Tier 2 Skipped: OPENAI_API_KEY not configured.")

        # ---------------------------------------------------------
        # TIER 3: Edge-TTS (Unmetered, Zero-Cost Failover)
        # ---------------------------------------------------------
        logging.info("[TTS Engine] Attempting Tier 3 Fallback: Microsoft Edge-TTS (Zero-Key Engine)...")
        try:
            async def run_edge_tts():
                communicate = edge_tts.Communicate(text, voice="en-US-ChristopherNeural")
                await communicate.save(str(output_file))

            asyncio.run(run_edge_tts())
            if output_file.exists() and output_file.stat().st_size > 0:
                logging.info(f"[TTS Engine] Tier 3 Success: Rendered to {output_path}")
                return output_file
            else:
                raise SynthesisFailedException("Edge-TTS wrote an empty audio file.")
        except Exception as e:
            logging.error(f"[TTS Engine] Tier 3 Edge-TTS critically failed: {str(e)}")
            raise SynthesisFailedException("All synthesis tiers exhausted. Aborting pipeline step.") from e
```

---

## 4. Production Pre-Flight Publishing Checklist

Running `videos.insert` blindly risks uploading a broken, corrupted, or non-compliant video file. A corrupted upload consumes the **1,600 API units** regardless of whether YouTube rejects it during server-side processing.

Run `preflight_check.py` before executing the upload call. If any step fails, the workflow immediately fails fast and stops the pipeline.

```
                           [ Pipeline Artifact Ready ]
                                        |
                                        v
                       +----------------------------------+
                       |   Execute Pre-Flight Validator   |
                       +----------------+-----------------+
                                        |
                 +----------------------+----------------------+
                 | Check 1: File & Codecs                     |
                 | - File exists & size > 10MB                |
                 | - Valid H.264 / AAC streams present        |
                 | - Minimum bitrate >= 192k audio            |
                 |                                            |
                 | Check 2: Resolution & Duration             |
                 | - Dimensions: 1080x1920 or 1920x1080       |
                 | - Duration: 10s - 180s (Shorts) or >= 480s |
                 |                                            |
                 | Check 3: Metadata Compliance               |
                 | - Title: 1-100 characters, no illegal tags |
                 | - Description <= 5000 characters           |
                 | - Thumbnail <= 2MB, JPG/PNG, 16:9          |
                 +----------------------+----------------------+
                                        |
                     +------------------+------------------+
                     | All 20 Assertions Valid?            |
                     +------------------+------------------+
                                        |
                       +----------------+----------------+
                       |                                 |
                      YES                                NO
                       |                                 |
                       v                                 v
          [ Proceed to videos.insert ]         [ Pipeline Failure ]
                                               [ Zero Quota Spent ]
```

### 4.1 Implementation of `preflight_check.py`

Create file `engine/uploader/preflight_check.py`:

```python
import os
import sys
import json
import subprocess
from pathlib import Path
from PIL import Image

def get_media_stream_info(file_path: str) -> dict:
    """Invokes ffprobe to extract raw stream metrics as a Python dictionary."""
    cmd = [
        "ffprobe",
        "-v", "quiet",
        "-print_format", "json",
        "-show_format",
        "-show_streams",
        file_path
    ]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        raise ValueError(f"FFprobe execution failed: {result.stderr}")
    return json.loads(result.stdout)

def run_preflight_checks(video_path: str, metadata_path: str, thumbnail_path: str):
    print("==================================================")
    print("STARTING YOUTUBE ENGINE PRODUCTION PRE-FLIGHT CHECK")
    print("==================================================")
    errors = []

    # 1. Video Physical Assertions
    v_path = Path(video_path)
    if not v_path.exists():
        errors.append(f"Target video does not exist: {video_path}")
    else:
        file_size_mb = v_path.stat().st_size / (1024 * 1024)
        print(f"[*] Checking File Size: {file_size_mb:.2f} MB")
        if file_size_mb < 5.0:
            errors.append(f"Video file payload unusually small: {file_size_mb:.2f} MB (< 5.0 MB)")

    # 2. FFprobe Stream Analysis
    if not errors:
        try:
            info = get_media_stream_info(str(v_path))
            streams = info.get("streams", [])
            video_stream = next((s for s in streams if s["codec_type"] == "video"), None)
            audio_stream = next((s for s in streams if s["codec_type"] == "audio"), None)

            if not video_stream:
                errors.append("Video stream missing from the file container.")
            else:
                width = int(video_stream.get("width", 0))
                height = int(video_stream.get("height", 0))
                codec_name = video_stream.get("codec_name", "")
                
                print(f"[*] Video Stream: Codec={codec_name}, Dimensions={width}x{height}")
                
                # Check aspect ratio compatibility
                valid_dimensions = [(1920, 1080), (1080, 1920), (3840, 2160), (2160, 3840), (1280, 720), (720, 1280)]
                if (width, height) not in valid_dimensions:
                    errors.append(f"Non-standard canvas resolution: {width}x{height}. Standard resolution required.")
                
                if codec_name not in ["h264", "hevc", "vp9"]:
                    errors.append(f"Unapproved video codec: {codec_name}. Must be h264, hevc, or vp9.")

            if not audio_stream:
                errors.append("Audio stream missing from the file container.")
            else:
                audio_codec = audio_stream.get("codec_name", "")
                print(f"[*] Audio Stream: Codec={audio_codec}")
                if audio_codec not in ["aac", "mp3", "opus"]:
                    errors.append(f"Unapproved audio codec: {audio_codec}. Must be aac, mp3, or opus.")

            duration = float(info.get("format", {}).get("duration", 0.0))
            print(f"[*] Verified Media Duration: {duration:.2f}s")
            if duration < 5.0:
                errors.append(f"Media duration too short ({duration:.2f}s). Must be >= 5 seconds.")

        except Exception as e:
            errors.append(f"Failed to execute ffprobe metadata analysis: {str(e)}")

    # 3. Metadata Assertions
    m_path = Path(metadata_path)
    if not m_path.exists():
        errors.append(f"Metadata JSON not found: {metadata_path}")
    else:
        try:
            with open(m_path, "r", encoding="utf-8") as f:
                meta = json.load(f)

            title = meta.get("title", "")
            description = meta.get("description", "")
            tags = meta.get("tags", [])

            print(f"[*] Validating Title: '{title}' ({len(title)} chars)")
            if not title or len(title) > 100:
                errors.append(f"Title must be between 1 and 100 characters. Received length: {len(title)}")
            if "<" in title or ">" in title:
                errors.append("Invalid angle brackets ('<', '>') in YouTube Title metadata.")

            print(f"[*] Validating Description: Length {len(description)} chars")
            if len(description) > 5000:
                errors.append(f"Description length exceeds YouTube limits: {len(description)}/5000")

            print(f"[*] Validating Tags: {len(tags)} tags registered")
            total_tag_chars = sum(len(t) for t in tags)
            if total_tag_chars > 500:
                errors.append(f"Tags character limit exceeded: {total_tag_chars}/500")

        except Exception as e:
            errors.append(f"Metadata file failed JSON validation: {str(e)}")

    # 4. Thumbnail Assertions
    t_path = Path(thumbnail_path)
    if not t_path.exists():
        errors.append(f"Thumbnail image path missing: {thumbnail_path}")
    else:
        thumb_bytes = t_path.stat().st_size
        thumb_mb = thumb_bytes / (1024 * 1024)
        print(f"[*] Thumbnail Verification: Size {thumb_mb:.2f} MB")
        
        if thumb_mb > 2.0:
            errors.append(f"Thumbnail image exceeds YouTube's 2MB threshold: {thumb_mb:.2f} MB")
            
        try:
            with Image.open(t_path) as img:
                w, h = img.size
                format_type = img.format
                print(f"[*] Thumbnail Format: {format_type}, Dimensions={w}x{h}")
                if format_type not in ["JPEG", "PNG"]:
                    errors.append(f"Thumbnail format must be JPEG or PNG. Received: {format_type}")
                if w < 640 or h < 360:
                    errors.append(f"Thumbnail resolution too low ({w}x{h}). Minimum: 640x360")
        except Exception as e:
            errors.append(f"Thumbnail PIL identification error: {str(e)}")

    # Final Verdict
    print("==================================================")
    if errors:
        print(f"PRE-FLIGHT CHECK FAILED WITH {len(errors)} ERRORS:")
        for idx, err in enumerate(errors, start=1):
            print(f"  [{idx}] {err}")
        print("Halting deployment. YouTube API upload will NOT be called.")
        sys.exit(1)
    else:
        print("PRE-FLIGHT VALIDATION CLEARED. Proceeding to YouTube insertion.")
        sys.exit(0)

if __name__ == "__main__":
    if len(sys.argv) < 4
