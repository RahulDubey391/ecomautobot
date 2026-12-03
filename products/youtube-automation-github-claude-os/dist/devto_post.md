---
title: Building a Serverless Video Generation Pipeline with GitHub Actions and Claude
published: true
tags: python, devops, automation, ai
---

Running an automated video creation pipeline usually demands dedicated infrastructure: an always-on VPS or EC2 instance, task queues like Celery with Redis, and attached object storage. For batch workloads producing 1 to 3 videos a week, this introduces unnecessary operational overhead and monthly cloud bills.

However, standard GitHub Actions (GHA) runners give you 2 vCPUs, 7 GB of RAM, and 14 GB of SSD scratch space for up to 6 hours per job. On a free private repository tier (2,000 minutes/month), that compute allocation is more than enough to orchestrate LLM scripting, voiceover synthesis, and multi-track FFmpeg rendering completely serverless.

Here is how to design and run an autonomous video publishing pipeline using Claude 3.5 Sonnet, FFmpeg, and GitHub Actions.

---

### 1. Generating Structured Script Artifacts with Claude

Video rendering requires deterministic timing and structured assets. Rather than generating freeform markdown, instruct Claude 3.5 Sonnet to return a strictly typed JSON schema containing scenes, visual cues, and narration segments.

```python
import json
import anthropic

client = anthropic.Anthropic()

PROMPT = """
Generate a 60-second educational script on 'Distributed Consensus'.
Return ONLY a JSON array with objects containing:
- 'scene_id': integer
- 'narration': text to be spoken
- 'visual_keyword': search query for background footage
"""

response = client.messages.create(
    model="claude-3-5-sonnet-20241022",
    max_tokens=1000,
    temperature=0.7,
    system="You are an automated video producer. Output valid JSON only.",
    messages=[{"role": "user", "content": PROMPT}]
)

scenes = json.loads(response.content[0].text)
with open("scenes.json", "w") as f:
    json.dump(scenes, f, indent=2)
```

Once serialized, this payload drives your text-to-speech (TTS) engine (such as `edge-tts` or ElevenLabs) to output timestamped `.wav` files and synchronizable `.srt` subtitle files.

---

### 2. High-Efficiency FFmpeg Stitching on Constrained Runners

GHA runners do not provide hardware acceleration (no NVENC), so video rendering relies entirely on software encoding via `libx264`. To prevent runner timeouts and CPU throttling, optimize FFmpeg parameters for low memory overhead and high processing speed:

```bash
#!/usr/bin/env bash
set -euo pipefail

# Loop background video to match narration length, apply audio and subtitles
ffmpeg -y \
  -stream_loop -1 -i assets/background.mp4 \
  -i output/voiceover.mp3 \
  -vf "subtitles=output/captions.srt:force_style='FontSize=24,PrimaryColour=&H00FFFFFF'" \
  -c:v libx264 -preset veryfast -crf 22 \
  -c:a aac -b:a 192k \
  -shortest \
  -movflags +faststart \
  -pix_fmt yuv420p \
  output/final_render.mp4
```

Key flags for CI execution:
- `-preset veryfast`: Minimizes CPU cycle consumption on the 2-vCPU runner.
- `-movflags +faststart`: Relocates metadata to the beginning of the file, allowing YouTube to begin processing the moment the upload starts.
- `-shortest`: Truncates video playback automatically when the voiceover finishes.

---

### 3. Headless YouTube API Publishing via GHA Secrets

YouTube Data API v3 relies on OAuth2. Because CI/CD environments cannot open a local browser window to grant consent, you must execute a refresh-token grant inside your runner.

Store your `CLIENT_ID`, `CLIENT_SECRET`, and a pre-generated `REFRESH_TOKEN` in GitHub Secrets. Obtain a short-lived access token on the fly:

```python
import os
import requests

def get_access_token():
    url = "https://oauth2.googleapis.com/token"
    payload = {
        "client_id": os.environ["YOUTUBE_CLIENT_ID"],
        "client_secret": os.environ["YOUTUBE_CLIENT_SECRET"],
        "refresh_token": os.environ["YOUTUBE_REFRESH_TOKEN"],
        "grant_type": "refresh_token",
    }
    res = requests.post(url, data=payload)
    res.raise_for_status()
    return res.json()["access_token"]
```

Inject this token into the `Authorization: Bearer <token>` header when sending multipart upload requests to `https://www.googleapis.com/upload/youtube/v3/videos`.

---

### 4. The Orchestrator Workflow

Wire the whole pipeline together using a scheduled GitHub Actions cron job:

```yaml
name: Autonomous Video Pipeline

on:
  schedule:
    - cron: '0 14 * * 2' # Tuesdays at 14:00 UTC
  workflow_dispatch:

jobs:
  render-and-publish:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install FFmpeg
        run: sudo apt-get update && sudo apt-get install -y ffmpeg

      - name: Run Pipeline
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          YOUTUBE_CLIENT_ID: ${{ secrets.YOUTUBE_CLIENT_ID }}
          YOUTUBE_CLIENT_SECRET: ${{ secrets.YOUTUBE_CLIENT_SECRET }}
          YOUTUBE_REFRESH_TOKEN: ${{ secrets.YOUTUBE_REFRESH_TOKEN }}
        run: |
          pip install -r requirements.txt
          python src/generate_script.py
          python src/synthesize_audio.py
          ./scripts/render_video.sh
          python src/upload_youtube.py
```

---

### Taking It Further

This pattern turns GitHub Actions into an on-demand, serverless media pipeline that costs zero dollars in infrastructure overhead.

If you want the production-ready implementation, check out **[The Autonomous YouTube Engine: GitHub Actions & Claude Content Pipelines](https://rahuldubey15.gumroad.com/l/youtube-automation-github-claude-os)** ($19). It includes full end-to-end boilerplate for:
- Dynamic subtitle animation and word-by-word highlight shaders.
- Stock b-roll fetching integrations with Pexels/Pixabay APIs.
- Complete YouTube OAuth token setup scripts and automated metadata generation (tags, descriptions, and thumbnail compositing via Pillow).
- Pre-configured GitHub Actions workflows with caching layers to cut build times down to under 5 minutes.