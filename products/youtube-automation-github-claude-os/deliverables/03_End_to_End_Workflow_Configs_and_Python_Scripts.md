# Module 3: Complete GitHub Workflow YMLs & Python Rendering Scripts

This module provides the complete, production-hardened codebase for running an automated YouTube channel directly on GitHub Actions. It eliminates manual video production through a fully integrated pipeline: automated research, Claude 3.5 Sonnet scriptwriting, Edge-TTS audio synthesis, FFmpeg dynamic video rendering, and YouTube Data API v3 publishing.

---

## 1. System Architecture & Pipeline Flow

The entire engine executes within a single GitHub Actions runner instance (`ubuntu-latest`). The workflow runs on a cron schedule or via manual dispatch, persisting assets locally within the runner’s virtual disk before pushing the final artifact to YouTube.

```
┌────────────────────────────────────────────────────────┐
│ GitHub Actions Runner (ubuntu-latest)                  │
│                                                        │
│  [Step 1: Ingest]                                      │
│  NewsAPI / Reddit JSON ──────┐                         │
│                              ▼                         │
│  [Step 2: Scriptwriting]     Claude 3.5 Sonnet         │
│                              (Structured JSON Script)  │
│                              │                         │
│  [Step 3: Audio & Subtitles] ◄                         │
│  Edge-TTS Engine ────────────┼─► audio.mp3 + subs.srt  │
│                              │                         │
│  [Step 4: Media Composition] ◄                         │
│  Pexels API Stock Engine ────┼─► Dynamic B-Roll Chunks │
│                              ▼                         │
│  FFmpeg Processing Engine ───► final_render.mp4        │
│                              │                         │
│  [Step 5: Publishing]        ▼                         │
│  Google API Client ──────────┴─► YouTube Servers       │
└────────────────────────────────────────────────────────┘
```

### Data Contracts Between Scripts

| Stage | Input Artifact | Output Artifact | Format / Schema |
| :--- | :--- | :--- | :--- |
| **Research & Script** | Trending API Payload | `workspace/script.json` | JSON: `title`, `description`, `tags`, `scenes[]` |
| **Audio Engine** | `workspace/script.json` | `workspace/voice.mp3`, `workspace/subtitles.srt` | MP3 Audio (48kHz, 192kbps), SRT Subtitles |
| **Media Assembly** | `workspace/script.json` | `workspace/assets/` | MP4 B-Roll Clips (1080p, H.264) |
| **FFmpeg Composition**| Media, Voice, SRT | `workspace/final_output.mp4` | 1080x1920 (Vertical) or 1920x1080 (Landscape) |
| **Upload Pipeline** | `workspace/final_output.mp4` | YouTube URL / Video ID | Resumable chunked upload response |

---

## 2. GitHub Actions Workflow Configuration

Create this file at `.github/workflows/youtube_engine.yml`. It includes build caching, dependency provisioning, system-level font installations for FFmpeg rendering, and failure containment.

```yaml
name: Autonomous YouTube Pipeline Engine

on:
  schedule:
    # Runs Monday through Friday at 14:00 UTC
    - cron: '0 14 * * 1-5'
  workflow_dispatch:
    inputs:
      target_niche:
        description: 'Specific niche or topic override (Leave blank for automated discovery)'
        required: false
        default: ''
        type: string
      video_mode:
        description: 'Video aspect ratio and target format'
        required: true
        default: 'shorts'
        type: choice
        options:
          - shorts
          - landscape

concurrency:
  group: youtube-pipeline-production
  cancel-in-progress: false

jobs:
  build-and-publish:
    runs-on: ubuntu-latest
    timeout-minutes: 45

    steps:
      - name: Check Out Repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 1

      - name: Set Up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install System Dependencies & Fonts
        run: |
          sudo apt-get update
          sudo apt-get install -y --no-install-recommends \
            ffmpeg \
            fonts-montserrat \
            fonts-liberation \
            mediainfo
          fc-cache -fv

      - name: Install Python Package Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install \
            anthropic==0.25.7 \
            edge-tts==6.1.12 \
            google-api-python-client==2.131.0 \
            google-auth-oauthlib==1.2.0 \
            google-auth-httplib2==0.2.0 \
            requests==2.32.3

      - name: Initialize Workspace Directory
        run: |
          mkdir -p workspace/assets
          mkdir -p workspace/logs

      - name: Execute Topic Ingestion & Claude 3.5 Generation
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          NEWS_API_KEY: ${{ secrets.NEWS_API_KEY }}
          OVERRIDE_NICHE: ${{ inputs.target_niche }}
          VIDEO_MODE: ${{ inputs.video_mode || 'shorts' }}
        run: |
          python engine/generate_script.py

      - name: Execute Audio Synthesis & Subtitle Generation
        run: |
          python engine/audio_subtitles.py

      - name: Ingest Visual Assets & Render Composition
        env:
          PEXELS_API_KEY: ${{ secrets.PEXELS_API_KEY }}
          VIDEO_MODE: ${{ inputs.video_mode || 'shorts' }}
        run: |
          python engine/render_video.py

      - name: Upload Video to YouTube via Data API v3
        env:
          YOUTUBE_CLIENT_SECRET_JSON: ${{ secrets.YOUTUBE_CLIENT_SECRET_JSON }}
          YOUTUBE_REFRESH_TOKEN: ${{ secrets.YOUTUBE_REFRESH_TOKEN }}
        run: |
          python engine/upload_youtube.py

      - name: Upload Build Artifacts on Pipeline Failure
        if: failure()
        uses: actions/upload-artifact@v4
        with:
          name: debug-failure-artifacts
          path: |
            workspace/*.json
            workspace/*.srt
            workspace/logs/
          retention-days: 5
```

---

## 3. Modular Python Scripts

Place all scripts inside an `engine/` directory within your repository root.

### Script 1: Topic Research & Claude 3.5 Scriptwriting (`engine/generate_script.py`)

This script aggregates news sources and leverages `claude-3-5-sonnet-20241022` to return a strictly typed JSON structure containing the script, metadata, visual search queries, and timing cues.

```python
import os
import sys
import json
import requests
from anthropic import Anthropic

def fetch_trending_topic(api_key: str, fallback_query: str = "artificial intelligence technology") -> dict:
    """Fetches high-signal news topics from NewsAPI or falls back to curated queries."""
    if not api_key:
        return {
            "title": "The Quantum Computing Breakthrough",
            "description": "Scientists achieve major quantum coherence milestone."
        }
    
    url = f"https://newsapi.org/v2/everything?q={fallback_query}&sortBy=relevancy&pageSize=5&language=en&apiKey={api_key}"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        articles = data.get("articles", [])
        if articles:
            return {
                "title": articles[0]["title"],
                "description": articles[0]["description"]
            }
    except Exception as e:
        print(f"[WARN] NewsAPI fetching failed: {e}. Falling back to default topic.")
    
    return {
        "title": fallback_query.title(),
        "description": f"Deep dive into the latest developments in {fallback_query}."
    }

def generate_script_with_claude(topic: dict, mode: str) -> dict:
    """Invokes Claude 3.5 Sonnet to construct a production script in JSON format."""
    client = Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])
    
    target_duration = "50 seconds" if mode == "shorts" else "8 minutes"
    word_count = "130 words" if mode == "shorts" else "1200 words"

    system_prompt = (
        "You are an elite YouTube content director and algorithm optimization specialist. "
        "Your task is to write high-retention video scripts that strictly adhere to a valid JSON schema. "
        "Never include conversational filler, explanations, or markdown fences outside the JSON object. "
        "Respond ONLY with valid, parseable JSON."
    )

    user_prompt = f"""
Create a highly engaging YouTube script based on this seed topic:
Title: {topic['title']}
Context: {topic['description']}
Format: {mode.upper()}
Target Duration: {target_duration}
Strict Target Word Count: {word_count}

Output the response strictly matching this JSON schema:
{{
  "title": "High CTR, SEO-optimized title under 70 characters without clickbait falsehoods",
  "description": "Exhaustive description with chapters, search keywords, and attribution (150 words)",
  "tags": ["tag1", "tag2", "tag3", "tag4", "tag5", "tag6"],
  "category_id": "28",
  "scenes": [
    {{
      "scene_id": 1,
      "narration": "Exact verbal script to be read by the TTS engine. No brackets or sound directions.",
      "visual_query": "Single concrete visual term for stock footage search (e.g., 'server room', 'microchip')"
    }}
  ]
}}

Requirements:
- Ensure narration is continuous, clear, and paced for engaging delivery.
- Split scenes logically into 3-5 second segments to maintain visual velocity.
- Ensure the scene count supports the target word count.
"""

    response = client.messages.create(
        model="claude-3-5-sonnet-20241022",
        max_tokens=4000,
        temperature=0.3,
        system=system_prompt,
        messages=[{"role": "user", "content": user_prompt}]
    )

    raw_content = response.content[0].text.strip()
    
    # Strip potential markdown fences if present
    if raw_content.startswith("```json"):
        raw_content = raw_content[7:]
    if raw_content.endswith("```"):
        raw_content = raw_content[:-3]
    
    return json.loads(raw_content.strip())

def main():
    override_niche = os.getenv("OVERRIDE_NICHE", "").strip()
    video_mode = os.getenv("VIDEO_MODE", "shorts").strip().lower()
    news_key = os.getenv("NEWS_API_KEY", "").strip()
    
    query = override_niche if override_niche else "technology innovations"
    print(f"[INFO] Initializing research phase for niche: {query}")
    
    topic = fetch_trending_topic(news_key, fallback_query=query)
    print(f"[INFO] Ingested Seed Topic: {topic['title']}")
    
    print("[INFO] Querying Claude 3.5 Sonnet for structured script...")
    script_data = generate_script_with_claude(topic, video_mode)
    
    os.makedirs("workspace", exist_ok=True)
    with open("workspace/script.json", "w", encoding="utf-8") as f:
        json.dump(script_data, f, indent=2, ensure_ascii=False)
        
    print(f"[SUCCESS] Script saved to workspace/script.json. Title: {script_data['title']}")

if __name__ == "__main__":
    main()
```

---

### Script 2: Voiceover & Precise Subtitle Engine (`engine/audio_subtitles.py`)

This script processes the scene narration generated by Claude, compiles it into a unified audio file using `edge-tts`, and extracts exact word-level boundaries to write an SRT file formatted specifically for high-retention subtitle rendering.

```python
import os
import sys
import json
import asyncio
import edge_tts

VOICE = "en-US-ChristopherNeural"  # Professional, authoritative tone
RATE = "+0%"
VOLUME = "+0%"

def srt_timestamp(microseconds: int) -> str:
    """Converts 100-nanosecond/microsecond values into an SRT formatted timecode."""
    total_seconds = microseconds / 10_000_000
    hours = int(total_seconds // 3600)
    minutes = int((total_seconds % 3600) // 60)
    seconds = int(total_seconds % 60)
    millis = int((total_seconds - int(total_seconds)) * 1000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d},{millis:03d}"

async def generate_speech_and_subtitles(full_text: str, audio_path: str, srt_path: str):
    """Executes Edge-TTS generation and maps word-level timing offsets into an SRT file."""
    communicate = edge_tts.Communicate(full_text, VOICE, rate=RATE, volume=VOLUME)
    submaker = edge_tts.SubMaker()
    
    with open(audio_path, "wb") as audio_file:
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_file.write(chunk["data"])
            elif chunk["type"] == "WordBoundary":
                submaker.create_sub((chunk["offset"], chunk["duration"]), chunk["text"])

    # Build formatted SRT output
    with open(srt_path, "w", encoding="utf-8") as srt_file:
        counter = 1
        for start, end, text in submaker.subtitles:
            start_fmt = srt_timestamp(start)
            end_fmt = srt_timestamp(end)
            srt_file.write(f"{counter}\n{start_fmt} --> {end_fmt}\n{text.strip()}\n\n")
            counter += 1

def main():
    if not os.path.exists("workspace/script.json"):
        print("[ERROR] workspace/script.json not found. Run generate_script.py first.")
        sys.exit(1)
        
    with open("workspace/script.json", "r", encoding="utf-8") as f:
        data = json.load(f)
        
    scenes = data.get("scenes", [])
    full_narration = " ".join([scene["narration"].strip() for scene in scenes])
    
    print(f"[INFO] Synthesizing speech for {len(scenes)} scenes ({len(full_narration.split())} words)...")
    
    audio_output = "workspace/voice.mp3"
    srt_output = "workspace/subtitles.srt"
    
    asyncio.run(generate_speech_and_subtitles(full_narration, audio_output, srt_output))
    
    if os.path.exists(audio_output) and os.path.getsize(audio_output) > 0:
        print(f"[SUCCESS] Audio generated at {audio_output}")
        print(f"[SUCCESS] Subtitles synced to {srt_output}")
    else:
        print("[ERROR] Audio synthesis failed.")
        sys.exit(1)

if __name__ == "__main__":
    main()
```

---

### Script 3: FFmpeg Composition Engine (`engine/render_video.py`)

This script fetches context-relevant B-roll using the Pexels API, adapts video scaling based on the targeted format (`shorts` vs `landscape`), normalizes framerates, handles transitions, and compiles subtitles with high-contrast drop-shadow typography.

```python
import os
import sys
import json
import random
import subprocess
import requests

def get_broll_clip(query: str, api_key: str, output_path: str, mode: str = "shorts"):
    """Fetches a high-definition stock video matching the semantic visual query."""
    headers = {"Authorization": api_key}
    orientation = "portrait" if mode == "shorts" else "landscape"
    url = f"https://api.pexels.com/videos/search?query={query}&orientation={orientation}&per_page=5"
    
    try:
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()
        data = response.json()
        
        videos = data.get("videos", [])
        if not videos:
            fallback_url = f"https://api.pexels.com/videos/search?query=technology&orientation={orientation}&per_page=5"
            videos = requests.get(fallback_url, headers=headers, timeout=15).json().get("videos", [])
            
        video_files = videos[0]["video_files"]
        target_width = 1080 if mode == "shorts" else 1920
        target_height = 1920 if mode == "shorts" else 1080
        
        # Pick the video file that closest matches target dimension
        best_match = None
        for vf in video_files:
            if vf.get("width") == target_width and vf.get("height") == target_height:
                best_match = vf["link"]
                break
        if not best_match:
            best_match = video_files[0]["link"]
            
        clip_data = requests.get(best_match, stream=True, timeout=30)
        with open(output_path, "wb") as f:
            for chunk in clip_data.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
        return True
    except Exception as e:
        print(f"[WARN] Failed to fetch B-Roll for query '{query}': {e}")
        return False

def get_audio_duration(audio_path: str) -> float:
    """Uses ffprobe to obtain exact audio duration in seconds."""
    cmd = [
        "ffprobe", "-v", "error", "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1", audio_path
    ]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=True)
    return float(result.stdout.strip())

def render_pipeline():
    mode = os.getenv("VIDEO_MODE", "shorts").strip().lower()
    pexels_key = os.getenv("PEXELS_API_KEY", "").strip()
    
    with open("workspace/script.json", "r", encoding="utf-8") as f:
        script_data = json.load(f)
        
    scenes = script_data.get("scenes", [])
    total_scenes = len(scenes)
    
    audio_file = "workspace/voice.mp3"
    subtitles_file = "workspace/subtitles.srt"
    final_output = "workspace/final_output.mp4"
    
    total_duration = get_audio_duration(audio_file)
    duration_per_clip = total_duration / max(1, total_scenes)
    
    print(f"[INFO] Total Audio Length: {total_duration:.2f}s across {total_scenes} visual segments.")
    
    segment_paths = []
    for i, scene in enumerate(scenes):
        query = scene.get("visual_query", "abstract background")
        raw_clip = f"workspace/assets/raw_{i}.mp4"
        norm_clip = f"workspace/assets/norm_{i}.mp4"
        
        print(f"[INFO] Fetching B-roll for scene {i+1}: {query}")
        success = get_broll_clip(query, pexels_key, raw_clip, mode)
        if not success or not os.path.exists(raw_clip):
            # Generate a solid color fallback frame if network fetch drops
            subprocess.run([
                "ffmpeg", "-y", "-f", "lavfi", "-i", f"color=c=black:s={1080 if mode=='shorts' else 1920}x{1920 if mode=='shorts' else 1080}:d={duration_per_clip + 1}",
                "-c:v", "libx264", "-t", str(duration_per_clip + 1), raw_clip
            ], check=True)

        # Scale, crop to fill canvas, conform FPS to 30, remove native audio
        scale_filter = (
            f"scale={1080}:{1920}:force_original_aspect_ratio=increase,"
            f"crop={1080}:{1920},setsar=1,fps=30"
        ) if mode == "shorts" else (
            f"scale={1920}:{1080}:force_original_aspect_ratio=increase,"
            f"crop={1920}:{1080},setsar=1,fps=30"
        )

        subprocess.run([
            "ffmpeg", "-y", "-stream_loop", "3", "-i", raw_clip,
            "-vf", scale_filter,
            "-t", str(duration_per_clip),
            "-an", "-c:v", "libx264", "-preset", "veryfast", "-crf", "22",
            norm_clip
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        
        segment_paths.append(norm_clip)

    # Write segment manifest for ffmpeg concat
    concat_list = "workspace/assets/concat.txt"
    with open(concat_list, "w", encoding="utf-8") as f:
        for path in segment_paths:
            f.write(f"file '{os.path.abspath(path)}'\n")

    unsubbed_video = "workspace/assets/unsubbed_combined.mp4"
    
    # 1. Stitch visual tracks
    subprocess.run([
        "ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", concat_list,
        "-c:v", "libx264", "-preset", "fast", unsubbed_video
    ], check=True)

    # 2. Burn subtitles and combine final audio
    # Montserrat font with solid drop shadow, upper center position for shorts retention
    font_style = (
        "FontName=Montserrat,FontSize=18,PrimaryColour=&H00FFFFFF,"
        "OutlineColour=&H00000000,BackColour=&H80000000,Bold=1,"
        "BorderStyle=1,Outline=2,Shadow=2,Alignment=2,MarginV=120"
    ) if mode == "shorts" else (
        "FontName=Montserrat,FontSize=14,PrimaryColour=&H00FFFFFF,"
        "OutlineColour=&H00000000,BackColour=&H80000000,Bold=1,"
        "BorderStyle=1,Outline=2,Shadow=2,Alignment=2,MarginV=40"
    )

    ffmpeg_render_cmd = [
        "ffmpeg", "-y",
        "-i", unsubbed_video,
        "-i", audio_file,
        "-vf", f"subtitles={subtitles_file}:force_style='{font_style}'",
        "-c:v", "libx264",
        "-preset", "medium",
        "-crf", "19",
        "-c:a", "aac",
        "-b:a", "192k",
        "-shortest",
        final_output
    ]

    print("[INFO] Executing final composition & subtitle rendering...")
    subprocess.run(ffmpeg_render_cmd, check=True)
    print(f"[SUCCESS] Final render completed successfully: {final_output}")

if __name__ == "__main__":
    render_pipeline()
```

---

### Script 4: YouTube Data API v3 Publisher (`engine/upload_youtube.py`)

This script uses the official Google APIs Client Library to authenticate via a refreshed OAuth2 token and perform a chunked, resumable upload. This guarantees delivery even if network drops occur within the GitHub Actions environment.

```python
import os
import sys
import json
import http.client
import time
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
from googleapiclient.errors import HttpError

RETRIABLE_STATUS_CODES = [500, 502, 503, 504]
RETRIABLE_EXCEPTIONS = (httplib2.HttpLib2Error if 'httplib2' in sys.modules else Exception,)

def initialize_youtube_service():
    """Initializes and returns the authenticated YouTube v3 service instance."""
    client_secret_raw = os.getenv("YOUTUBE_CLIENT_SECRET_JSON")
    refresh_token = os.getenv("YOUTUBE_REFRESH_TOKEN")

    if not client_secret_raw or not refresh_token:
        print("[FATAL] Missing YouTube API authorization secrets.")
        sys.exit(1)

    client_info = json.loads(client_secret_raw)
    web_or_installed = client_info.get("installed") or client_info.get("web")
    
    client_id = web_or_installed["client_id"]
    client_secret = web_or_installed["client_secret"]
    token_uri = web_or_installed.get("token_uri", "https://oauth2.googleapis.com/token")

    creds = Credentials(
        None,
        refresh_token=refresh_token,
        token_uri=token_uri,
        client_id=client_id,
        client_secret=client_secret
    )
    
    return build("youtube", "v3", credentials=creds)

def resumable_upload(insert_request):
    """Executes the resumable chunked upload loop to handle intermittent transport errors."""
    response = None
    error = None
    retry = 0
    
    print("[INFO] Initializing resumable byte stream transmission...")
    while response is None:
        try:
            status, response = insert_request.next_chunk()
            if status:
                print(f"[INFO] Uploaded {int(status.progress() * 100)}%...")
        except HttpError as e:
            if e.resp.status in RETRIABLE_STATUS_CODES:
                error = f"A retriable HTTP error {e.resp.status} occurred:\n{e.content}"
            else:
                raise
        except Exception as e:
            error = f"A network transport error occurred: {e}"

        if error:
            print(f"[WARN] {error}")
            retry += 1
            if retry > 10:
                print("[FATAL] Exceeded maximum network retries. Aborting.")
                sys.exit(1)
            sleep_seconds = 2 ** retry
            print(f"[INFO] Backing off. Sleeping for {sleep_seconds} seconds.")
            time.sleep(sleep_seconds)
            error = None
            
    print(f"[SUCCESS] Video published! Video ID: {response.get('id')}")
    print(f"Watch URL: https://www.youtube.com/watch?v={response.get('id')}")

def main():
    metadata_path = "workspace/script.json"
    video_path = "workspace/final_output.mp4"

    if not os.path.exists(metadata_path) or not os.path.exists(video_path):
        print("[FATAL] Target render artifacts not found in workspace.")
        sys.exit(1)

    with open(metadata_path, "r", encoding="utf-8") as f:
        meta = json.load(f)

    youtube = initialize_youtube_service()

    # Base upload parameters
    body = {
        "snippet": {
            "title": meta.get("title", "Autonomous Intelligence Update")[:100],
            "description": meta.get("description", "")[:5000],
            "tags": meta.get("tags", [])[:500],
            "categoryId": str(meta.get("category_id", "28"))
        },
        "status": {
            "privacyStatus": "public",
            "selfDeclaredMadeForKids": False
        }
    }

    # 10MB chunk boundary configuration
    media = MediaFileUpload(
        video_path,
        mimetype="video/mp4",
        chunksize=1024 * 1024 * 10,
        resumable=True
    )

    insert_request = youtube.videos().insert(
        part=",".join(body.keys()),
        body=body
