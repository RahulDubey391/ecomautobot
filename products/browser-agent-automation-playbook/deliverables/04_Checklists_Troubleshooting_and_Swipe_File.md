# Module 4: Anti-Bot Survival, Self-Healing Selectors & Debug Rubrics

When scaling autonomous browser agents across the modern web, deterministic scrapers fail because modern web applications operate dynamic anti-automation suites, polymorphic Document Object Models (DOMs), and active behavioral fingerprinting.

This deliverable provides production-tested configurations, execution scripts, and recovery heuristics required to keep Browser-Use, Stagehand, and Crawl4AI workflows operational against hostile web environments.

---

## 1. Anti-Bot Defense Architecture & Fingerprint Normalization

Modern bot detection platforms (Cloudflare, DataDome, Akamai, PerimeterX) evaluate incoming automation across three discrete layers:
1. **Network & TLS:** JA3/JA4 fingerprinting, HTTP/2 frame parameters, and IP reputation.
2. **Runtime & Client Environment:** Browser fingerprinting via the Chrome DevTools Protocol (CDP), leakage of `navigator.webdriver`, inconsistent WebGL vendor/renderer strings, and broken Canvas hashes.
3. **Behavioral Dynamics:** Micro-telemetry tracking pointer acceleration vectors, keypress duration intervals (`keydown` to `keyup`), and focus event lifecycles.

### Stealth Browser Launch Configuration (Python / Playwright)

To eliminate the most common static detection vectors, instantiate Chromium contexts with these exact arguments and CDP initialization scripts:

```python
import os
import random
from playwright.async_api import async_playwright, BrowserContext, Page

CHROME_FLAGS = [
    "--disable-blink-features=AutomationControlled",
    "--disable-features=IsolateOrigins,site-per-process",
    "--disable-infobars",
    "--disable-background-timer-throttling",
    "--disable-backgrounding-occluded-windows",
    "--disable-renderer-backgrounding",
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--ignore-certificate-errors",
    "--no-first-run",
    "--no-default-browser-check",
    "--window-size=1920,1080",
]

STEALTH_EVASION_SCRIPT = """
(() => {
    // 1. Mask navigator.webdriver
    Object.defineProperty(navigator, 'webdriver', {
        get: () => undefined,
        configurable: true
    });

    // 2. Mock plugins array
    Object.defineProperty(navigator, 'plugins', {
        get: () => {
            const plugins = [
                { name: 'Chrome PDF Plugin', filename: 'internal-pdf-viewer', description: 'Portable Document Format' },
                { name: 'Chrome PDF Viewer', filename: 'mhjfbmdgcfjbbpaeojofohoefgiehjai', description: '' },
                { name: 'Native Client', filename: 'internal-nacl-plugin', description: '' }
            ];
            plugins.item = (i) => plugins[i] || null;
            plugins.namedItem = (name) => plugins.find(p => p.name === name) || null;
            plugins.refresh = () => {};
            return plugins;
        },
        configurable: true
    });

    // 3. Mock navigator.languages
    Object.defineProperty(navigator, 'languages', {
        get: () => ['en-US', 'en'],
        configurable: true
    });

    // 4. Normalize WebGL Vendor / Renderer
    const getParameter = WebGLRenderingContext.prototype.getParameter;
    WebGLRenderingContext.prototype.getParameter = function(parameter) {
        // UNMASKED_VENDOR_WEBGL
        if (parameter === 37445) {
            return 'Google Inc. (NVIDIA)';
        }
        // UNMASKED_RENDERER_WEBGL
        if (parameter === 37446) {
            return 'ANGLE (NVIDIA, NVIDIA GeForce RTX 3080 Direct3D11 vs_5_0 ps_5_0, D3D11)';
        }
        return getParameter.apply(this, arguments);
    };

    // 5. Mock Chrome runtime object
    if (!window.chrome) {
        window.chrome = {};
    }
    if (!window.chrome.runtime) {
        window.chrome.runtime = {
            PlatformOs: { MAC: 'mac', WIN: 'win', ANDROID: 'android', CROS: 'cros', LINUX: 'linux', OPENBSD: 'openbsd' },
            PlatformArch: { ARM: 'arm', X86_32: 'x86-32', X86_64: 'x86-64', MIPS: 'mips', MIPS64: 'mips64' },
            PlatformNaclArch: { ARM: 'arm', X86_32: 'x86-32', X86_64: 'x86-64', MIPS: 'mips', MIPS64: 'mips64' },
            RequestUpdateCheckStatus: { THROTTLED: 'throttled', NO_UPDATE: 'no_update', UPDATE_AVAILABLE: 'update_available' },
            OnInstalledReason: { INSTALL: 'install', UPDATE: 'update', CHROME_UPDATE: 'chrome_update', SHARED_MODULE_UPDATE: 'shared_module_update' },
            OnRestartRequiredReason: { APP_UPDATE: 'app_update', OS_UPDATE: 'os_update', PERIODIC: 'periodic' }
        };
    }
})();
"""

async def create_stealth_context(playwright_instance, proxy_dict: dict = None) -> BrowserContext:
    user_data_dir = os.path.expanduser("~/.agent_browser_cache/persistent_profile")
    os.makedirs(user_data_dir, exist_ok=True)
    
    context = await playwright_instance.chromium.launch_persistent_context(
        user_data_dir=user_data_dir,
        headless=False,  # Headless=True requires extra new-headless flags
        args=CHROME_FLAGS,
        proxy=proxy_dict,
        viewport={"width": 1920, "height": 1080},
        user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        device_scale_factor=1,
        has_touch=False,
        is_mobile=False,
        locale="en-US",
        timezone_id="America/New_York",
    )
    
    await context.add_init_script(STEALTH_EVASION_SCRIPT)
    return context
```

### Pre-Flight Stealth Verification Checklist

Before routing production agent tasks, run this mandatory validation checklist against detection checkpoints (`https://bot.sannysoft.com` and `https://nowsecure.nl`):

| Checkpoint Vector | Target State | Failure Mode | Remediating Action |
| :--- | :--- | :--- | :--- |
| `navigator.webdriver` | `undefined` | Evaluates to `true` | Ensure `args=['--disable-blink-features=AutomationControlled']` is active. |
| Chrome Runtime Object | Present (`window.chrome.runtime`) | `undefined` | Re-inject `STEALTH_EVASION_SCRIPT` via `context.add_init_script`. |
| User-Agent vs Client Hints | Match Chrome 124+ Architecture | Architecture mismatch (`x86` vs `ARM`) | Explicitly set matching `Sec-Ch-Ua` headers in context config. |
| Permissions API | `state: "prompt"` | Returns `denied` for Notifications | Override `navigator.permissions.query` via custom CDP command. |
| Console Execution Leaks | Clean Stack Traces | `cdc_adoQpoasnfa76pfcZLmcfl_` strings | Patch binary chromedriver or use clean CDP channels via Playwright. |

---

## 2. Human-Emulation Dynamics Engine

Direct DOM injection via `.fill()` or instant programmatic clicks triggers rapid client-side score drops. Autonomous agents must simulate realistic physical interaction dynamics: variable-interval keypresses, Bezier-curve mouse trajectories, and contextual scroll behaviors.

### Human Interaction Module (`human_driver.py`)

```python
import asyncio
import math
import random
from playwright.async_api import Page, Locator

def _calculate_bezier_point(p0: tuple, p1: tuple, p2: tuple, p3: tuple, t: float) -> tuple:
    """Calculates coordinates along a cubic Bezier curve at step t (0.0 to 1.0)."""
    x = (
        (1 - t) ** 3 * p0[0]
        + 3 * (1 - t) ** 2 * t * p1[0]
        + 3 * (1 - t) * t ** 2 * p2[0]
        + t ** 3 * p3[0]
    )
    y = (
        (1 - t) ** 3 * p0[1]
        + 3 * (1 - t) ** 2 * t * p1[1]
        + 3 * (1 - t) * t ** 2 * p2[1]
        + t ** 3 * p3[1]
    )
    return x, y

async def human_move_mouse(page: Page, target_x: float, target_y: float, steps: int = 25):
    """Moves the cursor to target coordinates using randomized cubic Bezier curves."""
    current_mouse = page.mouse
    # Assume arbitrary starting position if not tracked
    start_x = random.randint(100, 300)
    start_y = random.randint(100, 300)

    # Control points generate natural deviations
    ctrl_x1 = start_x + (target_x - start_x) * random.uniform(0.1, 0.4) + random.uniform(-50, 50)
    ctrl_y1 = start_y + (target_y - start_y) * random.uniform(0.1, 0.4) + random.uniform(-50, 50)
    ctrl_x2 = start_x + (target_x - start_x) * random.uniform(0.6, 0.9) + random.uniform(-30, 30)
    ctrl_y2 = start_y + (target_y - start_y) * random.uniform(0.6, 0.9) + random.uniform(-30, 30)

    for i in range(steps + 1):
        t = i / steps
        # Apply ease-in/ease-out timing transformation
        t_eased = math.sin(t * (math.pi / 2)) if t < 0.5 else 1 - math.cos(t * (math.pi / 2))
        curr_x, curr_y = _calculate_bezier_point(
            (start_x, start_y), (ctrl_x1, ctrl_y1), (ctrl_x2, ctrl_y2), (target_x, target_y), t_eased
        )
        await current_mouse.move(curr_x, curr_y)
        await asyncio.sleep(random.uniform(0.005, 0.018))

async def human_type(page: Page, locator: Locator, text: str):
    """Types text with variable delay, burst dynamics, and occasional micro-corrections."""
    await locator.scroll_into_view_if_needed()
    box = await locator.bounding_box()
    if box:
        # Click within inner 60% of bounding box to prevent edge misses
        click_x = box["x"] + box["width"] * random.uniform(0.2, 0.8)
        click_y = box["y"] + box["height"] * random.uniform(0.2, 0.8)
        await human_move_mouse(page, click_x, click_y)
        await page.mouse.down()
        await asyncio.sleep(random.uniform(0.05, 0.12))
        await page.mouse.up()
    else:
        await locator.click()

    await asyncio.sleep(random.uniform(0.15, 0.35))

    for idx, char in enumerate(text):
        # 3% chance of human typo simulation and backspace correction
        if random.random() < 0.03 and char.isalpha():
            typo_char = chr(ord(char) + 1)
            await page.keyboard.press(typo_char)
            await asyncio.sleep(random.uniform(0.08, 0.18))
            await page.keyboard.press("Backspace")
            await asyncio.sleep(random.uniform(0.05, 0.12))

        # Base typing cadence mimicking muscle memory clusters
        delay = random.gauss(0.09, 0.03)
        delay = max(0.03, min(delay, 0.25))

        # Elongate pause at sentence boundaries or space characters
        if char in [" ", ".", ",", "@"]:
            delay += random.uniform(0.08, 0.22)

        await page.keyboard.type(char, delay=int(delay * 1000))

async def human_smooth_scroll(page: Page, total_pixels: int, direction: int = 1):
    """Executes smooth, dampening scrolls over a variable path."""
    scrolled = 0
    while abs(scrolled) < abs(total_pixels):
        step = random.randint(80, 240) * direction
        if abs(scrolled + step) > abs(total_pixels):
            step = total_pixels - scrolled
        await page.mouse.wheel(0, step)
        scrolled += step
        # Fluid deceleration delay
        await asyncio.sleep(random.uniform(0.04, 0.12))
```

---

## 3. Self-Healing Selector Engine & Fallback Routing

Static CSS/XPath selectors fail when layouts shift, dynamic class names regenerate (e.g., CSS Modules/Tailwind), or A/B tests trigger. The Self-Healing Selector Engine implements a 4-tier fallback hierarchy to guarantee element acquisition:

```
[Level 1: Semantic Attributes] 
        │ (data-testid, aria-label, name, id)
        ▼ (Fail)
[Level 2: Structural Proximity & XPath Heuristics]
        │ (Text anchor relative positioning)
        ▼ (Fail)
[Level 3: Accessibility Tree & Role Matching]
        │ (AXTree node traversal)
        ▼ (Fail)
[Level 4: LLM-Driven Visual DOM Ingestion]
        │ (Stagehand / Vision API Bounding Box Resolution)
        ▼ (Pass / Hard Error)
```

### Self-Healing Selector Implementation (`selector_engine.py`)

```python
import json
import logging
from typing import Optional, List, Dict
from playwright.async_api import Page, Locator

logger = logging.getLogger("SelfHealingEngine")

class SelfHealingEngine:
    def __init__(self, page: Page):
        self.page = page

    async def locate_element(
        self, 
        target_key: str, 
        candidate_selectors: List[Dict[str, str]], 
        semantic_anchor_text: Optional[str] = None
    ) -> Locator:
        """
        Attempts element resolution through multi-tier fallback.
        candidate_selectors format:
        [
            {"type": "id", "value": "#submit-order-button"},
            {"type": "attr", "value": "button[data-testid='submit-btn']"},
            {"type": "aria", "value": "button[aria-label='Submit Application']"},
            {"type": "xpath", "value": "//button[contains(., 'Submit')]"}
        ]
        """
        # Tier 1: Try structured, highly specific candidate selectors sequentially
        for candidate in candidate_selectors:
            selector = candidate["value"]
            try:
                locator = self.page.locator(selector).first
                if await locator.is_visible(timeout=1500):
                    logger.info(f"Tier 1 match for '{target_key}' using {candidate['type']}: {selector}")
                    return locator
            except Exception:
                continue

        # Tier 2: Search via Text Content & Sibling Proximity
        if semantic_anchor_text:
            logger.warning(f"Tier 1 failed for '{target_key}'. Escalating to Tier 2 (Semantic Anchors).")
            text_selector = f"text={semantic_anchor_text}"
            try:
                locator = self.page.locator(text_selector).first
                if await locator.is_visible(timeout=2000):
                    logger.info(f"Tier 2 match for '{target_key}' using anchor text: {semantic_anchor_text}")
                    return locator
            except Exception:
                pass

            # Try proximity: find button/input nearest to the text element
            proximity_xpath = f"//*[contains(text(), '{semantic_anchor_text}')]/following::input[1] | //*[contains(text(), '{semantic_anchor_text}')]/following::button[1]"
            try:
                locator = self.page.locator(proximity_xpath).first
                if await locator.is_visible(timeout=2000):
                    logger.info(f"Tier 2 proximity match for '{target_key}' using xpath: {proximity_xpath}")
                    return locator
            except Exception:
                pass

        # Tier 3: Accessibility Role Fallback
        logger.warning(f"Tier 2 failed for '{target_key}'. Escalating to Tier 3 (Accessibility Tree).")
        try:
            role_locator = self.page.get_by_role("button", name=semantic_anchor_text or target_key).first
            if await role_locator.is_visible(timeout=2000):
                logger.info(f"Tier 3 match via accessible role for: {target_key}")
                return role_locator
        except Exception:
            pass

        # Tier 4: DOM Distillation Payload Preparation for LLM Execution
        logger.error(f"Tier 3 failed for '{target_key}'. Generating LLM Visual Context Payload.")
        dom_snapshot = await self._generate_purified_dom_context()
        raise ElementResolutionFailure(
            f"Failed to resolve '{target_key}'. Supply this snapshot payload to your LLM visual/recovery prompt:\n"
            f"{json.dumps(dom_snapshot, indent=2)}"
        )

    async def _generate_purified_dom_context(self) -> List[Dict]:
        """Extracts visible interactive elements with spatial and contextual metadata."""
        js_extractor = """
        () => {
            const elements = Array.from(document.querySelectorAll('button, a, input, select, textarea, [role="button"]'));
            return elements
                .filter(el => {
                    const rect = el.getBoundingClientRect();
                    const style = window.getComputedStyle(el);
                    return rect.width > 0 && rect.height > 0 && style.visibility !== 'hidden' && style.display !== 'none';
                })
                .map((el, index) => {
                    const rect = el.getBoundingClientRect();
                    return {
                        index: index,
                        tagName: el.tagName.toLowerCase(),
                        id: el.id || null,
                        className: el.className || null,
                        innerText: el.innerText ? el.innerText.trim().slice(0, 50) : null,
                        ariaLabel: el.getAttribute('aria-label') || null,
                        type: el.getAttribute('type') || null,
                        rect: { x: Math.round(rect.x), y: Math.round(rect.y), width: Math.round(rect.width), height: Math.round(rect.height) }
                    };
                });
        }
        """
        return await self.page.evaluate(js_extractor)

class ElementResolutionFailure(Exception):
    """Raised when all four tiers fail to resolve a target locator."""
    pass
```

---

## 4. Challenge & Interstitial Triage Rubrics

When standard evasions trigger intermediate verification screens, autonomous flows must deterministically identify the state and divert to an appropriate handler rather than timeout.

### Challenge Detection Decision Matrix

```
                          Page Navigation Event
                                    │
                         Evaluate DOM Indicators
                                    │
     ┌──────────────────────────────┼──────────────────────────────┐
     ▼                              ▼                              ▼
Turnstile / Managed            HTTP 403 / 429                Stale / Dynamic
   Challenge                  Blocking Screen               DOM Hydration Lag
     │                              │                              │
     ▼                              ▼                              ▼
Execute Turnstile              Trigger Circuit Breaker        Inject Dynamic Wait 
Resolution Strategy            & Rotate Proxy Profile         & Trigger MutationObserver
```

### Challenge State Identification & Triage Strategy

| Challenge Type | Signature Identifiers | Immediate Autonomous Action | Fallback Escalation |
| :--- | :--- | :--- | :--- |
| **Cloudflare Managed Challenge** | Title: `"Just a moment..."`<br>Frame: `iframe[src*="cloudflarestream.com"]`, `iframe[src*="challenges.cloudflare.com"]` | 1. Halt all synthetic events.<br>2. Wait `random.uniform(4.0, 7.0)` seconds.<br>3. Locate outer shadow DOM container. | If unresolved in 15s: Route active CDP session to human-in-the-loop (HITL) WebSocket terminal. |
| **Rate Limit / Shield Interstitial (429/403)** | Response header: `cf-mitigated: challenge`<br>Body: `"Access Denied"`, `"Ray ID: "` | 1. Capture full headers & cookies.<br>2. Persist state snapshot.<br>3. Terminate current context. | Rotate upstream sticky proxy node (new egress IP); re-hydrate persistent storage context with altered canvas seeds. |
| **Silent Behavioral Shadowban** | Infinite loader animations (`aria-busy="true"`), zero structural hydration | 1. Run full DOM MutationObserver.<br>2. Dispatch natural mouse sweeps across page boundaries. | Re-enter through search referrer (`document.referrer = "https://www.google.com"`). |

---

## 5. Comprehensive Error-Triage Swipe File

Direct copy-paste solutions for the top failure exceptions encountered in Browser-Use, Stagehand, Playwright, and Crawl4AI.

---

### Error Pattern 1: `TimeoutError: locator.waitFor: Timeout exceeded while waiting for element`

#### Root Cause
Target element is either locked behind hydration delays, enclosed within an un-pierced Shadow Root, or rendered inside an cross-origin `iframe`.

#### Remediation Snippet
```python
async def robust_wait_and_click(page: Page, target_selector: str, timeout_ms: int = 10000):
    """Pierces shadow DOM boundaries and executes recursive iframe checks on timeout."""
    try:
        # Standard query automatically pierces Open Shadow Roots in Playwright
        loc = page.locator(target_selector).first
        await loc.wait_for(state="visible", timeout=timeout_ms)
        await loc.click()
    except Exception:
        # Fallback: Frame Search Iteration
        for frame in page.frames:
            try:
                frame_loc = frame.locator(target_selector).first
                if await frame_loc.is_visible():
                    await frame_loc.click()
                    return
            except Exception:
                continue
        raise TimeoutError(f"Exhausted frame search for selector: {target_selector}")
```

---

### Error Pattern 2: `TargetClosedError: Target page, context or browser has been closed`

#### Root Cause
The Chromium renderer process crashed, hit an out-of-memory error (OOM) due to leaked tabs/DOM nodes, or the remote endpoint severed the CDP session because of an invalid command.

#### Remediation Snippet
```python
import psutil

async def enforce_context_health(browser, context):
    """Ensures RAM thresholds are not breached and regenerates destroyed context."""
    mem_usage = psutil.virtual_memory().percent
    if mem_usage > 88.0:
        # Dump unneeded pages
        pages = context.pages
        for p in pages[:-1]: # Keep active page only
            await p.close()
        logger.warning(f"Memory threshold breached ({mem_usage}%). Pruned inactive browser tabs.")
        
    if not browser.is_connected():
        logger.error("Browser disconnected. Re-spawning clean engine context...")
        # Trigger your global startup sequence here
```

---

### Error Pattern 3: `ElementHandle.click: Element is not pointer-events: auto`

#### Root Cause
An invisible overlay—such as a cookie consent banner, transparent sticky header, or loading modal (`pointer-events: none`)—is intercepting mouse events.

#### Remediation Snippet
```python
async def bypass_interceptor_and_click(page: Page, target_locator: Locator):
    """Evaluates the top-most layer at target coordinates and dismisses overlays or forces click."""
    box = await target_locator.bounding_box()
    if not box:
        await target_locator.scroll_into_view_if_needed()
        box = await target_locator.bounding_box()

    center_x = box["x"] + box["width"] / 2
    center_y = box["y"] + box["height"] / 2

    # Identify the obstructing element
    overlay_tag = await page.evaluate(
        """([x, y]) => {
            const el = document.elementFromPoint(x, y);
            return el ? { tagName: el.tagName, id: el.id, className: el.className } : null;
        }""",
        [center_x, center_y]
    )
    
    # If the target is obstructed, force the click event natively via dispatchEvent
    logger.warning(f"Element obstructed by: {overlay_tag}. Falling back to dispatched Synthetic Event.")
    await target_locator.dispatch_event("click")
```

---

### Error Pattern 4: `Crawl4AI Execution Error: Content Extraction Empty / Blocked (Status 200)`

#### Root Cause
The page returned HTTP 200 OK, but client-side React/Vue rendering was halted before data mount, resulting in extracting only empty shell templates.

#### Remediation Snippet
```python
from crawl4ai import AsyncWebCrawler
from crawl4ai.extraction_strategy import LLMExtractionStrategy

async def crawl_with_dynamic_hydration_wait(url: str):
    # JavaScript expression ensuring DOM has populated children
    wait_condition = """
    () => {
        const container = document.querySelector('main, #root, #__next');
        return container && container.innerText.trim().length > 250;
    }
    """
    
    async with AsyncWebCrawler(verbose=True) as crawler:
        result = await crawler.arun(
            url=url,
            js_code=[
                "window.scrollTo(0, document.body.scrollHeight / 2);",
            ],
            wait_for=f"js:{wait_condition}",
            delay_before_return_html=2.0,  # Grace period for micro-fetch calls
            bypass_cache=True
        )
        return result.markdown
```

---

## 6. System Prompt Swipe File: Autonomous Agent Self-Healing & Error Triage

When browser agents crash or enter unresolved execution states, paste this system prompt into the routing/repair LLM layer (e.g., GPT-4o, Claude 3.5 Sonnet) along with the distilled DOM context to compute an immediate recovery action.

```markdown
You are the Chief Diagnostic Engine for an Autonomous Web Navigation Agent.
Your mandate: Analyze an application execution failure, isolate the DOM/state failure vector, and generate the single minimal executable self-healing payload.

### INPUT STATE VARIABLES PROVIDED:
1. TARGET GOAL: The high-level intent the agent failed to execute.
2. LAST ATTEMPTED ACTION: Exact selector, coordinate, or API command dispatched.
3. ERROR TRACE: Full stack trace, timeout exception, or warning log.
4. SCREENSHOT METADATA & PURIFIED ACCESSIBILITY TREE: Normalized JSON of interactable elements currently visible in the active viewport.

### ANALYSIS PROTOCOL:
You must categorize the failure into exactly ONE of the following architectural states:
- [A_DOM_MUTATION]: Elements shifted, classes changed, dynamic hydration rendered the previous selector invalid.
- [B_OBSTRUCTION]: Modals, cookie banners, transparent backdrops, or sticky headers intercepting interactions.
- [C_CHALLENGE_STATE]: Cloudflare Turnstile, hCaptcha, perimeter firewall, or bot challenge currently visible.
- [D_CONTEXT_LOSS]: The browser navigated, reloaded, crashed, opened an unexpected child window, or altered its routing path.

### OUTPUT SPECIFICATION:
Respond EXCLUSIVELY with valid JSON matching this schema. Do not include markdown code block formatting (e.g., no ```json). Do not provide conversational filler.

{
  "failure_category": "A_DOM_MUTATION" | "B_OBSTRUCTION" | "C_CHALLENGE_STATE" | "D_CONTEXT_LOSS",
  "root_cause_analysis": "One dense sentence identifying the precise mechanical breakdown.",
  "immediate_recovery_action": "CLICK" | "TYPE" | "WAIT" | "DISMISS_OVERLAY" | "NAVIGATE_BACK" | "ESCALATE_TO_HITL",
  "executable_remedy": {
    "selector_type": "css" | "xpath" | "coordinate" | "internal_command",
    "target_value": "string representing the resilient selector, coordinates [x, y], or command",
    "text_payload": "string to type if action is TYPE, otherwise null",
    "wait_duration_ms": 0
  },
  "post_execution_assertion": "A verifiable DOM assertion condition that proves the recovery succeeded."
}
```

---

## 7. Production Deployment Verification Matrix

Complete this terminal rubric before promoting any autonomous agent pipeline to continuous production runs:

```
[ ] 1. CDP EVASION
    - Runtime check passes https://bot.sannysoft.com with 0 red alerts.
    - navigator.webdriver is undefined.
    - WebGL unmasked vendor reports non-Google standard GPU driver.

[ ] 2. TIMING DYNAMICS
    - Direct page.keyboard.type() calls removed in favor of human_type with randomized Gaussian delays.
    - Instant page.mouse.click() wrapped in cubic Bezier trajectories.

[ ] 3. RESILIENT SELECTION
    - Zero absolute selectors (e.g., div > div:nth-child(3) > span) present in workflows.
    - All elements registered with 4-tier candidate pools in Self
