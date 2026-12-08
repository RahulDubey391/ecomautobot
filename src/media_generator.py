import base64
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import requests
from .config import get_gemini_api_key

try:
    from PIL import Image, ImageDraw, ImageFilter, ImageFont
except ImportError:
    Image = None  # type: ignore
    ImageDraw = None  # type: ignore
    ImageFilter = None  # type: ignore
    ImageFont = None  # type: ignore


def _hex_to_rgb(hex_color: str, default: Tuple[int, int, int] = (99, 102, 241)) -> Tuple[int, int, int]:
    clean = (hex_color or "").strip().lstrip("#")
    if len(clean) == 6:
        try:
            return (int(clean[0:2], 16), int(clean[2:4], 16), int(clean[4:6], 16))
        except ValueError:
            pass
    return default


def _load_font(size: int, bold: bool = False) -> Any:
    candidates = (
        [
            "C:/Windows/Fonts/segoeuib.ttf",
            "C:/Windows/Fonts/arialbd.ttf",
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
            "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
        ]
        if bold
        else [
            "C:/Windows/Fonts/segoeui.ttf",
            "C:/Windows/Fonts/arial.ttf",
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
            "/System/Library/Fonts/Supplemental/Arial.ttf",
        ]
    )
    for path in candidates:
        if Path(path).exists():
            try:
                return ImageFont.truetype(path, size=size)
            except Exception:
                continue
    return ImageFont.load_default()


def _wrap_text(draw: Any, text: str, font: Any, max_width: int) -> List[str]:
    words = text.split()
    lines: List[str] = []
    current: List[str] = []
    for word in words:
        test_line = " ".join(current + [word])
        bbox = draw.textbbox((0, 0), test_line, font=font)
        w = bbox[2] - bbox[0]
        if w <= max_width or not current:
            current.append(word)
        else:
            lines.append(" ".join(current))
            current = [word]
    if current:
        lines.append(" ".join(current))
    return lines


def _create_minimal_canvas(
    width: int,
    height: int,
    accent_rgb: Tuple[int, int, int],
) -> Any:
    """Create a clean, bright, minimalistic editorial canvas (no neon glow)."""
    # Soft off-white alabaster background (#F8FAFC)
    img = Image.new("RGB", (width, height), (248, 250, 252))
    draw = ImageDraw.Draw(img)

    # Subtle architectural dot grid
    dot_spacing = 36
    for x in range(36, width - 20, dot_spacing):
        for y in range(36, height - 20, dot_spacing):
            draw.point((x, y), fill=(203, 213, 225))

    # Clean top accent bar
    draw.rectangle([(0, 0), (width, 10)], fill=accent_rgb)
    return img


class MediaGenerator:
    """Generates 16:9 Cover Images and 1:1 Square Thumbnails for Gumroad products."""

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or get_gemini_api_key()

    def _try_gemini_imagen(self, prompt: str, aspect_ratio: str = "16:9") -> Optional[Any]:
        """Attempt optional Imagen 3 generation via Gemini API if enabled on the key."""
        if not self.api_key:
            return None
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"imagen-3.0-generate-002:predict?key={self.api_key}"
        )
        payload = {
            "instances": [{"prompt": prompt}],
            "parameters": {"sampleCount": 1, "aspectRatio": aspect_ratio},
        }
        try:
            resp = requests.post(url, json=payload, timeout=45)
            if not resp.ok:
                return None
            preds = resp.json().get("predictions", [])
            if preds and "bytesBase64Encoded" in preds[0]:
                raw_bytes = base64.b64decode(preds[0]["bytesBase64Encoded"])
                return Image.open(BytesIO(raw_bytes)).convert("RGB")
        except Exception:
            return None
        return None

    def generate_cover_and_thumbnail(
        self,
        prod_dir: Path,
        blueprint: Dict[str, Any],
    ) -> Dict[str, str]:
        assets_dir = prod_dir / "assets"
        assets_dir.mkdir(parents=True, exist_ok=True)

        cover_path = assets_dir / "cover.jpg"
        thumb_path = assets_dir / "thumbnail.jpg"

        theme = blueprint.get("visual_theme", {}) or {}
        accent_rgb = _hex_to_rgb(theme.get("accent_hex", "#6366f1"), (99, 102, 241))
        secondary_rgb = _hex_to_rgb(theme.get("secondary_hex", "#06b6d4"), (6, 182, 212))

        cover_img = self._render_cover_16x9(blueprint, accent_rgb, secondary_rgb)
        cover_img.save(cover_path, format="JPEG", quality=95)

        thumb_img = self._render_thumbnail_1x1(blueprint, accent_rgb, secondary_rgb)
        thumb_img.save(thumb_path, format="JPEG", quality=95)

        return {
            "cover_path": str(cover_path),
            "thumbnail_path": str(thumb_path),
        }

    def _render_cover_16x9(
        self,
        blueprint: Dict[str, Any],
        accent_rgb: Tuple[int, int, int],
        secondary_rgb: Tuple[int, int, int],
    ) -> Any:
        width, height = 1280, 720
        img = _create_minimal_canvas(width, height, accent_rgb)
        draw = ImageDraw.Draw(img)

        theme = blueprint.get("visual_theme", {}) or {}
        badge_text = (theme.get("badge_text") or "PLAYBOOK + STARTER KIT").upper()
        title = blueprint.get("name", "AI & Data Engineering Playbook")
        summary = blueprint.get("custom_summary", "")
        pills = theme.get("feature_pills") or [
            "Runnable Starter Kit Codebase",
            "Production Architecture Guides",
            "Copy-Paste Configs & Setup Files",
        ]

        # Top minimal pill badge
        font_badge = _load_font(16, bold=True)
        badge_bbox = draw.textbbox((0, 0), badge_text, font=font_badge)
        badge_w = (badge_bbox[2] - badge_bbox[0]) + 32
        draw.rounded_rectangle(
            [(72, 64), (72 + badge_w, 102)],
            radius=6,
            fill=(255, 255, 255),
            outline=(203, 213, 225),
            width=2,
        )
        draw.rectangle([(72, 64), (78, 102)], fill=accent_rgb)
        draw.text((92, 73), badge_text, font=font_badge, fill=(15, 23, 42))

        # Main Title (Left column) - dynamically scaled so long titles never truncate
        title_size = 48
        font_title = _load_font(title_size, bold=True)
        title_lines = _wrap_text(draw, title, font_title, max_width=670)
        while len(title_lines) > 3 and title_size > 32:
            title_size -= 4
            font_title = _load_font(title_size, bold=True)
            title_lines = _wrap_text(draw, title, font_title, max_width=670)
        title_lines = title_lines[:3]
        line_step = title_size + 12
        y_cursor = 132
        for line in title_lines:
            draw.text((72, y_cursor), line, font=font_title, fill=(15, 23, 42))
            y_cursor += line_step

        # Subtitle / summary
        font_sub = _load_font(22, bold=False)
        sub_lines = _wrap_text(draw, summary, font_sub, max_width=660)[:3]
        y_cursor += 16
        for line in sub_lines:
            draw.text((72, y_cursor), line, font=font_sub, fill=(71, 85, 105))
            y_cursor += 32

        # Clean minimal feature rows at bottom left
        font_pill = _load_font(19, bold=True)
        y_pill = max(y_cursor + 28, 488)
        for pill in pills[:3]:
            if y_pill + 46 > height - 40:
                break
            draw.rounded_rectangle(
                [(72, y_pill), (735, y_pill + 44)],
                radius=8,
                fill=(255, 255, 255),
                outline=(226, 232, 240),
                width=2,
            )
            draw.ellipse([(90, y_pill + 15), (104, y_pill + 29)], fill=accent_rgb)
            draw.text((118, y_pill + 11), pill[:50], font=font_pill, fill=(30, 41, 59))
            y_pill += 56

        # Right-hand crisp white Module + Starter Kit Card
        card_x1, card_y1, card_x2, card_y2 = 790, 68, 1212, 652
        # Soft drop shadow
        draw.rounded_rectangle(
            [(card_x1 + 6, card_y1 + 8), (card_x2 + 6, card_y2 + 8)],
            radius=16,
            fill=(226, 232, 240),
        )
        draw.rounded_rectangle(
            [(card_x1, card_y1), (card_x2, card_y2)],
            radius=16,
            fill=(255, 255, 255),
            outline=(203, 213, 225),
            width=2,
        )
        font_card_hdr = _load_font(15, bold=True)
        draw.text((card_x1 + 24, card_y1 + 22), "INCLUDED PLAYBOOKS & STARTER KIT", font=font_card_hdr, fill=(100, 116, 139))
        draw.line([(card_x1, card_y1 + 54), (card_x2, card_y1 + 54)], fill=(226, 232, 240), width=2)

        modules = blueprint.get("modules") or []
        font_mod_title = _load_font(17, bold=True)
        font_mod_tag = _load_font(13, bold=True)
        mod_y = card_y1 + 74
        for idx, mod in enumerate(modules[:4], start=1):
            draw.rounded_rectangle(
                [(card_x1 + 22, mod_y), (card_x2 - 22, mod_y + 84)],
                radius=10,
                fill=(248, 250, 252),
                outline=(226, 232, 240),
                width=1,
            )
            draw.text((card_x1 + 36, mod_y + 12), f"0{idx}", font=font_mod_tag, fill=accent_rgb)
            clean_m_title = mod.get("title", f"Module {idx}").replace(f"Module {idx}:", "").strip()
            wrapped_m = _wrap_text(draw, clean_m_title, font_mod_title, max_width=325)[:2]
            my = mod_y + 32
            for ml in wrapped_m:
                draw.text((card_x1 + 36, my), ml, font=font_mod_title, fill=(15, 23, 42))
                my += 22
            mod_y += 96

        # Starter kit footer chip inside right card
        draw.rounded_rectangle(
            [(card_x1 + 22, mod_y + 4), (card_x2 - 22, card_y2 - 20)],
            radius=10,
            fill=(15, 23, 42),
        )
        draw.text(
            (card_x1 + 38, mod_y + 20),
            "+ starter_kit/ (Runnable Code & Setup)",
            font=_load_font(16, bold=True),
            fill=(248, 250, 252),
        )

        return img

    def _render_thumbnail_1x1(
        self,
        blueprint: Dict[str, Any],
        accent_rgb: Tuple[int, int, int],
        secondary_rgb: Tuple[int, int, int],
    ) -> Any:
        size = 1000
        img = _create_minimal_canvas(size, size, accent_rgb)
        draw = ImageDraw.Draw(img)

        theme = blueprint.get("visual_theme", {}) or {}
        badge_text = (theme.get("badge_text") or "PLAYBOOK + STARTER KIT").upper()
        title = blueprint.get("name", "AI & Data Engineering Kit")
        pills = theme.get("feature_pills") or [
            "Runnable Starter Kit Codebase",
            "Architecture Guides (HTML + MD)",
            "Instant .ZIP Download",
        ]

        # Crisp centered white card
        draw.rounded_rectangle([(56, 56), (size - 56, size - 56)], radius=24, fill=(255, 255, 255), outline=(203, 213, 225), width=2)

        # Top badge
        font_badge = _load_font(20, bold=True)
        bbox = draw.textbbox((0, 0), badge_text, font=font_badge)
        bw = (bbox[2] - bbox[0]) + 40
        bx = (size - bw) // 2
        draw.rounded_rectangle([(bx, 108), (bx + bw, 156)], radius=8, fill=(241, 245, 249), outline=accent_rgb, width=2)
        draw.text((bx + 20, 120), badge_text, font=font_badge, fill=(15, 23, 42))

        # Big crisp dark title (dynamically scaled)
        title_size = 56
        font_title = _load_font(title_size, bold=True)
        lines = _wrap_text(draw, title, font_title, max_width=780)
        while len(lines) > 4 and title_size > 38:
            title_size -= 4
            font_title = _load_font(title_size, bold=True)
            lines = _wrap_text(draw, title, font_title, max_width=780)
        lines = lines[:4]
        y_cursor = 210
        for line in lines:
            lb = draw.textbbox((0, 0), line, font=font_title)
            lw = lb[2] - lb[0]
            draw.text(((size - lw) // 2, y_cursor), line, font=font_title, fill=(15, 23, 42))
            y_cursor += title_size + 16

        # Minimal feature pills at bottom
        font_pill = _load_font(24, bold=True)
        y_card = max(y_cursor + 36, 565)
        for pill in pills[:3]:
            if y_card + 82 > size - 80:
                break
            draw.rounded_rectangle(
                [(104, y_card), (size - 104, y_card + 72)],
                radius=12,
                fill=(248, 250, 252),
                outline=(226, 232, 240),
                width=2,
            )
            draw.ellipse([(134, y_card + 24), (156, y_card + 46)], fill=accent_rgb)
            draw.text((178, y_card + 22), pill[:38], font=font_pill, fill=(30, 41, 59))
            y_card += 88

        return img
