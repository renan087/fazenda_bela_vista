"""Converte quadros reais em capturas WebP e GIFs otimizados com anotações UTF-8."""
from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import sys

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[2]
MEDIA_ROOT = ROOT / "docs" / "ajuda" / "midias"
FONT_BOLD = ROOT / "app" / "static" / "vendor" / "pdfjs" / "standard_fonts" / "LiberationSans-Bold.ttf"
FONT_REG = ROOT / "app" / "static" / "vendor" / "pdfjs" / "standard_fonts" / "LiberationSans-Regular.ttf"


def _load_font(bold: bool, size: int) -> ImageFont.FreeTypeFont:
    path = FONT_BOLD if bold else FONT_REG
    return ImageFont.truetype(str(path), size=size)


def _draw_arrow(draw: ImageDraw.ImageDraw, left: float, top: float, right: float, bottom: float, w: int) -> None:
    cy = (top + bottom) / 2
    if left >= 54:
        tip, direction = left - 6, -1
    elif right <= w - 54:
        tip, direction = right + 6, 1
    else:
        return
    pts = [
        (tip, cy),
        (tip + direction * 18, cy - 11),
        (tip + direction * 18, cy - 4),
        (tip + direction * 36, cy - 4),
        (tip + direction * 36, cy + 4),
        (tip + direction * 18, cy + 4),
        (tip + direction * 18, cy + 11),
    ]
    draw.polygon(pts, fill="#D18A00", outline="#FFFFFF")


def annotated(frame: dict) -> Image.Image:
    source = Image.open(frame["image"]).convert("RGB")
    src_w, src_h = source.size

    # Preserva o enquadramento completo da tela (sem recortes que cortam menus/botões).
    target_w = min(src_w, 1080) if src_w >= 600 else src_w
    scale = target_w / src_w
    target_h = round(src_h * scale)
    if scale < 1.0:
        resized = source.resize((target_w, target_h), Image.Resampling.LANCZOS)
    else:
        resized = source

    footer_h = 54 if target_w >= 600 else 56
    canvas = Image.new("RGB", (target_w, target_h + footer_h), "#16201A")
    canvas.paste(resized, (0, 0))
    draw = ImageDraw.Draw(canvas)

    # Destaque limpo no elemento alvo (se houver)
    box = frame.get("box")
    if box and box.get("width", 0) > 2 and box.get("height", 0) > 2:
        left = max(4, box["x"] * scale - 4)
        top = max(4, box["y"] * scale - 4)
        right = min(target_w - 5, (box["x"] + box["width"]) * scale + 4)
        bottom = min(target_h - 5, (box["y"] + box["height"]) * scale + 4)
        # Halo externo branco para contraste em áreas claras e escuras
        draw.rounded_rectangle((left - 2, top - 2, right + 2, bottom + 2), radius=10, outline="#FFFFFF", width=3)
        draw.rounded_rectangle((left, top, right, bottom), radius=8, outline="#D18A00", width=4)
        _draw_arrow(draw, left, top, right, bottom, target_w)

        step_num = frame.get("step")
        if step_num:
            r = 15
            bx = max(r + 4, min(target_w - r - 4, left - 2))
            by = max(r + 4, top - 2)
            draw.ellipse((bx - r, by - r, bx + r, by + r), fill="#446A36", outline="#FFFFFF", width=2)
            num_font = _load_font(True, 16)
            tb = draw.textbbox((0, 0), str(step_num), font=num_font)
            tw, th = tb[2] - tb[0], tb[3] - tb[1]
            draw.text((bx - tw / 2, by - th / 2 - 2), str(step_num), font=num_font, fill="#FFFFFF")

    # Linha divisória sutil entre tela e barra de legenda
    draw.rectangle((0, target_h, target_w, target_h + 3), fill="#446A36")

    # Legenda com fonte TrueType UTF-8 (suporte completo a acentos PT-BR)
    caption = str(frame.get("caption") or "").strip()
    font_size = 19 if target_w >= 600 else 15
    font = _load_font(True, font_size)
    max_text_w = target_w - 36
    while font_size > 12 and draw.textlength(caption, font=font) > max_text_w:
        font_size -= 1
        font = _load_font(True, font_size)
    tb = draw.textbbox((0, 0), caption, font=font)
    th = tb[3] - tb[1]
    draw.text((18, target_h + (footer_h - th) / 2 - 1), caption, font=font, fill="#FFFFFF")
    return canvas


def main(folder: Path) -> None:
    sequences: dict[Path, list[Image.Image]] = defaultdict(list)
    frames = json.loads((folder / "frames.json").read_text(encoding="utf-8"))
    for frame in frames:
        destination = MEDIA_ROOT / frame["slug"]
        destination.mkdir(parents=True, exist_ok=True)
        image = annotated(frame)
        if frame.get("photo"):
            out_path = destination / frame["photo"]
            quality = 82
            image.save(out_path, format="WEBP", quality=quality, method=6)
            while out_path.stat().st_size > 185_000 and quality > 50:
                quality -= 8
                image.save(out_path, format="WEBP", quality=quality, method=6)
        if frame.get("file"):
            gif_img = image
            if gif_img.width > 900:
                new_h = round(gif_img.height * (900 / gif_img.width))
                gif_img = gif_img.resize((900, new_h), Image.Resampling.LANCZOS)
            sequences[destination / frame["file"]].append(
                gif_img.quantize(colors=128, method=Image.Quantize.MEDIANCUT)
            )
    for path, images in sequences.items():
        if not images:
            continue
        images[0].save(
            path,
            save_all=True,
            append_images=images[1:],
            duration=1600,
            loop=0,
            optimize=True,
            disposal=2,
        )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
