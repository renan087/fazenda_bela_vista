"""Toda página sai em JPEG com o DPI gravado: o servidor monta o PDF sem recomprimir."""
from __future__ import annotations

import io

JPEG = b"\xff\xd8\xff"


def to_jpeg(data: bytes, dpi: int = 300, quality: int = 85) -> bytes:
    """BMP (TWAIN), TIFF, PNG ou JPEG → JPEG. JPEG que já tem DPI passa como veio."""
    from PIL import Image

    img = Image.open(io.BytesIO(data))
    if data[:3] == JPEG and img.info.get("dpi"):
        return data
    if img.mode not in {"L", "RGB"}:
        img = img.convert("L" if img.mode in {"1", "LA", "I", "I;16", "P"} and _is_gray(img) else "RGB")
    out = io.BytesIO()
    img.save(out, "JPEG", quality=quality, dpi=(dpi, dpi), optimize=True)
    return out.getvalue()


def _is_gray(img) -> bool:
    if img.mode != "P":
        return True
    palette = img.getpalette() or []
    return all(palette[i] == palette[i + 1] == palette[i + 2] for i in range(0, len(palette) - 2, 3))
