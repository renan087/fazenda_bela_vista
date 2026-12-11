"""Textura do solo do perímetro (MapBiomas Solo, pelo Google Earth Engine).

Grupo textural da camada de 0 a 30 cm e a composição média (areia, silte e argila)
das camadas de 0–10, 10–20 e 20–30 cm. Usa a mesma conta do Earth Engine do uso do solo.
"""
from __future__ import annotations

import logging
import math
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
from PIL import Image, ImageDraw

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

SOIL_ROOT = "projects/mapbiomas-public/assets/brazil/soil"
COLLECTIONS = ("collection4", "collection3")
SOIL_SOURCE = "MapBiomas Solo · coleção {n} · Projeto MapBiomas, CC-BY-SA 4.0, via Google Earth Engine"
STEP = aa.MAPBIOMAS_STEP  # 30 m
DEPTHS = ("000_010", "010_020", "020_030")

# Códigos do grupamento textural do MapBiomas Solo (SiBCS).
SOIL_GROUPS = [
    {"code": 2, "key": "muito_argilosa", "name": "Muito argilosa", "detail": "mais de 60% de argila", "color": "#6E2A1B"},
    {"code": 3, "key": "argilosa", "name": "Argilosa", "detail": "35 a 60% de argila", "color": "#B5553A"},
    {"code": 6, "key": "media", "name": "Média", "detail": "15 a 35% de argila", "color": "#D9A066"},
    {"code": 4, "key": "siltosa", "name": "Siltosa", "detail": "pouca argila e pouca areia", "color": "#8C9A78"},
    {"code": 5, "key": "arenosa", "name": "Arenosa", "detail": "menos de 15% de argila", "color": "#EEDB9E"},
    {"code": 1, "key": "rocha", "name": "Rocha exposta", "detail": "sem solo", "color": "#707070"},
]
_BY_CODE = {g["code"]: i for i, g in enumerate(SOIL_GROUPS)}

HINTS = {
    "muito_argilosa": "Predomina solo muito argiloso: segura bem água e nutrientes, mas compacta com facilidade e prende mais fósforo.",
    "argilosa": "Predomina solo argiloso: boa retenção de água e nutrientes; cuidado com a compactação e com a fixação de fósforo.",
    "media": "Predomina textura média: bom equilíbrio entre drenagem e retenção de água.",
    "siltosa": "Predomina solo siltoso: tende a formar crosta e a sofrer erosão; mantenha o solo coberto.",
    "arenosa": "Predomina solo arenoso: drena rápido e segura pouca água e nutrientes; parcele a adubação.",
    "rocha": "Boa parte da área aparece como rocha exposta: confira em campo.",
}
HINT_END = " Confirme com a análise de solo do laboratório antes da adubação."
NOTE = "Textura estimada por modelo a partir de amostras de campo (pixel de 30 m). Não substitui a análise de solo do laboratório."


def _images(collection_id: str, headers: dict[str, str]) -> list[str]:
    response = httpx.get(f"{aa.EE_API}/{collection_id}:listAssets", headers=headers, params={"pageSize": 200}, timeout=30)
    response.raise_for_status()
    data = response.json()
    return [a["name"] for a in data.get("assets", data.get("images", [])) if a.get("name")]


def _pick(names: list[str], depth: str) -> str | None:
    """Imagem de uma camada pelo nome (ex.: ..._000_030_v1); a versão mais alta ganha."""
    hits = [n for n in names if re.search(rf"{depth}(_v\d+)?$", n.rsplit("/", 1)[-1])]
    return sorted(hits)[-1] if hits else None


def _band(image: str, headers: dict[str, str]) -> str:
    response = httpx.get(f"{aa.EE_API}/{image}", headers=headers, timeout=30)
    response.raise_for_status()
    bands = response.json().get("bands") or []
    if not bands:
        raise RuntimeError("imagem do MapBiomas Solo sem banda")
    return bands[0]["id"]


def _locate() -> tuple[str, dict[str, str], str]:
    """Acha a coleção disponível: (imagem do grupo 0–30 cm, imagens das frações por camada, número da coleção)."""
    creds = aa._ee_credentials()
    if not creds:
        raise aa.AreaAnalysisError("A textura do solo precisa do Google Earth Engine configurado.")
    headers = aa._ee_headers(creds)
    last: Exception | None = None
    for col in COLLECTIONS:
        base = f"{SOIL_ROOT}/{col}/mapbiomas_brazil_{col}_soil"
        try:
            group = _pick(_images(f"{base}_textural_group_v1", headers), "000_030")
            if not group:
                raise RuntimeError("sem o grupo textural de 0 a 30 cm")
            fractions: dict[str, str] = {}
            for kind in ("sand", "silt", "clay"):
                try:
                    names = _images(f"{base}_{kind}_fraction_v1", headers)
                except Exception as exc:  # frações são opcionais: o grupo já responde
                    logger.warning("Frações %s do MapBiomas Solo (%s) indisponíveis: %s", kind, col, exc)
                    continue
                for depth in DEPTHS:
                    image = _pick(names, depth)
                    if image:
                        fractions[f"{kind}:{depth}"] = image
            return group, fractions, re.sub(r"\D", "", col)
        except Exception as exc:
            logger.warning("MapBiomas Solo %s indisponível: %s", col, exc)
            last = exc
    raise aa.AreaAnalysisError("Não consegui acessar o mapa de solos agora. Tente de novo em alguns minutos.") from last


def _grid(image: str, width: int, height: int, left: float, top: float) -> list[float]:
    creds = aa._ee_credentials() or {}
    band = _band(image, aa._ee_headers(creds))
    return aa._parse_npy_numbers(aa._ee_get_pixels(image, band, width, height, left, top, STEP), width * height)


def summarize(groups: list[float], inside: bytes, width: int, height: int, top: float,
              fractions: dict[str, list[float]], area_ha: float, clip: tuple[dict[str, Any], float] | None = None) -> dict[str, Any]:
    """Conta os grupos e a composição média dentro do perímetro (peso pela latitude, como no uso do solo)."""
    counts = [0.0] * len(SOIL_GROUPS)
    layers = [bytearray(width * height) for _ in SOIL_GROUPS]
    total = 0.0
    sums = {"sand": 0.0, "silt": 0.0, "clay": 0.0}
    weight_f = 0.0
    kinds = {k: [fractions[f"{k}:{d}"] for d in DEPTHS if f"{k}:{d}" in fractions] for k in sums}
    has_f = all(kinds.values())
    for y in range(height):
        base = y * width
        row = inside[base:base + width]
        if not any(row):
            continue
        weight = math.cos(math.radians(top - (y + 0.5) * STEP))
        for x in range(width):
            if not row[x]:
                continue
            i = base + x
            index = _BY_CODE.get(int(groups[i]))
            if index is not None:
                counts[index] += weight
                layers[index][i] = 255
                total += weight
            if has_f:
                vals = {k: sum(g[i] for g in grids) / len(grids) for k, grids in kinds.items()}
                if all(math.isfinite(v) for v in vals.values()) and sum(vals.values()) > 0:
                    for k, v in vals.items():
                        sums[k] += v * weight
                    weight_f += weight
    if total <= 0:
        raise aa.AreaAnalysisError("O mapa de solos não tem dados para esta área.")
    ha = lambda w: area_ha * w / total  # noqa: E731
    classes, overlays = [], []
    for index, group in enumerate(SOIL_GROUPS):
        if counts[index] <= 0:
            continue
        share = 100.0 * counts[index] / total
        classes.append({
            "key": group["key"], "name": group["name"], "detail": group["detail"], "color": group["color"],
            "hectares": round(ha(counts[index]), 2), "share": round(share, 1),
            "hectares_label": f"{aa._fmt(ha(counts[index]))} ha", "share_label": f"{aa._fmt(share, 1)}%",
        })
        layer = Image.new("L", (width, height), 0)
        layer.frombytes(bytes(layers[index]))
        if clip:
            layer = aa.clip_layer(layer, clip[0], clip[1], top, STEP)
        overlays.append({"key": group["key"], "image": aa._overlay_png(layer, group["color"])})
    mix = None
    if weight_f > 0:
        means = {k: v / weight_f for k, v in sums.items()}
        scale = sum(means.values())
        mix = {k: round(100.0 * v / scale) for k, v in means.items()}  # % da terra fina, somando 100
        mix["clay"] = 100 - mix["sand"] - mix["silt"]
    main = max(classes, key=lambda c: c["share"])
    return {"classes": classes, "overlays": overlays, "mix": mix, "main": main["key"], "hint": HINTS[main["key"]] + HINT_END}


def analyze_soil(geometry: Any) -> dict[str, Any]:
    perimeter = aa.describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    west, south, east, north = aa.geometry_bounds(shape)
    col0, col1 = math.floor(west / STEP), math.ceil(east / STEP)
    row0, row1 = math.floor(-north / STEP), math.ceil(-south / STEP)
    width, height = col1 - col0, row1 - row0
    if width * height > 6_000_000:
        raise aa.AreaAnalysisError("A área é grande demais para este teste.")
    left, top = col0 * STEP, -row0 * STEP
    group_image, fraction_images, number = _locate()
    jobs = {"group": group_image, **fraction_images}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {k: pool.submit(_grid, image, width, height, left, top) for k, image in jobs.items()}
        grids: dict[str, list[float]] = {}
        for k, future in futures.items():
            try:
                grids[k] = future.result()
            except Exception as exc:
                if k == "group":
                    raise aa.AreaAnalysisError("Não consegui baixar o mapa de solos agora. Tente de novo em alguns minutos.") from exc
                logger.warning("Camada %s do MapBiomas Solo falhou: %s", k, exc)

    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / STEP, (top - p[1]) / STEP)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    fractions = {k: v for k, v in grids.items() if k != "group"}
    result = summarize(grids["group"], mask.tobytes(), width, height, top, fractions, perimeter["area_ha"], clip=(shape, left))
    return {
        "area_ha": perimeter["area_ha"],
        **result,
        "depth": "0 a 30 cm",
        "overlay_bounds": [[top - height * STEP, left], [top, left + width * STEP]],
        "source": SOIL_SOURCE.format(n=number),
        "collection": number,
        "note": NOTE,
    }
