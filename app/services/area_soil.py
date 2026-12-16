"""Textura do solo do perímetro (MapBiomas Solo, pelo Google Earth Engine).

Grupo textural da camada de 0 a 30 cm e a composição granulométrica estimada (areia, silte e argila)
das camadas de 0–10, 10–20 e 20–30 cm. Usa a mesma conta do Earth Engine do uso do solo.
Os resultados são estimativas geoespaciais por modelagem digital do solo (pixel de 30 m)
e nunca substituem coleta em campo nem laudo laboratorial.
"""
from __future__ import annotations

import logging
import math
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
from PIL import Image, ImageDraw

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

SOIL_ROOT = "projects/mapbiomas-public/assets/brazil/soil"
# Na Coleção 4 os assets de granulometria/textura passaram a usar o infixo "_psd_" (Particle Size Distribution);
# a Coleção 3 permanece como fallback automático sem "_psd_".
COLLECTION_SPECS: tuple[tuple[str, str, str], ...] = (
    ("4", "collection4", f"{SOIL_ROOT}/collection4/mapbiomas_brazil_collection4_soil_psd"),
    ("3", "collection3", f"{SOIL_ROOT}/collection3/mapbiomas_brazil_collection3_soil"),
)
COLLECTIONS = tuple(col for _, col, _ in COLLECTION_SPECS)
SOIL_SOURCE = "MapBiomas Solo · coleção {n} · Projeto MapBiomas, CC-BY-SA 4.0, via Google Earth Engine"
STEP = aa.MAPBIOMAS_STEP  # 30 m
DEPTHS = ("000_010", "010_020", "020_030")
DEPTH_LABELS = {
    "000_010": "0 a 10 cm",
    "010_020": "10 a 20 cm",
    "020_030": "20 a 30 cm",
}
FRACTION_KINDS = ("sand", "silt", "clay")

# Códigos do grupamento textural do MapBiomas Solo (SiBCS).
SOIL_GROUPS = [
    {"code": 2, "key": "muito_argilosa", "name": "Muito argilosa", "detail": "mais de 60% de argila (estimativa)", "color": "#6E2A1B"},
    {"code": 3, "key": "argilosa", "name": "Argilosa", "detail": "35 a 60% de argila (estimativa)", "color": "#B5553A"},
    {"code": 6, "key": "media", "name": "Média", "detail": "15 a 35% de argila (estimativa)", "color": "#D9A066"},
    {"code": 4, "key": "siltosa", "name": "Siltosa", "detail": "pouca argila e pouca areia (estimativa)", "color": "#8C9A78"},
    {"code": 5, "key": "arenosa", "name": "Arenosa", "detail": "menos de 15% de argila (estimativa)", "color": "#EEDB9E"},
    {"code": 1, "key": "rocha", "name": "Rocha exposta", "detail": "sem solo superficial mapeado", "color": "#707070"},
]
_BY_CODE = {g["code"]: i for i, g in enumerate(SOIL_GROUPS)}

HINTS = {
    "muito_argilosa": "Estimativa geoespacial indica predomínio de solo muito argiloso: boa retenção de água e nutrientes, com maior risco de compactação e fixação de fósforo.",
    "argilosa": "Estimativa geoespacial indica predomínio de solo argiloso: boa retenção de água e nutrientes; atenção à compactação e à fixação de fósforo.",
    "media": "Estimativa geoespacial indica predomínio de textura média: bom equilíbrio entre drenagem e retenção de água.",
    "siltosa": "Estimativa geoespacial indica predomínio de solo siltoso: maior propensão a encrostamento e erosão; mantenha o solo coberto.",
    "arenosa": "Estimativa geoespacial indica predomínio de solo arenoso: drenagem rápida e menor retenção de água e nutrientes; recomenda-se parcelar a adubação.",
    "rocha": "Estimativa geoespacial aponta rocha exposta em boa parte da área: confira em campo.",
}
HINT_END = " Valor estimado por satélite (30 m) — não substitui coleta de solo nem análise de laboratório antes da calagem ou adubação."
NOTE = (
    "Estimativa geoespacial por modelagem digital do solo a partir de satélite e amostras regionais (MapBiomas Solo, pixel de 30 m). "
    "Não é análise laboratorial: confirme com amostragem em campo e laudo de laboratório."
)


def _images(collection_id: str, headers: dict[str, str]) -> list[str]:
    response = httpx.get(f"{aa.EE_API}/{collection_id}:listAssets", headers=headers, params={"pageSize": 200}, timeout=30)
    response.raise_for_status()
    data = response.json()
    return [a["name"] for a in data.get("assets", data.get("images", [])) if a.get("name")]


def _pick(names: list[str], depth: str) -> str | None:
    """Imagem de uma camada pelo nome (ex.: ..._000_030_v1); a versão mais alta ganha."""
    hits = [n for n in names if re.search(rf"{depth}(_v\d+)?$", n.rsplit("/", 1)[-1])]
    return sorted(hits)[-1] if hits else None


_META_LOCK = threading.Lock()
_LOCATE_CACHE: dict[tuple[int, str], tuple[float, tuple[str, dict[str, str], str]]] = {}
_BAND_CACHE: dict[tuple[int, str], tuple[float, str]] = {}
_META_TTL_S = 3600.0


def clear_soil_cache() -> None:
    """Limpa o cache em memória de nomes de assets e bandas do MapBiomas Solo."""
    with _META_LOCK:
        _LOCATE_CACHE.clear()
        _BAND_CACHE.clear()


def _band(image: str, headers: dict[str, str]) -> str:
    response = httpx.get(f"{aa.EE_API}/{image}", headers=headers, timeout=30)
    response.raise_for_status()
    bands = response.json().get("bands") or []
    band_id = str(bands[0].get("id") or "").strip() if bands and isinstance(bands[0], dict) else ""
    if not band_id:
        raise RuntimeError(f"imagem do MapBiomas Solo sem banda válida: {image}")
    return band_id


def _cached_band(image: str, headers: dict[str, str]) -> str:
    key = (id(_band), image)
    now = time.monotonic()
    with _META_LOCK:
        hit = _BAND_CACHE.get(key)
        if hit is not None and hit[0] > now:
            return hit[1]
    band_id = _band(image, headers)
    with _META_LOCK:
        _BAND_CACHE[key] = (now + _META_TTL_S, band_id)
    return band_id


def _normalize_triplet(sand: float, silt: float, clay: float) -> tuple[tuple[float, float, float], float] | None:
    """Valida e converte um trio (areia, silte, argila) para % (0–100), detectando escala (% vs g/kg).

    MapBiomas Solo publica frações em % inteiros (g/100g, soma ~100, fator 1.0). Caso alguma versão
    publique em g/kg (soma ~1000, fator 0.1), converte automaticamente. Rejeita nodata (0, negativos,
    NaN/Inf ou valores corrompidos como 255/255/255 = 765).
    """
    if not (math.isfinite(sand) and math.isfinite(silt) and math.isfinite(clay)):
        return None
    if sand < 0 or silt < 0 or clay < 0:
        return None
    total = sand + silt + clay
    if 80.0 <= total <= 120.0 and max(sand, silt, clay) <= 100.0:
        scale_factor = 1.0
    elif 800.0 <= total <= 1200.0 and max(sand, silt, clay) <= 1000.0:
        scale_factor = 0.1
    else:
        return None
    s_pct = 100.0 * sand / total
    si_pct = 100.0 * silt / total
    c_pct = 100.0 * clay / total
    return (s_pct, si_pct, c_pct), scale_factor


def _round_mix(sand: float, silt: float, clay: float) -> dict[str, int]:
    total = sand + silt + clay
    if total <= 0:
        return {"sand": 0, "silt": 0, "clay": 0}
    s = round(100.0 * sand / total)
    si = round(100.0 * silt / total)
    c = 100 - s - si
    if c < 0:
        si = max(0, si + c)
        c = 100 - s - si
    return {"sand": s, "silt": si, "clay": c}


def _locate() -> tuple[str, dict[str, str], str]:
    """Acha a coleção disponível: (imagem do grupo 0–30 cm, imagens das frações por camada, número da coleção)."""
    creds = aa._ee_credentials()
    if not creds:
        raise aa.AreaAnalysisError("A textura do solo precisa do Google Earth Engine configurado.")
    cache_key = (id(_images), str(creds.get("client_email") or ""))
    now = time.monotonic()
    with _META_LOCK:
        hit = _LOCATE_CACHE.get(cache_key)
        if hit is not None and hit[0] > now:
            return hit[1][0], dict(hit[1][1]), hit[1][2]

    headers = aa._ee_headers(creds)
    last: Exception | None = None
    for number, col, base in COLLECTION_SPECS:
        try:
            group = _pick(_images(f"{base}_textural_group_v1", headers), "000_030")
            if not group:
                raise RuntimeError(f"sem o grupo textural de 0 a 30 cm em {col}")
            fractions: dict[str, str] = {}

            def _fetch_kind(kind: str) -> tuple[str, list[str] | None]:
                try:
                    return kind, _images(f"{base}_{kind}_fraction_v1", headers)
                except Exception as exc:  # frações são opcionais: o grupo textural já responde
                    logger.warning("Frações %s do MapBiomas Solo (%s) indisponíveis: %s", kind, col, exc)
                    return kind, None

            with ThreadPoolExecutor(max_workers=len(FRACTION_KINDS)) as pool:
                for kind, names in pool.map(_fetch_kind, FRACTION_KINDS):
                    if not names:
                        continue
                    for depth in DEPTHS:
                        image = _pick(names, depth)
                        if image:
                            fractions[f"{kind}:{depth}"] = image
            result = (group, fractions, number)
            with _META_LOCK:
                _LOCATE_CACHE[cache_key] = (now + _META_TTL_S, (group, dict(fractions), number))
            return result
        except Exception as exc:
            logger.warning("MapBiomas Solo %s indisponível: %s", col, exc)
            last = exc
    raise aa.AreaAnalysisError("Não consegui acessar o mapa de solos agora. Tente de novo em alguns minutos.") from last


def _grid(image: str, width: int, height: int, left: float, top: float) -> list[float]:
    creds = aa._ee_credentials() or {}
    band = _cached_band(image, aa._ee_headers(creds))
    return aa._parse_npy_numbers(aa._ee_get_pixels(image, band, width, height, left, top, STEP), width * height)


def summarize(groups: list[float], inside: bytes, width: int, height: int, top: float,
              fractions: dict[str, list[float]], area_ha: float, clip: tuple[dict[str, Any], float] | None = None) -> dict[str, Any]:
    """Conta os grupos e a composição média dentro do perímetro (peso pela latitude, como no uso do solo).

    Só considera profundidades em que as três frações (areia, silte e argila) estejam simultaneamente
    presentes e com tamanho compatível, evitando misturar camadas incompletas.
    """
    n_px = width * height
    if len(groups) < n_px:
        raise aa.AreaAnalysisError("O mapa de solos retornou dados incompletos para esta área.")

    counts = [0.0] * len(SOIL_GROUPS)
    layers = [bytearray(n_px) for _ in SOIL_GROUPS]
    total = 0.0

    # Apenas profundidades completas (sand + silt + clay com grade inteira) entram na composição.
    complete_depths = [
        d for d in DEPTHS
        if all(f"{k}:{d}" in fractions and len(fractions[f"{k}:{d}"]) >= n_px for k in FRACTION_KINDS)
    ]
    depth_sums = {d: {"sand": 0.0, "silt": 0.0, "clay": 0.0, "w": 0.0} for d in complete_depths}
    detected_scales: set[float] = set()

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
            raw_g = groups[i]
            index = _BY_CODE.get(int(raw_g)) if math.isfinite(raw_g) else None
            if index is not None:
                counts[index] += weight
                layers[index][i] = 255
                total += weight
            for d in complete_depths:
                norm = _normalize_triplet(
                    fractions[f"sand:{d}"][i],
                    fractions[f"silt:{d}"][i],
                    fractions[f"clay:{d}"][i],
                )
                if norm is None:
                    continue
                (s_pct, si_pct, c_pct), sf = norm
                detected_scales.add(sf)
                acc = depth_sums[d]
                acc["sand"] += s_pct * weight
                acc["silt"] += si_pct * weight
                acc["clay"] += c_pct * weight
                acc["w"] += weight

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

    by_depth: list[dict[str, Any]] = []
    valid_depth_means: list[dict[str, float]] = []
    for d in complete_depths:
        acc = depth_sums[d]
        if acc["w"] <= 0:
            continue
        m_s, m_si, m_c = acc["sand"] / acc["w"], acc["silt"] / acc["w"], acc["clay"] / acc["w"]
        valid_depth_means.append({"sand": m_s, "silt": m_si, "clay": m_c})
        by_depth.append({
            "key": d,
            "depth": DEPTH_LABELS.get(d, d),
            **_round_mix(m_s, m_si, m_c),
            "unit": "%",
        })

    mix = None
    if valid_depth_means:
        n_d = len(valid_depth_means)
        mix = _round_mix(
            sum(m["sand"] for m in valid_depth_means) / n_d,
            sum(m["silt"] for m in valid_depth_means) / n_d,
            sum(m["clay"] for m in valid_depth_means) / n_d,
        )

    main = max(classes, key=lambda c: c["share"])
    scale_factor = min(detected_scales) if detected_scales else 1.0
    return {
        "classes": classes,
        "overlays": overlays,
        "mix": mix,
        "by_depth": by_depth,
        "available_depths": [item["key"] for item in by_depth],
        "unit": "%" if mix else None,
        "scale_factor": scale_factor if mix else None,
        "is_estimate": True,
        "estimate_type": "modelagem_geoespacial_30m",
        "main": main["key"],
        "hint": HINTS[main["key"]] + HINT_END,
    }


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
