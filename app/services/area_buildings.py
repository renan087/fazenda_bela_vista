"""Benfeitorias da Análise de área: construções detectadas por satélite (Google Open Buildings v3).

Lê os polígonos de construções do Open Buildings pelo Earth Engine (mesma conta de serviço do
MapBiomas), fica só com os que têm o centro dentro do perímetro e boa confiança, e devolve
quantidade, área construída, faixas de tamanho e uma camada para o mapa e o laudo.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import httpx
from PIL import Image

from app.services import area_analysis
from app.services.area_analysis import AreaAnalysisError, _fmt

logger = logging.getLogger(__name__)

OPEN_BUILDINGS = "projects/earthengine-public/assets/GOOGLE/Research/open-buildings/v3/polygons"
SOURCE = "Google Open Buildings v3 (Google Research, CC BY-4.0 e ODbL), via Google Earth Engine"
MIN_CONFIDENCE = 0.70  # abaixo disso o Open Buildings erra muito (sombra, pedra, cupinzeiro)
PAGE_SIZE = 1000
MAX_PAGES = 8
MAX_LIST = 3000  # construções enviadas para desenhar no mapa
COLOR = "#E4572E"
SIZES = [
    {"key": "pequena", "name": "Casas e construções pequenas", "detail": "Até 200 m²", "max": 200.0},
    {"key": "media", "name": "Galpões e barracões", "detail": "200 a 1.000 m²", "max": 1000.0},
    {"key": "grande", "name": "Grandes estruturas", "detail": "Acima de 1.000 m² (armazéns, aviários, confinamento)", "max": float("inf")},
]


def _inside(lon: float, lat: float, geometry: dict[str, Any]) -> bool:
    """Ponto no MultiPolygon (raio), respeitando buracos."""
    def in_ring(ring: list[list[float]]) -> bool:
        hit = False
        j = len(ring) - 1
        for i in range(len(ring)):
            xi, yi = ring[i][0], ring[i][1]
            xj, yj = ring[j][0], ring[j][1]
            if (yi > lat) != (yj > lat) and lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-15) + xi:
                hit = not hit
            j = i
        return hit

    for polygon in geometry["coordinates"]:
        outer, *holes = polygon
        if in_ring(outer) and not any(in_ring(h) for h in holes):
            return True
    return False


def _center(geometry: dict[str, Any]) -> tuple[float, float] | None:
    rings = []
    if geometry.get("type") == "Polygon":
        rings = geometry.get("coordinates") or []
    elif geometry.get("type") == "MultiPolygon":
        rings = [p[0] for p in geometry.get("coordinates") or [] if p]
    pts = [pt for ring in rings[:1] for pt in ring]
    if not pts:
        return None
    return sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)


def _fetch(bounds: tuple[float, float, float, float]) -> list[dict[str, Any]]:
    """Pede ao Earth Engine as construções do retângulo do perímetro, página por página."""
    creds = area_analysis._ee_credentials()
    if not creds:
        raise AreaAnalysisError("As benfeitorias precisam da conta do Google Earth Engine, que não está configurada.")
    west, south, east, north = bounds
    region = {"type": "Polygon", "coordinates": [[[west, south], [east, south], [east, north], [west, north], [west, south]]]}
    features: list[dict[str, Any]] = []
    token = ""
    for _ in range(MAX_PAGES):
        params = {"region": json.dumps(region), "pageSize": PAGE_SIZE}
        if token:
            params["pageToken"] = token
        response = httpx.get(f"{area_analysis.EE_API}/{OPEN_BUILDINGS}:listFeatures",
                             headers=area_analysis._ee_headers(creds), params=params, timeout=60)
        response.raise_for_status()
        data = response.json()
        features.extend(data.get("features") or [])
        token = data.get("nextPageToken") or ""
        if not token:
            break
    return features


def analyze_buildings(geometry: Any, fetch: Any = None) -> dict[str, Any]:
    perimeter = area_analysis.describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    bounds = area_analysis.geometry_bounds(shape)
    try:
        raw = (fetch or _fetch)(bounds)
    except AreaAnalysisError:
        raise
    except Exception as exc:  # Earth Engine fora do ar, cota, credencial
        logger.exception("Open Buildings pelo Earth Engine falhou")
        raise AreaAnalysisError("Não consegui consultar as construções agora. Tente de novo em alguns minutos.") from exc

    from app.services.area_restrictions import _Grid

    grid = _Grid(shape)
    layer = Image.new("1", (grid.width, grid.height), 0)
    kept = []
    for feature in raw:
        props = feature.get("properties") or {}
        geom = feature.get("geometry") or {}
        try:
            confidence = float(props.get("confidence") or 0)
            area_m2 = float(props.get("area_in_meters") or 0)
        except (TypeError, ValueError):
            continue
        if confidence < MIN_CONFIDENCE or area_m2 <= 0:
            continue
        center = _center(geom)
        if not center or not _inside(center[0], center[1], shape):
            continue
        piece = grid.piece(geom)
        if piece:
            grid.add(layer, piece)
        kept.append({"geometry": geom, "area_m2": area_m2, "confidence": confidence})

    kept.sort(key=lambda b: -b["area_m2"])
    total_m2 = sum(b["area_m2"] for b in kept)
    sizes = []
    lower = 0.0
    for size in SIZES:
        group = [b for b in kept if lower < b["area_m2"] <= size["max"]] if lower else [b for b in kept if b["area_m2"] <= size["max"]]
        lower = size["max"]
        m2 = sum(b["area_m2"] for b in group)
        sizes.append({"key": size["key"], "name": size["name"], "detail": size["detail"], "count": len(group),
                      "area_m2": round(m2, 1), "area_label": _m2(m2)})
    count = len(kept)
    return {
        "count": count,
        "count_label": f"{count} {'construção' if count == 1 else 'construções'}",
        "area_m2": round(total_m2, 1),
        "area_ha": round(total_m2 / 10000, 4),
        "area_label": _m2(total_m2),
        "share": round(100 * total_m2 / 10000 / perimeter["area_ha"], 3) if perimeter["area_ha"] else 0.0,
        "sizes": sizes,
        "largest": [{"area_m2": round(b["area_m2"], 1), "area_label": _m2(b["area_m2"])} for b in kept[:5]],
        "buildings": [{"type": "Feature", "geometry": b["geometry"], "properties": {"m2": round(b["area_m2"])}} for b in kept[:MAX_LIST]],
        "color": COLOR,
        "overlay": area_analysis._overlay_png(layer.convert("L"), COLOR) if count else "",
        "overlay_bounds": grid.bounds(),
        "source": SOURCE,
        "min_confidence": MIN_CONFIDENCE,
        "note": ("Construções vistas do alto por inteligência artificial (imagens de 2016 a 2023). "
                 "Pode faltar construção nova ou sob árvores, e pode aparecer pedra ou sombra: confira no mapa."),
    }


def _m2(value: float) -> str:
    if value >= 10000:
        return f"{_fmt(value / 10000)} ha"
    return f"{_fmt(value, 0)} m²"
