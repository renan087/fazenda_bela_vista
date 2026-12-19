"""Benfeitorias da Análise de área: construções detectadas por satélite (Google Open Buildings v3 + 2.5D Temporal).

Combina:
1. Google Open Buildings v3 (polígonos individuais com área e confiança, imagens de referência até 2023);
2. Google Open Buildings 2.5D Temporal (`GOOGLE/Research/open-buildings-temporal/v1`, grade de 4 m anual até 2023):
   - enriquece cada polígono v3 com **altura estimada (`height_m`)** e **ano de referência (`reference_year`)**;
   - detecta edificações presentes no 2.5D Temporal (ex.: galpões novos/rurais ausentes no v3) deduplicando
     espacialmente contra os polígonos v3 para nunca contar a mesma construção duas vezes.

Importante: nunca classifica automaticamente "casa" vs "galpão" apenas pela altura — agrupa apenas por faixa
descritiva de área (porte) e exibe a altura estimada como atributo complementar de conferência.
"""

from __future__ import annotations

import json
import logging
import math
from contextvars import ContextVar
from typing import Any

import httpx
import numpy as np
from PIL import Image, ImageDraw

from app.services import area_analysis
from app.services.area_analysis import AreaAnalysisError, _fmt

logger = logging.getLogger(__name__)

OPEN_BUILDINGS = "projects/earthengine-public/assets/GOOGLE/Research/open-buildings/v3/polygons"
OPEN_BUILDINGS_25D = "GOOGLE/Research/open-buildings-temporal/v1"
TEMPORAL_REF_YEAR = 2023
TEMPORAL_PRESENCE_MIN = 0.50
TEMPORAL_STEP_DEG = 0.00004  # ~4,4 m por pixel (resolução nativa do 2.5D Temporal)
TEMPORAL_MAX_PX = 2_500_000  # proteção de memória para fazendas gigantescas
SOURCE = "Google Open Buildings v3 (Google Research, CC BY-4.0 e ODbL), via Google Earth Engine"
SOURCE_WITH_25D = ("Google Open Buildings v3 e Open Buildings 2.5D Temporal 2023 "
                   "(Google Research, CC BY-4.0 e ODbL), via Google Earth Engine")
MIN_CONFIDENCE = 0.70  # abaixo disso o Open Buildings erra muito (sombra, pedra, cupinzeiro)
PAGE_SIZE = 1000
MAX_PAGES = 8
MAX_LIST = 3000  # construções enviadas para desenhar no mapa
COLOR = "#E4572E"
# Faixas estritamente descritivas de área construída (porte); nunca infere uso (casa vs galpão) só pela altura
SIZES = [
    {"key": "pequena", "name": "Construções de pequeno porte", "detail": "Até 200 m²", "max": 200.0},
    {"key": "media", "name": "Construções de médio porte", "detail": "200 a 1.000 m²", "max": 1000.0},
    {"key": "grande", "name": "Estruturas de grande porte", "detail": "Acima de 1.000 m²", "max": float("inf")},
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


def _temporal_25d_expression(bounds: tuple[float, float, float, float], year: int = TEMPORAL_REF_YEAR) -> dict[str, Any]:
    """Empacota `building_presence` (>= 0.5) e `building_height` (em decímetros, 0..127 -> 0..12,7 m+) em 1 byte uint8:
    bit 7 (128) = presença >= 0,50; bits 0..6 (0..127) = altura em unidades de 0,25 m (até 31,75 m)."""
    from app.services.area_check import _Graph

    g = _Graph()
    reg = g.rect(*bounds)
    col = g.collection(OPEN_BUILDINGS_25D, reg, f"{year}-01-01", f"{year + 1}-01-01")
    mosaic = g.f("ImageCollection.mosaic", collection=col)
    pres = g.f("Image.unmask", input=g.select(mosaic, ["building_presence"]), value=g.k(0))
    height = g.f("Image.unmask", input=g.select(mosaic, ["building_height"]), value=g.k(0))
    present_bit = g.f("Image.multiply", image1=g.f("Image.gte", image1=pres, image2=g.k(TEMPORAL_PRESENCE_MIN)), image2=g.k(128))
    h_q = g.f("Image.min",
              image1=g.f("Image.max",
                         image1=g.f("Image.round", value=g.f("Image.multiply", image1=height, image2=g.k(4.0))),
                         image2=g.k(0)),
              image2=g.k(127))
    packed = g.f("Image.add", image1=present_bit, image2=h_q)
    return g.done(g.f("Image.toUint8", value=packed))


def _fetch_temporal_25d(bounds: tuple[float, float, float, float], year: int = TEMPORAL_REF_YEAR) -> dict[str, Any] | None:
    """Lê a grade Open Buildings 2.5D Temporal (~4 m) no Earth Engine; devolve None se indisponível ou área gigante."""
    creds = area_analysis._ee_credentials()
    if not creds:
        return None
    west, south, east, north = bounds
    span_x = max(east - west, TEMPORAL_STEP_DEG)
    span_y = max(north - south, TEMPORAL_STEP_DEG)
    step = TEMPORAL_STEP_DEG
    width = max(1, math.ceil(span_x / step))
    height = max(1, math.ceil(span_y / step))
    if width * height > TEMPORAL_MAX_PX:
        scale = math.sqrt((width * height) / TEMPORAL_MAX_PX)
        step *= scale
        width = max(1, math.ceil(span_x / step))
        height = max(1, math.ceil(span_y / step))
    from app.services import area_check as ac

    data = ac._compute(_temporal_25d_expression(bounds, year), width, height, west, north, step, "Open Buildings 2.5D")
    return {
        "data": bytes(data),
        "width": width,
        "height": height,
        "left": west,
        "top": north,
        "step": step,
        "reference_year": year,
    }


def _polygon_rect_geojson(x0: int, y0: int, x1: int, y1: int, left: float, top: float, step: float) -> dict[str, Any]:
    w, e = left + x0 * step, left + x1 * step
    n, s = top - y0 * step, top - y1 * step
    return {"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]}


def analyze_buildings(
    geometry: Any,
    fetch: Any = None,
    *,
    include_temporal: bool = True,
    fetch_temporal: Any = None,
) -> dict[str, Any]:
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

    # Consulta opcional ao Open Buildings 2.5D Temporal com degradação graciosa (nunca derruba a análise v3)
    temporal: dict[str, Any] | None = None
    if include_temporal:
        try:
            tfn = fetch_temporal if fetch_temporal is not None else (_fetch_temporal_25d if fetch is None else None)
            if tfn is not None:
                temporal = tfn(bounds)
        except Exception as exc:
            logger.info("Open Buildings 2.5D Temporal indisponível; seguindo apenas com v3: %s", exc)
            temporal = None

    from app.services.area_restrictions import _Grid

    grid = _Grid(shape)
    layer = Image.new("1", (grid.width, grid.height), 0)
    kept: list[dict[str, Any]] = []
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
        kept.append({
            "geometry": geom,
            "area_m2": area_m2,
            "confidence": confidence,
            "source": "open_buildings_v3",
            "reference_year": TEMPORAL_REF_YEAR,
            "height_m": None,
            "center": center,
        })

    # Enriquecimento de altura e deduplicação espacial com Open Buildings 2.5D Temporal
    temporal_added = 0
    temporal_deduped = 0
    if temporal and temporal.get("data"):
        t_data = temporal["data"]
        tw, th = int(temporal["width"]), int(temporal["height"])
        t_left, t_top, t_step = float(temporal["left"]), float(temporal["top"]), float(temporal["step"])
        t_year = int(temporal.get("reference_year") or TEMPORAL_REF_YEAR)

        # Máscara de cobertura dos polígonos v3 na grade 2.5D (com buffer de 1 célula = ~4 m para evitar duplicidade de borda)
        v3_mask_img = Image.new("L", (tw, th), 0)
        dr_v3 = ImageDraw.Draw(v3_mask_img)
        to_tpx = lambda p: ((p[0] - t_left) / t_step, (t_top - p[1]) / t_step)  # noqa: E731

        for b in kept:
            geom = b["geometry"]
            polys = geom["coordinates"] if geom.get("type") == "MultiPolygon" else [geom["coordinates"]]
            xs_b, ys_b = [], []
            for poly in polys:
                if not poly or len(poly[0]) < 3:
                    continue
                pts = [to_tpx(p) for p in poly[0]]
                dr_v3.polygon(pts, fill=1)
                for px, py in pts:
                    xs_b.append(px)
                    ys_b.append(py)
            # Estima altura da construção v3 a partir dos pixels 2.5D na janela da edificação
            if xs_b and ys_b:
                x0 = max(0, int(math.floor(min(xs_b))) - 1)
                x1 = min(tw - 1, int(math.ceil(max(xs_b))) + 1)
                y0 = max(0, int(math.floor(min(ys_b))) - 1)
                y1 = min(th - 1, int(math.ceil(max(ys_b))) + 1)
                hs = []
                for py in range(y0, y1 + 1):
                    for px in range(x0, x1 + 1):
                        val = t_data[py * tw + px]
                        h_val = (val & 0x7F) * 0.25
                        if h_val > 0:
                            hs.append(h_val)
                if hs:
                    b["height_m"] = round(max(hs), 1)
                    b["reference_year"] = t_year

        v3_raw = v3_mask_img.tobytes()
        # Dilatação de 1 pixel (buffer de ~4 m) para deduplicação estrita contra o v3
        v3_buf = bytearray(tw * th)
        for y in range(th):
            for x in range(tw):
                if v3_raw[y * tw + x]:
                    for ny in range(max(0, y - 1), min(th, y + 2)):
                        for nx in range(max(0, x - 1), min(tw, x + 2)):
                            v3_buf[ny * tw + nx] = 1

        # Rasteriza o perímetro do imóvel na grade 2.5D
        perim_img = Image.new("L", (tw, th), 0)
        dr_p = ImageDraw.Draw(perim_img)
        for poly in shape["coordinates"]:
            outer, *holes = poly
            dr_p.polygon([to_tpx(p) for p in outer], fill=1)
            for hl in holes:
                dr_p.polygon([to_tpx(p) for p in hl], fill=0)
        in_25d = perim_img.tobytes()

        # Agrupa componentes conexos de presença 2.5D dentro do imóvel
        seen = bytearray(tw * th)
        for start in range(tw * th):
            if seen[start] or not in_25d[start] or not (t_data[start] & 0x80):
                continue
            stack = [start]
            seen[start] = 1
            cells = []
            overlaps_v3 = False
            max_h = 0.0
            while stack:
                idx = stack.pop()
                x, y = idx % tw, idx // tw
                cells.append((x, y))
                if v3_buf[idx]:
                    overlaps_v3 = True
                h_val = (t_data[idx] & 0x7F) * 0.25
                if h_val > max_h:
                    max_h = h_val
                for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                    if 0 <= nx < tw and 0 <= ny < th:
                        j = ny * tw + nx
                        if not seen[j] and in_25d[j] and (t_data[j] & 0x80):
                            seen[j] = 1
                            stack.append(j)
            if overlaps_v3:
                temporal_deduped += 1
                continue
            # Calcula área real da componente em m² (exige >= 25 m² para evitar ruído de 1 pixel isolado)
            cy_mean = sum(c[1] for c in cells) / len(cells)
            lat_c = t_top - (cy_mean + 0.5) * t_step
            px_m2 = (t_step * 111_320.0 * max(math.cos(math.radians(lat_c)), 0.2)) * (t_step * 110_574.0)
            comp_m2 = len(cells) * px_m2
            if comp_m2 < 25.0:
                continue
            xs_c = [c[0] for c in cells]
            ys_c = [c[1] for c in cells]
            geom_25d = _polygon_rect_geojson(min(xs_c), min(ys_c), max(xs_c) + 1, max(ys_c) + 1, t_left, t_top, t_step)
            piece = grid.piece(geom_25d)
            if piece:
                grid.add(layer, piece)
            kept.append({
                "geometry": geom_25d,
                "area_m2": round(comp_m2, 1),
                "confidence": TEMPORAL_PRESENCE_MIN,
                "source": "open_buildings_25d_temporal",
                "reference_year": t_year,
                "height_m": round(max_h, 1) if max_h > 0 else None,
                "center": _center(geom_25d),
            })
            temporal_added += 1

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
    heights = [b["height_m"] for b in kept if b["height_m"] is not None]
    return {
        "count": count,
        "count_label": f"{count} {'construção' if count == 1 else 'construções'}",
        "area_m2": round(total_m2, 1),
        "area_ha": round(total_m2 / 10000, 4),
        "area_label": _m2(total_m2),
        "share": round(100 * total_m2 / 10000 / perimeter["area_ha"], 3) if perimeter["area_ha"] else 0.0,
        "reference_year": TEMPORAL_REF_YEAR,
        "reference_period": f"2016–{TEMPORAL_REF_YEAR}",
        "temporal_25d_used": bool(temporal),
        "temporal_25d_added": temporal_added,
        "temporal_25d_deduped": temporal_deduped,
        "height_summary": {
            "measured_count": len(heights),
            "mean_m": round(sum(heights) / len(heights), 1) if heights else None,
            "max_m": round(max(heights), 1) if heights else None,
            "note": "Altura estimada por satélite (2.5D Temporal); não define automaticamente se a edificação é casa ou galpão.",
        },
        "sizes": sizes,
        "largest": [
            {
                "area_m2": round(b["area_m2"], 1),
                "area_label": _m2(b["area_m2"]),
                "height_m": b["height_m"],
                "reference_year": b["reference_year"],
                "source": b["source"],
            }
            for b in kept[:5]
        ],
        "buildings": [
            {
                "type": "Feature",
                "geometry": b["geometry"],
                "properties": {
                    "m2": round(b["area_m2"]),
                    "height_m": b["height_m"],
                    "reference_year": b["reference_year"],
                    "source": b["source"],
                },
            }
            for b in kept[:MAX_LIST]
        ],
        "color": COLOR,
        "overlay": area_analysis._overlay_png(layer.convert("L"), COLOR) if count else "",
        "overlay_bounds": grid.bounds(),
        "source": SOURCE_WITH_25D if temporal else SOURCE,
        "min_confidence": MIN_CONFIDENCE,
        "note": (f"Construções estimadas por satélite (referência até {TEMPORAL_REF_YEAR}, Open Buildings v3"
                 + (" + 2.5D Temporal com altura estimada" if temporal else "")
                 + "). A altura não determina automaticamente o tipo de uso (casa, galpão ou sede); confira no mapa."),
    }


def _m2(value: float) -> str:
    if value >= 10000:
        return f"{_fmt(value / 10000)} ha"
    return f"{_fmt(value, 0)} m²"


# --------------------------------------------------------------------------- Construções na revisão do SiSGeo (Motores 7 e 8)

# Polígonos do Google que acompanham a tarefa do executor (ele não tem a conta do Earth Engine). None: o Google não foi
# consultado e o motor segue como antes; lista vazia: o Google não vê construção nenhuma no imóvel.
incoming: ContextVar[list[list[list[float]]] | None] = ContextVar("sisgeo_buildings", default=None)
TASK_MAX_POINTS = 60  # pontos por contorno na tarefa; os do Open Buildings têm de 4 a 20
NEAR_PX = 3  # 30 m: em volta de uma construção do Google, quintal, terreiro e estrada não viram construção
_SUB = 10  # cada pixel de 10 m é medido em 10 x 10 pontos


def task_polygons(data: Any) -> list[list[list[float]]] | None:
    """Contornos externos das construções, enxutos para a tarefa. None se a lista veio cortada ou fora do formato."""
    if not isinstance(data, dict) or not isinstance(data.get("buildings"), list):
        return None
    feats = data["buildings"]
    if int(data.get("count") or 0) > len(feats):  # lista cortada em MAX_LIST: incompleta, melhor não usar
        return None
    out: list[list[list[float]]] = []
    for feat in feats:
        geom = (feat or {}).get("geometry") or {}
        gtype = geom.get("type")
        polys = geom.get("coordinates") if gtype == "MultiPolygon" else [geom.get("coordinates")] if gtype == "Polygon" else []
        for poly in polys or []:
            ring = poly[0] if poly else None
            if not ring or len(ring) < 3:
                continue
            step = max(1, math.ceil(len(ring) / TASK_MAX_POINTS))
            out.append([[round(float(p[0]), 6), round(float(p[1]), 6)] for p in ring[::step]])
    return out


def mask_10m(polygons: list[list[list[float]]], fw: int, fh: int, left: float, top: float, fstep: float) -> np.ndarray:
    """Pixels de 10 m que são construção segundo o Google.

    Vale o pixel coberto pelo menos pela metade (medido em 10 x 10 pontos por pixel). Construção menor que isso, mas com pelo
    menos meio pixel (50 m²), fica com o pixel mais coberto, para não sumir; menor ainda fica de fora. Assim a área no mapa
    acompanha a medida do Google."""
    mask = np.zeros((fh, fw), dtype=bool)
    offs = (np.arange(_SUB, dtype=np.float64) + 0.5) / _SUB
    for ring in polygons:
        pts = np.asarray(ring, dtype=np.float64)
        xs, ys = (pts[:, 0] - left) / fstep, (top - pts[:, 1]) / fstep
        x0, x1 = max(0, int(math.floor(xs.min()))), min(fw, int(math.ceil(xs.max())))
        y0, y1 = max(0, int(math.floor(ys.min()))), min(fh, int(math.ceil(ys.max())))
        if x0 >= x1 or y0 >= y1:
            continue
        cx = (np.arange(x0, x1)[:, None] + offs).reshape(-1)
        cy = (np.arange(y0, y1)[:, None] + offs).reshape(-1)
        px, py = np.meshgrid(cx, cy)
        inside = np.zeros(px.shape, dtype=bool)
        for (ax, ay), (bx, by) in zip(zip(xs, ys), zip(np.roll(xs, -1), np.roll(ys, -1))):
            if ay == by:
                continue
            crosses = (ay > py) != (by > py)
            inside ^= crosses & (px < ax + (py - ay) * (bx - ax) / (by - ay))
        cov = inside.reshape(y1 - y0, _SUB, x1 - x0, _SUB).mean(axis=(1, 3))
        win = mask[y0:y1, x0:x1]
        if (cov >= 0.5).any():
            win |= cov >= 0.5
        elif cov.sum() >= 0.5:
            iy, ix = np.unravel_index(int(cov.argmax()), cov.shape)
            win[iy, ix] = True
    return mask.reshape(-1)


def near_10m(mask: np.ndarray, fw: int, fh: int) -> np.ndarray:
    """Faixa de 30 m em volta das construções do Google (sem elas)."""
    import cv2

    grown = cv2.dilate(mask.reshape(fh, fw).astype(np.uint8), np.ones((2 * NEAR_PX + 1, 2 * NEAR_PX + 1), np.uint8))
    return (grown.reshape(-1) > 0) & ~mask
