"""Conferência do MapBiomas com o Dynamic World (Sentinel-2, 10 m) — só sugere correções.

O MapBiomas continua sendo a base da análise. Aqui o SiSFarm procura manchas em que o
satélite de 10 m mostra, o ano inteiro, o contrário do MapBiomas:
- mata clara onde o MapBiomas marcou pastagem, lavoura, mosaico ou solo exposto;
- área aberta clara (sem árvore) onde o MapBiomas marcou vegetação nativa.

Cada mancha vira uma sugestão no formato das correções do Corrigir; nada muda nos números
até o usuário escolher quais aceitar.
"""
from __future__ import annotations

import logging
import math
from typing import Any

import httpx
from PIL import Image, ImageDraw

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

DW_ASSET = "GOOGLE/DYNAMICWORLD/V1"
DW_SOURCE = "Dynamic World (Google e World Resources Institute) · Sentinel-2, 10 m · média de {year} · CC-BY 4.0, via Google Earth Engine"
FACTOR = 3  # 3 × 3 pixels de 10 m dentro de cada pixel de 30 m do MapBiomas
MAX_FINE_PX = 16_000_000
TREES_MIN = 4  # árvore com chance média ≥ ~70% no ano (quintis: 0 a 5)
OPEN_MIN = 4  # pasto + lavoura + solo exposto ≥ ~70%, com árvore < 10%
CELL_SHARE = 2 / 3  # pelo menos 6 dos 9 pixels de 10 m concordam
MIN_HA = 0.5
MAX_SUGGESTIONS = 20
INSET = 0.25
WRONG_OPEN = {"pastagem", "lavoura", "mosaico", "solo_exposto"}
NOTE = ("Sugestões automáticas: o SiSFarm compara o MapBiomas com o satélite de 10 m do mesmo ano e só aponta "
        "manchas de pelo menos 0,5 ha em que os dois discordam com clareza. Confira na foto antes de aceitar.")


def _q(band: str, image: dict[str, Any]) -> dict[str, Any]:
    """Chance média da banda (0 a 1) em quintis inteiros (0 a 5)."""
    fn = lambda name, **args: {"functionInvocationValue": {"functionName": name, "arguments": args}}  # noqa: E731
    selected = fn("Image.select", input=image, bandSelectors={"constantValue": [band]})
    return fn("Image.round", value=fn("Image.multiply", image1=selected, image2=fn("Image.constant", value={"constantValue": 5})))


def _expression(year: int, bounds: tuple[float, float, float, float]) -> dict[str, Any]:
    """Um código por pixel: árvore × 36 + pasto × 6 + (lavoura + solo exposto), cada um em quintis."""
    fn = lambda name, **args: {"functionInvocationValue": {"functionName": name, "arguments": args}}  # noqa: E731
    west, south, east, north = bounds
    area = fn("GeometryConstructors.Polygon", coordinates={"constantValue": [[[west, south], [east, south], [east, north], [west, north], [west, south]]]})
    collection = fn("ImageCollection.load", id={"constantValue": DW_ASSET})
    collection = fn("Collection.filter", collection=collection, filter=fn(
        "Filter.dateRangeContains",
        leftValue=fn("DateRange", start={"constantValue": f"{year}-01-01"}, end={"constantValue": f"{year + 1}-01-01"}),
        rightField={"constantValue": "system:time_start"}))
    collection = fn("Collection.filter", collection=collection, filter=fn("Filter.intersects", leftField={"constantValue": ".all"}, rightValue=area))
    mean = fn("ImageCollection.reduce", collection=collection, reducer=fn("Reducer.mean"))
    worked = fn("Image.add", image1=fn("Image.select", input=mean, bandSelectors={"constantValue": ["crops_mean"]}),
                image2=fn("Image.select", input=mean, bandSelectors={"constantValue": ["bare_mean"]}))
    trees, grass = _q("trees_mean", mean), _q("grass_mean", mean)
    worked = fn("Image.round", value=fn("Image.multiply", image1=worked, image2=fn("Image.constant", value={"constantValue": 5})))
    code = fn("Image.add", image1=fn("Image.add", image1=fn("Image.multiply", image1=trees, image2=fn("Image.constant", value={"constantValue": 36})),
                                       image2=fn("Image.multiply", image1=grass, image2=fn("Image.constant", value={"constantValue": 6}))),
              image2=fn("Image.min", image1=worked, image2=fn("Image.constant", value={"constantValue": 5})))
    return {"result": "0", "values": {"0": fn("Image.toUint8", value=code)}}


def _fetch(year: int, width: int, height: int, left: float, top: float, step: float, bounds: tuple[float, float, float, float]) -> bytearray:
    creds = aa._ee_credentials()
    project = aa._ee_project(creds) if creds else ""
    if not creds or not project:
        raise aa.AreaAnalysisError("A conferência precisa do Google Earth Engine configurado.")
    body = {
        "expression": _expression(year, bounds),
        "fileFormat": "NPY",
        "grid": {
            "dimensions": {"width": width, "height": height},
            "affineTransform": {"scaleX": step, "shearX": 0, "translateX": left, "shearY": 0, "scaleY": -step, "translateY": top},
            "crsCode": "EPSG:4326",
        },
    }
    try:
        response = httpx.post(f"{aa.EE_API}/projects/{project}/image:computePixels", headers=aa._ee_headers(creds), json=body, timeout=120)
        response.raise_for_status()
        return aa._parse_npy(response.content, width, height)
    except Exception as exc:
        detail = exc.response.text[:300] if isinstance(exc, httpx.HTTPStatusError) else str(exc)[:300]
        logger.warning("Dynamic World indisponível: %s", detail)
        # Módulo só do super admin: o motivo do Earth Engine ajuda a resolver sem abrir os logs.
        raise aa.AreaAnalysisError(f"Não consegui conferir com o satélite de 10 m agora. Motivo: {detail[:220]}") from exc


def _verdict(code: int) -> int:
    """1 = mata clara, 2 = área aberta clara, 0 = nada claro."""
    trees, grass, worked = code // 36, (code // 6) % 6, code % 6
    if trees >= TREES_MIN:
        return 1
    if trees == 0 and grass + worked >= OPEN_MIN:
        return 2 + (1 if worked > grass else 0)  # 2 = mais pasto, 3 = mais lavoura/solo
    return 0


def _rects(cells: list[tuple[int, int]]) -> list[tuple[int, int, int, int]]:
    """Junta as células em retângulos (x0, y0, x1, y1): corridas por linha, emendadas quando se repetem embaixo."""
    rows: dict[int, set[int]] = {}
    for x, y in cells:
        rows.setdefault(y, set()).add(x)
    out: list[tuple[int, int, int, int]] = []
    active: dict[tuple[int, int], int] = {}
    for y in range(min(rows), max(rows) + 2):
        xs = sorted(rows.get(y, ()))
        runs = set()
        i = 0
        while i < len(xs):
            j = i
            while j + 1 < len(xs) and xs[j + 1] == xs[j] + 1:
                j += 1
            runs.add((xs[i], xs[j] + 1))
            i = j + 1
        for run, y0 in list(active.items()):
            if run not in runs:
                out.append((run[0], y0, run[1], y))
                del active[run]
        for run in runs:
            active.setdefault(run, y)
    return out


def find_suggestions(grid: bytes, codes: bytes, inside: bytes, width: int, height: int, left: float, top: float, step: float,
                     area_ha: float, factor: int = FACTOR) -> list[dict[str, Any]]:
    """Compara célula a célula e agrupa as discordâncias claras em manchas."""
    lookup = aa._MB_TO_GROUP
    fine_w = width * factor
    need = math.ceil(factor * factor * CELL_SHARE)
    kind = bytearray(width * height)  # 1 = virar vegetação; 2 = virar pastagem; 3 = virar lavoura
    weights = [0.0] * (width * height)
    total = 0.0
    for y in range(height):
        weight = math.cos(math.radians(top - (y + 0.5) * step))
        for x in range(width):
            i = y * width + x
            if not inside[i]:
                continue
            total += weight
            group = lookup.get(grid[i])
            if group is None:
                continue
            key = aa.GROUPS[group]["key"]
            votes = [0, 0, 0, 0]
            for fy in range(factor):
                base = (y * factor + fy) * fine_w + x * factor
                for fx in range(factor):
                    votes[_verdict(codes[base + fx])] += 1
            if key in WRONG_OPEN and votes[1] >= need:
                kind[i] = 1
            elif key == "vegetacao" and votes[2] + votes[3] >= need:
                kind[i] = 2 if votes[2] >= votes[3] else 3
            weights[i] = weight
    if total <= 0:
        return []
    seen = bytearray(width * height)
    found = []
    for start in range(width * height):
        if not kind[start] or seen[start]:
            continue
        want = 1 if kind[start] == 1 else 2
        stack, cells, mass, froms, tos = [start], [], 0.0, {}, [0, 0]
        seen[start] = 1
        while stack:
            i = stack.pop()
            x, y = i % width, i // width
            cells.append((x, y))
            mass += weights[i]
            g = aa.GROUPS[aa._MB_TO_GROUP[grid[i]]]["key"]
            froms[g] = froms.get(g, 0.0) + weights[i]
            if kind[i] >= 2:
                tos[kind[i] - 2] += 1
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if 0 <= nx < width and 0 <= ny < height:
                    j = ny * width + nx
                    if kind[j] and not seen[j] and (1 if kind[j] == 1 else 2) == want:
                        seen[j] = 1
                        stack.append(j)
        hectares = area_ha * mass / total
        if hectares < MIN_HA:
            continue
        to = "vegetacao" if want == 1 else ("pastagem" if tos[0] >= tos[1] else "lavoura")
        from_key = max(froms, key=froms.get)
        found.append({"cells": cells, "hectares": hectares, "to": to, "from": from_key})
    found.sort(key=lambda s: s["hectares"], reverse=True)
    out = []
    for n, s in enumerate(found[:MAX_SUGGESTIONS], start=1):
        polygons, outline = [], []
        for x0, y0, x1, y1 in _rects(s["cells"]):
            # A correção usa um recuo de ¼ de pixel: assim ela pega exatamente estas células na grade do MapBiomas.
            w, e = left + (x0 + INSET) * step, left + (x1 - INSET) * step
            nn, ss = top - (y0 + INSET) * step, top - (y1 - INSET) * step
            polygons.append([[[w, nn], [e, nn], [e, ss], [w, ss], [w, nn]]])
            w, e, nn, ss = left + x0 * step, left + x1 * step, top - y0 * step, top - y1 * step
            outline.append([[[w, nn], [e, nn], [e, ss], [w, ss], [w, nn]]])
        cx = sum(c[0] for c in s["cells"]) / len(s["cells"])
        cy = sum(c[1] for c in s["cells"]) / len(s["cells"])
        to, src = aa.GROUPS[aa.GROUP_INDEX[s["to"]]], aa.GROUPS[aa.GROUP_INDEX[s["from"]]]
        reason = ("Satélite de 10 m (Dynamic World) mostra mata o ano todo; o MapBiomas marcou "
                  f"{src['name'].lower()}." if s["to"] == "vegetacao" else
                  "Satélite de 10 m (Dynamic World) mostra área aberta, sem árvore, o ano todo; o MapBiomas marcou vegetação nativa.")
        out.append({
            "id": f"s{n}", "to": s["to"], "to_name": to["name"], "to_color": to["color"],
            "from": s["from"], "from_name": src["name"], "from_color": src["color"],
            "hectares": round(s["hectares"], 2), "hectares_label": f"{aa._fmt(s['hectares'])} ha",
            "reason": reason, "center": [top - (cy + 0.5) * step, left + (cx + 0.5) * step],
            "geometry": {"type": "MultiPolygon", "coordinates": polygons},
            "shape": {"type": "MultiPolygon", "coordinates": outline},
        })
    return out


def check_land_use(geometry: Any) -> dict[str, Any]:
    perimeter = aa.describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    if not aa._ee_credentials():
        raise aa.AreaAnalysisError("A conferência precisa do Google Earth Engine configurado.")
    west, south, east, north = aa.geometry_bounds(shape)
    try:
        grid, width, height, left, top, step, year, _collection = aa._cached_read(west, south, east, north, aa._read_mapbiomas)
    except aa.AreaAnalysisError:
        raise
    except Exception as exc:
        raise aa.AreaAnalysisError("Não consegui ler o MapBiomas para conferir. Tente de novo em alguns minutos.") from exc
    factor = FACTOR if width * height * FACTOR * FACTOR <= MAX_FINE_PX else 1
    bounds = (left, top - height * step, left + width * step, top)
    codes = _fetch(year, width * factor, height * factor, left, top, step / factor, bounds)
    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    suggestions = find_suggestions(grid, codes, mask.tobytes(), width, height, left, top, step, perimeter["area_ha"], factor)
    to_native = sum(s["hectares"] for s in suggestions if s["to"] == "vegetacao")
    to_open = sum(s["hectares"] for s in suggestions if s["to"] != "vegetacao")
    return {
        "year": year,
        "suggestions": suggestions,
        "to_native_label": f"{aa._fmt(to_native)} ha",
        "to_open_label": f"{aa._fmt(to_open)} ha",
        "source": DW_SOURCE.format(year=year),
        "note": NOTE,
    }
