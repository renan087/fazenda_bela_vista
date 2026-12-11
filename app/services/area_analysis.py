"""Análise de área (módulo em teste): lê um perímetro e estima o uso do solo.

Fluxo: perímetro (CAR, arquivo ou desenho) → conferência pelo usuário →
classificação por satélite com hectares por classe. Nada é gravado no banco.

Cobertura do solo: ESA WorldCover 10 m (2021, v200, CC-BY 4.0), lida direto dos
GeoTIFF públicos (COG) por leitura parcial — só os blocos que tocam a área.
"""

from __future__ import annotations

import base64
import io
import json
import math
import re
import struct
import threading
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import lru_cache
from typing import Any
from xml.etree import ElementTree

import httpx
from PIL import Image, ImageDraw

WORLDCOVER_URL = "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/ESA_WorldCover_10m_2021_v200_{name}_Map.tif"
WORLDCOVER_SOURCE = "ESA WorldCover 10 m (2021) · © ESA WorldCover project, CC-BY 4.0"
MAX_AREA_HA = 30000.0
MAX_UPLOAD_BYTES = 8 * 1024 * 1024
# Elipsoide GRS80/WGS84: latitude autálica + raio autálico dão a área real do elipsoide.
AUTHALIC_RADIUS_M = 6371007.181
_E2 = 0.00669438002290


class AreaAnalysisError(ValueError):
    """Mensagem segura para mostrar ao usuário."""


# Classes do WorldCover agrupadas na linguagem do produtor.
GROUPS = [
    {"key": "pastagem", "name": "Pastagem ou campo", "detail": "Capim e vegetação rasteira", "color": "#F2C230", "codes": (30,)},
    {"key": "vegetacao", "name": "Vegetação nativa", "detail": "Mata, cerrado e caatinga em pé", "color": "#2F8F4E", "codes": (10, 20, 90, 95)},
    {"key": "lavoura", "name": "Lavoura", "detail": "Plantio · o satélite pode confundir com pasto formado", "color": "#C35FAA", "codes": (40,)},
    {"key": "construcoes", "name": "Construções", "detail": "Casas, galpões e estradas", "color": "#E4572E", "codes": (50,)},
    {"key": "solo_exposto", "name": "Solo exposto", "detail": "Terra sem cobertura", "color": "#B9A58A", "codes": (60, 70, 100)},
    {"key": "agua", "name": "Água", "detail": "Represas, lagoas e rios", "color": "#1F5FA8", "codes": (80,)},
]
_CODE_TO_GROUP = {code: index for index, group in enumerate(GROUPS) for code in group["codes"]}


# --------------------------------------------------------------------------- geometria

def _clean_ring(ring: Any) -> list[tuple[float, float]]:
    points: list[tuple[float, float]] = []
    for point in ring or []:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            continue
        try:
            lon, lat = float(point[0]), float(point[1])
        except (TypeError, ValueError):
            continue
        if not (-180 <= lon <= 180 and -90 <= lat <= 90):
            raise AreaAnalysisError("As coordenadas do arquivo não estão em latitude e longitude. Exporte em WGS 84 ou SIRGAS 2000 geográfico.")
        if not points or points[-1] != (lon, lat):
            points.append((lon, lat))
    if len(points) > 1 and points[0] == points[-1]:
        points.pop()
    return points


def normalize_geometry(value: Any) -> dict[str, Any]:
    """Aceita GeoJSON (Feature, FeatureCollection, Polygon ou MultiPolygon) e devolve MultiPolygon limpo."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise AreaAnalysisError("Não foi possível ler o perímetro enviado.") from exc
    polygons: list[list[list[tuple[float, float]]]] = []

    def visit(item: Any) -> None:
        if not isinstance(item, dict):
            return
        kind = item.get("type")
        if kind == "FeatureCollection":
            for feature in item.get("features") or []:
                visit(feature)
        elif kind == "Feature":
            visit(item.get("geometry"))
        elif kind == "GeometryCollection":
            for geometry in item.get("geometries") or []:
                visit(geometry)
        elif kind == "Polygon":
            add_polygon(item.get("coordinates"))
        elif kind == "MultiPolygon":
            for polygon in item.get("coordinates") or []:
                add_polygon(polygon)

    def add_polygon(rings: Any) -> None:
        cleaned = [_clean_ring(ring) for ring in rings or []]
        cleaned = [ring for ring in cleaned if len(ring) >= 3]
        if cleaned:
            polygons.append(cleaned)

    visit(value)
    if not polygons:
        raise AreaAnalysisError("O arquivo não tem nenhum polígono (área fechada). Confira se o perímetro foi desenhado como área, não como linha.")
    return {
        "type": "MultiPolygon",
        "coordinates": [[[[lon, lat] for lon, lat in ring] + [[ring[0][0], ring[0][1]]] for ring in polygon] for polygon in polygons],
    }


def _ring_area_m2(ring: list[list[float]]) -> float:
    """Área de um anel no elipsoide (latitude autálica), em m²."""
    total = 0.0
    count = len(ring)
    for index in range(count - 1):
        lon1, lat1 = ring[index][:2]
        lon2, lat2 = ring[index + 1][:2]
        total += math.radians(lon2 - lon1) * (2 + math.sin(_authalic(lat1)) + math.sin(_authalic(lat2)))
    return abs(total * AUTHALIC_RADIUS_M * AUTHALIC_RADIUS_M / 2.0)


def _authalic(lat: float) -> float:
    phi = math.radians(lat)
    e4 = _E2 * _E2
    return phi - (_E2 / 3 + 31 * e4 / 180) * math.sin(2 * phi) + (17 * e4 / 360) * math.sin(4 * phi)


def geometry_area_ha(geometry: dict[str, Any]) -> float:
    total = 0.0
    for polygon in geometry["coordinates"]:
        outer, *holes = polygon
        total += _ring_area_m2(outer) - sum(_ring_area_m2(hole) for hole in holes)
    return round(max(total, 0.0) / 10000.0, 2)


def geometry_bounds(geometry: dict[str, Any]) -> tuple[float, float, float, float]:
    lons = [p[0] for polygon in geometry["coordinates"] for ring in polygon for p in ring]
    lats = [p[1] for polygon in geometry["coordinates"] for ring in polygon for p in ring]
    return min(lons), min(lats), max(lons), max(lats)


def describe_perimeter(geometry: Any, *, source: str, label: str = "", location: str = "", car_number: str = "") -> dict[str, Any]:
    normalized = normalize_geometry(geometry)
    area = geometry_area_ha(normalized)
    if area <= 0:
        raise AreaAnalysisError("O perímetro não forma uma área. Confira se os pontos fecham o imóvel.")
    if area > MAX_AREA_HA:
        raise AreaAnalysisError(f"A área tem {_fmt(area)} ha. Neste teste o limite é {_fmt(MAX_AREA_HA, 0)} ha por análise.")
    west, south, east, north = geometry_bounds(normalized)
    return {
        "geometry": normalized,
        "area_ha": area,
        "area_label": f"{_fmt(area)} ha",
        "bounds": [[south, west], [north, east]],
        "source": source,
        "label": label or location or "Área analisada",
        "location": location,
        "car_number": car_number,
    }


# --------------------------------------------------------------------------- arquivos

def parse_upload(filename: str, data: bytes) -> dict[str, Any]:
    """Lê KML, KMZ, GeoJSON ou shapefile (.zip) e devolve GeoJSON."""
    if not data:
        raise AreaAnalysisError("O arquivo está vazio.")
    if len(data) > MAX_UPLOAD_BYTES:
        raise AreaAnalysisError("O arquivo passa de 8 MB. Envie só o perímetro do imóvel.")
    name = (filename or "").lower()
    if name.endswith(".kml"):
        return _parse_kml(data)
    if name.endswith((".geojson", ".json")):
        try:
            return json.loads(data.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise AreaAnalysisError("O GeoJSON está com erro de formato.") from exc
    if name.endswith((".kmz", ".zip")):
        try:
            archive = zipfile.ZipFile(io.BytesIO(data))
        except zipfile.BadZipFile as exc:
            raise AreaAnalysisError("O arquivo compactado está corrompido.") from exc
        names = [n for n in archive.namelist() if not n.startswith("__MACOSX")]
        kml = next((n for n in names if n.lower().endswith(".kml")), None)
        if kml:
            return _parse_kml(archive.read(kml))
        shp = next((n for n in names if n.lower().endswith(".shp")), None)
        if shp:
            return _parse_shapefile(archive.read(shp))
        geo = next((n for n in names if n.lower().endswith((".geojson", ".json"))), None)
        if geo:
            return parse_upload(geo, archive.read(geo))
        raise AreaAnalysisError("Não achei KML nem shapefile (.shp) dentro do arquivo compactado.")
    if name.endswith(".shp"):
        raise AreaAnalysisError("Envie o shapefile compactado em .zip, com todos os arquivos juntos.")
    raise AreaAnalysisError("Formato não aceito. Use KML, KMZ, GeoJSON ou shapefile em .zip.")


def _parse_kml(data: bytes) -> dict[str, Any]:
    try:
        root = ElementTree.fromstring(data)
    except ElementTree.ParseError as exc:
        raise AreaAnalysisError("O KML está com erro de formato.") from exc
    polygons = []
    for element in root.iter():
        if not element.tag.endswith("Polygon"):
            continue
        rings = []
        for boundary in element:
            if not boundary.tag.endswith(("outerBoundaryIs", "innerBoundaryIs")):
                continue
            coords = next((c for c in boundary.iter() if c.tag.endswith("coordinates")), None)
            ring = []
            for chunk in re.split(r"\s+", (coords.text or "").strip()) if coords is not None else []:
                parts = chunk.split(",")
                if len(parts) >= 2:
                    try:
                        ring.append([float(parts[0]), float(parts[1])])
                    except ValueError:
                        continue
            if boundary.tag.endswith("outerBoundaryIs"):
                rings.insert(0, ring)
            else:
                rings.append(ring)
        if rings:
            polygons.append(rings)
    return {"type": "MultiPolygon", "coordinates": polygons}


def _parse_shapefile(data: bytes) -> dict[str, Any]:
    if len(data) < 100 or struct.unpack(">i", data[:4])[0] != 9994:
        raise AreaAnalysisError("O arquivo .shp está corrompido.")
    polygons: list[list[list[list[float]]]] = []
    offset = 100
    while offset + 12 <= len(data):
        length = struct.unpack(">i", data[offset + 4:offset + 8])[0] * 2
        content = data[offset + 8:offset + 8 + length]
        offset += 8 + length
        if len(content) < 44:
            continue
        shape_type = struct.unpack("<i", content[:4])[0]
        if shape_type not in (5, 15, 25):
            if shape_type != 0:
                raise AreaAnalysisError("O shapefile não é de polígonos. Envie o perímetro como área.")
            continue
        num_parts, num_points = struct.unpack("<ii", content[36:44])
        parts = list(struct.unpack(f"<{num_parts}i", content[44:44 + 4 * num_parts]))
        base = 44 + 4 * num_parts
        points = [list(struct.unpack("<dd", content[base + 16 * i:base + 16 * i + 16])) for i in range(num_points)]
        rings = [points[start:(parts[i + 1] if i + 1 < num_parts else num_points)] for i, start in enumerate(parts)]
        for ring in rings:
            # Shapefile: anel externo em sentido horário; buracos no anti-horário.
            signed = sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(ring, ring[1:] + ring[:1]))
            if signed <= 0 or not polygons:
                polygons.append([ring])
            else:
                polygons[-1].append(ring)
    return {"type": "MultiPolygon", "coordinates": polygons}


# --------------------------------------------------------------------------- leitura do COG

@dataclass
class _CogInfo:
    width: int
    height: int
    tile: int
    offsets: tuple[int, ...]
    counts: tuple[int, ...]
    origin_x: float
    origin_y: float
    step_x: float
    step_y: float


_client_lock = threading.Lock()
_client: httpx.Client | None = None


def _http() -> httpx.Client:
    global _client
    with _client_lock:
        if _client is None:
            _client = httpx.Client(timeout=httpx.Timeout(25.0, connect=10.0), follow_redirects=True)
        return _client


def _range(url: str, start: int, length: int) -> bytes:
    response = _http().get(url, headers={"Range": f"bytes={start}-{start + length - 1}"})
    if response.status_code == 404:
        raise FileNotFoundError(url)
    response.raise_for_status()
    return response.content


@lru_cache(maxsize=16)
def _cog_info(url: str) -> _CogInfo:
    head = _range(url, 0, 65536)
    order = "<" if head[:2] == b"II" else ">"
    if struct.unpack(order + "H", head[2:4])[0] != 42:
        raise AreaAnalysisError("A base de satélite mudou de formato. Avise o suporte.")
    ifd = struct.unpack(order + "I", head[4:8])[0]
    sizes = {1: 1, 2: 1, 3: 2, 4: 4, 12: 8, 16: 8}
    codes = {1: "B", 2: "s", 3: "H", 4: "I", 12: "d", 16: "Q"}
    tags: dict[int, tuple] = {}
    for index in range(struct.unpack(order + "H", head[ifd:ifd + 2])[0]):
        entry = head[ifd + 2 + index * 12: ifd + 14 + index * 12]
        tag, kind, count = struct.unpack(order + "HHI", entry[:8])
        size = sizes.get(kind, 1) * count
        raw = entry[8:8 + size] if size <= 4 else head[struct.unpack(order + "I", entry[8:12])[0]:][:size]
        if len(raw) < size:
            start = struct.unpack(order + "I", entry[8:12])[0]
            raw = _range(url, start, size)
        tags[tag] = raw if kind == 2 else struct.unpack(order + codes.get(kind, "B") * count, raw)
    if tags.get(259, (1,))[0] != 8 or tags.get(277, (1,))[0] != 1:
        raise AreaAnalysisError("A base de satélite mudou de formato. Avise o suporte.")
    scale, tie = tags[33550], tags[33922]
    return _CogInfo(
        width=tags[256][0], height=tags[257][0], tile=tags[322][0],
        offsets=tags[324], counts=tags[325],
        origin_x=tie[3] - tie[0] * scale[0], origin_y=tie[4] + tie[1] * scale[1],
        step_x=scale[0], step_y=scale[1],
    )


@lru_cache(maxsize=256)
def _cog_tile(url: str, index: int) -> bytes:
    info = _cog_info(url)
    count = info.counts[index]
    if not count:
        return bytes(info.tile * info.tile)
    return zlib.decompress(_range(url, info.offsets[index], count))


def _worldcover_name(lat: float, lon: float) -> str:
    lat0 = math.floor(lat / 3) * 3
    lon0 = math.floor(lon / 3) * 3
    return f"{'N' if lat0 >= 0 else 'S'}{abs(lat0):02d}{'E' if lon0 >= 0 else 'W'}{abs(lon0):03d}"


def _read_window(west: float, south: float, east: float, north: float) -> tuple[bytearray, int, int, float, float, float]:
    """Monta a grade de classes (1 byte por pixel) que cobre o retângulo, em 1/12000 grau."""
    step = 1.0 / 12000.0
    col0 = math.floor(west / step)
    col1 = math.ceil(east / step)
    row0 = math.floor(-north / step)
    row1 = math.ceil(-south / step)
    width, height = col1 - col0, row1 - row0
    if width * height > 12_000_000:
        raise AreaAnalysisError("A área é grande demais para este teste.")
    grid = bytearray(width * height)
    jobs = []
    for lat_cell in range(math.floor(south / 3) * 3, math.floor(north / 3) * 3 + 1, 3):
        for lon_cell in range(math.floor(west / 3) * 3, math.floor(east / 3) * 3 + 1, 3):
            url = WORLDCOVER_URL.format(name=_worldcover_name(lat_cell, lon_cell))
            jobs.append((url, lat_cell, lon_cell))

    work = []
    for url, lat_cell, lon_cell in jobs:
        try:
            info = _cog_info(url)
        except FileNotFoundError:
            continue  # mar ou fora da cobertura
        file_col0 = round(info.origin_x / step)
        file_row0 = round(-info.origin_y / step)
        tiles_across = math.ceil(info.width / info.tile)
        c0 = max(col0 - file_col0, 0)
        c1 = min(col1 - file_col0, info.width)
        r0 = max(row0 - file_row0, 0)
        r1 = min(row1 - file_row0, info.height)
        if c0 >= c1 or r0 >= r1:
            continue
        for tile_row in range(r0 // info.tile, (r1 - 1) // info.tile + 1):
            for tile_col in range(c0 // info.tile, (c1 - 1) // info.tile + 1):
                work.append((url, info, file_col0, file_row0, tile_row, tile_col, tile_row * tiles_across + tile_col, c0, c1, r0, r1))

    if len(work) > 120:
        raise AreaAnalysisError("A área é grande demais para este teste.")

    def fetch(item):
        return item, _cog_tile(item[0], item[6])

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(fetch, work))

    for (url, info, file_col0, file_row0, tile_row, tile_col, _, c0, c1, r0, r1), pixels in results:
        size = info.tile
        tr0, tc0 = tile_row * size, tile_col * size
        ys = range(max(r0, tr0), min(r1, tr0 + size))
        xa, xb = max(c0, tc0), min(c1, tc0 + size)
        for y in ys:
            src = (y - tr0) * size
            dst = (y + file_row0 - row0) * width + (xa + file_col0 - col0)
            grid[dst:dst + (xb - xa)] = pixels[src + xa - tc0: src + xb - tc0]
    return grid, width, height, col0 * step, -row0 * step, step


# --------------------------------------------------------------------------- análise

def analyze_land_use(geometry: Any) -> dict[str, Any]:
    perimeter = describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    west, south, east, north = geometry_bounds(shape)
    try:
        grid, width, height, left, top, step = _read_window(west, south, east, north)
    except AreaAnalysisError:
        raise
    except Exception as exc:  # rede, servidor da ESA fora do ar etc.
        raise AreaAnalysisError("Não consegui baixar as imagens de satélite agora. Tente de novo em alguns minutos.") from exc

    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    inside = mask.tobytes()

    counts = [0.0] * len(GROUPS)
    unknown = 0.0
    layers = [Image.new("L", (width, height), 0) for _ in GROUPS]
    layer_px = [bytearray(width * height) for _ in GROUPS]
    for y in range(height):
        weight = math.cos(math.radians(top - (y + 0.5) * step))
        base = y * width
        row_inside = inside[base:base + width]
        if not any(row_inside):
            continue
        row = grid[base:base + width]
        for x in range(width):
            if not row_inside[x]:
                continue
            group = _CODE_TO_GROUP.get(row[x])
            if group is None:
                unknown += weight
                continue
            counts[group] += weight
            layer_px[group][base + x] = 255

    total_weight = sum(counts) + unknown
    if total_weight <= 0:
        raise AreaAnalysisError("O satélite não tem imagem para esta área.")
    area = perimeter["area_ha"]
    classes = []
    overlays = []
    for index, group in enumerate(GROUPS):
        if counts[index] <= 0:
            continue
        hectares = area * counts[index] / total_weight
        share = 100.0 * counts[index] / total_weight
        classes.append({
            "key": group["key"], "name": group["name"], "detail": group["detail"], "color": group["color"],
            "hectares": round(hectares, 2), "share": round(share, 1),
            "hectares_label": f"{_fmt(hectares)} ha", "share_label": f"{_fmt(share, 1)}%",
        })
        layers[index].frombytes(bytes(layer_px[index]))
        overlays.append({"key": group["key"], "image": _overlay_png(layers[index], group["color"])})
    classes.sort(key=lambda item: item["hectares"], reverse=True)
    covered = 100.0 * (total_weight - unknown) / total_weight
    return {
        "area_ha": area,
        "area_label": perimeter["area_label"],
        "classes": classes,
        "overlays": overlays,
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "source": WORLDCOVER_SOURCE,
        "image_year": 2021,
        "coverage_pct": round(covered, 1),
    }


def _overlay_png(layer: Image.Image, color: str) -> str:
    rgb = tuple(int(color[i:i + 2], 16) for i in (1, 3, 5))
    image = Image.new("RGBA", layer.size, rgb + (0,))
    image.putalpha(layer)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG", optimize=True)
    return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode("ascii")


# --------------------------------------------------------------------------- KML

def analysis_to_kml(label: str, geometry: Any, classes: list[dict[str, Any]] | None = None) -> bytes:
    shape = normalize_geometry(geometry)
    lines = []
    for item in classes or []:
        try:
            lines.append(f"{item['name']}: {_fmt(float(item['hectares']))} ha ({_fmt(float(item['share']), 1)}%)")
        except (KeyError, TypeError, ValueError):
            continue
    description = "\n".join([f"Área: {_fmt(geometry_area_ha(shape))} ha", *lines, "", "Estimativa por satélite (ESA WorldCover 2021). Confira em campo."])
    placemarks = []
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        ring = lambda r: " ".join(f"{p[0]:.8f},{p[1]:.8f},0" for p in r)  # noqa: E731
        inner = "".join(f"<innerBoundaryIs><LinearRing><coordinates>{ring(h)}</coordinates></LinearRing></innerBoundaryIs>" for h in holes)
        placemarks.append(
            f"<Placemark><name>{_xml(label)}</name><description>{_xml(description)}</description><styleUrl>#perimetro</styleUrl>"
            f"<Polygon><outerBoundaryIs><LinearRing><coordinates>{ring(outer)}</coordinates></LinearRing></outerBoundaryIs>{inner}</Polygon></Placemark>"
        )
    kml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n<kml xmlns="http://www.opengis.net/kml/2.2"><Document>'
        f"<name>{_xml(label)}</name>"
        '<Style id="perimetro"><LineStyle><color>ff1a7aff</color><width>3</width></LineStyle><PolyStyle><fill>0</fill></PolyStyle></Style>'
        + "".join(placemarks) + "</Document></kml>"
    )
    return kml.encode("utf-8")


def _xml(text: str) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _fmt(value: float, digits: int = 2) -> str:
    return f"{value:,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")
