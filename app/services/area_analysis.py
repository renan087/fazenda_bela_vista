"""Análise de área (SiSGeo): lê um perímetro e estima o uso do solo.

Fluxo: perímetro (CAR, arquivo ou desenho) → conferência pelo usuário →
classificação por satélite com hectares por classe. Nada é gravado no banco.

Cobertura do solo: MapBiomas (feito para o Brasil, 30 m, ano mais recente) pelo
Google Earth Engine quando há conta de serviço configurada; senão, ou se o Earth
Engine falhar, ESA WorldCover 10 m (2021, CC-BY 4.0) lido direto dos GeoTIFF
públicos (COG) por leitura parcial — só os blocos que tocam a área.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import math
import os
import re
import struct
import threading
import time
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import lru_cache
from typing import Any
from xml.etree import ElementTree

import httpx
from PIL import Image, ImageChops, ImageDraw

logger = logging.getLogger(__name__)

WORLDCOVER_URL = "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/ESA_WorldCover_10m_2021_v200_{name}_Map.tif"
WORLDCOVER_SOURCE = "ESA WorldCover 10 m (2021) · © ESA WorldCover project, CC-BY 4.0"
MAPBIOMAS_FALLBACK_ASSET = "projects/mapbiomas-public/assets/brazil/lulc/collection9/mapbiomas_collection90_integration_v1"
MAPBIOMAS_SOURCE = "MapBiomas Coleção {collection} ({year}) · Projeto MapBiomas, CC BY 4.0, via Google Earth Engine"
EE_API = "https://earthengine.googleapis.com/v1"
MAPBIOMAS_STEP = 0.00026949458523585647  # 1 pixel do MapBiomas (~30 m)
MAX_AREA_HA = 30000.0
MAX_UPLOAD_BYTES = 8 * 1024 * 1024
# Elipsoide GRS80/WGS84: latitude autálica + raio autálico dão a área real do elipsoide.
AUTHALIC_RADIUS_M = 6371007.181
_E2 = 0.00669438002290


class AreaAnalysisError(ValueError):
    """Mensagem segura para mostrar ao usuário."""


# Classes agrupadas na linguagem do produtor. "codes" = WorldCover; "mb" = MapBiomas.
GROUPS = [
    {"key": "pastagem", "name": "Pastagem", "detail": "Capim plantado para o gado", "color": "#F2C230", "codes": (30,), "mb": (15,),
     "wc_name": "Pastagem ou campo", "wc_detail": "Capim e vegetação rasteira"},
    {"key": "lavoura", "name": "Lavoura anual", "detail": "Soja, milho, cana, algodão e outros plantios de ciclo curto", "color": "#C35FAA",
     "codes": (40,), "mb": (18, 19, 20, 39, 40, 41, 62),
     "wc_name": "Lavoura", "wc_detail": "Anual e perene juntas · o satélite pode confundir com pasto formado"},
    {"key": "lavoura_perene", "name": "Lavoura perene", "detail": "Café, laranja, manga, coco e outros pomares", "color": "#8E3B7E",
     "codes": (), "mb": (35, 36, 46, 47, 48)},
    {"key": "mosaico", "name": "Mosaico de usos", "detail": "Pasto e lavoura misturados, difícil separar", "color": "#E8A6D0", "codes": (), "mb": (21,)},
    {"key": "vegetacao", "name": "Vegetação nativa", "detail": "Mata, cerrado e caatinga em pé", "color": "#2F8F4E", "codes": (10, 20, 90, 95),
     "mb": (3, 4, 5, 6, 49)},
    {"key": "campo_nativo", "name": "Campo nativo", "detail": "Campo, várzea e vegetação rasteira natural", "color": "#B8AF4F", "codes": (),
     "mb": (11, 12, 13, 29, 32, 50)},
    {"key": "silvicultura", "name": "Floresta plantada", "detail": "Eucalipto e pinus", "color": "#7A5C2E", "codes": (), "mb": (9,)},
    {"key": "construcoes", "name": "Construções", "detail": "Sede, casas, galpões e estradas", "color": "#E4572E", "codes": (50,), "mb": (24, 75)},
    {"key": "solo_exposto", "name": "Solo exposto", "detail": "Terra sem cobertura", "color": "#B9A58A", "codes": (60, 70, 100), "mb": (23, 25, 30)},
    {"key": "agua", "name": "Água", "detail": "Represas, lagoas e rios", "color": "#1F5FA8", "codes": (80,), "mb": (31, 33)},
]
_CODE_TO_GROUP = {code: index for index, group in enumerate(GROUPS) for code in group["codes"]}
_MB_TO_GROUP = {code: index for index, group in enumerate(GROUPS) for code in group["mb"]}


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
        from app.services.car_public_lookup import CarPublicLookupError, read_car_zip

        try:
            car_zip = read_car_zip(data)
        except CarPublicLookupError as exc:
            raise AreaAnalysisError(str(exc)) from exc
        if car_zip:
            return car_zip["geometry"]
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


# --------------------------------------------------------------------------- MapBiomas (Earth Engine)

_ee_lock = threading.Lock()
_ee_token_cache: dict[str, Any] = {}
_last_fallback: dict[str, str] = {}


def _ee_credentials() -> dict[str, Any] | None:
    from app.core.config import get_settings

    raw = (get_settings().earthengine_service_account or "").strip()
    if not raw:
        return None
    try:
        if not raw.startswith("{") and os.path.exists(raw):
            with open(raw, encoding="utf-8") as handle:
                raw = handle.read()
        data = json.loads(raw)
    except (OSError, ValueError):
        logger.warning("EARTHENGINE_SERVICE_ACCOUNT inválida")
        return None
    if not data.get("client_email") or not data.get("private_key"):
        return None
    return data


def _ee_project(creds: dict[str, Any]) -> str:
    from app.core.config import get_settings

    return (get_settings().earthengine_project or creds.get("project_id") or "").strip()


EE_READ_SCOPE = "https://www.googleapis.com/auth/earthengine.readonly"
EE_WRITE_SCOPE = "https://www.googleapis.com/auth/earthengine"  # só a conta de gravação do cache de blocos


def _ee_token(creds: dict[str, Any], scope: str = EE_READ_SCOPE) -> str:
    from jose import jwt

    key = creds["client_email"] if scope == EE_READ_SCOPE else f'{creds["client_email"]} {scope}'
    with _ee_lock:
        cached = _ee_token_cache.get(key)
        if cached and cached[1] > time.time() + 60:
            return cached[0]
        now = int(time.time())
        assertion = jwt.encode(
            {"iss": creds["client_email"], "scope": scope,
             "aud": "https://oauth2.googleapis.com/token", "iat": now, "exp": now + 3600},
            creds["private_key"], algorithm="RS256",
        )
        response = httpx.post("https://oauth2.googleapis.com/token", timeout=20,
                              data={"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion})
        response.raise_for_status()
        payload = response.json()
        _ee_token_cache[key] = (payload["access_token"], now + int(payload.get("expires_in", 3600)))
        return payload["access_token"]


def _ee_headers(creds: dict[str, Any], scope: str = EE_READ_SCOPE) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {_ee_token(creds, scope)}"}
    project = _ee_project(creds)
    if project:
        headers["x-goog-user-project"] = project
    return headers


@lru_cache(maxsize=4)
def _mapbiomas_band(asset: str, client_email: str) -> tuple[str, str, int, str]:
    """Escolhe o mapa mais novo: (imagem, banda, ano, coleção).

    Aceita a coleção de imagens oficial (uma imagem por ano, banda "classification",
    propriedades year/collection_id/version) ou o formato antigo, uma imagem com
    bandas classification_AAAA.
    """
    creds = _ee_credentials() or {}
    headers = _ee_headers(creds)
    response = httpx.get(f"{EE_API}/{asset}", headers=headers, timeout=30)
    response.raise_for_status()
    meta = response.json()
    if meta.get("type") == "IMAGE_COLLECTION":
        best = None
        token = ""
        with_view = True
        for _ in range(20):
            params = {"pageSize": 1000, **({"view": "FULL"} if with_view else {}), **({"pageToken": token} if token else {})}
            page = httpx.get(f"{EE_API}/{asset}:listAssets", headers=headers, params=params, timeout=30)
            if page.status_code == 400 and with_view:
                with_view = False  # versão da API sem o parâmetro "view": tenta sem ele
                page = httpx.get(f"{EE_API}/{asset}:listAssets", headers=headers, params={k: v for k, v in params.items() if k != "view"}, timeout=30)
            page.raise_for_status()
            data = page.json()
            for image in data.get("assets", data.get("images", [])):
                props = image.get("properties") or {}
                try:
                    key = (float(props.get("collection_id")), int(props.get("year")), str(props.get("version") or ""))
                except (TypeError, ValueError):
                    continue
                if best is None or key > best[0]:
                    best = (key, image["name"])
            token = data.get("nextPageToken") or ""
            if not token:
                break
        if best is None:
            raise RuntimeError("coleção do MapBiomas sem imagens")
        (collection_id, year, _version), name = best
        return name, "classification", year, f"{collection_id:g}".replace(".", ",")
    years = []
    for band in meta.get("bands", []):
        match = re.fullmatch(r"classification_(\d{4})", band.get("id", ""))
        if match:
            years.append(int(match.group(1)))
    if not years:
        raise RuntimeError("mapa do MapBiomas sem bandas de classificação")
    year = max(years)
    match = re.search(r"collection(\d+)", asset)
    return asset, f"classification_{year}", year, match.group(1) if match else ""


def _parse_npy(data: bytes, width: int, height: int) -> bytearray:
    """Lê o .npy do Earth Engine (uma banda inteira) sem numpy: devolve 1 byte por pixel."""
    if data[:6] != b"\x93NUMPY":
        raise RuntimeError("resposta do Earth Engine fora do formato esperado")
    major = data[6]
    if major == 1:
        header_len = struct.unpack("<H", data[8:10])[0]
        start = 10
    else:
        header_len = struct.unpack("<I", data[8:12])[0]
        start = 12
    header = data[start:start + header_len].decode("latin-1")
    body = data[start + header_len:]
    kind = re.search(r"'([<>|=]?)([uif])(\d+)'", header)
    if not kind:
        raise RuntimeError("tipo de pixel desconhecido")
    order, letter, size = kind.group(1), kind.group(2), int(kind.group(3))
    count = width * height
    if len(body) < count * size:
        raise RuntimeError("resposta do Earth Engine incompleta")
    if size == 1 and letter in "ui":
        return bytearray(body[:count])
    fmt = (">" if order == ">" else "<") + {("u", 2): "H", ("i", 2): "h", ("u", 4): "I", ("i", 4): "i", ("f", 4): "f", ("f", 8): "d"}[(letter, size)]
    out = bytearray(count)
    for index, (value,) in enumerate(struct.iter_unpack(fmt, body[:count * size])):
        value = int(value)
        out[index] = value if 0 <= value < 256 else 0
    return out


def _ee_get_pixels(asset: str, band: str, width: int, height: int, left: float, top: float, step: float) -> bytes:
    creds = _ee_credentials() or {}
    body = {
        "fileFormat": "NPY",
        "bandIds": [band],
        "grid": {
            "dimensions": {"width": width, "height": height},
            "affineTransform": {"scaleX": step, "shearX": 0, "translateX": left, "shearY": 0, "scaleY": -step, "translateY": top},
            "crsCode": "EPSG:4326",
        },
    }
    response = httpx.post(f"{EE_API}/{asset}:getPixels", headers=_ee_headers(creds), json=body, timeout=60)
    response.raise_for_status()
    return response.content


def _read_mapbiomas(west: float, south: float, east: float, north: float) -> tuple[bytearray, int, int, float, float, float, int, str]:
    from app.core.config import get_settings

    creds = _ee_credentials()
    if not creds:
        raise RuntimeError("Earth Engine sem conta de serviço")
    _last_fallback.clear()
    asset = get_settings().mapbiomas_asset.strip().strip("/")
    try:
        image, band, year, collection = _mapbiomas_band(asset, creds["client_email"])
    except Exception as exc:
        if asset == MAPBIOMAS_FALLBACK_ASSET:
            raise
        logger.exception("Mapa %s do MapBiomas indisponível; usando a Coleção 9", asset)
        detail = exc.response.text[:300] if isinstance(exc, httpx.HTTPStatusError) else str(exc)[:300]
        _last_fallback["detail"] = f"{type(exc).__name__}: {detail}"
        image, band, year, collection = _mapbiomas_band(MAPBIOMAS_FALLBACK_ASSET, creds["client_email"])
    step = MAPBIOMAS_STEP
    col0, col1 = math.floor(west / step), math.ceil(east / step)
    row0, row1 = math.floor(-north / step), math.ceil(-south / step)
    width, height = col1 - col0, row1 - row0
    if width * height > 12_000_000:
        raise AreaAnalysisError("A área é grande demais para este teste.")
    left, top = col0 * step, -row0 * step
    grid = _parse_npy(_ee_get_pixels(image, band, width, height, left, top, step), width, height)
    return grid, width, height, left, top, step, year, collection


# --------------------------------------------------------------------------- análise

# Última leitura do satélite por perímetro: o Corrigir refaz a conta várias vezes sem baixar de novo.
_READ_CACHE: dict[tuple[Any, ...], tuple[Any, ...]] = {}
_READ_CACHE_MAX = 6
MAX_CORRECTIONS = 50
GROUP_INDEX = {group["key"]: index for index, group in enumerate(GROUPS)}


def parse_corrections(value: Any) -> list[dict[str, Any]]:
    """Correções do técnico: [{geometry, to, reason}] — "to" vazio só mede a área (prévia do Corrigir)."""
    if isinstance(value, str):
        if not value.strip():
            return []
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise AreaAnalysisError("Não foi possível ler as correções.") from exc
    if not isinstance(value, list):
        return []
    if len(value) > MAX_CORRECTIONS:
        raise AreaAnalysisError(f"Use no máximo {MAX_CORRECTIONS} correções por análise.")
    out = []
    for item in value:
        if not isinstance(item, dict):
            continue
        to = str(item.get("to") or "")
        if to and to not in GROUP_INDEX:
            raise AreaAnalysisError("Classe de correção desconhecida.")
        out.append({"geometry": normalize_geometry(item.get("geometry")), "to": to, "reason": str(item.get("reason") or "").strip()[:200]})
    return out


_READ_CACHE_LOCK = threading.Lock()


def _cached_read(west: float, south: float, east: float, north: float, reader: Any) -> tuple[Any, ...]:
    key = (round(west, 7), round(south, 7), round(east, 7), round(north, 7), reader)
    with _READ_CACHE_LOCK:
        hit = _READ_CACHE.get(key)
    if hit is not None:
        return hit
    value = reader(west, south, east, north)
    with _READ_CACHE_LOCK:
        while len(_READ_CACHE) >= _READ_CACHE_MAX:
            _READ_CACHE.pop(next(iter(_READ_CACHE)), None)
        _READ_CACHE[key] = value
    return value


def analyze_land_use(geometry: Any, corrections: Any = None) -> dict[str, Any]:
    perimeter = describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    fixes = parse_corrections(corrections or [])
    # Quando o usuário confirma correções após a conferência do Motor 5, parte da base 10 m em cache
    # aplicando apenas o que foi confirmado — evitando o salto de hectares ao voltar para a grade 30 m.
    if fixes and any(fix.get("to") for fix in fixes):
        from app.services import area_check

        confirmed_10m = area_check.apply_confirmed_on_10m(shape, perimeter, fixes)
        if confirmed_10m is not None:
            return confirmed_10m
    west, south, east, north = geometry_bounds(shape)
    read = None
    if _ee_credentials():
        try:
            grid, width, height, left, top, step, year, collection = _cached_read(west, south, east, north, _read_mapbiomas)
            read = {"lookup": _MB_TO_GROUP, "source": MAPBIOMAS_SOURCE.format(collection=collection, year=year), "year": year,
                    "source_key": "mapbiomas", "worldcover": False}
        except AreaAnalysisError:
            raise
        except Exception:  # Earth Engine fora do ar, cota, credencial vencida: segue com a ESA
            logger.exception("MapBiomas pelo Earth Engine falhou; usando ESA WorldCover")
    if read is None:
        try:
            grid, width, height, left, top, step = _cached_read(west, south, east, north, _read_window)
        except AreaAnalysisError:
            raise
        except Exception as exc:  # rede, servidor da ESA fora do ar etc.
            raise AreaAnalysisError("Não consegui baixar as imagens de satélite agora. Tente de novo em alguns minutos.") from exc
        read = {"lookup": _CODE_TO_GROUP, "source": WORLDCOVER_SOURCE, "year": 2021, "source_key": "worldcover", "worldcover": True}
    lookup = read["lookup"]

    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    inside = mask.tobytes()

    # Cada correção vira uma máscara na mesma grade; a mais recente vale onde elas se sobrepõem.
    fix_px = []
    for fix in fixes:
        fmask = Image.new("L", (width, height), 0)
        fdraw = ImageDraw.Draw(fmask)
        for polygon in fix["geometry"]["coordinates"]:
            outer, *holes = polygon
            fdraw.polygon([to_px(p) for p in outer], fill=1)
            for hole in holes:
                fdraw.polygon([to_px(p) for p in hole], fill=0)
        fix_px.append(fmask.tobytes())
    fix_targets = [GROUP_INDEX.get(fix["to"]) for fix in fixes]
    fix_from = [[0.0] * (len(GROUPS) + 1) for _ in fixes]  # último índice = sem classificação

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
        row_fixes = [(i, px[base:base + width]) for i, px in enumerate(fix_px) if any(px[base:base + width])]
        for x in range(width):
            if not row_inside[x]:
                continue
            group = lookup.get(row[x])
            for i, fpx in row_fixes:
                if fpx[x]:
                    fix_from[i][len(GROUPS) if group is None else group] += weight
                    if fix_targets[i] is not None:
                        group = fix_targets[i]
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
        name = group.get("wc_name", group["name"]) if read["worldcover"] else group["name"]
        detail = group.get("wc_detail", group["detail"]) if read["worldcover"] else group["detail"]
        classes.append({
            "key": group["key"], "name": name, "detail": detail, "color": group["color"],
            "hectares": round(hectares, 2), "share": round(share, 1),
            "hectares_label": f"{_fmt(hectares)} ha", "share_label": f"{_fmt(share, 1)}%",
        })
        layers[index].frombytes(bytes(layer_px[index]))
        overlays.append({"key": group["key"], "image": _overlay_png(clip_layer(layers[index], shape, left, top, step), group["color"])})
    classes.sort(key=lambda item: item["hectares"], reverse=True)
    covered = 100.0 * (total_weight - unknown) / total_weight
    corrections_out = []
    for fix, weights in zip(fixes, fix_from):
        moved = area * sum(weights) / total_weight
        before = []
        for index, value in enumerate(weights):
            if value <= 0:
                continue
            group = GROUPS[index] if index < len(GROUPS) else {"key": "", "name": "Sem classificação", "color": "#C9D2C6"}
            ha = area * value / total_weight
            name = group.get("wc_name", group["name"]) if read["worldcover"] else group["name"]
            before.append({"key": group["key"], "name": name, "color": group["color"], "hectares": round(ha, 2), "hectares_label": f"{_fmt(ha)} ha"})
        before.sort(key=lambda item: item["hectares"], reverse=True)
        target = GROUPS[GROUP_INDEX[fix["to"]]] if fix["to"] else None
        corrections_out.append({
            "geometry": fix["geometry"], "to": fix["to"], "to_name": target["name"] if target else "", "to_color": target["color"] if target else "",
            "reason": fix["reason"], "hectares": round(moved, 2), "hectares_label": f"{_fmt(moved)} ha", "before": before,
        })
    return {
        "area_ha": area,
        "area_label": perimeter["area_label"],
        "classes": classes,
        "overlays": overlays,
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "source": read["source"],
        "source_key": read["source_key"],
        "source_warning": _last_fallback.get("detail", "") if read["source_key"] == "mapbiomas" else "",
        "image_year": read["year"],
        "note": (
            "Estimativa por satélite (MapBiomas, feito para o Brasil). Confira em campo antes de usar no projeto."
            if not read["worldcover"] else
            "Estimativa por satélite. Confira em campo antes de usar no projeto: este mapa pode confundir pasto formado com lavoura."
        ),
        "coverage_pct": round(covered, 1),
        "corrections": corrections_out,
    }


# --------------------------------------------------------------------------- relevo

DEM_ASSETS = ("projects/earthengine-public/assets/NASA/NASADEM_HGT/001", "projects/earthengine-public/assets/USGS/SRTMGL1_003")
DEM_SOURCE = {
    DEM_ASSETS[0]: "NASADEM 30 m (NASA, domínio público), via Google Earth Engine",
    DEM_ASSETS[1]: "SRTM 30 m (NASA/USGS, domínio público), via Google Earth Engine",
}
DEM_STEP = 1.0 / 3600.0  # 1 segundo de arco (~30 m), a resolução do modelo de terreno

# Classes de relevo da Embrapa (Sistema Brasileiro de Classificação de Solos), por declividade em %.
RELIEF_CLASSES = [
    {"key": "plano", "name": "Plano", "detail": "0 a 3% · mecanização sem restrição", "color": "#5BA35B", "max": 3.0},
    {"key": "suave", "name": "Suave ondulado", "detail": "3 a 8% · mecanização sem restrição", "color": "#A8CF5E", "max": 8.0},
    {"key": "ondulado", "name": "Ondulado", "detail": "8 a 20% · mecanizável com cuidado (curvas de nível)", "color": "#F2C230", "max": 20.0},
    {"key": "forte", "name": "Forte ondulado", "detail": "20 a 45% · mecanização difícil; pasto e culturas perenes", "color": "#E8892E", "max": 45.0},
    {"key": "montanhoso", "name": "Montanhoso", "detail": "45 a 75% · não mecanizável", "color": "#C9472E", "max": 75.0},
    {"key": "escarpado", "name": "Escarpado", "detail": "Acima de 75% · não mecanizável", "color": "#7A2E3A", "max": float("inf")},
]
# Aptidão à mecanização a partir das mesmas faixas.
APTITUDE = [
    {"key": "apta", "name": "Mecanizável", "detail": "Até 8%", "keys": ("plano", "suave")},
    {"key": "restrita", "name": "Mecanizável com cuidado", "detail": "8 a 20%", "keys": ("ondulado",)},
    {"key": "inapta", "name": "Não mecanizável", "detail": "Acima de 20%", "keys": ("forte", "montanhoso", "escarpado")},
]
USO_RESTRITO_PCT = math.tan(math.radians(25)) * 100  # 25° ≈ 46,6% (Código Florestal, art. 11)
APP_PCT = 100.0  # 45° = 100% (Código Florestal, art. 4º, V)


def _parse_npy_numbers(data: bytes, count: int) -> list[float]:
    """Lê os valores de uma banda do .npy do Earth Engine como números (altitude etc.)."""
    if data[:6] != b"\x93NUMPY":
        raise RuntimeError("resposta do Earth Engine fora do formato esperado")
    if data[6] == 1:
        header_len, start = struct.unpack("<H", data[8:10])[0], 10
    else:
        header_len, start = struct.unpack("<I", data[8:12])[0], 12
    header = data[start:start + header_len].decode("latin-1")
    body = data[start + header_len:]
    kind = re.search(r"'([<>|=]?)([uif])(\d+)'", header)
    if not kind:
        raise RuntimeError("tipo de pixel desconhecido")
    order, letter, size = kind.group(1), kind.group(2), int(kind.group(3))
    code = {("u", 1): "B", ("i", 1): "b", ("u", 2): "H", ("i", 2): "h", ("u", 4): "I", ("i", 4): "i", ("f", 4): "f", ("f", 8): "d"}[(letter, size)]
    if len(body) < count * size:
        raise RuntimeError("resposta do Earth Engine incompleta")
    fmt = (">" if order == ">" else "<") + code
    return [value for (value,) in struct.iter_unpack(fmt, body[:count * size])]


def _read_dem(west: float, south: float, east: float, north: float) -> tuple[list[float], int, int, float, float, float, str]:
    """Grade de altitude (m) com 1 pixel de folga em volta, para a declividade da borda."""
    if not _ee_credentials():
        raise AreaAnalysisError("O relevo precisa do Google Earth Engine configurado.")
    step = DEM_STEP
    col0, col1 = math.floor(west / step) - 1, math.ceil(east / step) + 1
    row0, row1 = math.floor(-north / step) - 1, math.ceil(-south / step) + 1
    width, height = col1 - col0, row1 - row0
    if width * height > 6_000_000:
        raise AreaAnalysisError("A área é grande demais para este teste.")
    left, top = col0 * step, -row0 * step
    last: Exception | None = None
    for asset in DEM_ASSETS:
        try:
            data = _ee_get_pixels(asset, "elevation", width, height, left, top, step)
            return _parse_npy_numbers(data, width * height), width, height, left, top, step, DEM_SOURCE[asset]
        except Exception as exc:  # tenta o próximo modelo de terreno
            logger.warning("Modelo de terreno %s indisponível: %s", asset, exc)
            last = exc
    raise AreaAnalysisError("Não consegui baixar o relevo agora. Tente de novo em alguns minutos.") from last


def analyze_relief(geometry: Any) -> dict[str, Any]:
    perimeter = describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    west, south, east, north = geometry_bounds(shape)
    dem, width, height, left, top, step, source = _read_dem(west, south, east, north)

    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    inside = mask.tobytes()

    counts = [0.0] * len(RELIEF_CLASSES)
    layer_px = [bytearray(width * height) for _ in RELIEF_CLASSES]
    restricted = app = total = 0.0
    slope_sum = 0.0
    elev_min, elev_max, elev_sum = float("inf"), float("-inf"), 0.0
    dy_m = step * 110574.0
    limits = [c["max"] for c in RELIEF_CLASSES]
    for y in range(1, height - 1):
        base = y * width
        row_inside = inside[base:base + width]
        if not any(row_inside):
            continue
        lat = top - (y + 0.5) * step
        weight = math.cos(math.radians(lat))
        dx_m = step * 111320.0 * weight
        up, mid, down = base - width, base, base + width
        for x in range(1, width - 1):
            if not row_inside[x]:
                continue
            # Método de Horn (3×3), o mesmo dos programas de SIG.
            a, b, c = dem[up + x - 1], dem[up + x], dem[up + x + 1]
            d, e, f = dem[mid + x - 1], dem[mid + x], dem[mid + x + 1]
            g, h, i = dem[down + x - 1], dem[down + x], dem[down + x + 1]
            dzdx = ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * dx_m)
            dzdy = ((g + 2 * h + i) - (a + 2 * b + c)) / (8 * dy_m)
            slope = 100.0 * math.hypot(dzdx, dzdy)
            index = next(k for k, top_pct in enumerate(limits) if slope < top_pct)
            counts[index] += weight
            layer_px[index][base + x] = 255
            total += weight
            slope_sum += slope * weight
            elev_sum += e * weight
            elev_min = min(elev_min, e)
            elev_max = max(elev_max, e)
            if slope >= APP_PCT:
                app += weight
            elif slope >= USO_RESTRITO_PCT:
                restricted += weight
    if total <= 0:
        raise AreaAnalysisError("O modelo de terreno não tem dados para esta área.")

    area = perimeter["area_ha"]
    ha = lambda w: area * w / total  # noqa: E731
    classes, overlays = [], []
    by_key: dict[str, float] = {}
    for index, group in enumerate(RELIEF_CLASSES):
        by_key[group["key"]] = counts[index]
        if counts[index] <= 0:
            continue
        share = 100.0 * counts[index] / total
        classes.append({
            "key": group["key"], "name": group["name"], "detail": group["detail"], "color": group["color"],
            "hectares": round(ha(counts[index]), 2), "share": round(share, 1),
            "hectares_label": f"{_fmt(ha(counts[index]))} ha", "share_label": f"{_fmt(share, 1)}%",
        })
        layer = Image.new("L", (width, height), 0)
        layer.frombytes(bytes(layer_px[index]))
        overlays.append({"key": group["key"], "image": _overlay_png(clip_layer(layer, shape, left, top, step), group["color"])})
    aptitude = []
    for item in APTITUDE:
        weight = sum(by_key[k] for k in item["keys"])
        share = 100.0 * weight / total
        aptitude.append({"key": item["key"], "name": item["name"], "detail": item["detail"], "hectares": round(ha(weight), 2), "share": round(share, 1),
                         "hectares_label": f"{_fmt(ha(weight))} ha", "share_label": f"{_fmt(share, 1)}%"})
    mean_slope = slope_sum / total
    return {
        "area_ha": area,
        "classes": classes,
        "overlays": overlays,
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "aptitude": aptitude,
        "summary": {
            "elevation_min": round(elev_min), "elevation_max": round(elev_max), "elevation_mean": round(elev_sum / total),
            "mean_slope": round(mean_slope, 1), "mean_slope_label": f"{_fmt(mean_slope, 1)}%",
        },
        "legal": {
            "restricted_ha": round(ha(restricted), 2), "restricted_label": f"{_fmt(ha(restricted))} ha",
            "app_ha": round(ha(app), 2), "app_label": f"{_fmt(ha(app))} ha",
        },
        "source": source,
        "note": "Declividade calculada do modelo de terreno do satélite (30 m). Terraços, curvas pequenas e grotas estreitas podem não aparecer: confira em campo.",
    }


OVERLAY_TARGET_PX = 1600  # lado maior da imagem desenhada no mapa
OVERLAY_MAX_SCALE = 48


def clip_layer(layer: Image.Image, shape: dict[str, Any], left: float, top: float, step: float) -> Image.Image:
    """Só o desenho: amplia a grade suavizada (bordas esfumaçadas) e recorta no contorno exato do perímetro.

    A conta de hectares continua na grade original; aqui só evita que os pixels de 30 m
    da borda pintem fora do imóvel (em áreas pequenas eles ficam grandes na tela).
    """
    width, height = layer.size
    scale = max(1, min(OVERLAY_MAX_SCALE, math.ceil(OVERLAY_TARGET_PX / max(width, height))))
    if scale > 1:
        layer = layer.resize((width * scale, height * scale), Image.BILINEAR)
    mask = Image.new("L", layer.size, 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step * scale, (top - p[1]) / step * scale)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=255)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    return ImageChops.multiply(layer, mask)


def _overlay_png(layer: Image.Image, color: str) -> str:
    rgb = tuple(int(color[i:i + 2], 16) for i in (1, 3, 5))
    image = Image.new("RGBA", layer.size, rgb + (0,))
    image.putalpha(layer)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG", optimize=True)
    return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode("ascii")


# --------------------------------------------------------------------------- KML

def analysis_to_kml(label: str, geometry: Any, classes: list[dict[str, Any]] | None = None, source: str = "") -> bytes:
    shape = normalize_geometry(geometry)
    lines = []
    for item in classes or []:
        try:
            lines.append(f"{item['name']}: {_fmt(float(item['hectares']))} ha ({_fmt(float(item['share']), 1)}%)")
        except (KeyError, TypeError, ValueError):
            continue
    description = "\n".join([f"Área: {_fmt(geometry_area_ha(shape))} ha", *lines, "", f"Estimativa por satélite ({source or 'imagem de satélite'}). Confira em campo."])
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
