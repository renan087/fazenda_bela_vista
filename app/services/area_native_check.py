"""Mata ou pasto: a Haiku olha as manchas em que o MapBiomas diz pasto e o modelo do SiSGeo vê mata.

Por que existe: na Caatinga o MapBiomas chama de pasto muita mata em pé (caso de Malhada-BA, dez/2026) e o modelo do
motor 6 enxerga a mata, mas com pouca certeza (perto de 45%), então a troca não acontecia.

Como funciona (sem pedir nada ao cliente):
- manchas candidatas: células de 30 m com pasto ou mosaico no MapBiomas, chance de vegetação nativa do modelo >= 10% e
  sem leitura segura de mata; divididas em blocos de até 600 m e ordenadas pela área;
- em cada mancha, 5 pontos espalhados montados numa única prancha multi-ponto (5 colunas: foto 400 m + Sentinel-2 nas
  águas + Sentinel-2 na seca), reduzindo de até 150 chamadas de IA para no máximo 30 chamadas paralelas com Prompt Caching;
- a mancha precisa de ao menos 3 dos 5 pontos dizendo "nativa" (confiança >= 70%); em votação parcial, a fronteira
  segue a afinidade de probabilidade `veg` de 10 m combinada à proximidade espacial (evitando cortes retos de Voronoi);
- buraco de pasto de até 1 ha cercado de mata vira mata (conferindo também o lado externo da divisa para não converter
  ponta de pasto aberto vizinho).
"""

from __future__ import annotations

import base64
import io
import json
import logging
import math
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any

import httpx
import numpy as np
from PIL import Image, ImageDraw

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

BIOMES = ("Caatinga",)  # só onde as regras foram medidas; fora delas o motor segue como antes
# Envelope geográfico amplo do bioma Caatinga (IBGE 1:250 mil + margem >30 km): descarta Sul/Sudeste/Centro-Oeste/Norte em <1 µs
CAATINGA_ENVELOPE = (-46.8, -17.6, -34.7, -2.4)
MB_OPEN = (15, 21)  # pastagem e mosaico de usos no MapBiomas
VEG_MIN = 0.10  # chance mínima de vegetação nativa no modelo para a mancha ir à Haiku
NATIVE_MIN = 0.70  # confiança mínima de cada quadro que diz "nativa"
VOTES = 5  # pontos por mancha
MAX_PATCHES = 30  # no máximo 30 pranchas multi-ponto por análise
MIN_CELLS = 4  # cerca de 0,4 ha
MAJORITY = 3  # pontos "nativa" que a mancha precisa ter
HOLE_HA = 1.0  # buraco de pasto menor que isso, genuinamente cercado de mata, vira mata
BLOCK_M = 600  # mancha grande é dividida em blocos para a votação valer para a área toda
PHOTO_M = 400
S2_M = 1500
ZOOM = 17
ESRI_TILE = "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"
S2_ASSET = "COPERNICUS/S2_SR_HARMONIZED"
CREDIT = " · Foto de satélite: Esri World Imagery · Sentinel-2 (Copernicus/ESA)"

SYSTEM = ("Você é um intérprete de imagens de satélite do semiárido brasileiro (bioma Caatinga). "
          "Cada quadro tem três imagens do mesmo lugar. À esquerda, foto de satélite de alta resolução (data recente, desconhecida), "
          "400 m de lado: o quadrado amarelo tem 300 m e o quadrado vermelho, no centro, tem 30 m e é o PONTO a classificar. "
          "À direita, em cima, Sentinel-2 do último ano na época das chuvas; embaixo, Sentinel-2 do último ano na seca; as duas com 1,5 km de lado, "
          "e o quadrado amarelo é o mesmo de 300 m. Na seca a caatinga perde as folhas e fica marrom ou cinza, mas continua com copas e "
          "arbustos espalhados e textura irregular; pasto plantado tem capim rasteiro, poucas árvores isoladas, cercas e divisas retas.")
ASK = ("O que cobre o quadrado vermelho? Escolha: 'nativa' (caatinga, mata, cerrado ou campo nativo, mesmo rala ou sem folhas), "
       "'aberta' (pasto plantado, lavoura, solo limpo ou construção) ou 'incerto'. Dê a confiança de 0 a 1 e uma justificativa de até 20 palavras.")
SCHEMA = {"type": "object", "properties": {"classe": {"type": "string", "enum": ["nativa", "aberta", "incerto"]},
          "confianca": {"type": "number"}, "justificativa": {"type": "string"}},
          "required": ["classe", "confianca", "justificativa"], "additionalProperties": False}

PATCH_SYSTEM = (
    "Você é um intérprete de imagens de satélite do semiárido brasileiro (bioma Caatinga). "
    "A prancha mostra colunas numeradas P1, P2, ... de pontos distintos de uma mesma mancha. "
    "Em cada coluna: no topo está a foto de alta resolução (400 m de lado, quadrado amarelo = 300 m, quadrado vermelho central = 30 m, "
    "que é o PONTO exato a classificar); no meio está o Sentinel-2 na época das chuvas (1,5 km, quadrado amarelo = 300 m); "
    "embaixo está o Sentinel-2 na seca (1,5 km, quadrado amarelo = 300 m). "
    "Na seca a caatinga perde as folhas e fica marrom ou cinza, mas mantém copas/arbustos espalhados e textura irregular; "
    "pasto plantado tem capim rasteiro, poucas árvores isoladas, cercas e divisas retas."
)
PATCH_ASK = (
    "Classifique na ordem exata cada uma das {count} colunas (P1 a P{count}) quanto ao que cobre o quadrado vermelho central: "
    "'nativa' (caatinga, mata, cerrado ou campo nativo, mesmo rala ou sem folhas), "
    "'aberta' (pasto plantado, lavoura, solo limpo ou construção) ou 'incerto', com confiança de 0 a 1 e justificativa curta."
)
PATCH_SCHEMA = {
    "type": "object",
    "properties": {
        "pontos": {
            "type": "array",
            "items": SCHEMA,
        }
    },
    "required": ["pontos"],
    "additionalProperties": False,
}

# Caches leves em memória (com teto fixo e limpeza explícita para testes)
_BIOME_LOCK = threading.Lock()
_BIOME_CACHE: OrderedDict[tuple[float, float], tuple[float, bool]] = OrderedDict()
_BIOME_TTL_S = 86_400.0
_BIOME_MAX_ENTRIES = 2048

_TILE_LOCK = threading.Lock()
_TILE_CACHE: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()
_TILE_MAX_ENTRIES = 600


def clear_caches() -> None:
    """Limpa caches em memória de bioma e de tiles de satélite."""
    with _BIOME_LOCK:
        _BIOME_CACHE.clear()
    with _TILE_LOCK:
        _TILE_CACHE.clear()


def in_scope(lon: float, lat: float) -> bool:
    """O centro do imóvel fica num bioma em que a regra foi medida (IBGE 1:250 mil)? Sem resposta, não aplica."""
    w_env, s_env, e_env, n_env = CAATINGA_ENVELOPE
    if not (w_env <= lon <= e_env and s_env <= lat <= n_env):
        return False

    key = (round(lon, 2), round(lat, 2))
    now = time.monotonic()
    with _BIOME_LOCK:
        cached = _BIOME_CACHE.get(key)
        if cached is not None and cached[0] > now:
            _BIOME_CACHE.move_to_end(key)
            return cached[1]

    from app.services import area_restrictions

    # Margem de ~1,6 km para não desligar imóveis exatamente na borda cartográfica generalizada 1:250 mil do IBGE
    d = 0.015
    try:
        with httpx.Client(timeout=8.0) as client:
            name = area_restrictions._bioma(client, (lon - d, lat - d, lon + d, lat + d))
    except Exception as exc:  # noqa: BLE001
        logger.warning("Mata ou pasto: bioma indisponível: %s", exc)
        return False

    matched = any(b in name for b in BIOMES)
    with _BIOME_LOCK:
        _BIOME_CACHE[key] = (now + _BIOME_TTL_S, matched)
        _BIOME_CACHE.move_to_end(key)
        while len(_BIOME_CACHE) > _BIOME_MAX_ENTRIES:
            _BIOME_CACHE.popitem(last=False)
    return matched


_ORIG_IN_SCOPE = in_scope


# --------------------------------------------------------------------------- manchas

def candidate_patches(veg: np.ndarray, sure_native: np.ndarray, grid: bytes, inside: bytes, width: int, height: int,
                      step: float, top: float) -> list[list[tuple[int, int]]]:
    """Manchas (células de 30 m) a conferir, maiores primeiro. `veg` e `sure_native` já na grade de 30 m."""
    codes = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    ins = np.frombuffer(bytes(inside), dtype=np.uint8).reshape(height, width) > 0
    want = ins & np.isin(codes, MB_OPEN) & (veg >= VEG_MIN) & ~sure_native
    lat = top - height * step / 2
    cell_m = step * 111_320 * max(math.cos(math.radians(lat)), 0.2)
    block = max(int(BLOCK_M / cell_m), 4)
    seen = np.zeros_like(want)
    patches: list[list[tuple[int, int]]] = []
    for y0, x0 in zip(*np.nonzero(want)):
        if seen[y0, x0]:
            continue
        by, bx = y0 // block, x0 // block
        stack, cells = [(int(x0), int(y0))], []
        seen[y0, x0] = True
        while stack:
            x, y = stack.pop()
            cells.append((x, y))
            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    nx, ny = x + dx, y + dy
                    if 0 <= nx < width and 0 <= ny < height and want[ny, nx] and not seen[ny, nx] \
                            and ny // block == by and nx // block == bx:
                        seen[ny, nx] = True
                        stack.append((nx, ny))
        if len(cells) >= MIN_CELLS:
            patches.append(cells)
    patches.sort(key=len, reverse=True)
    return patches[:MAX_PATCHES]


def sample_points(cells: list[tuple[int, int]], count: int = VOTES) -> list[tuple[int, int]]:
    """Pontos espalhados pela mancha, de preferência longe da borda."""
    have = set(cells)
    inner = [c for c in cells if all((c[0] + dx, c[1] + dy) in have for dx in (-1, 0, 1) for dy in (-1, 0, 1))]
    pool = np.array(inner if len(inner) >= count else cells, dtype=float)
    center = pool.mean(axis=0)
    chosen = [int(((pool - center) ** 2).sum(axis=1).argmin())]
    dist = ((pool - pool[chosen[0]]) ** 2).sum(axis=1)
    while len(chosen) < min(count, len(pool)):
        nxt = int(dist.argmax())
        chosen.append(nxt)
        dist = np.minimum(dist, ((pool - pool[nxt]) ** 2).sum(axis=1))
    return [(int(pool[i][0]), int(pool[i][1])) for i in chosen]


# --------------------------------------------------------------------------- imagens

def _season_year(today: date | None = None) -> int:
    today = today or date.today()
    return today.year if today.month >= 12 else today.year - 1


def _s2_expression(west: float, south: float, east: float, north: float, start: str, end: str) -> dict[str, Any]:
    from app.services.area_check import _Graph

    g = _Graph()
    region = g.rect(west, south, east, north)
    col = g.where(g.collection(S2_ASSET, region, start, end),
                  g.f("Filter.lessThan", leftField=g.c("CLOUDY_PIXEL_PERCENTAGE"), rightValue=g.c(30)))
    median = g.reduce(col, "Reducer.median")
    rgb = g.select(median, ["B4_median", "B3_median", "B2_median"])
    return g.done(g.f("Image.visualize", image=rgb, min=g.c(0), max=g.c(1800)))


def s2_images(west: float, south: float, east: float, north: float, year: int) -> tuple[Image.Image, Image.Image, float, float, float] | None:
    """Sentinel-2 das águas (fev–mai) e da seca (ago–nov) do ano, 10 m, baixados em paralelo."""
    creds = aa._ee_credentials()
    project = aa._ee_project(creds) if creds else ""
    if not creds or not project:
        return None
    margin = S2_M / 2 / 111_320
    west, east = west - margin / max(math.cos(math.radians(north)), 0.2), east + margin / max(math.cos(math.radians(north)), 0.2)
    south, north = south - margin, north + margin
    step = 10 / 111_320
    width, height = math.ceil((east - west) / step), math.ceil((north - south) / step)
    scale = max(width, height) / 2048
    if scale > 1:
        step, width, height = step * scale, math.ceil(width / scale), math.ceil(height / scale)

    url = f"{aa.EE_API}/projects/{project}/image:computePixels"
    headers = aa._ee_headers(creds)
    grid_spec = {
        "dimensions": {"width": width, "height": height},
        "affineTransform": {"scaleX": step, "shearX": 0, "translateX": west, "shearY": 0, "scaleY": -step, "translateY": north},
        "crsCode": "EPSG:4326",
    }
    seasons = ((f"{year}-02-01", f"{year}-06-01"), (f"{year}-08-01", f"{year}-12-01"))

    with httpx.Client(timeout=90.0) as http:
        def _fetch_season(period: tuple[str, str]) -> Image.Image:
            start, end = period
            body = {"expression": _s2_expression(west, south, east, north, start, end), "fileFormat": "PNG", "grid": grid_spec}
            response = http.post(url, headers=headers, json=body)
            response.raise_for_status()
            return Image.open(io.BytesIO(response.content)).convert("RGB")

        with ThreadPoolExecutor(max_workers=2) as pool:
            wet_img, dry_img = list(pool.map(_fetch_season, seasons))
    return wet_img, dry_img, west, north, step


def _merc(lon: float, lat: float) -> tuple[float, float]:
    n = 2 ** ZOOM
    return (lon + 180) / 360 * n, (1 - math.log(math.tan(math.radians(lat)) + 1 / math.cos(math.radians(lat))) / math.pi) / 2 * n


def _fetch_tile_bytes(client: httpx.Client, z: int, x: int, y: int) -> bytes | None:
    key = (z, x, y)
    use_global_cache = isinstance(client, httpx.Client)
    if use_global_cache:
        with _TILE_LOCK:
            hit = _TILE_CACHE.get(key)
            if hit is not None:
                _TILE_CACHE.move_to_end(key)
                return hit

    for attempt in range(3):
        try:
            r = client.get(ESRI_TILE.format(z=z, x=x, y=y))
            if r.status_code == 200 and r.content:
                if use_global_cache:
                    with _TILE_LOCK:
                        _TILE_CACHE[key] = r.content
                        _TILE_CACHE.move_to_end(key)
                        while len(_TILE_CACHE) > _TILE_MAX_ENTRIES:
                            _TILE_CACHE.popitem(last=False)
                return r.content
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.4 + attempt)
    return None


def _warm_tiles(client: httpx.Client, coords: list[tuple[float, float]]) -> None:
    """Pré-baixa em paralelo todos os tiles únicos necessários para o imóvel inteiro."""
    needed: set[tuple[int, int, int]] = set()
    for lon, lat in coords:
        x, y = _merc(lon, lat)
        tx, ty = int(x), int(y)
        for j in (-1, 0, 1):
            for i in (-1, 0, 1):
                needed.add((ZOOM, tx + i, ty + j))
    with _TILE_LOCK:
        missing = [k for k in needed if k not in _TILE_CACHE]
    if not missing:
        return
    with ThreadPoolExecutor(max_workers=min(12, len(missing))) as pool:
        list(pool.map(lambda k: _fetch_tile_bytes(client, k[0], k[1], k[2]), missing))


def _photo(client: httpx.Client, lon: float, lat: float) -> Image.Image | None:
    x, y = _merc(lon, lat)
    tx, ty = int(x), int(y)
    big = Image.new("RGB", (768, 768))
    for j in (-1, 0, 1):
        for i in (-1, 0, 1):
            raw = _fetch_tile_bytes(client, ZOOM, tx + i, ty + j)
            if raw is None:
                return None
            tile = Image.open(io.BytesIO(raw)).convert("RGB")
            big.paste(tile.resize((256, 256)), ((i + 1) * 256, (j + 1) * 256))
    mpp = 156543.03 * math.cos(math.radians(lat)) / 2 ** ZOOM
    half = PHOTO_M / 2 / mpp
    cx, cy = (x - tx + 1) * 256, (y - ty + 1) * 256
    return big.crop((int(cx - half), int(cy - half), int(cx + half), int(cy + half))).resize((520, 520))


_ORIG_PHOTO = _photo


def _marks(image: Image.Image, side_m: float) -> Image.Image:
    draw, size = ImageDraw.Draw(image), image.size[0]
    c, s, q = size / 2, 150 / side_m * size, 15 / side_m * size
    draw.rectangle([c - s, c - s, c + s, c + s], outline=(255, 255, 0), width=2)
    if side_m == PHOTO_M:
        draw.rectangle([c - q, c - q, c + q, c + q], outline=(255, 60, 60), width=2)
    return image


def _s2_crop(image: Image.Image, west: float, north: float, step: float, lon: float, lat: float) -> Image.Image:
    half_x = S2_M / 2 / (111_320 * max(math.cos(math.radians(lat)), 0.2)) / step
    half_y = S2_M / 2 / 111_320 / step
    cx, cy = (lon - west) / step, (north - lat) / step
    crop = image.crop((int(cx - half_x), int(cy - half_y), int(cx + half_x), int(cy + half_y))).resize((260, 260))
    draw = ImageDraw.Draw(crop)
    s = 150 / S2_M * 260
    draw.rectangle([130 - s, 130 - s, 130 + s, 130 + s], outline=(255, 255, 0), width=2)
    return crop


def board(photo: Image.Image, wet: Image.Image, dry: Image.Image) -> bytes:
    out = Image.new("RGB", (790, 520), "white")
    out.paste(_marks(photo.copy(), PHOTO_M), (0, 0))
    out.paste(wet, (530, 0))
    out.paste(dry, (530, 260))
    buf = io.BytesIO()
    out.save(buf, format="PNG")
    return buf.getvalue()


def board_patch(frames: list[tuple[Image.Image, Image.Image, Image.Image]]) -> bytes:
    """Prancha multi-ponto: empacota os `VOTES` pontos da mancha em colunas P1..Pn numa única imagem."""
    col_w = 224
    pad = 6
    n_cols = len(frames)
    width = pad + n_cols * (col_w + pad)
    height = 28 + 216 + 4 + 156 + 4 + 156 + pad
    out = Image.new("RGB", (width, height), (246, 248, 245))
    dr = ImageDraw.Draw(out)
    for idx, (photo, wet, dry) in enumerate(frames, start=1):
        x0 = pad + (idx - 1) * (col_w + pad)
        dr.rectangle([x0, 4, x0 + col_w, 24], fill=(22, 32, 26))
        dr.text((x0 + 8, 8), f"P{idx} (foto / chuvas / seca)", fill=(255, 255, 255))
        p_im = _marks(photo.copy().resize((col_w, 216), Image.BILINEAR), PHOTO_M)
        out.paste(p_im, (x0, 28))
        out.paste(wet.resize((col_w, 156), Image.BILINEAR), (x0, 248))
        out.paste(dry.resize((col_w, 156), Image.BILINEAR), (x0, 408))
    buf = io.BytesIO()
    out.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


# --------------------------------------------------------------------------- Haiku

def ask(png: bytes, api_key: str, model: str, *, client: Any = None) -> dict[str, Any]:
    import anthropic

    from app.services import area_vision_ai

    anth = client or anthropic.Anthropic(api_key=api_key, timeout=45, max_retries=2)
    response = anth.messages.create(
        model=model, max_tokens=300,
        system=[{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": "low", "format": {"type": "json_schema", "schema": SCHEMA}},
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": base64.standard_b64encode(png).decode()}},
            {"type": "text", "text": ASK}]}])
    text = "".join(block.text for block in response.content if block.type == "text")
    try:
        answer = json.loads(text)
    except ValueError:
        answer = {"classe": "incerto", "confianca": 0.0, "justificativa": ""}
    answer["custo_usd"] = area_vision_ai.estimate_cost_usd(model, response.usage.input_tokens, response.usage.output_tokens)
    return answer


def ask_patch(png: bytes, count: int, api_key: str, model: str, *, client: Any = None) -> list[dict[str, Any]]:
    """Classifica todos os `count` pontos de uma mancha em uma única chamada ao Claude Haiku com Prompt Caching."""
    import anthropic

    from app.services import area_vision_ai

    anth = client or anthropic.Anthropic(api_key=api_key, timeout=45, max_retries=2)
    response = anth.messages.create(
        model=model,
        max_tokens=450,
        system=[{"type": "text", "text": PATCH_SYSTEM, "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": "low", "format": {"type": "json_schema", "schema": PATCH_SCHEMA}},
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": base64.standard_b64encode(png).decode()}},
            {"type": "text", "text": PATCH_ASK.format(count=count)},
        ]}],
    )
    text = "".join(block.text for block in response.content if block.type == "text")
    try:
        parsed = json.loads(text)
        raw_items = parsed.get("pontos") if isinstance(parsed, dict) else None
    except ValueError:
        raw_items = None
    if not isinstance(raw_items, list) or len(raw_items) != count:
        return []
    total_cost = area_vision_ai.estimate_cost_usd(model, response.usage.input_tokens, response.usage.output_tokens)
    per_item_cost = total_cost / max(count, 1)
    out: list[dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            return []
        cls = item.get("classe") if item.get("classe") in ("nativa", "aberta", "incerto") else "incerto"
        out.append({
            "classe": cls,
            "confianca": float(item.get("confianca") or 0.0),
            "justificativa": str(item.get("justificativa") or "")[:160],
            "custo_usd": per_item_cost,
        })
    return out


def _says_native(answer: dict[str, Any]) -> bool:
    return answer.get("classe") == "nativa" and float(answer.get("confianca") or 0) >= NATIVE_MIN


def native_cells(
    cells: list[tuple[int, int]],
    points: list[tuple[int, int]],
    answers: list[dict[str, Any]],
    veg: np.ndarray | None = None,
) -> list[tuple[int, int]]:
    """Células que viram mata: exige os 5 pontos respondidos e ao menos 3 dizendo 'nativa'.

    Quando `veg` (probabilidade de vegetação nativa 30 m) é fornecida e a votação é parcial (3/5 ou 4/5),
    combina proximidade espacial normalizada com afinidade radiométrica `veg`, alinhando o recorte à borda real
    das árvores em vez de desenhar retas cegas de Voronoi."""
    if len(answers) != VOTES or len(points) != VOTES:
        return []
    yes = [_says_native(a) for a in answers]
    if sum(yes) < MAJORITY:
        return []
    if all(yes):
        return list(cells)
    pts = np.array(points, dtype=float)
    if veg is None:
        return [c for c in cells if yes[int(((pts - np.array(c, dtype=float)) ** 2).sum(axis=1).argmin())]]

    arr_cells = np.array(cells, dtype=float)
    span_sq = max(float(np.var(arr_cells[:, 0]) + np.var(arr_cells[:, 1])), 9.0)
    pt_veg = np.array([float(veg[int(py), int(px)]) for px, py in points], dtype=float)
    yes_arr = np.array(yes, dtype=bool)
    nat_ref = np.maximum(pt_veg, 0.32)
    opn_ref = np.minimum(pt_veg, 0.22)

    chosen: list[tuple[int, int]] = []
    for x, y in cells:
        vc = float(veg[y, x])
        d_spatial = ((pts[:, 0] - x) ** 2 + (pts[:, 1] - y) ** 2) / span_sq
        nat_pen = np.maximum(0.0, nat_ref - vc) ** 2
        opn_pen = np.maximum(0.0, vc - opn_ref) ** 2
        cost = d_spatial + 4.0 * np.where(yes_arr, nat_pen, opn_pen)
        if yes[int(cost.argmin())]:
            chosen.append((x, y))
    return chosen


# --------------------------------------------------------------------------- passo do motor 6

def apply(reading: dict[str, Any], engine: bytearray, grid: bytes, inside: bytes, width: int, height: int, factor: int,
          left: float, top: float, step: float, api_key: str, model: str, asker=None, imagery=None,
          batch_asker=None, canopy: dict[str, Any] | None = None) -> dict[str, Any]:
    """Confere as manchas e marca como vegetação nativa segura, no `engine` (10 m), as que passarem. Devolve o resumo."""
    from app.services import area_canopy, area_model

    names = area_model.model_classes()
    fw, fh = width * factor, height * factor
    prob = np.zeros((fw * fh, len(names)), dtype=np.float32)
    prob[reading["index"][reading["valid"]]] = reading["prob"][reading["valid"]]
    veg_fine = prob[:, names.index("vegetacao")] + prob[:, names.index("campo_nativo")]
    veg = veg_fine.reshape(height, factor, width, factor).mean(axis=(1, 3))
    native_codes = {aa.GROUP_INDEX["vegetacao"] + 1, aa.GROUP_INDEX["campo_nativo"] + 1}
    eng = np.frombuffer(bytes(engine), dtype=np.uint8).reshape(fh, fw)
    sure = np.isin(eng >> 4, list(native_codes)) & ((eng & 15) >= 9)
    sure_native = sure.reshape(height, factor, width, factor).mean(axis=(1, 3)) >= 0.5
    raw_patches = candidate_patches(veg, sure_native, grid, inside, width, height, step, top)
    patches = area_canopy.filter_caatinga_patches_with_canopy(raw_patches, canopy, veg, factor) if canopy else raw_patches
    info: dict[str, Any] = {"manchas": len(patches), "trocadas": 0, "hectares": 0.0, "perguntas": 0, "custo_usd": 0.0}
    if len(patches) < len(raw_patches):
        info["descartadas_dossel"] = len(raw_patches) - len(patches)
    if not patches:
        return info
    west, east = left, left + width * step
    north, south = top, top - height * step
    s2 = imagery(west, south, east, north) if imagery else s2_images(west, south, east, north, _season_year())
    if s2 is None:
        info["motivo"] = "sem Sentinel-2"
        return info
    wet, dry, s2_west, s2_north, s2_step = s2
    cell_ha = (step * 111_320) ** 2 * math.cos(math.radians((north + south) / 2)) / 10_000

    points: dict[int, list[tuple[int, int]]] = {n: sample_points(cells) for n, cells in enumerate(patches)}
    all_coords = [
        (left + (x + 0.5) * step, top - (y + 0.5) * step)
        for pts in points.values()
        for x, y in pts
    ]

    answers: dict[int, list[dict[str, Any]]] = {n: [] for n in range(len(patches))}
    http = httpx.Client(
        timeout=httpx.Timeout(20.0, connect=8.0),
        headers={"User-Agent": "SiSFarm-SiSGeo"},
        limits=httpx.Limits(max_connections=16, max_keepalive_connections=12),
    )
    try:
        if _photo is _ORIG_PHOTO and all_coords:
            _warm_tiles(http, all_coords)

        if asker is not None:
            # Caminho compatível com `asker(png)` unitário injetado em testes
            jobs = [(n, x, y) for n, pts in points.items() for x, y in pts]

            def run_single(job: tuple[int, int, int]) -> tuple[int, dict[str, Any] | None]:
                n, x, y = job
                lon, lat = left + (x + 0.5) * step, top - (y + 0.5) * step
                try:
                    photo = _photo(http, lon, lat)
                    if photo is None:
                        return n, None
                    png = board(photo, _s2_crop(wet, s2_west, s2_north, s2_step, lon, lat), _s2_crop(dry, s2_west, s2_north, s2_step, lon, lat))
                    return n, asker(png)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Mata ou pasto: quadro sem resposta: %s", exc)
                    return n, None

            with ThreadPoolExecutor(max_workers=min(8, max(1, len(jobs)))) as pool:
                for n, answer in pool.map(run_single, jobs):
                    if answer is not None:
                        answers[n].append(answer)
                        info["perguntas"] += 1
                        info["custo_usd"] += float(answer.get("custo_usd") or 0)
        else:
            # Produção: 1 única prancha multi-ponto por mancha com cliente Anthropic compartilhado e Prompt Caching
            anth_client = None
            if batch_asker is None:
                import anthropic

                anth_client = anthropic.Anthropic(api_key=api_key, timeout=45, max_retries=2)
                run_batch_fn = lambda png, cnt: ask_patch(png, cnt, api_key, model, client=anth_client)  # noqa: E731
            else:
                run_batch_fn = batch_asker

            def run_patch(n: int) -> tuple[int, list[dict[str, Any]]]:
                pts = points[n]
                frames: list[tuple[Image.Image, Image.Image, Image.Image]] = []
                try:
                    for x, y in pts:
                        lon, lat = left + (x + 0.5) * step, top - (y + 0.5) * step
                        photo = _photo(http, lon, lat)
                        if photo is None:
                            return n, []
                        frames.append((
                            photo,
                            _s2_crop(wet, s2_west, s2_north, s2_step, lon, lat),
                            _s2_crop(dry, s2_west, s2_north, s2_step, lon, lat),
                        ))
                    png = board_patch(frames)
                    return n, run_batch_fn(png, len(frames))
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Mata ou pasto: prancha da mancha %s sem resposta: %s", n, exc)
                    return n, []

            with ThreadPoolExecutor(max_workers=min(8, max(1, len(patches)))) as pool:
                for n, patch_answers in pool.map(run_patch, range(len(patches))):
                    if patch_answers:
                        answers[n] = patch_answers
                        info["perguntas"] += len(patch_answers)
                        info["custo_usd"] += sum(float(a.get("custo_usd") or 0) for a in patch_answers)
    finally:
        http.close()

    info["detalhe"] = []
    for n, cells in enumerate(patches):
        chosen = native_cells(cells, points[n], answers[n], veg=veg)
        cx, cy = np.mean(cells, axis=0)
        info["detalhe"].append({"centro": [round(top - (cy + 0.5) * step, 6), round(left + (cx + 0.5) * step, 6)],
                                "hectares": round(len(cells) * cell_ha, 2), "trocados_ha": round(len(chosen) * cell_ha, 2),
                                "votos": [a.get("classe") for a in answers[n]]})
        if not chosen:
            continue
        info["trocadas"] += 1
        info["hectares"] += len(chosen) * cell_ha
        for x, y in chosen:
            for yy in range(y * factor, (y + 1) * factor):
                for xx in range(x * factor, (x + 1) * factor):
                    i = yy * fw + xx
                    p = prob[i]
                    group = "campo_nativo" if p[names.index("campo_nativo")] > p[names.index("vegetacao")] else "vegetacao"
                    engine[i] = (aa.GROUP_INDEX[group] + 1) * 16 + 12
    if HOLE_HA > 0:
        info["buracos_ha"] = _fill_holes(engine, prob, names, grid, inside, width, height, factor, cell_ha)
    info["hectares"] = round(info["hectares"], 2)
    info["custo_usd"] = round(info["custo_usd"], 5)
    return info


def _fill_holes(engine: bytearray, prob: np.ndarray, names: list[str], grid: bytes, inside: bytes, width: int, height: int,
                factor: int, cell_ha: float) -> float:
    """Buraco pequeno de pasto genuinamente cercado de mata (inclusive além da divisa) vira mata."""
    fw = width * factor
    codes = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    ins = np.frombuffer(bytes(inside), dtype=np.uint8).reshape(height, width) > 0
    eng = np.frombuffer(bytes(engine), dtype=np.uint8).reshape(height * factor, fw)
    group = eng >> 4
    sure = (eng & 15) >= 9
    native_codes = [aa.GROUP_INDEX["vegetacao"] + 1, aa.GROUP_INDEX["campo_nativo"] + 1]
    eng_native = (np.isin(group, native_codes) & sure).reshape(height, factor, width, factor).mean(axis=(1, 3)) >= 0.5
    eng_open = (~np.isin(group, native_codes) & (group > 0) & sure).reshape(height, factor, width, factor).mean(axis=(1, 3)) >= 0.5
    mb_native = np.isin(codes, (3, 4, 5, 6, 11, 12, 13, 49, 50))
    outside_native = eng_native | (mb_native & ~eng_open)
    native = ins & outside_native
    limit = max(int(HOLE_HA / cell_ha), 1)
    seen = native | ~ins
    filled = 0
    for y0, x0 in zip(*np.nonzero(~seen)):
        if seen[y0, x0]:
            continue
        stack, comp, closed = [(int(x0), int(y0))], [], True
        seen[y0, x0] = True
        while stack:
            x, y = stack.pop()
            comp.append((x, y))
            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    nx, ny = x + dx, y + dy
                    if not (0 <= nx < width and 0 <= ny < height):
                        closed = False
                        continue
                    if not ins[ny, nx]:
                        # Só fecha na divisa se o lado externo da cerca também for mata nativa;
                        # se continuar como pasto/área aberta no vizinho, é borda de pasto e não buraco.
                        if not outside_native[ny, nx]:
                            closed = False
                        continue
                    if not native[ny, nx] and not seen[ny, nx]:
                        seen[ny, nx] = True
                        stack.append((nx, ny))
        if not closed or len(comp) > limit:
            continue
        if any(codes[y, x] not in (15, 21) for x, y in comp):
            continue  # só pasto ou mosaico do MapBiomas
        filled += len(comp)
        for x, y in comp:
            for yy in range(y * factor, (y + 1) * factor):
                for xx in range(x * factor, (x + 1) * factor):
                    i = yy * fw + xx
                    p = prob[i]
                    g = "campo_nativo" if p[names.index("campo_nativo")] > p[names.index("vegetacao")] else "vegetacao"
                    engine[i] = (aa.GROUP_INDEX[g] + 1) * 16 + 10
    return round(filled * cell_ha, 2)
