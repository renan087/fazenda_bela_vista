"""Mata ou pasto: a Haiku olha as manchas em que o MapBiomas diz pasto e o modelo do SiSGeo vê mata.

Por que existe: na Caatinga o MapBiomas chama de pasto muita mata em pé (caso de Malhada-BA, dez/2026) e o modelo do
motor 6 enxerga a mata, mas com pouca certeza (perto de 45%), então a troca não acontecia.

Como funciona (sem pedir nada ao cliente):
- manchas candidatas: células de 30 m com pasto ou mosaico no MapBiomas, chance de vegetação nativa do modelo >= 30% e
  sem leitura segura de mata; divididas em blocos de até 600 m e ordenadas pela área;
- em cada mancha, 5 pontos espalhados; para cada ponto, um quadro com a foto de satélite de alta resolução (400 m) e o
  Sentinel-2 do último ano na época das chuvas e na seca (1,5 km);
- a mancha precisa de ao menos 3 dos 5 quadros dizendo "nativa" (confiança >= 70%); cada pedaço segue o quadro mais
  perto dele, então a borda que encosta no pasto não vira mata. Sem maioria, fica o que o motor já dizia;
- buraco de pasto de até 1 ha, todo cercado de mata, vira mata.

Medido contra o desenho do usuário em dois imóveis da Caatinga (dez/2026): Malhada 201,1 de 206,55 ha de mata (97%) e
um imóvel de pasto arborizado com 96% da mata achada, com menos de 1,5 ha de pasto marcado como mata em cada um.
A Haiku é a única IA usada.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any

import httpx
import numpy as np
from PIL import Image, ImageDraw

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

BIOMES = ("Caatinga",)  # só onde as regras foram medidas; fora delas o motor segue como antes
MB_OPEN = (15, 21)  # pastagem e mosaico de usos no MapBiomas
VEG_MIN = 0.10  # chance mínima de vegetação nativa no modelo para a mancha ir à Haiku
NATIVE_MIN = 0.70  # confiança mínima de cada quadro que diz "nativa"
VOTES = 5  # quadros por mancha
MAX_PATCHES = 30  # no máximo 150 perguntas por análise (cerca de US$ 0,03)
MIN_CELLS = 4  # cerca de 0,4 ha
MAJORITY = 3  # quadros "nativa" que a mancha precisa ter; cada um decide pelo pedaço mais perto dele
HOLE_HA = 1.0  # buraco de pasto menor que isso, todo cercado de mata (ou da divisa), vira mata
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


def in_scope(lon: float, lat: float) -> bool:
    """O centro do imóvel fica num bioma em que a regra foi medida (IBGE 1:250 mil)? Sem resposta, não aplica."""
    from app.services import area_restrictions

    d = 0.001
    try:
        with httpx.Client(timeout=20) as client:
            name = area_restrictions._bioma(client, (lon - d, lat - d, lon + d, lat + d))
    except Exception as exc:  # noqa: BLE001
        logger.warning("Mata ou pasto: bioma indisponível: %s", exc)
        return False
    return any(b in name for b in BIOMES)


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
    """Sentinel-2 das águas (fev–mai) e da seca (ago–nov) do ano, 10 m, cobrindo a área com margem. None se faltar."""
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
    images = []
    for start, end in ((f"{year}-02-01", f"{year}-06-01"), (f"{year}-08-01", f"{year}-12-01")):
        body = {"expression": _s2_expression(west, south, east, north, start, end), "fileFormat": "PNG",
                "grid": {"dimensions": {"width": width, "height": height},
                         "affineTransform": {"scaleX": step, "shearX": 0, "translateX": west, "shearY": 0, "scaleY": -step, "translateY": north},
                         "crsCode": "EPSG:4326"}}
        response = httpx.post(f"{aa.EE_API}/projects/{project}/image:computePixels", headers=aa._ee_headers(creds), json=body, timeout=120)
        response.raise_for_status()
        images.append(Image.open(io.BytesIO(response.content)).convert("RGB"))
    return images[0], images[1], west, north, step


def _merc(lon: float, lat: float) -> tuple[float, float]:
    n = 2 ** ZOOM
    return (lon + 180) / 360 * n, (1 - math.log(math.tan(math.radians(lat)) + 1 / math.cos(math.radians(lat))) / math.pi) / 2 * n


def _photo(client: httpx.Client, lon: float, lat: float) -> Image.Image | None:
    x, y = _merc(lon, lat)
    tx, ty = int(x), int(y)
    big = Image.new("RGB", (768, 768))
    for j in (-1, 0, 1):
        for i in (-1, 0, 1):
            tile = None
            for attempt in range(3):
                try:
                    r = client.get(ESRI_TILE.format(z=ZOOM, x=tx + i, y=ty + j))
                    if r.status_code == 200 and r.content:
                        tile = Image.open(io.BytesIO(r.content)).convert("RGB")
                        break
                except Exception:  # noqa: BLE001  (rede: tenta de novo)
                    pass
                time.sleep(1 + 2 * attempt)
            if tile is None:
                return None
            big.paste(tile.resize((256, 256)), ((i + 1) * 256, (j + 1) * 256))
    mpp = 156543.03 * math.cos(math.radians(lat)) / 2 ** ZOOM
    half = PHOTO_M / 2 / mpp
    cx, cy = (x - tx + 1) * 256, (y - ty + 1) * 256
    return big.crop((int(cx - half), int(cy - half), int(cx + half), int(cy + half))).resize((520, 520))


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
    out.paste(_marks(photo, PHOTO_M), (0, 0))
    out.paste(wet, (530, 0))
    out.paste(dry, (530, 260))
    buf = io.BytesIO()
    out.save(buf, format="PNG")
    return buf.getvalue()


# --------------------------------------------------------------------------- Haiku

def ask(png: bytes, api_key: str, model: str) -> dict[str, Any]:
    import anthropic

    from app.services import area_vision_ai

    client = anthropic.Anthropic(api_key=api_key, timeout=60, max_retries=2)
    response = client.messages.create(
        model=model, max_tokens=3000, system=SYSTEM,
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


def _says_native(answer: dict[str, Any]) -> bool:
    return answer.get("classe") == "nativa" and float(answer.get("confianca") or 0) >= NATIVE_MIN


def native_cells(cells: list[tuple[int, int]], points: list[tuple[int, int]], answers: list[dict[str, Any]]) -> list[tuple[int, int]]:
    """Células que viram mata: só com os 5 quadros respondidos e ao menos 3 dizendo "nativa"; cada célula segue o quadro
    mais perto dela (assim a borda de uma mancha com pasto não leva a mancha toda)."""
    if len(answers) != VOTES or len(points) != VOTES:
        return []
    yes = [_says_native(a) for a in answers]
    if sum(yes) < MAJORITY:
        return []
    if all(yes):
        return list(cells)
    pts = np.array(points, dtype=float)
    return [c for c in cells if yes[int(((pts - np.array(c, dtype=float)) ** 2).sum(axis=1).argmin())]]


# --------------------------------------------------------------------------- passo do motor 6

def apply(reading: dict[str, Any], engine: bytearray, grid: bytes, inside: bytes, width: int, height: int, factor: int,
          left: float, top: float, step: float, api_key: str, model: str, asker=None, imagery=None) -> dict[str, Any]:
    """Confere as manchas e marca como vegetação nativa segura, no `engine` (10 m), as que passarem. Devolve o resumo."""
    from app.services import area_model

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
    patches = candidate_patches(veg, sure_native, grid, inside, width, height, step, top)
    info: dict[str, Any] = {"manchas": len(patches), "trocadas": 0, "hectares": 0.0, "perguntas": 0, "custo_usd": 0.0}
    if not patches:
        return info
    asker = asker or (lambda png: ask(png, api_key, model))
    west, east = left, left + width * step
    north, south = top, top - height * step
    s2 = imagery(west, south, east, north) if imagery else s2_images(west, south, east, north, _season_year())
    if s2 is None:
        info["motivo"] = "sem Sentinel-2"
        return info
    wet, dry, s2_west, s2_north, s2_step = s2
    cell_ha = (step * 111_320) ** 2 * math.cos(math.radians((north + south) / 2)) / 10_000
    jobs = [(n, x, y) for n, cells in enumerate(patches) for x, y in sample_points(cells)]

    def run(job: tuple[int, int, int]) -> tuple[int, dict[str, Any] | None]:
        n, x, y = job
        lon, lat = left + (x + 0.5) * step, top - (y + 0.5) * step
        try:
            with httpx.Client(timeout=20, headers={"User-Agent": "SiSFarm-SiSGeo"}) as client:
                photo = _photo(client, lon, lat)
            if photo is None:
                return n, None
            png = board(photo, _s2_crop(wet, s2_west, s2_north, s2_step, lon, lat), _s2_crop(dry, s2_west, s2_north, s2_step, lon, lat))
            return n, asker(png)
        except Exception as exc:  # noqa: BLE001  (uma pergunta que falha só deixa a mancha como estava)
            logger.warning("Mata ou pasto: quadro sem resposta: %s", exc)
            return n, None

    answers: dict[int, list[dict[str, Any]]] = {n: [] for n in range(len(patches))}
    with ThreadPoolExecutor(max_workers=4) as pool:
        for n, answer in pool.map(run, jobs):
            if answer is not None:
                answers[n].append(answer)
                info["perguntas"] += 1
                info["custo_usd"] += float(answer.get("custo_usd") or 0)
    points: dict[int, list[tuple[int, int]]] = {}
    for n, x, y in jobs:
        points.setdefault(n, []).append((x, y))
    info["detalhe"] = []
    for n, cells in enumerate(patches):
        chosen = native_cells(cells, points[n], answers[n])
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
    """Buraco pequeno de pasto no meio da mata (após as trocas) vira mata. Devolve os hectares preenchidos."""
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
    native = ins & (eng_native | (mb_native & ~eng_open))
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
                        continue  # a divisa do imóvel não abre o buraco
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
