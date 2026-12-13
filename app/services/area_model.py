"""Modelo próprio do SiSGeo (motor 6): uso do solo a 10 m sem depender do Google Earth Engine.

- Dados: AlphaEarth Foundations (Google e Google DeepMind, CC BY 4.0), lido direto do arquivo público oficial. Nada é
  treinado na hora: o modelo já vem pronto em `app/data/sisgeo_modelo.npz`.
- Treino: pontos conferidos por pessoas em todo o Brasil (MapBiomas, CC BY 4.0). Nenhum dado de cliente entrou no treino.
- Conta: média de três classificadores pequenos, só com numpy, para rodar no executor sem bibliotecas pesadas.

Como refazer o modelo e o índice dos arquivos: `docs/sisgeo/motor6.md`.
"""

from __future__ import annotations

import gzip
import json
import logging
import math
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import numpy as np

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).resolve().parents[1] / "data"
MODEL_FILE = DATA_DIR / "sisgeo_modelo.npz"
INDEX_FILE = DATA_DIR / "alphaearth_brasil.json.gz"
MODEL_VERSION = "1"
BASE_URL = "https://storage.googleapis.com/alphaearth_foundations/satellite_embedding/v1/annual"
CREDIT = "The AlphaEarth Foundations Satellite Embedding dataset is produced by Google and Google DeepMind (CC BY 4.0)"
BANDS = 64
TILE_M = 81_920  # cada arquivo cobre 8192 × 8192 pixels de 10 m
PIXEL_M = 10
BLOCK = 1024
NODATA = -128
YEARS_USED = 2  # média dos dois anos mais recentes do arquivo público
MAX_PIXELS = 1_200_000  # ~10 mil ha: acima disso a memória do executor não comporta
MAX_BLOCKS = 16  # ~40 MB cada; um imóvel comum usa de 1 a 4
DOWNLOADS = 24
MIN_PROB = 0.5  # nos pontos nacionais fora do treino, acima disso lavoura, pasto e mata acertam de 85% a 94%
SMOOTH = 3  # vizinhança 3 × 3: apaga pixel solto sem engolir talhão estreito
_TYPES = {3: "H", 4: "I", 16: "Q"}


class AreaModelError(RuntimeError):
    """O modelo próprio não conseguiu ler ou classificar a área: a conferência segue pelo motor de reserva."""


# --------------------------------------------------------------------------- modelo

_lock = threading.Lock()
_loaded: dict[str, Any] = {}


def _weights() -> dict[str, np.ndarray]:
    with _lock:
        if "model" not in _loaded:
            with np.load(MODEL_FILE, allow_pickle=False) as data:
                _loaded["model"] = {key: data[key] for key in data.files}
        return _loaded["model"]


def model_classes() -> list[str]:
    return [str(name) for name in _weights()["classes"]]


def _softmax(values: np.ndarray) -> np.ndarray:
    values = values - values.max(axis=1, keepdims=True)
    np.exp(values, out=values)
    return values / values.sum(axis=1, keepdims=True)


def predict(vectors: np.ndarray, batch: int = 40_000) -> np.ndarray:
    """Probabilidade de cada classe do modelo por pixel. `vectors`: int8 (n, 64), como vem no arquivo público."""
    m = _weights()
    out = np.empty((len(vectors), len(m["classes"])), dtype=np.float32)
    centers = m["nuc_c"]
    center_norm = (centers * centers).sum(axis=1)[None]
    for start in range(0, len(vectors), batch):
        raw = vectors[start:start + batch].astype(np.float32)
        x = np.sign(raw) * (raw / 127.5) ** 2
        total = _softmax(x @ m["log_w"] + m["log_b"])
        net = np.zeros_like(total)
        for w1, b1, w2, b2 in zip(m["rede_w1"], m["rede_b1"], m["rede_w2"], m["rede_b2"]):
            net += _softmax(np.maximum(8.0 * x @ w1 + b1, 0.0) @ w2 + b2)
        total += net / len(m["rede_w1"])
        distance = np.maximum((x * x).sum(axis=1)[:, None] + center_norm - 2.0 * x @ centers.T, 0.0)
        total += _softmax(np.exp(-float(m["nuc_g"]) * distance) @ m["nuc_w"] + m["nuc_b"])
        out[start:start + batch] = total / 3.0
    return out


# --------------------------------------------------------------------------- leitura do arquivo público

def _index() -> dict[str, dict[str, list[list[Any]]]]:
    with _lock:
        if "index" not in _loaded:
            _loaded["index"] = json.loads(gzip.decompress(INDEX_FILE.read_bytes()))
        return _loaded["index"]


def available_years() -> list[int]:
    return sorted((int(year) for year in _index()), reverse=True)


def self_check() -> list[int]:
    """Confere o modelo e lê um bloco pequeno do arquivo público. Devolve os anos disponíveis ou levanta a falha."""
    import zstandard  # noqa: F401  (sem ele, as imagens não abrem)

    predict(np.zeros((1, BANDS), dtype=np.int8))
    years = available_years()
    zone, tiles = next(iter(_index()[str(years[0])].items()))
    with httpx.Client(timeout=30) as client:
        _header(client, f"{BASE_URL}/{years[0]}/{zone}/{tiles[0][2]}.tiff")
    return years


def lonlat_to_utm(lon: np.ndarray, lat: np.ndarray, zone: int, south: bool) -> tuple[np.ndarray, np.ndarray]:
    """WGS84 → UTM em lote (mesma conta de area_vision.lonlat_to_utm)."""
    a, f, k0 = 6378137.0, 1.0 / 298.257223563, 0.9996
    e2 = f * (2.0 - f)
    ep2 = e2 / (1.0 - e2)
    phi, lam = np.radians(lat), np.radians(lon)
    sin_p, cos_p, tan_p = np.sin(phi), np.cos(phi), np.tan(phi)
    n = a / np.sqrt(1.0 - e2 * sin_p * sin_p)
    t, c = tan_p * tan_p, ep2 * cos_p * cos_p
    p = cos_p * (lam - math.radians((zone - 1) * 6 - 177))
    m = a * ((1 - e2 / 4 - 3 * e2**2 / 64 - 5 * e2**3 / 256) * phi - (3 * e2 / 8 + 3 * e2**2 / 32 + 45 * e2**3 / 1024) * np.sin(2 * phi)
             + (15 * e2**2 / 256 + 45 * e2**3 / 1024) * np.sin(4 * phi) - (35 * e2**3 / 3072) * np.sin(6 * phi))
    x = k0 * n * (p + (1 - t + c) * p**3 / 6 + (5 - 18 * t + t * t + 72 * c - 58 * ep2) * p**5 / 120) + 500_000.0
    y = k0 * (m + n * tan_p * (p**2 / 2 + (5 - t + 9 * c + 4 * c * c) * p**4 / 24
                               + (61 - 58 * t + t * t + 600 * c - 330 * ep2) * p**6 / 720))
    return x, y + (10_000_000.0 if south else 0.0)


def _get_range(client: httpx.Client, url: str, start: int, size: int) -> bytes:
    for attempt in range(4):
        try:
            response = client.get(url, headers={"Range": f"bytes={start}-{start + size - 1}"})
            if response.status_code not in (200, 206):
                response.raise_for_status()
            if response.status_code == 206 and len(response.content) > 0:
                return response.content
            raise AreaModelError("o servidor não aceitou a leitura por partes")
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code < 500 and exc.response.status_code != 429:
                raise AreaModelError(f"arquivo público respondeu {exc.response.status_code}") from exc
            if attempt == 3:
                raise AreaModelError("arquivo público fora do ar") from exc
        except httpx.HTTPError as exc:
            if attempt == 3:
                raise AreaModelError("sem resposta do arquivo público") from exc
        time.sleep(1 + attempt * 2)
    raise AreaModelError("sem resposta do arquivo público")


def _header(client: httpx.Client, url: str) -> dict[int, tuple[int, ...]]:
    """Primeira imagem (10 m) do arquivo TIFF: medidas e posição de cada bloco."""
    head = _get_range(client, url, 0, 1 << 20)
    if head[:2] != b"II":
        raise AreaModelError("arquivo público fora do formato esperado")
    big = struct.unpack("<H", head[2:4])[0] == 43
    offset = struct.unpack("<Q", head[8:16])[0] if big else struct.unpack("<I", head[4:8])[0]

    def need(start: int, size: int) -> bytes:
        return head[start:start + size] if start + size <= len(head) else _get_range(client, url, start, size)

    count = struct.unpack("<Q", need(offset, 8))[0] if big else struct.unpack("<H", need(offset, 2))[0]
    entry = 20 if big else 12
    if count > 200:
        raise AreaModelError("arquivo público fora do formato esperado")
    table = need(offset + (8 if big else 2), count * entry)
    tags: dict[int, tuple[int, ...]] = {}
    for n in range(count):
        row = table[n * entry:(n + 1) * entry]
        tag, kind = struct.unpack("<HH", row[:4])
        amount = struct.unpack("<Q", row[4:12])[0] if big else struct.unpack("<I", row[4:8])[0]
        value = row[12:] if big else row[8:]
        code = _TYPES.get(kind)
        if not code or tag not in (256, 257, 259, 277, 284, 317, 322, 323, 324, 325):
            continue
        size = struct.calcsize(code) * amount
        raw = value[:size] if size <= len(value) else need(struct.unpack("<Q" if big else "<I", value)[0], size)
        tags[tag] = struct.unpack(f"<{amount}{code}", raw)
    if tags.get(322) != (BLOCK,) or tags.get(259) != (50000,) or tags.get(277) != (BANDS,) or tags.get(284) != (2,):
        raise AreaModelError("arquivo público fora do formato esperado")
    return tags


def _decode(data: bytes, predictor: int) -> np.ndarray:
    import zstandard

    raw = zstandard.ZstdDecompressor().decompressobj().decompress(data)
    pixels = np.frombuffer(raw, dtype=np.int8).reshape(BLOCK, BLOCK)
    return np.cumsum(pixels, axis=1, dtype=np.int8) if predictor == 2 else pixels


def read_vectors(lon: np.ndarray, lat: np.ndarray, year: int, client: httpx.Client | None = None) -> np.ndarray:
    """Vetor do AlphaEarth (int8, 64 bandas) de cada ponto no ano pedido; sem imagem fica −128."""
    if len(lon) > MAX_PIXELS:
        raise AreaModelError("área grande demais para o modelo próprio")
    out = np.full((len(lon), BANDS), NODATA, dtype=np.int8)
    files = _index().get(str(year)) or {}
    zones = np.floor((lon + 180.0) / 6.0).astype(int) + 1
    work: dict[tuple[str, int, int], tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    for zone in np.unique(zones):
        for hemisphere in ("S", "N"):
            chosen = np.nonzero((zones == zone) & ((lat < 0) == (hemisphere == "S")))[0]
            if not len(chosen):
                continue
            x, y = lonlat_to_utm(lon[chosen], lat[chosen], int(zone), hemisphere == "S")
            for west, south, name in files.get(f"{zone}{hemisphere}") or []:
                hit = (x >= west) & (x < west + TILE_M) & (y >= south) & (y < south + TILE_M)
                if not hit.any():
                    continue
                # A linha 0 do arquivo é a do sul.
                col, row = ((x[hit] - west) // PIXEL_M).astype(int), ((y[hit] - south) // PIXEL_M).astype(int)
                where, url = chosen[hit], f"{BASE_URL}/{year}/{zone}{hemisphere}/{name}.tiff"
                blocks = (row // BLOCK) * BLOCK + col // BLOCK
                for block in np.unique(blocks):
                    pick = blocks == block
                    work[url, int(block) // BLOCK, int(block) % BLOCK] = (where[pick], row[pick] % BLOCK, col[pick] % BLOCK)
    if len(work) > MAX_BLOCKS:
        raise AreaModelError("área espalhada demais para o modelo próprio")
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(60.0, connect=15.0), limits=httpx.Limits(max_connections=DOWNLOADS))
    try:
        headers = {url: _header(http, url) for url in sorted({key[0] for key in work})}
        with ThreadPoolExecutor(max_workers=DOWNLOADS) as pool:
            for (url, by, bx), (where, rows, cols) in work.items():
                tags = headers[url]
                across, down = math.ceil(tags[256][0] / BLOCK), math.ceil(tags[257][0] / BLOCK)
                predictor = tags.get(317, (1,))[0]

                def band(b: int) -> np.ndarray | None:
                    n = b * across * down + by * across + bx
                    if not tags[325][n]:
                        return None
                    return _decode(_get_range(http, url, tags[324][n], tags[325][n]), predictor)[rows, cols]

                for b, values in enumerate(pool.map(band, range(BANDS))):
                    if values is not None:
                        out[where, b] = values
    except (ValueError, struct.error, IndexError) as exc:
        raise AreaModelError(f"arquivo público ilegível ({type(exc).__name__})") from exc
    finally:
        if own:
            http.close()
    out[(out == NODATA).any(axis=1)] = NODATA
    return out


# --------------------------------------------------------------------------- mapa do imóvel

def _smooth(prob: np.ndarray, inside: np.ndarray, size: int = SMOOTH) -> np.ndarray:
    """Média das probabilidades na vizinhança, só com pixels que têm leitura."""
    height, width = inside.shape
    pad = size // 2
    index = np.nonzero(inside.ravel())[0]

    def box(plane: np.ndarray) -> np.ndarray:
        total = np.zeros((height + size, width + size), dtype=np.float64)
        total[1:, 1:] = np.pad(plane, ((pad, size - 1 - pad), (pad, size - 1 - pad))).cumsum(0).cumsum(1)
        return total[size:, size:] - total[:-size, size:] - total[size:, :-size] + total[:-size, :-size]

    weight = np.maximum(box(inside.astype(np.float64)).ravel()[index], 1.0)
    out = np.empty_like(prob)
    for c in range(prob.shape[1]):
        plane = np.zeros(height * width)
        plane[index] = prob[:, c]
        out[:, c] = box(plane.reshape(height, width)).ravel()[index] / weight
    return out


def classify(inside: bytes | np.ndarray, width: int, height: int, left: float, top: float, step: float,
             client: httpx.Client | None = None) -> dict[str, Any]:
    """Classifica os pixels marcados em `inside` (grade em graus). Devolve as probabilidades e o que foi usado."""
    mask = np.frombuffer(bytes(inside), dtype=np.uint8).reshape(height, width) > 0
    index = np.nonzero(mask.ravel())[0]
    if not len(index):
        raise AreaModelError("área vazia")
    lon = left + (index % width + 0.5) * step
    lat = top - (index // width + 0.5) * step
    total = np.zeros((len(index), len(model_classes())), dtype=np.float32)
    seen = np.zeros(len(index), dtype=np.float32)
    per_year: dict[int, np.ndarray] = {}
    for year in available_years():
        vectors = read_vectors(lon, lat, year, client)
        ok = vectors[:, 0] != NODATA
        if ok.mean() < 0.5:  # ano ainda sem imagem nesta região
            continue
        prob = np.zeros_like(total)
        prob[ok] = predict(vectors[ok])
        total += prob
        seen += ok
        per_year[year] = prob
        if len(per_year) == YEARS_USED:
            break
    if not per_year:
        raise AreaModelError("sem imagem do AlphaEarth para esta área")
    valid = seen > 0
    total[valid] /= seen[valid, None]
    with_data = np.zeros(height * width, dtype=bool)
    with_data[index[valid]] = True
    prob = np.zeros_like(total)
    prob[valid] = _smooth(total[valid], with_data.reshape(height, width))
    return {"index": index, "prob": prob, "valid": valid, "years": sorted(per_year),
            "agree": _years_agree(per_year, valid)}


def _years_agree(per_year: dict[int, np.ndarray], valid: np.ndarray) -> np.ndarray:
    """O mesmo uso foi visto em todos os anos lidos?"""
    tops = [prob.argmax(axis=1) for prob in per_year.values()]
    same = np.ones(len(valid), dtype=bool)
    for other in tops[1:]:
        same &= tops[0] == other
    return same & valid


def engine_pixels(reading: dict[str, Any], width: int, height: int, min_prob: dict[str, float] | None = None) -> bytearray:
    """Mesmo formato dos outros motores: classe × 16 + confiança (0 a 15). “Outros” não vota em nenhuma classe.

    min_prob: certeza mínima das classes em que o modelo erra mais; abaixo dela o pixel não conta como leitura segura."""
    names = model_classes()
    codes = np.array([aa.GROUP_INDEX[name] + 1 if name in aa.GROUP_INDEX else 0 for name in names], dtype=np.uint8)
    need = np.array([(min_prob or {}).get(name, MIN_PROB) for name in names])[reading["prob"].argmax(axis=1)]
    best = reading["prob"].argmax(axis=1)
    top = reading["prob"].max(axis=1)
    # Leitura segura vai de 9 a 15 (o corte comum dos motores é 9). Uso que mudou de um ano para o outro, ou abaixo da
    # certeza mínima da classe, fica em no máximo 8.
    sure = reading["agree"] & (top >= need)
    score = np.where(sure, 9 + np.clip(np.floor((top - MIN_PROB) * 14), 0, 6), np.clip(np.floor(top * 16), 0, 8))
    return _spread(reading, np.where(codes[best] > 0, codes[best] * 16 + score, 0), width, height)


def chance_mask(reading: dict[str, Any], name: str, minimum: float, width: int, height: int) -> np.ndarray:
    """Pixels em que a classe tem pelo menos a chance pedida, mesmo sem ser a mais provável."""
    value = reading["prob"][:, model_classes().index(name)] >= minimum
    return np.frombuffer(_spread(reading, value, width, height), dtype=np.uint8) > 0


def _spread(reading: dict[str, Any], values: np.ndarray, width: int, height: int) -> bytearray:
    out = np.zeros(width * height, dtype=np.uint8)
    out[reading["index"]] = np.where(reading["valid"], values, 0).astype(np.uint8)
    return bytearray(out.tobytes())
