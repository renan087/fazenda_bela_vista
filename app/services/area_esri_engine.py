"""Motor 7 do SiSGeo. O worker classifica as imagens Esri na resolução nativa do zoom escolhido.

A textura e a periodicidade das fileiras são medidas em faixas da foto original. O modelo nacional,
a adaptação à cena e os superpixels combinam essas leituras com o dossel e o WorldCover na grade de saída.
"""

from __future__ import annotations

import gc
import io
import logging
import math
import os
import threading
import time
from collections import OrderedDict
from contextvars import ContextVar
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import cv2
import httpx
import numpy as np
from PIL import Image

from app.services import area_analysis as aa
from app.services import area_buildings, area_canopy, area_irrigated_fields
from app.services import area_temporal_2026 as at

logger = logging.getLogger(__name__)

ESRI_TILE_URL = "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"
ESRI_CREDIT = "Motor SiSFarm 7 (visão local em alta resolução · Esri World Imagery)"
NOTE_V7 = (
    "Análise rápida local em alta resolução sobre a imagem de satélite Esri World Imagery combinada à altura de dossel "
    "de 10 m. Sugere ajustes colados às bordas visíveis na foto; confira e confirme antes de salvar no laudo."
)

# Limites operacionais (roda no Render Workflows `sisgeo-worker` em 3–7 s com streaming de baixa memória)
MAX_TILES = 144  # fora do executor (servidor Web e scripts), para preservar a memória
# No executor a foto é lida em zoom 17 sempre que couber: 640 partes cobrem qualquer imóvel compacto até o limite de
# 4.500 ha por análise (4.000 ha medidos: 552 partes, 8 s e 0,8 GB em um Mac). Acima disso o zoom cai e fica registrado.
EXECUTOR_MAX_TILES = 640
tile_budget: ContextVar[int | None] = ContextVar("sisgeo_esri_tiles", default=None)


def executor_tile_budget() -> int:
    """Partes da foto Esri por análise no executor (SISGEO_ESRI_MAX_TILES). Valor inválido: aviso no log e o padrão.

    Para voltar ao comportamento anterior sem novo deploy do código, defina 144 no Workflow."""
    raw = os.getenv("SISGEO_ESRI_MAX_TILES", "").strip()
    if not raw:
        return EXECUTOR_MAX_TILES
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if 16 <= value <= 2048:
        return value
    logger.warning("SISGEO_ESRI_MAX_TILES inválida (%r); usando %s", raw[:20], EXECUTOR_MAX_TILES)
    return EXECUTOR_MAX_TILES
TILE_WORKERS = 16
TILE_CACHE_MAX = 256
V7_MAX_FINE_PX = 500_000
ENGINE_CONF = 9
WC_CODES = (10, 20, 30, 40, 50, 60, 80, 90)
_INFER_BATCH = 8192


def _pick_v7_factor(width: int, height: int) -> int:
    """Escolhe o maior fator (3 = 10 m, 2 = 15 m, 1 = 30 m) que mantém a grade dentro de `V7_MAX_FINE_PX`."""
    for f in (3, 2, 1):
        if width * height * f * f <= V7_MAX_FINE_PX:
            return f
    return 1

# Classes preditas pelo Motor 7 (alinhadas a `aa.GROUP_INDEX`)
V7_CLASSES = (
    "vegetacao",
    "pastagem",
    "lavoura",
    "lavoura_perene",
    "silvicultura",
    "agua",
    "construcoes",
)
_V7_INDEX = {name: i for i, name in enumerate(V7_CLASSES)}

_MB_NATIVE = (3, 4, 5, 6, 11, 12, 13, 49, 50)
_MB_ANNUAL = (18, 19, 20, 39, 40, 41, 62)
_MB_PERENNIAL = (35, 36, 46, 47, 48)
_MB_SILV = (9,)
_MB_WATER = (26, 33)
_MB_URBAN = (24, 30)

_TILE_LOCK = threading.Lock()
_TILE_CACHE: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()

_MODEL_PATH = Path(__file__).resolve().parents[1] / "data" / "sisgeo_esri_modelo.npz"
_MODEL_LOCK = threading.Lock()
_NATIONAL_MODEL: dict[str, Any] | None = None
_NATIONAL_MODEL_LOADED = False


def _load_national_esri_model() -> dict[str, Any] | None:
    """Carrega em cache o ensemble MLP nacional Esri + Dossel 10 m (`~50 KB`, NumPy puro)."""
    global _NATIONAL_MODEL, _NATIONAL_MODEL_LOADED
    if _NATIONAL_MODEL_LOADED:
        return _NATIONAL_MODEL
    with _MODEL_LOCK:
        if _NATIONAL_MODEL_LOADED:
            return _NATIONAL_MODEL
        if not _MODEL_PATH.exists():
            _NATIONAL_MODEL_LOADED = True
            return None
        try:
            with np.load(_MODEL_PATH) as z:
                n_models = int(z["n_models"][0])
                mu = z["mu"].astype(np.float32)
                sd = np.maximum(z["sd"].astype(np.float32), 1e-4)
                models = []
                for k in range(n_models):
                    models.append({
                        "W1": z[f"m{k}_W1"].astype(np.float32),
                        "b1": z[f"m{k}_b1"].astype(np.float32),
                        "W2": z[f"m{k}_W2"].astype(np.float32),
                        "b2": z[f"m{k}_b2"].astype(np.float32),
                        "W3": z[f"m{k}_W3"].astype(np.float32),
                        "b3": z[f"m{k}_b3"].astype(np.float32),
                    })
                _NATIONAL_MODEL = {"mu": mu, "sd": sd, "models": models}
        except Exception:  # noqa: BLE001
            logger.exception("Motor 7: falha ao carregar modelo nacional Esri %s", _MODEL_PATH)
            _NATIONAL_MODEL = None
        _NATIONAL_MODEL_LOADED = True
        return _NATIONAL_MODEL


def predict_national_esri(features: np.ndarray, *, worldcover_weight: float = 1.0) -> np.ndarray | None:
    """Roda inferência do ensemble MLP nacional Esri + Dossel + WorldCover em mini-batches (baixo pico de RAM)."""
    bundle = _load_national_esri_model()
    if bundle is None or features.shape[1] != len(bundle["mu"]):
        return None
    n = len(features)
    mu, sd = bundle["mu"], bundle["sd"]
    models = bundle["models"]
    # Em imóveis muito extensos (> 200k px = > 2.000 ha), usa os 3 primeiros membros do ensemble para ficar < 0,4 s
    active_models = models[:3] if n > 200_000 and len(models) > 3 else models
    inv_m = np.float32(1.0 / float(len(active_models)))
    out = np.zeros((n, len(V7_CLASSES)), dtype=np.float32)

    for start in range(0, n, _INFER_BATCH):
        end = min(start + _INFER_BATCH, n)
        xs = features[start:end] - mu
        xs /= sd
        # O WorldCover de 2021 orienta o modelo. Atenuar seus canais permite que a foto mostre mudanças de uso.
        if xs.shape[1] == 35 + 2 * len(WC_CODES):
            xs[:, 35:] *= worldcover_weight
        np.clip(xs, -4.5, 4.5, out=xs)
        acc = out[start:end]
        for m in active_models:
            a1 = np.maximum(xs @ m["W1"] + m["b1"], 0.0)
            a2 = np.maximum(a1 @ m["W2"] + m["b2"], 0.0)
            logits = a2 @ m["W3"] + m["b3"]
            logits -= logits.max(axis=1, keepdims=True)
            ex = np.exp(logits)
            acc += ex / np.maximum(ex.sum(axis=1, keepdims=True), 1e-9)
        acc *= inv_m
    return out


def clear_tile_cache() -> None:
    """Limpa o cache em memória de tiles Esri do Motor 7."""
    with _TILE_LOCK:
        _TILE_CACHE.clear()


# --------------------------------------------------------------------------- 1. Mosaico Esri World Imagery

def _lonlat_to_tile_xy(lon: float, lat: float, zoom: int) -> tuple[float, float]:
    lat_c = max(-85.05112878, min(85.05112878, float(lat)))
    n = float(1 << zoom)
    x = (lon + 180.0) / 360.0 * n
    rad = math.radians(lat_c)
    y = (1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * n
    return x, y


def _tile_xy_to_mercator(tx: float, ty: float, zoom: int) -> tuple[float, float]:
    half_world = math.pi * 6_378_137.0
    n = float(1 << zoom)
    mx = (tx / n) * (2.0 * half_world) - half_world
    my = half_world - (ty / n) * (2.0 * half_world)
    return mx, my


def pick_zoom(west: float, south: float, east: float, north: float, *, max_tiles: int = MAX_TILES) -> int:
    """Escolhe o maior zoom (17 → 14) que cobre o retângulo em até `max_tiles` tiles."""
    for z in (17, 16, 15, 14):
        x0, y0 = _lonlat_to_tile_xy(west, north, z)
        x1, y1 = _lonlat_to_tile_xy(east, south, z)
        nx = int(math.floor(x1)) - int(math.floor(x0)) + 1
        ny = int(math.floor(y1)) - int(math.floor(y0)) + 1
        if nx * ny <= max_tiles:
            return z
    return 14


def _download_tile(client: httpx.Client, z: int, x: int, y: int, *, attempts: int = 3) -> bytes | None:
    key = (z, x, y)
    use_cache = isinstance(client, httpx.Client)
    if use_cache:
        with _TILE_LOCK:
            hit = _TILE_CACHE.get(key)
            if hit is not None:
                _TILE_CACHE.move_to_end(key)
                return hit
    url = ESRI_TILE_URL.format(z=z, x=x, y=y)
    for attempt in range(attempts):
        try:
            r = client.get(url)
            if r.status_code == 200 and r.content:
                if use_cache:
                    with _TILE_LOCK:
                        _TILE_CACHE[key] = r.content
                        _TILE_CACHE.move_to_end(key)
                        while len(_TILE_CACHE) > TILE_CACHE_MAX:
                            _TILE_CACHE.popitem(last=False)
                return r.content
        except Exception:  # noqa: BLE001
            pass
        if attempt + 1 < attempts:
            time.sleep(0.2 * (attempt + 1))
    return None


def fetch_esri_mosaic(
    west: float,
    south: float,
    east: float,
    north: float,
    *,
    margin_m: float = 120.0,
    max_tiles: int = MAX_TILES,
    max_side: int | None = None,
    client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Baixa e monta o mosaico RGB da Esri World Imagery sobre `[west, south, east, north]` + margem em ~0,5–2 s."""
    t0 = time.monotonic()
    lat_mid = (north + south) / 2.0
    cos_lat = max(math.cos(math.radians(lat_mid)), 0.2)
    pad_y = margin_m / 111_320.0
    pad_x = pad_y / cos_lat
    bw, bs, be, bn = west - pad_x, south - pad_y, east + pad_x, north + pad_y

    z = pick_zoom(bw, bs, be, bn, max_tiles=max_tiles)
    fx0, fy0 = _lonlat_to_tile_xy(bw, bn, z)
    fx1, fy1 = _lonlat_to_tile_xy(be, bs, z)
    tx0, tx1 = int(math.floor(fx0)), int(math.floor(fx1))
    ty0, ty1 = int(math.floor(fy0)), int(math.floor(fy1))
    nx, ny = tx1 - tx0 + 1, ty1 - ty0 + 1
    if nx * ny > max_tiles:
        raise ValueError("O perímetro excede o limite de imagens Esri para esta análise.")
    coords = [(tx, ty) for ty in range(ty0, ty1 + 1) for tx in range(tx0, tx1 + 1)]

    own = client is None
    http = client or httpx.Client(
        timeout=httpx.Timeout(12.0, connect=6.0),
        headers={"User-Agent": "SiSFarm-SiSGeo"},
        limits=httpx.Limits(max_connections=TILE_WORKERS, max_keepalive_connections=TILE_WORKERS),
    )
    canvas = Image.new("RGB", (nx * 256, ny * 256), (120, 120, 110))

    def paste(coord: tuple[int, int], blob: bytes | None) -> bool:
        if blob is None:
            return False
        try:
            with Image.open(io.BytesIO(blob)) as opened:
                tile_im = opened.convert("RGB")
            if tile_im.size != (256, 256):
                tile_im = tile_im.resize((256, 256), Image.BILINEAR)
            canvas.paste(tile_im, ((coord[0] - tx0) * 256, (coord[1] - ty0) * 256))
            return True
        except Exception:  # noqa: BLE001
            with _TILE_LOCK:  # imagem corrompida não fica guardada para a próxima tentativa
                _TILE_CACHE.pop((z, coord[0], coord[1]), None)
            return False

    def download(batch: list[tuple[int, int]]) -> list[tuple[int, int]]:
        """Baixa e cola as imagens. Devolve as que continuam faltando."""
        with ThreadPoolExecutor(max_workers=min(TILE_WORKERS, max(1, len(batch)))) as pool:
            raws = list(pool.map(lambda c: _download_tile(http, z, c[0], c[1]), batch))
        return [c for c, blob in zip(batch, raws) if not paste(c, blob)]

    try:
        pending = download(coords)
        retried = len(pending)
        if pending:
            # Segunda rodada só para as partes que falharam: uma oscilação da rede não reduz a foto analisada.
            time.sleep(0.5)
            pending = download(pending)
    finally:
        if own:
            http.close()

    if pending:
        from app.services import area_check as ac

        # Um trecho sem foto seria classificado como se fosse terreno. Recusa e deixa a fila tentar de novo.
        raise ac._EngineComputeError(
            f"A imagem de satélite veio incompleta ({len(pending)} de {len(coords)} partes, zoom {z})."
        )

    # Recorta exatamente na caixa com margem para economizar pixels fora da fazenda
    px0 = max(0, int(math.floor((fx0 - tx0) * 256)))
    py0 = max(0, int(math.floor((fy0 - ty0) * 256)))
    px1 = min(nx * 256, int(math.ceil((fx1 - tx0) * 256)))
    py1 = min(ny * 256, int(math.ceil((fy1 - ty0) * 256)))
    if px1 - px0 < 16 or py1 - py0 < 16:
        px0, py0, px1, py1 = 0, 0, nx * 256, ny * 256

    cropped = canvas.crop((px0, py0, px1, py1))
    cw, ch = cropped.size
    scale = min(1.0, max_side / max(cw, ch, 1)) if max_side is not None else 1.0
    if scale < 1.0:
        cropped = cropped.resize((max(32, int(round(cw * scale))), max(32, int(round(ch * scale)))), Image.BILINEAR)

    del canvas
    mx0, my0 = _tile_xy_to_mercator(tx0 + px0 / 256.0, ty0 + py0 / 256.0, z)
    mx1, my1 = _tile_xy_to_mercator(tx0 + px1 / 256.0, ty0 + py1 / 256.0, z)
    rgb = np.asarray(cropped, dtype=np.uint8).copy()
    del cropped
    mpp = (mx1 - mx0) / max(rgb.shape[1], 1) * cos_lat  # metros reais no solo por pixel

    return {
        "rgb": rgb,
        "zoom": z,
        "tiles": len(coords),
        "missing_tiles": 0,  # mosaico incompleto é recusado acima
        "retried_tiles": retried,
        "mx0": mx0,
        "my0": my0,
        "mx1": mx1,
        "my1": my1,
        "mpp": mpp,
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


_ORIG_FETCH_ESRI = fetch_esri_mosaic


def fetch_worldcover_10m(
    west: float,
    south: float,
    east: float,
    north: float,
    left: float,
    top: float,
    fstep: float,
    fw: int,
    fh: int,
) -> np.ndarray | None:
    """Lê o ESA WorldCover 10 m aberto (S3 público, sem GEE) e projeta na grade `(fh, fw)` em ~0,5 s."""
    try:
        cover, wc_w, wc_h, wc_left, wc_top, wc_step = aa._cached_read(west, south, east, north, aa._read_window)
    except Exception:  # noqa: BLE001
        logger.debug("Motor 7: ESA WorldCover 10 m indisponível; seguindo sem WorldCover")
        return None
    wc_arr = np.frombuffer(bytes(cover), dtype=np.uint8).reshape(wc_h, wc_w)
    lons = left + (np.arange(fw, dtype=np.float64) + 0.5) * fstep
    lats = top - (np.arange(fh, dtype=np.float64) + 0.5) * fstep
    cols = np.clip(np.floor((lons - wc_left) / wc_step).astype(np.int64), 0, wc_w - 1)
    rows = np.clip(np.floor((wc_top - lats) / wc_step).astype(np.int64), 0, wc_h - 1)
    return wc_arr[np.ix_(rows, cols)]


_ORIG_FETCH_WC = fetch_worldcover_10m


# --------------------------------------------------------------------------- 2. Extração Multi-Escala O(N) em NumPy Puro

def _box_mean(arr: np.ndarray, radius: int) -> np.ndarray:
    """Média em janela `(2*radius + 1)²` usando Integral Image (`O(N)` independente do raio)."""
    if radius <= 0:
        return arr.astype(np.float32, copy=False)
    h, w = arr.shape
    size = 2 * radius + 1
    # Para imagens médias/grandes, float64 só no cumsum evita perda de precisão acumulativa mantendo baixo custo
    padded = np.pad(arr.astype(np.float32, copy=False), radius, mode="edge")
    integ = np.zeros((h + size, w + size), dtype=np.float64)
    np.cumsum(padded, axis=0, dtype=np.float64, out=integ[1:, 1:])
    np.cumsum(integ[1:, 1:], axis=1, dtype=np.float64, out=integ[1:, 1:])
    s = integ[size:, size:] - integ[:-size, size:] - integ[size:, :-size] + integ[:-size, :-size]
    return (s * (1.0 / float(size * size))).astype(np.float32)


def _box_mean_3x3(arr: np.ndarray) -> np.ndarray:
    """Média 3×3 direta em float32 (10× mais rápida que Integral Image para raio 1)."""
    p = np.pad(arr, 1, mode="edge")
    return (
        p[:-2, :-2] + p[:-2, 1:-1] + p[:-2, 2:]
        + p[1:-1, :-2] + p[1:-1, 1:-1] + p[1:-1, 2:]
        + p[2:, :-2] + p[2:, 1:-1] + p[2:, 2:]
    ) * np.float32(1.0 / 9.0)


def _box_std(arr: np.ndarray, radius: int, mean: np.ndarray | None = None) -> np.ndarray:
    m1 = _box_mean(arr, radius) if mean is None else mean
    m2 = _box_mean(arr * arr, radius)
    return np.sqrt(np.maximum(m2 - m1 * m1, 0.0)).astype(np.float32)


def compute_hi_feature_maps(
    rgb_u8: np.ndarray,
    mpp: float,
    idx_2d: tuple[np.ndarray, np.ndarray] | None = None,
) -> list[np.ndarray]:
    """Calcula os 21 mapas de atributos visuais de alta resolução sobre um recorte RGB da Esri.

    Quando `idx_2d` é passado (inferência na grade 10 m), cada canal de alta resolução é amostrado imediatamente
    e liberado da RAM antes do próximo cálculo — derrubando o pico de memória em ~10× (cabe folgado no Render 512 MB).
    """
    def mean_at(plane: np.ndarray, radius: int) -> np.ndarray:
        if idx_2d is None:
            return _box_mean(plane, radius)
        # Média de caixa separável do OpenCV (soma em precisão dupla, borda repetida), lida só nos pontos da grade.
        # Em zoom 17 a foto tem dezenas de milhões de pixels: é o que mantém a melhor definição dentro do tempo.
        side = 2 * radius + 1
        return cv2.blur(np.ascontiguousarray(plane, dtype=np.float32), (side, side), borderType=cv2.BORDER_REPLICATE)[idx_2d]

    def std_at(plane: np.ndarray, radius: int, mean: np.ndarray | None = None) -> np.ndarray:
        first = mean_at(plane, radius) if mean is None else mean
        return np.sqrt(np.maximum(mean_at(plane * plane, radius) - first * first, 0.0))

    mpp = max(float(mpp), 0.5)
    r3 = max(1, int(round(1.5 / mpp)))
    r9 = max(2, int(round(4.5 / mpp)))
    r21 = max(4, int(round(10.5 / mpp)))
    r10 = max(1, int(round(4.0 / mpp)))

    r = rgb_u8[:, :, 0].astype(np.float32) * np.float32(1.0 / 255.0)
    g = rgb_u8[:, :, 1].astype(np.float32) * np.float32(1.0 / 255.0)
    b = rgb_u8[:, :, 2].astype(np.float32) * np.float32(1.0 / 255.0)

    # 1) Cor perceptual + índices espectrais (amostra e descarta imediatamente cada plano intermediário!)
    lum = (np.float32(0.299) * r + np.float32(0.587) * g + np.float32(0.114) * b)
    exg = (np.float32(2.0) * g - r - b)

    out_a_rg = mean_at(r - g, r10)
    out_b_yb = mean_at(np.float32(0.5) * (r + g) - b, r10)
    cmax = np.maximum(np.maximum(r, g), b)
    cmin = np.minimum(np.minimum(r, g), b)
    sat = (cmax - cmin) / np.maximum(cmax, np.float32(1e-4))
    del cmax, cmin
    out_sat = mean_at(sat, r10)

    bright_px = ((lum > np.float32(0.72)) & (sat < np.float32(0.16))).astype(np.float32)
    del sat
    out_bright = mean_at(bright_px, r9)
    del bright_px

    out_vari = mean_at(np.clip((g - r) / np.maximum(g + r - b + np.float32(0.08), np.float32(0.05)), -1.5, 1.5), r10)
    out_gli = mean_at(np.clip(exg / np.maximum(np.float32(2.0) * g + r + b + np.float32(0.05), np.float32(0.05)), -1.0, 1.0), r10)
    out_red = mean_at(np.clip((r - g) / np.maximum(r + g + np.float32(0.05), np.float32(0.05)), -1.0, 1.0), r10)
    out_water = mean_at(np.clip((b - r) / np.maximum(b + r + np.float32(0.05), np.float32(0.05)), -1.0, 1.0), r10)
    del r, g, b
    out_dark_green = mean_at(exg * (np.float32(1.0) - lum), r10)

    # 2) Rugosidade multi-escala (3 m, 9 m, 21 m) + micro-sombras de copa
    out_lum = mean_at(lum, r10)
    out_std_3 = std_at(lum, r3)
    out_std_9 = std_at(lum, r9, mean=out_lum if r9 == r10 else None)

    lum_m21 = cv2.blur(lum, (2 * r21 + 1, 2 * r21 + 1), borderType=cv2.BORDER_REPLICATE)
    out_std_21 = std_at(lum, r21, mean=lum_m21[idx_2d] if idx_2d is not None else lum_m21)
    shadow_px = (lum < (lum_m21 - np.float32(0.065))).astype(np.float32)
    del lum_m21
    out_shadow = mean_at(shadow_px, r9)
    del shadow_px

    # 3) Gradiente + Structure Tensor direcional na luminância
    lum_pad = np.pad(lum, 1, mode="edge")
    del lum
    gx = (lum_pad[1:-1, 2:] - lum_pad[1:-1, :-2]) * np.float32(0.5)
    gy = (lum_pad[2:, 1:-1] - lum_pad[:-2, 1:-1]) * np.float32(0.5)
    del lum_pad

    out_grad = mean_at(np.hypot(gx, gy), r9)

    jxx_9 = mean_at(gx * gx, r9)
    jyy_9 = mean_at(gy * gy, r9)
    jxy_9 = mean_at(gx * gy, r9)
    out_coh_9 = np.hypot(jxx_9 - jyy_9, np.float32(2.0) * jxy_9) / (jxx_9 + jyy_9 + np.float32(1e-5))
    del jxx_9, jyy_9, jxy_9

    jxx_21 = mean_at(gx * gx, r21)
    jyy_21 = mean_at(gy * gy, r21)
    jxy_21 = mean_at(gx * gy, r21)
    del gx, gy
    out_coh_21 = np.hypot(jxx_21 - jyy_21, np.float32(2.0) * jxy_21) / (jxx_21 + jyy_21 + np.float32(1e-5))
    del jxx_21, jyy_21, jxy_21
    out_row = out_coh_21 * out_grad

    # 4) ExG média, rugosidade e coerência direcional (fileiras vegetadas de café/citros)
    out_exg = mean_at(exg, r10)
    out_exg_std_9 = std_at(exg, r9, mean=out_exg if r9 == r10 else None)

    exg_pad = np.pad(exg, 1, mode="edge")
    del exg
    egx = (exg_pad[1:-1, 2:] - exg_pad[1:-1, :-2]) * np.float32(0.5)
    egy = (exg_pad[2:, 1:-1] - exg_pad[:-2, 1:-1]) * np.float32(0.5)
    del exg_pad
    ejxx = mean_at(egx * egx, r21)
    ejyy = mean_at(egy * egy, r21)
    ejxy = mean_at(egx * egy, r21)
    del egx, egy
    out_coh_exg_21 = np.hypot(ejxx - ejyy, np.float32(2.0) * ejxy) / (ejxx + ejyy + np.float32(1e-5))
    del ejxx, ejyy, ejxy

    return [
        out_lum,        # 0: lum
        out_a_rg,       # 1: a_rg
        out_b_yb,       # 2: b_yb
        out_sat,        # 3: sat
        out_exg,        # 4: exg
        out_vari,       # 5: vari
        out_gli,        # 6: gli
        out_red,        # 7: red_soil
        out_water,      # 8: water_idx
        out_dark_green, # 9: dark_green
        out_std_3,      # 10: std_3
        out_std_9,      # 11: std_9
        out_std_21,     # 12: std_21
        out_exg_std_9,  # 13: exg_std_9
        out_shadow,     # 14: shadow_frac
        out_bright,     # 15: bright_frac
        out_grad,       # 16: grad_mean
        out_coh_9,      # 17: coh_9
        out_coh_21,     # 18: coh_21
        out_row,        # 19: row_strength
        out_coh_exg_21, # 20: coh_exg_21
    ]


def _native_features(rgb: np.ndarray, mpp: float, cy: np.ndarray, cx: np.ndarray) -> list[np.ndarray]:
    """Amostra os atributos em faixas com sobreposição para preservar a textura nas emendas."""
    planes = [np.empty((len(cy), len(cx)), dtype=np.float32) for _ in range(21)]
    # A sombra compara a luminância com a média de 21 m e depois agrega em 9 m.
    halo = max(4, round(10.5 / max(mpp, 0.5))) + max(2, round(4.5 / max(mpp, 0.5))) + 1
    strip_height = max(1, min(192, 500_000 // rgb.shape[1]))
    for start in range(0, rgb.shape[0], strip_height):
        stop = min(start + strip_height, rgb.shape[0])
        first, last = cy.searchsorted([start, stop])
        if first == last:
            continue
        origin = max(0, start - halo)
        strip = rgb[origin:stop + halo]
        indices = np.ix_(cy[first:last] - origin, cx)
        for plane, values in zip(planes, compute_hi_feature_maps(strip, mpp, indices)):
            plane[first:last] = values
    return planes


def _row_periodicity(rgb: np.ndarray, mpp: float, cy: np.ndarray, cx: np.ndarray) -> np.ndarray:
    """Energia de fileiras com a mesma orientação e espaçamento em nove janelas vizinhas."""
    size, stride = 32, 16
    freq = np.fft.fftfreq(size)
    radial = np.hypot(freq[:, None], freq[None, :])
    band = (radial >= max(mpp / 12, 3 / size)) & (radial <= min(0.49, mpp / 2.5))
    if not band.any():
        return np.zeros((len(cy), len(cx)), dtype=np.float32)
    window = np.outer(np.hanning(size), np.hanning(size)).astype(np.float32)
    # O peso radial reduz a influência de variações lentas de iluminação.
    weights = np.square(radial).astype(np.float32)
    centers = np.arange(0, rgb.shape[0] + 1, stride)
    scores = np.empty((len(centers), rgb.shape[1] // stride + 1), dtype=np.float32)
    previous = None
    current = None
    for i, center in enumerate(centers):
        rows = np.clip(center + np.arange(-stride, stride), 0, rgb.shape[0] - 1)
        strip = rgb[rows]
        lum = 0.299 * strip[:, :, 0].astype(np.float32) + np.float32(0.587) * strip[:, :, 1] + np.float32(0.114) * strip[:, :, 2]
        padded = np.pad(lum.astype(np.float32), ((0, 0), (stride, stride)), mode="edge")
        patches = np.lib.stride_tricks.sliding_window_view(padded, (size, size))[0, ::stride]
        transform = np.fft.fft2((patches - patches.mean(axis=(1, 2), keepdims=True)) * window)
        energy = np.abs(transform) ** 2 * weights
        spectrum = (energy[:, band] / np.maximum(energy.sum(axis=(1, 2)), 1)[:, None]).astype(np.float32)
        padded_spectrum = np.pad(spectrum, ((1, 1), (0, 0)), mode="edge")
        following = (padded_spectrum[:-2] + spectrum + padded_spectrum[2:]) / 3
        if current is None:
            previous = current = following
        else:
            scores[i - 1] = ((previous + current + following) / 3).max(axis=1)
            previous, current = current, following
    scores[-1] = ((previous + current + current) / 3).max(axis=1)
    ys = np.rint((cy + 0.5) / stride).astype(int).clip(0, scores.shape[0] - 1)
    xs = np.rint((cx + 0.5) / stride).astype(int).clip(0, scores.shape[1] - 1)
    return scores[np.ix_(ys, xs)]


def extract_esri_features_10m(
    mosaic: dict[str, Any],
    left: float,
    top: float,
    fstep: float,
    fw: int,
    fh: int,
    canopy: dict[str, Any] | None = None,
    worldcover: np.ndarray | None = None,
) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """Extrai 35 (ou 51 com ESA WorldCover 10 m) atributos visuais de alta resolução + dossel na grade 10 m `(fh, fw)`."""
    # Calcula a grade de amostragem 10 m ANTES para rodar `compute_hi_feature_maps` em modo streaming de baixa memória!
    # Use a margem de 120 m já disponível, sem alterar o zoom nem o perímetro.
    # Projete também os centros externos antes do arredondamento para pixels.
    step_m = fstep * 111_320
    latitude = math.radians(top - fh * fstep / 2)
    ry = max(1, round(80 / step_m))
    rx = max(1, round(80 / (step_m * max(0.2, math.cos(latitude)))))
    lons = left + (np.arange(-rx, fw + rx, dtype=np.float64) + 0.5) * fstep
    lats = top - (np.arange(-ry, fh + ry, dtype=np.float64) + 0.5) * fstep
    mx, _ = at.lonlat_to_web_mercator(lons, np.zeros_like(lons))
    _, my = at.lonlat_to_web_mercator(np.zeros_like(lats), lats)
    h_hi, w_hi = mosaic["rgb"].shape[:2]
    cx = np.clip(np.floor((mx - mosaic["mx0"]) / max(mosaic["mx1"] - mosaic["mx0"], 1e-6) * w_hi).astype(np.int64), 0, w_hi - 1)
    cy = np.clip(np.floor((mosaic["my0"] - my) / max(mosaic["my0"] - mosaic["my1"], 1e-6) * h_hi).astype(np.int64), 0, h_hi - 1)
    context = area_irrigated_fields.field_context(mosaic["rgb"], mosaic["mpp"], cy, cx, ry, rx)
    cx, cy = cx[rx:-rx], cy[ry:-ry]
    lons, lats = lons[rx:-rx], lats[ry:-ry]
    g10 = _native_features(mosaic["rgb"], mosaic["mpp"], cy, cx)
    periodic = _row_periodicity(mosaic["rgb"], mosaic["mpp"], cy, cx)
    # Contexto espacial 30 m e 50 m diretamente na grade 10 m (custo ~0,01 s)
    lum_30 = _box_mean(g10[0], 1)
    exg_50 = _box_mean(g10[4], 2)
    std9_50 = _box_mean(g10[11], 2)
    shadow_50 = _box_mean(g10[14], 2)
    coh21_30 = _box_mean(g10[18], 1)
    g10.extend([lum_30, exg_50, std9_50, shadow_50, coh21_30])  # índices 21..25

    # 5) Integra Altura de Dossel 10 m (quando disponível)
    chm_avail = bool(canopy and canopy.get("available"))
    if chm_avail:
        cm = np.nan_to_num(canopy["mean"], nan=0.0).astype(np.float32)
        cp = np.nan_to_num(canopy["p95"], nan=0.0).astype(np.float32)
        chm_dense_2 = _box_mean((cp >= 2.0).astype(np.float32), 1)
        chm_dense_5 = _box_mean((cp >= 5.0).astype(np.float32), 1)
        chm_mean_30 = _box_mean(cm, 1)
        chm_spread = ((cp - cm) / (cp + 1.0)).astype(np.float32)
        chm_fill = (cm / (cp + 0.5)).astype(np.float32)
        # Abertura morfológica 3×3 para diferenciar mata contínua de árvores isoladas em pasto arborizado
        woody = (cm >= 2.0) & (cp >= 3.0)
        pe = np.pad(woody, 1, mode="edge")
        er = (
            pe[:-2, :-2] & pe[:-2, 1:-1] & pe[:-2, 2:]
            & pe[1:-1, :-2] & pe[1:-1, 1:-1] & pe[1:-1, 2:]
            & pe[2:, :-2] & pe[2:, 1:-1] & pe[2:, 2:]
        )
        pd = np.pad(er, 1, mode="constant", constant_values=False)
        cont_woody = (
            pd[:-2, :-2] | pd[:-2, 1:-1] | pd[:-2, 2:]
            | pd[1:-1, :-2] | pd[1:-1, 1:-1] | pd[1:-1, 2:]
            | pd[2:, :-2] | pd[2:, 1:-1] | pd[2:, 2:]
        ).astype(np.float32)
    else:
        cm = np.zeros((fh, fw), dtype=np.float32)
        cp = np.zeros((fh, fw), dtype=np.float32)
        chm_dense_2 = np.zeros((fh, fw), dtype=np.float32)
        chm_dense_5 = np.zeros((fh, fw), dtype=np.float32)
        chm_mean_30 = np.zeros((fh, fw), dtype=np.float32)
        chm_spread = np.zeros((fh, fw), dtype=np.float32)
        chm_fill = np.zeros((fh, fw), dtype=np.float32)
        cont_woody = np.zeros((fh, fw), dtype=np.float32)

    # Coordenadas normalizadas (prior geográfico suave para biomas: Caatinga, Cerrado, Mata Atlântica, Amazônia)
    lat_grid = np.broadcast_to(((lats + 15.0) / 15.0).astype(np.float32)[:, None], (fh, fw))
    lon_grid = np.broadcast_to(((lons + 50.0) / 15.0).astype(np.float32)[None, :], (fh, fw))

    g10.extend([
        np.log1p(np.maximum(cm, 0.0)),          # 26: log_chm_mean
        np.log1p(np.maximum(cp, 0.0)),          # 27: log_chm_p95
        np.log1p(np.maximum(chm_mean_30, 0.0)), # 28: log_chm_mean_30
        chm_dense_2,                            # 29: chm_dense_2 (Caatinga/Cerrado!)
        chm_dense_5,                            # 30: chm_dense_5 (Floresta/Eucalipto!)
        chm_spread,                             # 31: chm_spread
        chm_fill,                               # 32: chm_fill
        lat_grid,                               # 33: lat_norm
        lon_grid,                               # 34: lon_norm
    ])
    wc_avail = worldcover is not None and worldcover.shape == (fh, fw)
    n_px = fh * fw
    n_cols = 35 + (len(WC_CODES) * 2 if wc_avail else 0)
    features = np.empty((n_px, n_cols), dtype=np.float32)

    # Copia os canais auxiliares (usados no SLIC e nas regras físicas) antes de descartar `g10`
    aux = {
        "lum": g10[0].ravel(),
        "a_rg": g10[1].ravel(),
        "b_yb": g10[2].ravel(),
        "sat": g10[3].ravel(),
        "exg": g10[4].ravel(),
        "water_idx": g10[8].ravel(),
        "std_9": g10[11].ravel(),
        "shadow_frac": g10[14].ravel(),
        "bright_frac": g10[15].ravel(),
        "grad_mean": g10[16].ravel(),
        "coh_21": g10[18].ravel(),
        "row_strength": g10[19].ravel(),
        "coh_exg_21": g10[20].ravel(),
        "chm_mean": cm.ravel(),
        "chm_p95": cp.ravel(),
        "chm_dense_3": chm_dense_2.ravel(),
        "chm_dense_5": chm_dense_5.ravel(),
        "cont_woody": cont_woody.ravel(),
        "chm_avail": np.full(n_px, chm_avail, dtype=bool),
        "row_periodicity": periodic.ravel(),
        "wc_shrub": (worldcover == 20).ravel() if wc_avail else np.zeros(n_px, dtype=bool),
        "wc_avail": np.full(n_px, wc_avail, dtype=bool),
        "wc_crop": (worldcover == 40).ravel() if wc_avail else np.zeros(n_px, dtype=bool),
    }

    aux["field_context"] = np.stack(context)
    aux["field_rgb"] = area_irrigated_fields.field_image(mosaic["rgb"], cx, cy)

    # Preenche `features` coluna a coluna descartando cada plano imediatamente (elimina pico duplo do np.stack)
    for col_i, plane in enumerate(g10):
        features[:, col_i] = plane.ravel()
    del g10
    if wc_avail:
        col = 35
        for code in WC_CODES:
            oh = (worldcover == code).astype(np.float32)
            features[:, col] = oh.ravel()
            features[:, col + len(WC_CODES)] = _box_mean_3x3(oh).ravel()
            del oh
            col += 1
    return features, aux


# --------------------------------------------------------------------------- 3. Superpixels SLIC Vetorizados (NumPy Puro)

def segment_superpixels_slic(
    aux: dict[str, np.ndarray],
    fh: int,
    fw: int,
    *,
    step_px: int = 8,
    compactness: float = 0.25,
    iterations: int = 4,
) -> np.ndarray:
    """SLIC vetorizado ultrarrápido sobre cor + textura + dossel na grade 10 m (`step_px=8` => ~0,64 ha por região).

    Cada superpixel respeita as cercas, estradas e bordas reais da imagem Esri, eliminando ruído pixel a pixel.
    """
    n_px = fh * fw
    if fh < 6 or fw < 6:
        return np.zeros(n_px, dtype=np.int32)

    s = max(4, min(int(step_px), min(fh, fw) // 2))
    # Vetor de aparência de 5 canais normalizados para alinhar bordas de cor, textura e dossel
    feat = np.stack([
        aux["lum"] * 2.2,
        aux["a_rg"] * 3.2,
        aux["b_yb"] * 2.2,
        np.clip(aux["std_9"] * 12.0, 0.0, 2.5),
        np.clip(aux["chm_mean"] / 6.0, 0.0, 2.5),
    ], axis=-1).reshape(fh, fw, 5).astype(np.float32)

    ys_c = np.arange(s // 2, fh, s)
    xs_c = np.arange(s // 2, fw, s)
    ny_c, nx_c = len(ys_c), len(xs_c)
    gy_c, gx_c = np.meshgrid(ys_c, xs_c, indexing="ij")
    cy = gy_c.ravel().astype(np.float32)
    cx = gx_c.ravel().astype(np.float32)
    k = ny_c * nx_c
    cf = feat[cy.astype(np.int32), cx.astype(np.int32)].copy()  # (k, 5)

    yy, xx = np.indices((fh, fw), dtype=np.int32)
    yy_f = yy.astype(np.float32)
    xx_f = xx.astype(np.float32)
    # Célula base (gy, gx) de cada pixel — em SLIC cada pixel só compete contra os 9 centros vizinhos 3×3!
    base_gy = np.clip(yy // s, 0, ny_c - 1)
    base_gx = np.clip(xx // s, 0, nx_c - 1)
    sp_weight = float((compactness / float(s)) ** 2)
    feat_flat = feat.reshape(n_px, 5)
    yy_flat = yy_f.ravel()
    xx_flat = xx_f.ravel()

    labels = np.zeros((fh, fw), dtype=np.int32)
    f0, f1, f2, f3, f4 = feat[:, :, 0], feat[:, :, 1], feat[:, :, 2], feat[:, :, 3], feat[:, :, 4]
    for _ in range(iterations):
        best_dist = np.full((fh, fw), np.inf, dtype=np.float32)
        for dy in (-1, 0, 1):
            ngy = np.clip(base_gy + dy, 0, ny_c - 1)
            for dx in (-1, 0, 1):
                ngx = np.clip(base_gx + dx, 0, nx_c - 1)
                cid = ngy * nx_c + ngx
                # Acumula canal a canal sem alocar buffer 3D (fh, fw, 5) — 5× menos pico de RAM
                dist = (f0 - cf[cid, 0]) ** 2
                dist += (f1 - cf[cid, 1]) ** 2
                dist += (f2 - cf[cid, 2]) ** 2
                dist += (f3 - cf[cid, 3]) ** 2
                dist += (f4 - cf[cid, 4]) ** 2
                dist += np.float32(sp_weight) * ((yy_f - cy[cid]) ** 2 + (xx_f - cx[cid]) ** 2)
                better = dist < best_dist
                best_dist = np.where(better, dist, best_dist)
                labels = np.where(better, cid, labels)

        flat_lbl = labels.ravel()
        counts = np.bincount(flat_lbl, minlength=k).astype(np.float32)
        non_empty = counts > 0
        if not np.any(non_empty):
            break
        inv_c = 1.0 / counts[non_empty]
        cy[non_empty] = np.bincount(flat_lbl, weights=yy_flat, minlength=k)[non_empty] * inv_c
        cx[non_empty] = np.bincount(flat_lbl, weights=xx_flat, minlength=k)[non_empty] * inv_c
        for ch in range(5):
            cf[non_empty, ch] = np.bincount(flat_lbl, weights=feat_flat[:, ch], minlength=k)[non_empty] * inv_c

    return labels.ravel()


# --------------------------------------------------------------------------- 4. Auto-calibração Local + Física Esri/CHM

def _fit_local_ridge_prototypes(
    x_std: np.ndarray,
    seed_masks: dict[int, np.ndarray],
    *,
    max_per_class: int = 900,
    reg_lambda: float = 12.0,
) -> tuple[np.ndarray, list[int]]:
    """Treina em < 0,15 s um ensemble local (Ridge regularizado + Protótipos Cosseno) nas sementes limpas da cena."""
    rng = np.random.default_rng(7)
    active = [cls_id for cls_id, mask in sorted(seed_masks.items()) if int(np.sum(mask)) >= 12]
    if len(active) < 2:
        return np.zeros((len(x_std), len(V7_CLASSES)), dtype=np.float32), active

    xs_list, ys_list = [], []
    for local_i, cls_id in enumerate(active):
        idxs = np.nonzero(seed_masks[cls_id])[0]
        if len(idxs) > max_per_class:
            idxs = rng.choice(idxs, max_per_class, replace=False)
        xs_list.append(x_std[idxs])
        ys_list.append(np.full(len(idxs), local_i, dtype=np.int32))

    x_tr = np.vstack(xs_list).astype(np.float64)
    y_tr = np.concatenate(ys_list)
    n_tr, d = x_tr.shape
    c = len(active)

    # Pesos balanceados por classe para classes menores (água, lavoura perene, mata) não serem esmagadas
    counts = np.bincount(y_tr, minlength=c).astype(np.float64)
    w_sample = (n_tr / (c * np.maximum(counts[y_tr], 1.0)))

    # 1) Regressão Ridge multiclasse com intercepto (solução fechada exata `(X^T W X + λI)^{-1} X^T W Y`)
    xb = np.hstack([x_tr, np.ones((n_tr, 1), dtype=np.float64)])
    y_oh = np.eye(c, dtype=np.float64)[y_tr]
    xw = xb * w_sample[:, None]
    reg = np.eye(d + 1, dtype=np.float64) * reg_lambda
    reg[-1, -1] = 1e-4  # sem penalizar o viés
    try:
        weights = np.linalg.solve(xw.T @ xb + reg, xw.T @ y_oh)
    except np.linalg.LinAlgError:
        weights = np.linalg.lstsq(xw.T @ xb + reg, xw.T @ y_oh, rcond=None)[0]

    w_mat = weights[:-1].astype(np.float32)
    b_vec = weights[-1].astype(np.float32)
    # 2) Protótipos normalizados por cosseno (robusto a caudas longas, em float32)
    protos = np.zeros((c, d), dtype=np.float32)
    for local_i in range(c):
        m = x_tr[y_tr == local_i].mean(axis=0).astype(np.float32)
        protos[local_i] = m / max(float(np.linalg.norm(m)), 1e-6)

    # Inferência em mini-batches de 32k px para manter pico de RAM mínimo no servidor Web
    n_all = len(x_std)
    out = np.zeros((n_all, len(V7_CLASSES)), dtype=np.float32)
    for start in range(0, n_all, _INFER_BATCH):
        end = min(start + _INFER_BATCH, n_all)
        xb_f = x_std[start:end].astype(np.float32, copy=False)
        logits_r = (xb_f @ w_mat + b_vec) * np.float32(3.2)
        logits_r -= logits_r.max(axis=1, keepdims=True)
        pr = np.exp(logits_r)
        pr /= np.maximum(pr.sum(axis=1, keepdims=True), 1e-9)

        xn = xb_f / np.maximum(np.linalg.norm(xb_f, axis=1, keepdims=True), 1e-6)
        logits_c = (xn @ protos.T) * np.float32(4.5)
        logits_c -= logits_c.max(axis=1, keepdims=True)
        pc = np.exp(logits_c)
        pc /= np.maximum(pc.sum(axis=1, keepdims=True), 1e-9)

        p_comb = np.float32(0.65) * pr + np.float32(0.35) * pc
        for local_i, cls_id in enumerate(active):
            out[start:end, cls_id] = p_comb[:, local_i]
    return out, active


def _orchard_grid(aux, shape, cell_m):
    """Detecta copas em grade pela persistência das fileiras a 30 e 70 m.

    Uma borda ou sulco isolado também produz um pico espectral, mas o gradiente
    costuma apontar para uma direção só. Uma grade de copas varia nos dois eixos.
    """
    pattern = (
        (aux["row_periodicity"] > 0.020) & (aux["std_9"] > 0.035)
        & (aux["coh_21"] < 0.50) & (aux["exg"] > 0)
    ).reshape(shape)
    local = _box_mean(pattern, max(1, round(30 / cell_m)))
    context = _box_mean(pattern, max(1, round(70 / cell_m)))
    return ((local > 0.40) & (context > 0.30)).ravel()


def classify_esri_scene(
    features: np.ndarray,
    aux: dict[str, np.ndarray],
    grid: bytes,
    width: int,
    height: int,
    factor: int,
    inside_10m: bytes,
    *,
    worldcover_base: bool = False,
    fields=None,
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    """Classifica cada pixel de 10 m da propriedade combinando auto-calibração Esri, física de Dossel/Fileiras e SLIC."""
    fw, fh = width * factor, height * factor
    n_px = fw * fh
    grid_30 = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    yy_10, xx_10 = np.divmod(np.arange(n_px), fw)
    mb_10 = grid_30[np.minimum(height - 1, yy_10 // factor), np.minimum(width - 1, xx_10 // factor)]
    ins = np.frombuffer(bytes(inside_10m), dtype=np.uint8) > 0

    chm_avail = bool(aux["chm_avail"][0]) if len(aux["chm_avail"]) else False
    chm_m = aux["chm_mean"]
    chm_p = aux["chm_p95"]
    dense2 = aux["chm_dense_3"]
    cont_woody = aux["cont_woody"] > 0.5
    lum = aux["lum"]
    sat = aux["sat"]
    exg = aux["exg"]
    water_idx = aux["water_idx"]
    std9 = aux["std_9"]
    shadow = aux["shadow_frac"]
    bright = aux["bright_frac"]
    coh21 = aux["coh_21"]
    coh_exg = aux.get("coh_exg_21", coh21)
    row_str = aux["row_strength"]

    # Estatísticas da cena inteira (incluindo contexto da vizinhança na mesma foto Esri)
    std_q35 = float(np.percentile(std9, 35))
    std_q55 = float(np.percentile(std9, 55))
    std_q70 = float(np.percentile(std9, 70))

    # 0) Modelo Nacional Pré-Treinado em Esri + Dossel 10 m (independente de erros locais do MapBiomas!)
    p_nat = predict_national_esri(features, worldcover_weight=0.4 if worldcover_base else 1.0)
    has_nat = p_nat is not None

    i_veg = _V7_INDEX["vegetacao"]
    i_pas = _V7_INDEX["pastagem"]
    i_lav = _V7_INDEX["lavoura"]
    i_per = _V7_INDEX["lavoura_perene"]
    i_sil = _V7_INDEX["silvicultura"]
    i_wat = _V7_INDEX["agua"]
    i_bld = _V7_INDEX["construcoes"]

    # 1) Sementes limpas por consenso físico + Modelo Nacional (erros do MapBiomas não contaminam o treino local!)
    seeds: dict[int, np.ndarray] = {}

    mb_nat = np.isin(mb_10, _MB_NATIVE)
    mb_past = mb_10 == 15
    mb_ann = np.isin(mb_10, _MB_ANNUAL)
    mb_per = np.isin(mb_10, _MB_PERENNIAL)
    mb_silv = np.isin(mb_10, _MB_SILV)
    mb_wat = np.isin(mb_10, _MB_WATER)
    mb_urb = np.isin(mb_10, _MB_URBAN)

    # Sinais físicos objetivos da imagem Esri + Dossel
    strong_rows = (coh21 >= 0.42) & (coh_exg >= 0.30) & (row_str >= 0.008) & (exg >= 0.02) & ((~aux["chm_avail"]) | (chm_m <= 6.5))
    vis_water = (lum <= 0.21) & (std9 <= 0.025) & (water_idx >= -0.02) & (exg <= 0.03) & ((~aux["chm_avail"]) | (chm_p <= 1.0))
    vis_roof = (lum >= 0.72) & (sat <= 0.15) & (bright >= 0.20) & ((~aux["chm_avail"]) | (chm_p <= 5.0))
    vis_silv = chm_avail & (chm_m >= 7.0) & (chm_p >= 9.0) & (std9 <= 0.026) & (exg >= 0.10) & (lum <= 0.22)
    vis_caatinga = chm_avail & (chm_p >= 2.0) & (chm_m >= 1.0) & (dense2 >= 0.33) & (std9 >= std_q55) & (coh21 < 0.42) & (~vis_silv)

    if has_nat:
        # Quando há modelo nacional Esri+CHM, só aceitamos semente onde o nacional confirma (≥0,40) OU tem alta certeza própria (≥0,70)
        seed_veg = (mb_nat & (p_nat[:, i_veg] >= 0.35)) | (p_nat[:, i_veg] >= 0.72) | (vis_caatinga & (p_nat[:, i_veg] >= 0.42))
        seed_past = (mb_past & (p_nat[:, i_pas] >= 0.42) & ((~aux["chm_avail"]) | (chm_p <= 1.0)) & (~strong_rows)) | (p_nat[:, i_pas] >= 0.72)
        seed_lav = (mb_ann & (p_nat[:, i_lav] >= 0.38) & ((~aux["chm_avail"]) | (chm_p <= 1.0))) | (p_nat[:, i_lav] >= 0.72)
        seed_per = (mb_per & (p_nat[:, i_per] >= 0.25)) | (p_nat[:, i_per] >= 0.65) | (strong_rows & (p_nat[:, i_per] >= 0.35))
        seed_silv = (mb_silv & (p_nat[:, i_sil] >= 0.30)) | (p_nat[:, i_sil] >= 0.68) | vis_silv
        seed_wat = (mb_wat & (p_nat[:, i_wat] >= 0.30)) | (p_nat[:, i_wat] >= 0.72) | vis_water
        seed_bld = (mb_urb & (p_nat[:, i_bld] >= 0.30)) | (p_nat[:, i_bld] >= 0.72) | vis_roof
    else:
        seed_veg = (
            (mb_nat & ((~aux["chm_avail"]) | (chm_p >= 1.5) | (mb_10 == 12)) & (std9 >= std_q35))
            | (chm_avail & cont_woody & (chm_m >= 2.5) & (chm_p >= 4.0) & (~mb_silv) & (~mb_per) & (coh21 < 0.40) & (std9 >= std_q55))
            | vis_caatinga
        )
        seed_past = mb_past & ((~aux["chm_avail"]) | ((chm_m <= 0.35) & (chm_p <= 1.0))) & (std9 <= std_q55) & (shadow <= 0.14) & (~strong_rows)
        seed_lav = mb_ann & ((~aux["chm_avail"]) | (chm_p <= 1.0))
        seed_per = (mb_per & ((~aux["chm_avail"]) | (chm_p <= 8.5))) | (strong_rows & (~mb_silv) & (~mb_nat))
        seed_silv = (mb_silv & ((~aux["chm_avail"]) | (chm_m >= 3.0))) | vis_silv
        seed_wat = mb_wat | vis_water
        seed_bld = mb_urb | vis_roof

    seeds[i_veg] = seed_veg
    seeds[i_pas] = seed_past
    seeds[i_lav] = seed_lav
    seeds[i_per] = seed_per
    seeds[i_sil] = seed_silv
    seeds[i_wat] = seed_wat
    seeds[i_bld] = seed_bld

    # Padroniza features da cena in-place para a adaptação local (zero cópia extra na RAM)
    # As sementes já consideram o mapa. Na adaptação local, compara-se só a foto, o dossel e a posição.
    if worldcover_base:
        features = features[:, :35]
    mu = features.mean(axis=0, keepdims=True)
    x_std = features if features.flags.writeable else features.copy()
    x_std -= mu
    # A variância em lotes evita uma cópia da matriz inteira no cálculo de std().
    squares = np.zeros(x_std.shape[1], dtype=np.float64)
    for start in range(0, len(x_std), _INFER_BATCH):
        batch = x_std[start:start + _INFER_BATCH]
        squares += np.einsum("ij,ij->j", batch, batch, dtype=np.float64)
    sd = np.maximum(np.sqrt(squares / len(x_std)), 1e-4).astype(np.float32)
    x_std /= sd
    np.clip(x_std, -4.5, 4.5, out=x_std)

    p_local, active = _fit_local_ridge_prototypes(x_std, seeds)
    del x_std

    if has_nat and len(active) >= 2:
        # Ensemble 60% Modelo Nacional Esri+CHM + 40% Adaptação Local à iluminação da cena
        p_nat *= 0.60
        p_local *= 0.40
        probs = p_nat
        probs += p_local
    elif has_nat:
        probs = p_nat
    elif len(active) >= 2:
        probs = p_local
    else:
        probs = np.full((n_px, len(V7_CLASSES)), 0.02, dtype=np.float32)
        for cls_name, mask in (
            ("vegetacao", mb_nat), ("pastagem", mb_past), ("lavoura", mb_ann),
            ("lavoura_perene", mb_per), ("silvicultura", mb_silv), ("agua", mb_wat), ("construcoes", mb_urb),
        ):
            probs[mask, _V7_INDEX[cls_name]] = 0.70

    del p_nat, p_local

    # Prior suave de desempate do MapBiomas APENAS quando não contradiz sinais físicos fortes (nunca em Mosaico 21)
    for cls_id, mask in (
        (i_veg, mb_nat), (i_pas, mb_past & (~vis_caatinga) & (~vis_silv) & (~strong_rows)),
        (i_lav, mb_ann & (~strong_rows)), (i_per, mb_per), (i_sil, mb_silv), (i_wat, mb_wat), (i_bld, mb_urb),
    ):
        probs[mask, cls_id] += 0.08

    # 2) Reforços físicos diretos (independentes de falhas do MapBiomas)
    if chm_avail:
        # Floresta / mata arbórea contínua comprovada pelo dossel (exclui eucalipto liso!)
        hard_forest = cont_woody & (chm_m >= 4.0) & (chm_p >= 5.5) & (dense2 >= 0.55) & (~vis_silv) & (~mb_silv) & (probs[:, i_sil] < 0.45)
        probs[hard_forest, i_veg] += 0.45

        # Caatinga / cerrado arbustivo (1–4 m real no CHM Meta uint8 + rugosidade isotrópica na Esri!)
        probs[vis_caatinga & (~mb_silv) & (~mb_per), i_veg] += 0.28

        # Silvicultura/eucalipto uniforme alto (dossel >= 7 m + textura lisa + verde escuro!)
        probs[vis_silv, i_sil] += 0.45
        probs[vis_silv, i_pas] *= 0.40

        # Proteção contra pasto arborizado: onde a matriz de dossel é esparsa e baixa, não promove pasto a mata
        sparse_pasture = mb_past & (dense2 < 0.25) & (chm_m < 1.0) & (~cont_woody) & (std9 < std_q70) & (~strong_rows)
        probs[sparse_pasture, i_pas] += 0.22
        probs[sparse_pasture, i_veg] *= 0.65

        # Lavoura anual / pasto liso não pode ser confundido com mata alta se CHM = 0 m e textura é lisa
        flat_open = (chm_p <= 0.5) & (chm_m <= 0.1) & (std9 < std_q55) & (~mb_nat)
        probs[flat_open, i_veg] *= 0.45

    # Proteções físicas anti-alucinação (independentes de resolução z15/z16/z17)
    # 1) Água: nunca classificar lavoura verde viva ou superfície clara como água!
    not_water = (~mb_wat) & ((exg > 0.045) | (lum > 0.34))
    probs[not_water, i_wat] *= 0.04
    # 2) Silvicultura: quando dossel disponível, silvicultura precisa de estatura mínima de árvores
    if chm_avail:
        low_for_silv = (~mb_silv) & (chm_p < 3.0)
        probs[low_for_silv, i_sil] *= 0.12

    # Reforço de fileiras vegetadas de café/citros/pomar na foto Esri
    probs[strong_rows & (~vis_silv) & (~mb_silv), i_per] += 0.30
    # Reforço visual direto para açudes e construções nítidos na foto Esri
    probs[vis_water, i_wat] += 0.65
    probs[vis_roof, i_bld] += 0.50

    # Normaliza probabilidades por pixel
    np.maximum(probs, 0.0, out=probs)
    probs /= np.maximum(probs.sum(axis=1, keepdims=True), 1e-6)

    # 3) Agregação OBIA por Superpixels SLIC (bordas cirúrgicas coladas na imagem Esri!)
    inside_count = max(int(np.sum(ins)), 1)
    slic_step = 6 if inside_count < 15_000 else (8 if inside_count < 80_000 else (10 if inside_count < 200_000 else 12))
    labels = segment_superpixels_slic(aux, fh, fw, step_px=slic_step, compactness=0.25, iterations=3)
    n_sp = int(labels.max()) + 1 if len(labels) else 1

    counts_sp = np.bincount(labels, minlength=n_sp).astype(np.float32)
    valid_sp = np.maximum(counts_sp, 1.0)
    # Mistura as médias de cada região no próprio plano, preservando pequenos açudes e telhados.
    small_exact = vis_water | vis_roof
    for c_i in range(len(V7_CLASSES)):
        channel = probs[:, c_i]
        mean_c = np.bincount(labels, weights=channel, minlength=n_sp) / valid_sp
        channel[:] = np.where(small_exact, channel, 0.80 * mean_c[labels] + 0.20 * channel)
    final_prob = probs
    final_prob /= np.maximum(final_prob.sum(axis=1, keepdims=True), 1e-6)

    refine_crop_fragments = False
    # A repetição periódica na foto nativa complementa o tensor, que também responde a bordas isoladas.
    periodic = aux["row_periodicity"]
    possible_orchard = (
        (final_prob[:, i_pas] < 0.53) & (aux["wc_crop"] | (final_prob[:, i_per] > 0.18) | (final_prob[:, i_lav] > 0.35))
        & (final_prob[:, i_wat] < 0.25) & (final_prob[:, i_bld] < 0.25) & (chm_p <= 7) & (exg > 0.01)
    )
    row_weight = 0.85 * possible_orchard * np.clip((periodic - 0.008) / 0.014, 0, 1)
    if worldcover_base and chm_avail:
        # O reforço espectral varia com o zoom. Preserve os votos independentes
        # para o teste de pastagem e proteja os pomares com padrão persistente.
        cover_votes = (final_prob[:, i_pas].copy(), np.maximum(final_prob[:, i_lav], final_prob[:, i_per]))
        orchard = _orchard_grid(aux, (fh, fw), 30 / factor) & ins & (chm_p <= 3)
        orchard &= final_prob[:, i_wat] + final_prob[:, i_bld] < 0.25
        row_weight[orchard] = np.maximum(row_weight[orchard], 0.78)
    final_prob *= 1 - row_weight[:, None]
    final_prob[:, i_per] += row_weight

    if chm_avail:
        shrub = aux["wc_shrub"] & (chm_m >= 1) & (chm_p >= 2) & (final_prob[:, i_veg] > 0.15) & (final_prob[:, i_per] < 0.5)
        final_prob[shrub] *= 0.6
        final_prob[shrub, i_veg] += 0.4
        # Talhões florestais adultos têm pouca variação na altura das copas e na textura da foto.
        uniform = _box_std(chm_m.reshape(fh, fw), 2).ravel() <= 2.5
        plantation = uniform & (chm_m >= 7) & (chm_p >= 9) & (lum < 0.23) & (std9 < 0.04) & (final_prob[:, i_sil] > 0.12)
        final_prob[plantation] *= 0.4
        final_prob[plantation, i_sil] += 0.6
        # Completa as bordas de um talhão com copas semelhantes ao núcleo de árvores plantadas.
        core = (final_prob[:, i_sil] > 0.45) & (chm_m >= 5)
        near_core = _box_mean(core.reshape(fh, fw), max(2, round(80 * factor / 30))).ravel()
        similar_trees = (
            (chm_m >= 5) & (chm_p >= 6) & (lum < 0.25) & (std9 < 0.05)
            & (final_prob[:, i_sil] > 0.035) & (final_prob[:, i_veg] < 0.80) & uniform
        )
        tree_weight = 0.85 * np.clip((near_core - 0.05) / 0.25, 0, 1) * similar_trees
        final_prob *= 1 - tree_weight[:, None]
        final_prob[:, i_sil] += tree_weight


        # Clareiras com a mesma cor e rugosidade do pasto vizinho podem parecer lavoura no WorldCover.
        low = chm_p <= 1
        pasture = (final_prob[:, i_pas] > 0.55) & low & (periodic < 0.012)
        if np.count_nonzero(pasture) > 100:
            radius = max(1, round(250 * factor / 30))
            nearby = _box_mean(pasture.reshape(fh, fw), radius).ravel()
            similar = (
                low & (periodic < 0.012) & (np.abs(exg - np.median(exg[pasture])) < 0.06)
                & (np.abs(std9 - np.median(std9[pasture])) < 0.015) & (final_prob[:, i_pas] > 0.08)
                & (final_prob[:, i_wat] < 0.15) & (final_prob[:, i_bld] < 0.15)
            )
            grass_weight = 0.8 * np.clip((nearby - 0.20) / 0.35, 0, 1) * similar
            final_prob *= 1 - grass_weight[:, None]
            final_prob[:, i_pas] += grass_weight

        # O WorldCover pode descrever um uso antigo. Compare a foto com núcleos
        # de pasto e vegetação da própria cena antes de consolidar o mapa.
        if worldcover_base:
            grass_core = ins & (final_prob[:, i_pas] >= 0.65) & (chm_p <= 2) & (periodic < 0.012)
            native_core = ins & (final_prob[:, i_veg] >= 0.8) & mb_nat
            if grass_core.sum() >= 100 and native_core.sum() >= 100:
                grass_light = np.median(lum[grass_core])
                native_light = np.median(lum[native_core])
                if grass_light > native_light + 0.07:
                    # Resume a textura por região para que árvores isoladas e solo
                    # exposto não dividam o mesmo pasto em dezenas de manchas.
                    def region_mean(values):
                        return (np.bincount(labels, weights=values, minlength=n_sp) / valid_sp)[labels]

                    open_light = region_mean(lum) > (grass_light + native_light) / 2
                    low_cover = region_mean((chm_p <= 3) & (~cont_woody)) > 0.75
                    nearby_grass = _box_mean(grass_core.reshape(fh, fw), max(1, round(400 * factor / 30))).ravel()
                    managed = (
                        open_light & low_cover & (nearby_grass >= 0.025)
                        & (region_mean(periodic) < 0.013) & (region_mean(final_prob[:, i_pas]) > 0.10)
                        & (region_mean(final_prob[:, i_lav]) < 0.58)
                        & (final_prob[:, i_per] < 0.55) & (~vis_water) & (~vis_roof) & (~cont_woody)
                    )
                    # Pequenas ilhas sem fileiras consistentes dentro de uma
                    # pastagem contínua frequentemente herdam a classe da base.
                    surround = _box_mean(managed.reshape(fh, fw), max(1, round(100 * factor / 30))).ravel()
                    managed |= (
                        (surround > 0.65) & low_cover & open_light
                        & (region_mean(periodic) < 0.013) & (final_prob[:, i_per] < 0.5)
                        & (final_prob[:, i_wat] < 0.2) & (final_prob[:, i_bld] < 0.2) & (~cont_woody)
                    )
                    final_prob[managed] *= 0.32
                    final_prob[managed, i_pas] += 0.68

                    # Procura um núcleo de cultivo na imagem. Um trecho isolado
                    # com linhas não basta para distinguir pomar de pasto manejado.
                    crop_score = np.maximum(final_prob[:, i_lav], final_prob[:, i_per])
                    core_radius = max(1, factor)
                    crop_core = _box_mean((crop_score >= 0.75).reshape(fh, fw), core_radius).ravel()
                    if not np.any(ins & (crop_core >= 0.65)):
                        refine_crop_fragments = True
                        # Em mosaicos de pasto e mata, resolve apenas indícios
                        # de cultivo junto a pastagem já reconhecida na foto.
                        near_pasture = _box_mean(managed.reshape(fh, fw), max(1, round(200 * factor / 30))).ravel()
                        native_nearby = _box_mean(native_core.reshape(fh, fw), max(1, round(100 * factor / 30))).ravel()
                        disputed = (mb_ann | (crop_score >= 0.30)) & ((near_pasture >= 0.08) | (native_nearby >= 0.12))
                        protected = vis_water | vis_roof | (crop_score >= 0.90) | (
                            np.maximum.reduce([final_prob[:, i_sil], final_prob[:, i_wat], final_prob[:, i_bld]]) >= 0.40
                        )
                        isolated = ins & disputed & (~protected)
                        grass = isolated & open_light & (~cont_woody)
                        native = isolated & (~grass) & ((native_nearby >= 0.12) | (final_prob[:, i_veg] > 0.35))
                        for mask, target in ((grass, i_pas), (native, i_veg)):
                            final_prob[mask] *= 0.25
                            final_prob[mask, target] += 0.75
                        # Nas bordas de talhão, completa os pixels agrícolas
                        # ambíguos por votos interiores ao perímetro, ampliando a
                        # vizinhança só onde faltam observações confiáveis.
                        edge = ins & mb_ann & (~grass) & (~native) & (~protected)
                        for distance_m in (50, 250):
                            if not np.any(edge):
                                break
                            radius = max(1, round(distance_m * factor / 30))
                            coverage = _box_mean(ins.reshape(fh, fw), radius).ravel()
                            grass_voters = ins & (final_prob[:, i_pas] > 0.60)
                            native_voters = ins & (final_prob[:, i_veg] > 0.60)
                            grass_votes = _box_mean(grass_voters.reshape(fh, fw), radius).ravel()
                            native_votes = _box_mean(native_voters.reshape(fh, fw), radius).ravel()
                            clear_edge = edge & ins & (coverage > 0) & (grass_votes + native_votes >= 0.55 * coverage)
                            native_edge = (native_votes > grass_votes) | cont_woody
                            for target, mask in ((i_pas, clear_edge & ~native_edge), (i_veg, clear_edge & native_edge)):
                                final_prob[mask] *= 0.3
                                final_prob[mask, target] += 0.7
                            edge &= ~clear_edge

    # Árvores dispersas em pastos secos podem receber votos de silvicultura
    # pelo dossel e de lavoura pela base. Exige evidência espacial na Esri.
    if worldcover_base and chm_avail:
        scattered = area_irrigated_fields.scattered_tree_pasture(
            aux, ins.reshape(fh, fw), 30 / factor, final_prob[:, i_sil].reshape(fh, fw)
        ).ravel()
        scattered &= (final_prob[:, i_wat] + final_prob[:, i_bld] < 0.30) & (final_prob[:, i_per] < 0.55)
        final_prob[scattered] *= 0.10
        final_prob[scattered, i_pas] += 0.90

    if worldcover_base and chm_avail:
        area_irrigated_fields.refine_cover(
            aux, final_prob, ins.reshape(fh, fw), 30 / factor, _V7_INDEX, mb_nat, mb_ann,
            cover_votes=cover_votes, orchard=orchard,
        )

        if "field_context" in aux:
            area_irrigated_fields.refine_field_context(
                aux, final_prob, ins.reshape(fh, fw), 30 / factor, _V7_INDEX, mb_ann, orchard
            )

    if fields is not None and chm_avail:
        fields.refine(aux, final_prob, ins.reshape(fh, fw), 30 / factor, mb_ann, i_per)

    if fields is not None and fields.crops is not None:
        from app.services import area_crop_grid
        fields.meta["crop_changes"] = area_crop_grid.reconcile(fields.crops, final_prob, ins, i_lav, i_per)

    area_irrigated_fields.refine_irrigated_fields(
        aux, final_prob, (fh, fw), ins.reshape(fh, fw), 30 / factor, _V7_INDEX
    )
    meta = {
        "superpixels": int(np.sum(counts_sp > 0)),
        "slic_step_px": slic_step,
        "seed_classes": [V7_CLASSES[c] for c in active],
        "seed_counts": {V7_CLASSES[c]: int(np.sum(seeds[c])) for c in active},
        "chm_available": chm_avail,
        "national_model": has_nat,
        "refine_crop_fragments": refine_crop_fragments,
    }
    return final_prob, labels, meta


def probabilities_to_engine_bytes(
    probs: np.ndarray,
    grid: bytes,
    width: int,
    height: int,
    factor: int,
    *,
    wc_crop: np.ndarray | None = None,
) -> bytearray:
    """Converte probabilidades `(fh*fw, n_classes)` do Motor 7 no formato `classe * 16 + confiança (0..15)`."""
    fw, fh = width * factor, height * factor
    codes = np.array([aa.GROUP_INDEX[name] + 1 for name in V7_CLASSES], dtype=np.uint8)
    best = probs.argmax(axis=1)
    top = probs.max(axis=1)

    # Limiar calibrado por classe: protege contra falsos positivos sem sufocar perenes/Caatinga/silvicultura
    min_req = np.array([0.48, 0.50, 0.56, 0.48, 0.48, 0.62, 0.65], dtype=np.float32)
    need = min_req[best].copy()

    grid_30 = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    yy_10, xx_10 = np.divmod(np.arange(fw * fh), fw)
    mb_10 = grid_30[np.minimum(height - 1, yy_10 // factor), np.minimum(width - 1, xx_10 // factor)]

    # Guarda anti-confusão pasto -> lavoura anual: se MapBiomas diz pastagem (15) e WorldCover não vê lavoura (40), exige prova forte
    i_lav = _V7_INDEX["lavoura"]
    if wc_crop is not None and len(wc_crop) == fw * fh:
        guard_past_lav = (mb_10 == 15) & (best == i_lav) & (~wc_crop)
        need = np.where(guard_past_lav, np.maximum(need, 0.72), need)

    # Em Mosaico (21) do MapBiomas, o mapa base não definiu a classe: reduz limiar para 0,40 se houver vantagem líquida
    part = np.partition(probs, -2, axis=1)
    margin = part[:, -1] - part[:, -2]
    is_mosaic = mb_10 == 21
    if np.any(is_mosaic):
        need = np.where(is_mosaic & (margin >= 0.10), np.minimum(need, 0.40), need)

    # Em lavoura perene com margem clara (>= 0,12 sobre a segunda classe), aceita a partir de 0,42
    i_per = _V7_INDEX["lavoura_perene"]
    need = np.where((best == i_per) & (margin >= 0.12), np.minimum(need, 0.42), need)

    sure = top >= need
    score = np.where(
        sure,
        ENGINE_CONF + np.clip(np.floor((top - 0.44) * 12.0), 0, 6),
        np.clip(np.floor(top * 14.0), 0, ENGINE_CONF - 1),
    ).astype(np.uint8)
    return bytearray((codes[best] * 16 + score).astype(np.uint8).tobytes())


# --------------------------------------------------------------------------- 5. Entrada principal do Motor 7

def _google_buildings(probs: np.ndarray, inside_10: bytes, fw: int, fh: int, left: float, top: float,
                      fstep: float) -> tuple[bytes | None, dict[str, Any]]:
    """Construções do Google Open Buildings (vindas com a tarefa) no lugar da estimativa pela foto.

    O pixel coberto por uma construção do Google vira construção com certeza; nos 30 m em volta, a foto não pode mais
    chamar quintal, terreiro ou estrada de construção. Longe delas, a leitura da foto segue valendo (obra depois de 2023)."""
    polygons = area_buildings.incoming.get()
    if polygons is None:
        return None, {"usado": False}
    ins = np.frombuffer(bytes(inside_10), dtype=np.uint8) > 0
    mask = area_buildings.mask_10m(polygons, fw, fh, left, top, fstep) & ins
    near = area_buildings.near_10m(mask, fw, fh) & ins
    i_bld = _V7_INDEX["construcoes"]
    probs[near, i_bld] = 0.0
    probs[near] /= np.maximum(probs[near].sum(axis=1, keepdims=True), 1e-6)
    probs[mask] = 0.0
    probs[mask, i_bld] = 1.0
    meta = {"usado": True, "poligonos": len(polygons), "pixels": int(mask.sum())}
    return mask.astype(np.uint8).tobytes(), meta


def check_land_use_v7(geometry: Any, options: frozenset[str] = frozenset()) -> dict[str, Any]:
    return _check_esri(geometry, options, 7)


def check_land_use_v8(geometry: Any, options: frozenset[str] = frozenset()) -> dict[str, Any]:
    return _check_esri(geometry, options, 8)


def _check_esri(geometry, options, version):
    """Caminho compartilhado, com segunda escala opcional no Motor 8."""
    from app.services import area_check as ac

    started = time.monotonic()
    perimeter = aa.describe_perimeter(geometry, source="")
    shape, area_ha = perimeter["geometry"], perimeter["area_ha"]
    west, south, east, north = aa.geometry_bounds(shape)

    want_chm = "sem_dossel" not in options
    want_wc = "sem_worldcover" not in options
    can_fetch_chm = want_chm and (
        fetch_esri_mosaic is _ORIG_FETCH_ESRI
        or area_canopy.fetch_canopy_10m is not area_canopy._ORIG_FETCH_CANOPY_10M
    )
    can_fetch_wc = want_wc and (
        fetch_esri_mosaic is _ORIG_FETCH_ESRI
        or fetch_worldcover_10m is not _ORIG_FETCH_WC
    )

    # Pré-calcula a grade determinística de 30 m / 10–15–30 m para disparar TODOS os 4 downloads em paralelo no t=0!
    step_est = aa.MAPBIOMAS_STEP
    col0, row0 = math.floor(west / step_est), math.floor(-north / step_est)
    w_est, h_est = math.ceil(east / step_est) - col0, math.ceil(-south / step_est) - row0
    left_est, top_est = col0 * step_est, -row0 * step_est
    factor_est = _pick_v7_factor(w_est, h_est)
    fw_est, fh_est, fstep_est = w_est * factor_est, h_est * factor_est, step_est / factor_est

    # Etapa 1: baixa em paralelo mapa base + mosaico Esri + Dossel 10 m + ESA WorldCover 10 m (~1,2–2,5 s total!)
    budget = tile_budget.get() or MAX_TILES  # lido aqui: a variável de contexto não acompanha as threads do pool
    with ThreadPoolExecutor(max_workers=4) as pool:
        f_base = pool.submit(ac._v6_base, (west, south, east, north), cached_mapbiomas_only=True)
        f_esri = pool.submit(fetch_esri_mosaic, west, south, east, north, max_tiles=budget)
        f_chm = pool.submit(area_canopy.fetch_canopy_10m, left_est, top_est, fstep_est, fw_est, fh_est) if can_fetch_chm else None
        f_wc = (
            pool.submit(fetch_worldcover_10m, west, south, east, north, left_est, top_est, fstep_est, fw_est, fh_est)
            if can_fetch_wc else None
        )
        base = f_base.result()
        grid, width, height = base["grid"], base["width"], base["height"]
        left, top, step = base["left"], base["top"], base["step"]
        factor = _pick_v7_factor(width, height)
        fw, fh, fstep = width * factor, height * factor, step / factor
        inside_30 = ac._rasterize_geojson_to_grid(shape, width, height, left, top, step)
        inside_10 = ac._rasterize_geojson_to_grid(shape, fw, fh, left, top, fstep)
        mosaic = f_esri.result()
        same_grid = (fw == fw_est and fh == fh_est and abs(left - left_est) < 1e-7 and abs(top - top_est) < 1e-7)
        canopy = f_chm.result() if (f_chm is not None and same_grid) else (
            area_canopy.fetch_canopy_10m(left, top, fstep, fw, fh) if can_fetch_chm else None
        )
        worldcover = f_wc.result() if (f_wc is not None and same_grid) else (
            fetch_worldcover_10m(west, south, east, north, left, top, fstep, fw, fh) if can_fetch_wc else None
        )

    del f_esri, f_chm, f_wc, f_base

    # Etapa 2: atributos multi-escala + SLIC + classificação local em NumPy puro
    esri_meta = {
        "esri_zoom": mosaic["zoom"],
        "esri_mpp": round(float(mosaic["mpp"]), 2),
        "esri_tiles": mosaic["tiles"],
        "esri_missing_tiles": mosaic.get("missing_tiles", 0),
        "esri_retried_tiles": mosaic.get("retried_tiles", 0),
        # Zoom 17 é a melhor definição usada pelo motor. Abaixo disso, a análise viu menos detalhe.
        "esri_full_detail": mosaic["zoom"] >= 17,
        "esri_tile_budget": budget,
        "esri_elapsed_s": mosaic["elapsed_s"],
    }
    features, aux = extract_esri_features_10m(mosaic, left, top, fstep, fw, fh, canopy=canopy, worldcover=worldcover)
    del mosaic  # libera o mosaico RGB imediatamente antes do classificador!
    with ThreadPoolExecutor(max_workers=1) as pool:
        kwargs = {}
        if version == 8:
            from app.services.area_motor8 import Fields
            fields = Fields(aux, esri_meta["esri_zoom"], left, top, step, width, height, factor, grid, inside_10, pool)
            kwargs["fields"] = fields
            esri_meta.update(classifier="motor8_multiescala", multiscale=fields.meta)
        probs, _labels, clf_meta = classify_esri_scene(
            features, aux, grid, width, height, factor, inside_10, worldcover_base=base["key"] == "worldcover", **kwargs,
        )
    wc_crop = aux["wc_crop"] if bool(aux["wc_avail"][0]) else None
    del features, aux, _labels
    google, google_meta = _google_buildings(probs, inside_10, fw, fh, left, top, fstep)
    engine = probabilities_to_engine_bytes(probs, grid, width, height, factor, wc_crop=wc_crop)

    # Sinais de pomar para o cruzamento (vetorizado em NumPy: < 0,002 s mesmo em 4.000 ha!)
    i_per = _V7_INDEX["lavoura_perene"]
    per_hint = probs[:, i_per] >= 0.35
    del probs, wc_crop
    signs_lut = np.array(
        [(ac.EV_PERENNIAL if c in ac.PERENNIAL_MB else 0) | (ac.EV_HISTORY if c in ac.ANTHROPIC_MB else 0) for c in range(256)],
        dtype=np.uint8,
    )
    grid_30 = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    yy_10, xx_10 = np.divmod(np.arange(fw * fh), fw)
    base_ev = signs_lut[grid_30[np.minimum(height - 1, yy_10 // factor), np.minimum(width - 1, xx_10 // factor)]]
    ev_arr = np.where(per_hint, base_ev | np.uint8(ac.EV_STABLE | ac.EV_HISTORY), base_ev).astype(np.uint8)
    evidence = bytearray(ev_arr.tobytes())
    del per_hint, grid_30, yy_10, xx_10, base_ev, ev_arr
    gc.collect()

    no_dw = bytes(fw * fh)
    result = ac.cross(
        grid, engine, no_dw, inside_30, width, height, left, top, step, area_ha, factor, evidence,
        open_orchards=True, resolve=True, trust_engine=True,
    )
    ac._fine_suggestions(result, shape, grid, engine, width, height, left, top, step, area_ha, factor,
                         collect_crop_fragments=clf_meta["refine_crop_fragments"])

    source = f"{ESRI_CREDIT} · comparado com {base['name']}"
    fontes = ["esri_world_imagery"]
    if version == 8:
        source = source.replace("SiSFarm 7", "SiSFarm 8")
        if fields.meta["s2_cells"]:
            fontes.append("sentinel_2_sr")
            source += f" · Sentinel-2 {fields.meta['s2_year']}"
    if canopy and canopy.get("available"):
        fontes.append("dossel_10m")
        source += f" · {area_canopy.CHM_ATTRIBUTION}"
    if worldcover is not None:
        fontes.append("esa_worldcover_10m")
    # Tudo o que o motor sabe usar e não participou desta análise.
    faltando = [] if base["key"] == "mapbiomas" else ["mapbiomas"]
    faltando += [name for name in ("dossel_10m", "esa_worldcover_10m") if name not in fontes]
    if version == 8:
        faltando += [name for name, key in (("sentinel_2_sr", "s2_source"), ("grade_agricola", "crop_source"))
                     if fields.meta[key] == "ausente"]

    result["engine"].update({
        "overlay": ac.engine_overlay(engine, fw, fh, shape, left, top, fstep),
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "radar": False,
        "fontes": fontes,
        "fontes_faltando": faltando,
        "classifier": "motor_esri_local_slic",
        **esri_meta,
        "superpixels": clf_meta["superpixels"],
        "seed_classes": clf_meta["seed_classes"],
        "base": base["key"],
        "calibrated_probability": False,
        "construcoes_google": google_meta,
    })

    result["consolidated"] = ac.build_consolidated_10m(
        grid, engine, no_dw, shape, width, height, left, top, step, area_ha, factor,
        result["suggestions"], result.get("doubts") or [], vision=None, trust_engine=True,
        buildings_mask_10m=google,
        _cache_meta={
            "year": base["year"],
            "collection": base["collection"],
            "source": f"{source} · {base['source']}",
            "source_key": base["key"],
        },
    )

    return {
        "year": base["year"],
        **result,
        "source": source,
        "note": NOTE_V7,
        "engine_version": version,
        "elapsed_s": round(time.monotonic() - started, 2),
        "eecu_s": 0.0,
    }
