"""Referência agrícola opcional calculada fora da requisição em blocos Esri z17."""
import base64
import hashlib
import io
import math
import os
import tempfile
import zlib
from contextvars import ContextVar

import cv2
import numpy as np
from PIL import Image

from app.services import area_analysis as aa, area_seasons as s

SIDE, PAD, K = 72, 6, 3  # unidades de 30 m, seis células de margem por lado
building = ContextVar("building_crop_grid", default=False)


def blocks(col, row, w, h):
    for y in range(row // SIDE * SIDE, row+h, SIDE):
        for x in range(col // SIDE * SIDE, col+w, SIDE):
            yield x, y


def geometry(x, y):
    # O pequeno recuo evita que floor/ceil adicione uma célula por arredondamento.
    a, d = (x-PAD+.01)*s.STEP, -(y-PAD+.01)*s.STEP
    c, b = (x+SIDE+PAD-.01)*s.STEP, -(y+SIDE+PAD-.01)*s.STEP
    return dict(type="Polygon", coordinates=[[[a,b], [c,b], [c,d], [a,d], [a,b]]])


def path(x, y, period=None):
    period = period or s.year()
    return s._path(x, y, period).with_name(f"crop-v2-{period}-{x}-{y}.bin")


def store(x, y, result):
    meta = result["engine"]
    required = {"dossel_10m", "esa_worldcover_10m", "esri_world_imagery"}
    if (meta["esri_zoom"] != 17 or meta.get("esri_missing_tiles") or
            not required.issubset(meta["fontes"]) or meta["base"] != "worldcover"):
        raise ValueError("Bloco sem todas as fontes ou fora do zoom 17")
    c = result["consolidated"]
    top, left = c["overlay_bounds"][1][0], c["overlay_bounds"][0][1]
    size = (SIDE+2*PAD)*K
    if round(left/s.STEP) != x-PAD or round(-top/s.STEP) != y-PAD:
        raise ValueError("Origem incompatível")
    with Image.open(io.BytesIO(base64.b64decode(c["overlay"].split(",")[1]))) as im:
        if im.mode != "P" or im.size != (size, size):
            raise ValueError("Grade de classificação incompatível")
        # Só os interiores homogêneos, com pelo menos 20 m até a borda.
        # Usar a margem antes de cortar preserva as decisões entre blocos.
        labels = np.asarray(im)
        kernel = np.ones((5, 5), np.uint8)
        homogeneous = cv2.erode(labels, kernel) == cv2.dilate(labels, kernel)
        core = np.where(homogeneous, labels, 0)[PAD*K:-PAD*K, PAD*K:-PAD*K]
        crop = np.zeros_like(core)
        for code, name in enumerate(("lavoura", "lavoura_perene"), 1):
            crop[core == aa.GROUP_INDEX[name]+1] = code
    file = path(x, y)
    file.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=file.parent, delete=False) as tmp:
        tmp.write(crop.tobytes())
    os.replace(tmp.name, file)


def prepare(bounds):
    from app.services.area_esri_engine import check_land_use_v8
    west, south, east, north = bounds
    col, row = math.floor(west/s.STEP), math.floor(-north/s.STEP)
    token = building.set(True)
    try:
        for x, y in blocks(col, row, math.ceil(east/s.STEP)-col, math.ceil(-south/s.STEP)-row):
            store(x, y, check_land_use_v8(geometry(x, y)))
    finally:
        building.reset(token)


def cached(col, row, w, h, period=None):
    """Blocos da safra pedida. Sem safra informada, a mais recente que tiver dados."""
    if building.get() or w*h*K*K > 500_000:
        return None
    if period is None:
        return next((g for g in (cached(col, row, w, h, p) for p in s.periods()) if g is not None), None)
    out = np.zeros((h*K, w*K), np.uint8)
    for x, y in blocks(col, row, w, h):
        try:
            data = path(x, y, period).read_bytes()
        except OSError:
            continue
        if len(data) != (SIDE*K)**2 or max(data) > 2:
            continue
        tile = np.frombuffer(data, np.uint8).reshape(SIDE*K, SIDE*K)
        i, j = max(col, x), max(row, y)
        u, v = min(col+w, x+SIDE), min(row+h, y+SIDE)
        out[(j-row)*K:(v-row)*K, (i-col)*K:(u-col)*K] = tile[(j-y)*K:(v-y)*K, (i-x)*K:(u-x)*K]
    return out if out.any() else None


def pack(col, row, w, h, period=None):
    grid = cached(col, row, w, h, period)
    if grid is None:
        return None
    raw = grid.tobytes()
    return [hashlib.sha256(raw).hexdigest(), base64.b64encode(zlib.compress(raw)).decode()]


def read(left, top, step, w, h, k, period=None):
    if k != K or abs(step-s.STEP) > 1e-10 or w*h*K*K > 500_000:
        return None
    payload = s.incoming.get()
    if payload is None:
        return cached(round(left/step), round(-top/step), w, h, period)
    # A origem e o ano do pacote já foram validados por area_seasons.read.
    if "crops" not in payload:
        return None
    try:
        digest, encoded = payload["crops"]
        stream = zlib.decompressobj()
        size = w*h*K*K
        raw = stream.decompress(base64.b64decode(encoded, validate=True), size+1)
        if (not stream.eof or stream.unused_data or len(raw) != size or max(raw) > 2
                or hashlib.sha256(raw).hexdigest() != digest):
            raise ValueError
        return np.frombuffer(raw, np.uint8).reshape(h*K, w*K)
    except (ValueError, TypeError, zlib.error) as exc:
        raise aa.AreaAnalysisError("Grade agrícola inválida.") from exc


def reconcile(grid, probs, inside, annual, perennial):
    """Só troca votos dentro do par agrícola, preservando a confiança do motor."""
    if grid is None:
        return 0
    best = probs.argmax(axis=1)
    target = grid.ravel()
    change = inside.ravel() & (((best == annual) & (target == 2)) | ((best == perennial) & (target == 1)))
    probs[change, annual], probs[change, perennial] = probs[change, perennial], probs[change, annual]
    return int(change.sum())
