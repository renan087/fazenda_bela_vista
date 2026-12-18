"""Cache geográfico de fenologia. Só prepare() usa o Earth Engine."""
import base64
import datetime
import hashlib
import math
import os
import tempfile
import zlib
from contextvars import ContextVar
from pathlib import Path

import numpy as np

from app.services import area_analysis as aa

SIDE = 256
STEP = aa.MAPBIOMAS_STEP
# O payload acompanha o trabalho quando o executor não compartilha o volume do preparador.
incoming = ContextVar("sisgeo_seasons", default=None)


def year():
    return datetime.date.today().year - 1


def periods():
    """Safras aceitas, da mais recente para a anterior.

    Na virada do ano a safra nova ainda não foi preparada. A anterior continua
    valendo até lá, em vez de todo o cache deixar de ser lido em 1º de janeiro.
    """
    return year(), year() - 1


def latest(col, row, w, h):
    """Grade e ano da safra mais recente com dados na janela. Sem dados, o ano é None."""
    for period in periods():
        grid = cached(col, row, w, h, period)
        if grid.any():
            return grid, period
    return grid, None


def _blocks(col, row, width, height):
    for y in range(row // SIDE * SIDE, row + height, SIDE):
        for x in range(col // SIDE * SIDE, col + width, SIDE):
            yield x, y


def _path(x, y, period):
    root = Path(os.environ.get("SISGEO_SEASONS_DIR") or Path.home() / ".cache/sisgeo/seasons")
    return root / f"s2-v1-{period}-{x}-{y}.bin"


def prepare(bounds, period):
    """Doze meses completos, sem nuvens. 0 sem dados, 1 variável, 2 estável."""
    from app.services import area_check as ac

    west, south, east, north = bounds
    col, row = math.floor(west / STEP), math.floor(-north / STEP)
    for x, y in _blocks(col, row, math.ceil(east / STEP) - col, math.ceil(-south / STEP) - row):
        path = _path(x, y, period)
        if path.exists() and path.stat().st_size == SIDE**2:
            continue
        left, top = x * STEP, -y * STEP
        g = ac._Graph()
        region = g.rect(left, top - SIDE * STEP, left + SIDE * STEP, top)
        stable = ac._stable_green(g, ac._phenology(g, region, period, 1))
        code = g.f("Image.add", image1=stable, image2=g.k(1))
        expr = g.done(g.f("Image.toUint8", value=code))
        data = ac._compute(expr, SIDE, SIDE, left, top, STEP, "Sentinel-2 anual")
        if len(data) != SIDE**2 or max(data) > 2:
            raise ValueError("Bloco Sentinel-2 inválido")
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
            tmp.write(data)
        os.replace(tmp.name, path)


def _key(col, row, w, h, period):
    return f"s2-v1:{col}:{row}:{w}:{h}:{period}"


def cached(col, row, w, h, period):
    grid = np.zeros((h, w), np.uint8)
    for x, y in _blocks(col, row, w, h):
        try:
            data = _path(x, y, period).read_bytes()
        except OSError:
            continue
        if len(data) != SIDE**2 or max(data) > 2:
            continue
        x0, y0 = max(x, col), max(y, row)
        x1, y1 = min(x + SIDE, col + w), min(y + SIDE, row + h)
        grid[y0-row:y1-row, x0-col:x1-col] = np.frombuffer(data, np.uint8).reshape(SIDE, SIDE)[
            y0-y:y1-y, x0-x:x1-x]
    return grid


def pack(bounds):
    west, south, east, north = bounds
    col, row = math.floor(west / STEP), math.floor(-north / STEP)
    w, h = math.ceil(east / STEP) - col, math.ceil(-south / STEP) - row
    if w <= 0 or h <= 0 or w * h > 1_000_000:
        return None
    grid, period = latest(col, row, w, h)
    if period is None:
        return None
    key = _key(col, row, w, h, period)
    raw = grid.tobytes()
    from app.services import area_crop_grid
    payload = dict(key=key, digest=hashlib.sha256(raw).hexdigest(),
                   data=base64.b64encode(zlib.compress(raw, 9)).decode())
    crops = area_crop_grid.pack(col, row, w, h, period)
    if crops is not None:
        payload["crops"] = crops
    return payload


def read(left, top, step, w, h):
    return read_period(left, top, step, w, h)[0]


def read_period(left, top, step, w, h):
    """Grade, ano da safra e origem dos dados: "tarefa", "disco" ou "ausente"."""
    if abs(step - STEP) > 1e-10:
        return np.zeros((h, w), np.uint8), None, "ausente"
    col, row = round(left / STEP), round(-top / STEP)
    payload = incoming.get()
    if payload is None:
        grid, period = latest(col, row, w, h)
        return grid, period, "ausente" if period is None else "disco"
    # O ano vem na chave do pacote: o relógio do Web e o do executor podem divergir na virada.
    period = next((p for p in periods() if isinstance(payload, dict) and payload.get("key") == _key(col, row, w, h, p)), None)
    if period is None:
        raise aa.AreaAnalysisError("Grade temporal incompatível.")
    try:
        stream = zlib.decompressobj()
        raw = stream.decompress(base64.b64decode(payload["data"], validate=True), w*h + 1)
        if (not stream.eof or stream.unused_data or len(raw) != w*h or max(raw) > 2
                or hashlib.sha256(raw).hexdigest() != payload.get("digest")):
            raise ValueError
    except (KeyError, ValueError, TypeError, zlib.error) as exc:
        raise aa.AreaAnalysisError("Dados temporais inválidos.") from exc
    return np.frombuffer(raw, np.uint8).reshape(h, w), period, "tarefa"
