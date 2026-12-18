"""Especialista de perenes com janelas sobrepostas em grade global Esri."""
from concurrent.futures import ThreadPoolExecutor
import io
import logging
import math

import cv2
import httpx
import numpy as np
from PIL import Image

from app.services import area_crop_grid, area_seasons

ZOOM = 17
N = 1 << ZOOM
MAX_DETAIL = 32
logger = logging.getLogger(__name__)


def axes(left, top, step, w, h):
    lon = left + (np.arange(w) + .5) * step
    lat = top - (np.arange(h) + .5) * step
    return (np.floor((lon + 180) / 360 * N * 256).astype(np.int64),
            np.floor((1 - np.arcsinh(np.tan(np.radians(lat))) / np.pi) * N * 128).astype(np.int64))


def detail(blob, key):
    from app.services.area_esri_engine import _row_periodicity

    with Image.open(io.BytesIO(blob)) as im:
        if im.size != (256, 256):
            raise ValueError("Tile Esri inválido")
        rgb = np.asarray(im.convert("RGB"))
    # A mesma fileira é observada em janelas FFT de 32 px, passo 16 px.
    mpp = 40075016.686 / (N * 256 * math.cosh(math.pi * (1 - 2 * (key // N + .5) / N)))
    pixels = np.arange(256)
    periodic = _row_periodicity(rgb, mpp, pixels, pixels)
    lum = cv2.cvtColor(rgb.astype(np.float32) / 255, cv2.COLOR_RGB2GRAY)
    green = (2.0 * rgb[:, :, 1] - rgb[:, :, 0] - rgb[:, :, 2]).astype(np.float32) / 255
    side = 2 * round(4.5 / mpp) + 1
    def mean(x):
        return cv2.blur(x, (side, side), borderType=cv2.BORDER_REPLICATE)

    std = np.sqrt(np.maximum(0, mean(lum * lum) - mean(lum)**2))
    support = cv2.blur((periodic > .014).astype(np.float32), (80, 80))
    return (support > .60) & (mean(green) > .08) & (std < .040) & (periodic > .010)


def fetch(keys):
    from app.services.area_esri_engine import _download_tile, TILE_WORKERS

    with httpx.Client(timeout=2, headers={"User-Agent": "SiSFarm-SiSGeo"}) as client:
        def tile(key):
            blob = _download_tile(client, ZOOM, key % N, key // N, attempts=2)
            if blob:
                try:
                    return detail(blob, key)
                except (ValueError, OSError):
                    logger.warning("Imagem de detalhe inválida")
            return None
        with ThreadPoolExecutor(max_workers=TILE_WORKERS) as pool:
            return dict(zip(keys, pool.map(tile, keys)))


class Fields:
    def __init__(self, aux, zoom, left, top, step, w, h, k, grid, inside, pool):
        from app.services.area_esri_engine import _MB_ANNUAL

        self.period, season, origin = area_seasons.read_period(left, top, step, w, h)
        self.crops = area_crop_grid.read(left, top, step, w, h, k, season)
        sent = area_seasons.incoming.get() is not None
        self.meta = dict(crop_cells=int(np.count_nonzero(self.crops)) if self.crops is not None else 0,
                         s2_year=season or area_seasons.year(), s2_cells=int(np.count_nonzero(self.period)),
                         # De onde veio cada dado complementar: da tarefa, do disco do executor ou de lugar nenhum.
                         s2_source=origin if self.period.any() else "ausente",
                         crop_source="ausente" if self.crops is None else "tarefa" if sent else "disco",
                         detail_zoom=ZOOM, detail_requested=0, detail_tiles=0, reinforced=0)
        self.future = None
        if zoom >= ZOOM or not aux["chm_avail"][0]:
            return
        self.x, self.y = axes(left, top, step/k, w*k, h*k)
        self.ids = (self.x[None, :] // 256 + N * (self.y[:, None] // 256)).ravel()
        annual = np.isin(np.frombuffer(bytes(grid), np.uint8).reshape(h, w), _MB_ANNUAL)
        eligible = annual.repeat(k, 0).repeat(k, 1).ravel() & (np.frombuffer(inside, np.uint8) > 0)
        signal = (eligible & (aux["chm_p95"] <= 2) & (aux["row_periodicity"] > .008)
                  & (aux["std_9"] < .035) & (aux["coh_21"] > .32) & (aux["exg"] > .06))
        keys, counts = np.unique(self.ids[signal], return_counts=True)
        # Limite em área física, não em percentual do imóvel.
        ranked = np.argsort(-counts, kind="stable")
        keys = keys[ranked[counts[ranked] * (30/k)**2 >= 6000][:MAX_DETAIL]].tolist()
        self.meta["detail_requested"] = len(keys)
        if keys:
            self.future = pool.submit(fetch, keys)

    def refine(self, aux, probs, inside, cell_m, annual, per):
        if self.future is None:
            return
        maps = self.future.result()
        missing = sum(mask is None for mask in maps.values())
        if missing:
            from app.services import area_check as ac

            # Sem todas as imagens de detalhe, o mesmo imóvel daria respostas diferentes a cada tentativa.
            raise ac._EngineComputeError(f"O detalhe da imagem de satélite veio incompleto ({missing} de {len(maps)} partes).")
        rows = np.zeros(len(self.ids), bool)
        for key, mask in maps.items():
            if mask is None:
                continue
            self.meta["detail_tiles"] += 1
            idx = np.flatnonzero(self.ids == key)
            y, x = np.divmod(idx, len(self.x))
            rows[idx] = mask[self.y[y] % 256, self.x[x] % 256]
        _, _, direction, strength = aux["field_context"]
        regular = (rows & inside.ravel() & annual.ravel() & (aux["chm_p95"] <= 2)
                   & (direction.ravel() > .5 * strength.ravel()))
        n, labels = cv2.connectedComponents(regular.reshape(inside.shape).astype(np.uint8))
        large = np.bincount(labels.ravel(), minlength=n) * cell_m**2 >= 3000
        k = inside.shape[0] // self.period.shape[0]
        season = self.period.repeat(k, 0).repeat(k, 1).ravel()
        # O ciclo sazonal também aparece em perenes de sequeiro. Exigir
        # estabilidade como veto absoluto eliminaria as fileiras na seca.
        selected = regular & large[labels.ravel()]
        self.meta["stable_rows"] = int(np.count_nonzero(selected & (season == 2)))
        self.meta["reinforced"] = int(selected.sum())
        weight = np.choose(season[selected], [.70, .62, .80])
        probs[selected] *= 1 - weight[:, None]
        probs[selected, per] += weight
