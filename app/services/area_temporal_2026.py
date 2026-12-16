"""Evidência temporal recente (últimos 12 meses) fora do Google Earth Engine (US$ 0,00).

Combina duas fontes públicas abertas em Cloud-Optimized GeoTIFF (COG), lidas diretamente via HTTP Range
em Python puro (`httpx` + `numpy` + `zlib`/`zstandard`), sem dependências pesadas (`rasterio`/`gdal`):

1. **Sentinel-2 L2A (AWS Earth Search / Copernicus, CC-BY 4.0):**
   - Até 6 cenas limpas espaçadas nos últimos 12 meses (águas, pós-colheita, seca, retorno das chuvas).
   - Calcula **EVI2** (não satura em mata/lavoura fechada), **NDVI**, **BSI** (solo exposto/arado) e RGB fiel em CIELAB.
2. **Radar Sentinel-1 RTC (Microsoft Planetary Computer / Copernicus, CC-BY 4.0):**
   - Mediana de até 3 cenas recentes (`VH` e `VV` em dB) como medida real da estrutura lenhosa atual,
     resolvendo áreas abertas ou convertidas após o último ano do MapBiomas/AlphaEarth.

Acionado sob demanda apenas quando o Motor 6/5 precisa de evidência adicional nas dúvidas enviadas ao Claude Haiku.
Falhas de rede ou indisponibilidade degradam graciosamente sem nunca interromper a análise principal.
"""
from __future__ import annotations

import io
import logging
import math
import struct
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import httpx
import numpy as np
from PIL import Image, ImageDraw

from app.services import area_analysis as aa
from app.services import area_model
from app.services import area_vision as av

logger = logging.getLogger(__name__)

AWS_S2_STAC_URL = "https://earth-search.aws.element84.com/v1/search"
MPC_STAC_URL = "https://planetarycomputer.microsoft.com/api/stac/v1/search"
MPC_SIGN_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/sign"

S2_ATTRIBUTION = "Copernicus Sentinel-2 L2A (AWS Open Data)"
S1_ATTRIBUTION = "Copernicus Sentinel-1 RTC (Microsoft Planetary Computer)"

# Semáforo dedicado para AWS S3 / Azure Blob (alta vazão para leitura paralela de bandas COG)
_CLOUD_SEM = threading.Semaphore(14)

# Cache em memória de tokens SAS da Microsoft Planetary Computer por (host, container)
_SAS_CACHE_TTL_S = 2400.0  # 40 min (tokens SAS MPC valem ~60 min)
_SAS_CACHE_LOCK = threading.Lock()
_SAS_CACHE: dict[tuple[str, str], tuple[float, str]] = {}


def clear_sas_cache() -> None:
    """Limpa o cache em memória de tokens SAS da Microsoft Planetary Computer."""
    with _SAS_CACHE_LOCK:
        _SAS_CACHE.clear()


def _sas_cache_key(href: str) -> tuple[str, str] | None:
    parts = urlsplit(href)
    if not parts.netloc:
        return None
    segs = [seg for seg in parts.path.split("/") if seg]
    if not segs:
        return None
    return (parts.netloc.lower(), segs[0])


def _sign_mpc_href(client: httpx.Client, href: str, *, force_refresh: bool = False) -> str:
    """Assina um asset Azure Blob da Planetary Computer reutilizando o token SAS por container."""
    key = _sas_cache_key(href)
    now = time.monotonic()
    if key is not None and not force_refresh:
        with _SAS_CACHE_LOCK:
            entry = _SAS_CACHE.get(key)
        if entry is not None and entry[0] > now:
            parts = urlsplit(href)
            return urlunsplit((parts.scheme, parts.netloc, parts.path, entry[1], parts.fragment))

    signed_href = _cloud_request(
        client,
        "GET",
        f"{MPC_SIGN_URL}?href={quote(href, safe='')}",
    ).json()["href"]

    signed_parts = urlsplit(signed_href)
    if key is not None and signed_parts.query:
        with _SAS_CACHE_LOCK:
            _SAS_CACHE[key] = (now + _SAS_CACHE_TTL_S, signed_parts.query)
    return signed_href


def _cloud_request(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    max_retries: int = 3,
    sleep_fn: Any = time.sleep,
) -> httpx.Response:
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            with _CLOUD_SEM:
                resp = client.request(method, url, headers=headers, json=json_body)
            if resp.status_code in av.RETRY_STATUSES and attempt + 1 < max_retries:
                sleep_fn(min(0.6 * (2 ** attempt), 6.0))
                continue
            resp.raise_for_status()
            return resp
        except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as exc:
            last_exc = exc
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
            if status is not None and status not in av.RETRY_STATUSES:
                raise
            if attempt + 1 >= max_retries:
                raise
            sleep_fn(min(0.6 * (2 ** attempt), 6.0))
    assert last_exc is not None
    raise last_exc

_TIFF_TYPES = {
    1: ("B", 1),
    2: ("c", 1),
    3: ("H", 2),
    4: ("I", 4),
    5: ("II", 8),
    12: ("d", 8),
    16: ("Q", 8),
}


# --------------------------------------------------------------------------- Leitor COG puro (uint8 / uint16 / float32)

def _unpredict_tile(raw: bytes, th: int, tw: int, bps: int, sample_fmt: int, predictor: int) -> np.ndarray:
    """Decodifica um bloco TIFF (uint8, uint16, int16 ou float32) aplicando predictor 1, 2 ou 3."""
    if bps == 8:
        arr = np.frombuffer(raw, dtype=np.uint8).reshape(th, tw).copy()
        if predictor == 2:
            arr = np.cumsum(arr, axis=1, dtype=np.uint8)
        return arr.astype(np.float32)

    if bps == 16:
        dtype = np.int16 if sample_fmt == 2 else np.uint16
        arr = np.frombuffer(raw, dtype=dtype).reshape(th, tw).copy()
        if predictor == 2:
            arr = np.cumsum(arr, axis=1, dtype=dtype)
        return arr.astype(np.float32)

    if bps == 32 and sample_fmt == 3:
        if predictor == 3:
            # TIFF Tech Note 3: horizontal differencing byte a byte + separação planar MSB -> LSB
            b = np.frombuffer(raw, dtype=np.uint8).reshape(th, 4 * tw).copy()
            b = np.cumsum(b, axis=1, dtype=np.uint8)
            reordered = b.reshape(th, 4, tw).transpose(0, 2, 1).copy()
            return reordered.view(">f4").reshape(th, tw).astype(np.float32)
        return np.frombuffer(raw, dtype="<f4").reshape(th, tw).astype(np.float32)

    raise ValueError(f"Formato COG não suportado: bps={bps}, sample_fmt={sample_fmt}, predictor={predictor}")


def _decompress_lzw_tile(payload: bytes, expected_bytes: int) -> bytes:
    """Descompacta um bloco raw LZW (TIFF compression=5) usando o decodificador C `libtiff` nativo do Pillow."""
    entries = (
        (256, 4, 1, expected_bytes),
        (257, 4, 1, 1),
        (258, 3, 1, 8),
        (259, 3, 1, 5),
        (262, 3, 1, 1),
        (273, 4, 1, 8 + 2 + 8 * 12 + 4),
        (278, 4, 1, 1),
        (279, 4, 1, len(payload)),
    )
    hdr = bytearray(struct.pack("<2sHIH", b"II", 42, 8, len(entries)))
    for tag, typ, cnt, val in entries:
        vbytes = struct.pack("<H2x" if typ == 3 else "<I", val)
        hdr.extend(struct.pack("<HHI4s", tag, typ, cnt, vbytes))
    hdr.extend(struct.pack("<I", 0))
    hdr.extend(payload)
    with Image.open(io.BytesIO(bytes(hdr))) as im:
        return im.tobytes()


def lonlat_to_web_mercator(lon: np.ndarray, lat: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Converte WGS84 (graus) para Web Mercator `EPSG:3857` (metros) em lote."""
    r_major = 6_378_137.0
    lat_clamped = np.clip(lat, -85.05112878, 85.05112878)
    mx = r_major * np.radians(lon)
    my = r_major * np.log(np.tan(np.pi / 4.0 + np.radians(lat_clamped) / 2.0))
    return mx, my


class _GenericCogReader:
    """Leitor leve de Cloud-Optimized GeoTIFF single-band (uint8, uint16, float32) via HTTP Range."""

    def __init__(self, client: httpx.Client, url: str, *, sleep_fn: Any = time.sleep) -> None:
        self.client = client
        self.url = url
        self.sleep_fn = sleep_fn
        head = self._range(0, 262_144)
        if len(head) < 16 or head[:2] != b"II":
            raise ValueError("Cabeçalho TIFF inválido.")
        ver = struct.unpack_from("<H", head, 2)[0]
        self.big = ver == 43
        if ver not in (42, 43):
            raise ValueError(f"Versão TIFF não suportada: {ver}")
        if self.big:
            ifd_off = struct.unpack_from("<Q", head, 8)[0]
        else:
            ifd_off = struct.unpack_from("<I", head, 4)[0]

        def need(off: int, size: int) -> bytes:
            if off + size <= len(head):
                return head[off:off + size]
            return self._range(off, size)

        if self.big:
            n_entries = struct.unpack_from("<Q", need(ifd_off, 8), 0)[0]
            entry_sz = 20
            table = need(ifd_off + 8, n_entries * entry_sz)
        else:
            n_entries = struct.unpack_from("<H", need(ifd_off, 2), 0)[0]
            entry_sz = 12
            table = need(ifd_off + 2, n_entries * entry_sz)

        self.tags: dict[int, tuple[int, int, bytes]] = {}
        for i in range(n_entries):
            row = table[i * entry_sz:(i + 1) * entry_sz]
            if self.big:
                tag, typ, cnt = struct.unpack_from("<HHQ", row, 0)
                val_raw = row[12:20]
            else:
                tag, typ, cnt = struct.unpack_from("<HHI", row, 0)
                val_raw = row[8:12]
            self.tags[tag] = (typ, cnt, val_raw)

        def read_tag(tag: int, default: Any = None) -> Any:
            if tag not in self.tags:
                return default
            typ, cnt, val_raw = self.tags[tag]
            if typ not in _TIFF_TYPES:
                return default
            fmt_ch, elem_sz = _TIFF_TYPES[typ]
            total_sz = elem_sz * cnt
            inline_lim = 8 if self.big else 4
            if total_sz <= inline_lim:
                buf = val_raw[:total_sz]
            else:
                off = struct.unpack_from("<Q" if self.big else "<I", val_raw, 0)[0]
                buf = need(off, total_sz)
            if fmt_ch == "II":
                vals = struct.unpack_from(f"<{cnt * 2}I", buf, 0)
                return tuple(vals[k] / vals[k + 1] if vals[k + 1] else 0.0 for k in range(0, len(vals), 2))
            return struct.unpack_from(f"<{cnt}{fmt_ch}", buf, 0)

        self.width = int(read_tag(256, (0,))[0])
        self.height = int(read_tag(257, (0,))[0])
        self.bps = int(read_tag(258, (8,))[0])
        self.compression = int(read_tag(259, (1,))[0])
        self.predictor = int(read_tag(317, (1,))[0])
        self.tile_w = int(read_tag(322, (0,))[0])
        self.tile_h = int(read_tag(323, (0,))[0])
        self.sample_fmt = int(read_tag(339, (1,))[0])
        if self.tile_w <= 0 or self.tile_h <= 0:
            raise ValueError("GeoTIFF não está em formato tiled/COG.")
        self.tiles_x = math.ceil(self.width / self.tile_w)
        self.tiles_y = math.ceil(self.height / self.tile_h)

        self.tile_offsets = read_tag(324) or ()
        self.tile_counts = read_tag(325) or ()
        scale = read_tag(33550) or (10.0, 10.0, 0.0)
        tie = read_tag(33922) or (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
        self.step_x = float(scale[0])
        self.step_y = float(scale[1])
        self.origin_ux = float(tie[3]) - float(tie[0]) * self.step_x
        self.origin_uy = float(tie[4]) + float(tie[1]) * self.step_y

        self.epsg = self._parse_epsg(read_tag(34735))
        if self.epsg in (3857, 4326):
            self.zone, self.south = 0, False
        else:
            self.zone, self.south = av.epsg_to_utm_zone(self.epsg)

    def _parse_epsg(self, gk: tuple[int, ...] | None) -> int | None:
        if not gk or len(gk) < 8:
            return None
        n_keys = int(gk[3])
        for i in range(n_keys):
            base = 4 + i * 4
            if base + 3 >= len(gk):
                break
            key_id, tiff_tag, _count, val = gk[base:base + 4]
            if key_id == 3072 and tiff_tag == 0:
                return int(val)
        return None

    def _range(self, start: int, length: int) -> bytes:
        resp = _cloud_request(
            self.client,
            "GET",
            self.url,
            headers={"Range": f"bytes={start}-{start + length - 1}"},
            sleep_fn=self.sleep_fn,
        )
        return resp.content

    def _decode_tile(self, payload: bytes) -> np.ndarray:
        if self.compression in (8, 32946):
            raw = zlib.decompress(payload)
        elif self.compression == 50000:
            import zstandard

            raw = zstandard.ZstdDecompressor().decompressobj().decompress(payload)
        elif self.compression == 5:
            expected_bytes = self.tile_h * self.tile_w * max(self.bps // 8, 1)
            raw = _decompress_lzw_tile(payload, expected_bytes)
        elif self.compression == 1:
            raw = payload
        else:
            raise ValueError(f"Compressão TIFF não suportada: {self.compression}")
        return _unpredict_tile(raw, self.tile_h, self.tile_w, self.bps, self.sample_fmt, self.predictor)

    def _project_lonlat(self, lon: np.ndarray, lat: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        if self.epsg == 3857:
            return lonlat_to_web_mercator(lon, lat)
        if self.epsg == 4326:
            return lon, lat
        return area_model.lonlat_to_utm(lon, lat, self.zone, self.south)

    def sample_lonlat_grid(
        self,
        west: float,
        south: float,
        east: float,
        north: float,
        grid_w: int,
        grid_h: int,
    ) -> np.ndarray:
        """Lê apenas os blocos COG que cobrem a grade WGS84 (grid_h x grid_w) e amostra via vizinho mais próximo."""
        lons = np.linspace(west + (east - west) / (2 * grid_w), east - (east - west) / (2 * grid_w), grid_w)
        lats = np.linspace(north - (north - south) / (2 * grid_h), south + (north - south) / (2 * grid_h), grid_h)
        lon_g, lat_g = np.meshgrid(lons, lats)
        ux, uy = self._project_lonlat(lon_g.ravel(), lat_g.ravel())
        cols = np.floor((ux - self.origin_ux) / self.step_x).astype(np.int64)
        rows = np.floor((self.origin_uy - uy) / self.step_y).astype(np.int64)

        valid = (cols >= 0) & (cols < self.width) & (rows >= 0) & (rows < self.height)
        out = np.full(grid_h * grid_w, np.nan, dtype=np.float32)
        if not np.any(valid):
            return out.reshape(grid_h, grid_w)

        v_idx = np.nonzero(valid)[0]
        v_cols = cols[valid]
        v_rows = rows[valid]
        txs = v_cols // self.tile_w
        tys = v_rows // self.tile_h
        t_ids = tys * self.tiles_x + txs
        unique_tids = [int(t) for t in np.unique(t_ids)]

        offsets_map = {tid: int(self.tile_offsets[tid]) for tid in unique_tids if tid < len(self.tile_offsets)}
        counts_map = {tid: int(self.tile_counts[tid]) for tid in unique_tids if tid < len(self.tile_counts)}
        items = [(0, 0, tid) for tid in unique_tids if counts_map.get(tid, 0) > 0]
        if not items:
            return out.reshape(grid_h, grid_w)

        groups = av.coalesce_byte_ranges(items, offsets_map, counts_map)
        decoded: dict[int, np.ndarray] = {}
        for grp in groups:
            start = offsets_map[grp[0][2]]
            end = max(offsets_map[it[2]] + counts_map[it[2]] for it in grp)
            blob = self._range(start, end - start)
            for _ty, _tx, tid in grp:
                rel = offsets_map[tid] - start
                ln = counts_map[tid]
                decoded[tid] = self._decode_tile(blob[rel:rel + ln])

        for tid in unique_tids:
            tile_arr = decoded.get(tid)
            if tile_arr is None:
                continue
            pick = t_ids == tid
            lr = v_rows[pick] % self.tile_h
            lc = v_cols[pick] % self.tile_w
            out[v_idx[pick]] = tile_arr[lr, lc]
        return out.reshape(grid_h, grid_w)


# --------------------------------------------------------------------------- Busca e extração Sentinel-2 + Sentinel-1

def _pick_spaced_monthly_features(features: list[dict[str, Any]], max_dates: int) -> list[dict[str, Any]]:
    """Escolhe até `max_dates` cenas mais limpas, distribuídas ao longo dos 12 meses (águas, transição, seca, recente)."""
    by_month: dict[str, dict[str, Any]] = {}
    for feat in features:
        props = feat.get("properties") or {}
        dt = str(props.get("datetime") or "")[:10]
        if len(dt) < 7:
            continue
        ym = dt[:7]
        cc = float(props.get("eo:cloud_cover", 99.0))
        if ym not in by_month or cc < float((by_month[ym].get("properties") or {}).get("eo:cloud_cover", 99.0)):
            by_month[ym] = feat
    months = sorted(by_month.keys())
    if len(months) <= max_dates:
        return [by_month[m] for m in months]
    # Seleção uniforme garantindo primeiro e último mês (mais recente!)
    idxs = sorted({int(round(i * (len(months) - 1) / (max_dates - 1))) for i in range(max_dates)})
    return [by_month[months[i]] for i in idxs]


def _rasterize_shape_mask(shape: dict[str, Any], west: float, south: float, east: float, north: float, gw: int, gh: int) -> np.ndarray:
    im = Image.new("L", (gw, gh), 0)
    dr = ImageDraw.Draw(im)
    to_px = lambda p: ((p[0] - west) / (east - west) * gw, (north - p[1]) / (north - south) * gh)  # noqa: E731
    for poly in shape.get("coordinates") or []:
        outer, *holes = poly
        dr.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            dr.polygon([to_px(p) for p in hole], fill=0)
    return np.asarray(im, dtype=np.uint8) > 0


def _fetch_s2_series(
    client: httpx.Client,
    bbox_perim: tuple[float, float, float, float],
    bounds: tuple[float, float, float, float],
    gw: int,
    gh: int,
    inside: np.ndarray,
    *,
    max_dates: int = 6,
    end_dt: datetime | None = None,
) -> dict[str, Any]:
    w, s, e, n = bounds
    now = end_dt or datetime.now(timezone.utc)
    start_12m = now - timedelta(days=370)
    mid_6m = now - timedelta(days=185)
    windows = ((start_12m, mid_6m), (mid_6m, now))

    def _query_window(win: tuple[datetime, datetime]) -> list[dict[str, Any]]:
        a_dt, b_dt = win
        resp = _cloud_request(
            client,
            "POST",
            AWS_S2_STAC_URL,
            json_body={
                "collections": ["sentinel-2-l2a"],
                "bbox": list(bbox_perim),
                "datetime": f"{a_dt.strftime('%Y-%m-%dT00:00:00Z')}/{b_dt.strftime('%Y-%m-%dT23:59:59Z')}",
                "query": {"eo:cloud_cover": {"lt": 60}},
                "limit": 40,
            },
        )
        return resp.json().get("features") or []

    feats: list[dict[str, Any]] = []
    if isinstance(client, httpx.Client):
        with ThreadPoolExecutor(max_workers=2) as qpool:
            for chunk_feats in qpool.map(_query_window, windows):
                feats.extend(chunk_feats)
    else:
        for win in windows:
            feats.extend(_query_window(win))

    picked = _pick_spaced_monthly_features(feats, max_dates=max_dates)
    dates: list[str] = []
    rgb_list: list[np.ndarray] = []
    ndvi_list: list[np.ndarray] = []
    evi2_list: list[np.ndarray] = []
    bsi_list: list[np.ndarray] = []
    msavi_list: list[np.ndarray] = []
    ndre_list: list[np.ndarray] = []

    def _read_date(
        feat: dict[str, Any],
    ) -> tuple[str, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None:
        dt = str((feat.get("properties") or {}).get("datetime") or "")[:10]
        assets = feat.get("assets") or {}
        if not all(k in assets for k in ("red", "green", "blue", "nir", "swir16", "scl")):
            return None
        scl = _GenericCogReader(client, assets["scl"]["href"]).sample_lonlat_grid(w, s, e, n, gw, gh)
        valid = np.isin(np.nan_to_num(scl, nan=0.0).astype(np.int32), [4, 5, 6, 7])
        if inside.any() and float(np.mean(valid[inside])) < 0.65:
            return None

        core_keys = ["red", "green", "blue", "nir", "swir16"]
        has_ndre = "nir08" in assets and "rededge1" in assets
        all_keys = core_keys + (["nir08", "rededge1"] if has_ndre else [])

        def _read_band(k: str) -> tuple[str, np.ndarray | None]:
            try:
                arr = _GenericCogReader(client, assets[k]["href"]).sample_lonlat_grid(w, s, e, n, gw, gh) / 10000.0
                return k, arr
            except Exception as exc:
                if k in ("nir08", "rededge1"):
                    logger.debug("NDRE indisponível para %s (%s): %s", dt, k, exc)
                    return k, None
                raise

        with ThreadPoolExecutor(max_workers=len(all_keys)) as bpool:
            loaded = dict(bpool.map(_read_band, all_keys))

        r_b = loaded["red"]
        g_b = loaded["green"]
        b_b = loaded["blue"]
        nir_b = loaded["nir"]
        swir_b = loaded["swir16"]
        assert r_b is not None and g_b is not None and b_b is not None and nir_b is not None and swir_b is not None

        ndvi = (nir_b - r_b) / np.maximum(nir_b + r_b, 1e-4)
        evi2 = 2.5 * (nir_b - r_b) / np.maximum(nir_b + 2.4 * r_b + 1.0, 1e-4)
        bsi = ((swir_b + r_b) - (nir_b + b_b)) / np.maximum((swir_b + r_b) + (nir_b + b_b), 1e-4)
        msavi_disc = np.maximum((2.0 * nir_b + 1.0) ** 2 - 8.0 * (nir_b - r_b), 0.0)
        msavi = 0.5 * (2.0 * nir_b + 1.0 - np.sqrt(msavi_disc))

        ndre = np.full((gh, gw), np.nan, dtype=np.float32)
        if has_ndre and loaded.get("nir08") is not None and loaded.get("rededge1") is not None:
            b8a, b05 = loaded["nir08"], loaded["rededge1"]
            assert b8a is not None and b05 is not None
            ndre_raw = (b8a - b05) / np.maximum(b8a + b05, 1e-4)
            ndre = np.where(valid, np.clip(ndre_raw, -0.5, 1.0), np.nan).astype(np.float32)

        ndvi = np.where(valid, np.clip(ndvi, -0.5, 1.0), np.nan).astype(np.float32)
        evi2 = np.where(valid, np.clip(evi2, -0.5, 1.2), np.nan).astype(np.float32)
        bsi = np.where(valid, np.clip(bsi, -1.0, 1.0), np.nan).astype(np.float32)
        msavi = np.where(valid, np.clip(msavi, -0.5, 1.0), np.nan).astype(np.float32)
        rgb_raw = np.nan_to_num(np.stack([r_b, g_b, b_b], axis=-1), nan=0.0, posinf=1.0, neginf=0.0)
        rgb_u8 = av.stretch_rgb_cielab(
            np.clip(rgb_raw * 3.0 * 255.0, 0.0, 255.0).astype(np.uint8),
            clear_mask=inside & valid if np.any(inside & valid) else valid,
        )
        return dt, rgb_u8, ndvi, evi2, bsi, msavi, ndre

    with ThreadPoolExecutor(max_workers=min(3, max(1, len(picked)))) as pool:
        for res in pool.map(lambda f: _safe_call(_read_date, f), picked):
            if res is not None:
                dt, rgb_u8, ndvi, evi2, bsi, msavi, ndre = res
                dates.append(dt)
                rgb_list.append(rgb_u8)
                ndvi_list.append(ndvi)
                evi2_list.append(evi2)
                bsi_list.append(bsi)
                msavi_list.append(msavi)
                ndre_list.append(ndre)

    if not dates:
        return {"available": False, "dates": []}
    order = np.argsort(dates)
    dates = [dates[i] for i in order]
    rgb_arr = np.stack([rgb_list[i] for i in order], axis=0)
    ndvi_arr = np.stack([ndvi_list[i] for i in order], axis=0)
    evi2_arr = np.stack([evi2_list[i] for i in order], axis=0)
    bsi_arr = np.stack([bsi_list[i] for i in order], axis=0)
    msavi_arr = np.stack([msavi_list[i] for i in order], axis=0)
    ndre_arr = np.stack([ndre_list[i] for i in order], axis=0)
    farm_ref_ndvi = [
        round(float(np.nanpercentile(ndvi_arr[t][inside], 80)), 3) if np.any(np.isfinite(ndvi_arr[t][inside])) else 0.0
        for t in range(len(dates))
    ]
    farm_ref_evi2 = [
        round(float(np.nanpercentile(evi2_arr[t][inside], 80)), 3) if np.any(np.isfinite(evi2_arr[t][inside])) else 0.0
        for t in range(len(dates))
    ]
    return {
        "available": True,
        "dates": dates,
        "rgb": rgb_arr,
        "ndvi": ndvi_arr,
        "evi2": evi2_arr,
        "bsi": bsi_arr,
        "msavi": msavi_arr,
        "ndre": ndre_arr,
        "farm_ref_ndvi": farm_ref_ndvi,
        "farm_ref_evi2": farm_ref_evi2,
    }


def _fetch_s1_radar(
    client: httpx.Client,
    bbox_perim: tuple[float, float, float, float],
    bounds: tuple[float, float, float, float],
    gw: int,
    gh: int,
    inside: np.ndarray,
    *,
    max_scenes: int = 3,
    end_dt: datetime | None = None,
) -> dict[str, Any]:
    w, s, e, n = bounds
    now = end_dt or datetime.now(timezone.utc)
    start_6m = now - timedelta(days=190)
    resp = _cloud_request(
        client,
        "POST",
        MPC_STAC_URL,
        json_body={
            "collections": ["sentinel-1-rtc"],
            "bbox": list(bbox_perim),
            "datetime": f"{start_6m.strftime('%Y-%m-%dT00:00:00Z')}/{now.strftime('%Y-%m-%dT23:59:59Z')}",
            "limit": 12,
        },
    )
    feats = resp.json().get("features") or []
    if not feats:
        return {"available": False}
    step = max(1, len(feats) // max_scenes)
    picked = feats[::step][:max_scenes]

    def _read_s1_band(raw_href: str) -> np.ndarray:
        signed = _sign_mpc_href(client, raw_href)
        try:
            return _GenericCogReader(client, signed).sample_lonlat_grid(w, s, e, n, gw, gh)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 403:
                signed = _sign_mpc_href(client, raw_href, force_refresh=True)
                return _GenericCogReader(client, signed).sample_lonlat_grid(w, s, e, n, gw, gh)
            raise

    valid_feats = [f for f in picked if "vh" in (f.get("assets") or {}) and "vv" in (f.get("assets") or {})]
    if not valid_feats:
        return {"available": False}

    # Pré-aquece o token SAS do container uma única vez antes de paralelizar as bandas
    _sign_mpc_href(client, valid_feats[0]["assets"]["vh"]["href"])

    def _read_s1_scene(feat: dict[str, Any]) -> tuple[str, np.ndarray, np.ndarray]:
        assets = feat["assets"]
        dt = str((feat.get("properties") or {}).get("datetime") or "")[:10]
        with ThreadPoolExecutor(max_workers=2) as sp:
            f_vh = sp.submit(_read_s1_band, assets["vh"]["href"])
            f_vv = sp.submit(_read_s1_band, assets["vv"]["href"])
            vh_lin, vv_lin = f_vh.result(), f_vv.result()
        vh_db = np.where(vh_lin > 1e-6, 10.0 * np.log10(np.maximum(vh_lin, 1e-6)), np.nan).astype(np.float32)
        vv_db = np.where(vv_lin > 1e-6, 10.0 * np.log10(np.maximum(vv_lin, 1e-6)), np.nan).astype(np.float32)
        return dt, vh_db, vv_db

    vhs: list[np.ndarray] = []
    vvs: list[np.ndarray] = []
    s1_dates: list[str] = []
    with ThreadPoolExecutor(max_workers=min(3, len(valid_feats))) as pool:
        for res in pool.map(lambda f: _safe_call(_read_s1_scene, f), valid_feats):
            if res is not None:
                dt, vh_db, vv_db = res
                vhs.append(vh_db)
                vvs.append(vv_db)
                s1_dates.append(dt)

    if not vhs:
        return {"available": False}
    vh_med = np.nanmedian(np.stack(vhs, axis=0), axis=0).astype(np.float32)
    vv_med = np.nanmedian(np.stack(vvs, axis=0), axis=0).astype(np.float32)
    vh_vv = (vh_med - vv_med).astype(np.float32)
    farm_vh_med = (
        round(float(np.nanmedian(vh_med[inside])), 1)
        if np.any(np.isfinite(vh_med[inside]))
        else -18.0
    )
    return {
        "available": True,
        "dates": sorted(s1_dates),
        "vh_db": vh_med,
        "vv_db": vv_med,
        "vh_vv": vh_vv,
        "farm_vh_med": farm_vh_med,
    }


def _safe_call(fn: Any, *args: Any, **kwargs: Any) -> Any:
    try:
        return fn(*args, **kwargs)
    except Exception as exc:
        logger.debug("Leitura temporal auxiliar ignorada (%s): %s", getattr(fn, "__name__", "fn"), exc)
        return None


def fetch_temporal_evidence(
    shape: dict[str, Any],
    *,
    max_dates: int = 4,
    max_s1_scenes: int = 2,
    max_grid_side: int = 280,
    timeout_s: float = 18.0,
    client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Obtém série temporal recente (Sentinel-2 AWS + Radar Sentinel-1 Planetary Computer) a custo zero de GEE.

    Retorna sempre um dicionário seguro (`available: bool`), degradando graciosamente se alguma fonte falhar.
    """
    t0 = time.monotonic()
    norm = aa.normalize_geometry(shape)
    w0, s0, e0, n0 = aa.geometry_bounds(norm)
    span_x = max(e0 - w0, 0.002)
    span_y = max(n0 - s0, 0.002)
    pad_x = min(0.01, max(0.0025, span_x * 0.35))
    pad_y = min(0.01, max(0.0025, span_y * 0.35))
    bounds = (w0 - pad_x, s0 - pad_y, e0 + pad_x, n0 + pad_y)
    w, s, e, n = bounds

    # Grade de trabalho leve (~10–25 m/px, máx. 280 px no maior lado -> < 400 KB por banda)
    step_deg = max(0.0001, max(e - w, n - s) / float(max_grid_side))
    gw = max(32, min(max_grid_side, int(round((e - w) / step_deg))))
    gh = max(32, min(max_grid_side, int(round((n - s) / step_deg))))
    inside = _rasterize_shape_mask(norm, w, s, e, n, gw, gh)

    own = client is None
    http = client or httpx.Client(
        timeout=httpx.Timeout(timeout_s, connect=8.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=24, max_keepalive_connections=16),
    )
    try:
        s2: dict[str, Any] = {"available": False, "dates": []}
        s1: dict[str, Any] = {"available": False}

        def _run_s2() -> dict[str, Any]:
            try:
                return _fetch_s2_series(http, (w0, s0, e0, n0), bounds, gw, gh, inside, max_dates=max_dates)
            except Exception as exc:
                logger.warning("Sentinel-2 AWS indisponível para evidência temporal: %s", exc)
                return {"available": False, "dates": []}

        def _run_s1() -> dict[str, Any]:
            try:
                return _fetch_s1_radar(http, (w0, s0, e0, n0), bounds, gw, gh, inside, max_scenes=max_s1_scenes)
            except Exception as exc:
                logger.warning("Sentinel-1 Planetary Computer indisponível para evidência radar: %s", exc)
                return {"available": False}

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_s2 = pool.submit(_run_s2)
            f_s1 = pool.submit(_run_s1)
            s2 = f_s2.result()
            s1 = f_s1.result()
    finally:
        if own:
            http.close()

    attributions = []
    if s2.get("available"):
        attributions.append(S2_ATTRIBUTION)
    if s1.get("available"):
        attributions.append(S1_ATTRIBUTION)

    return {
        "available": bool(s2.get("available") or s1.get("available")),
        "bounds": bounds,
        "grid_shape": (gh, gw),
        "inside": inside,
        "s2": s2,
        "s1": s1,
        "attribution": " · ".join(attributions),
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


_ORIG_FETCH_TEMPORAL = fetch_temporal_evidence


def summarize_polygon_temporal(temporal: dict[str, Any], polygon_geojson: dict[str, Any]) -> dict[str, Any] | None:
    """Extrai métricas fenológicas (EVI2, NDVI, BSI) e radar (VH/VV dB) para um polígono específico."""
    if not temporal or not temporal.get("available"):
        return None
    w, s, e, n = temporal["bounds"]
    gh, gw = temporal["grid_shape"]
    norm = aa.normalize_geometry(polygon_geojson)
    mask = _rasterize_shape_mask(norm, w, s, e, n, gw, gh)
    if not np.any(mask):
        return None

    ys, xs = np.where(mask)
    out: dict[str, Any] = {
        "mask": mask,
        "bbox_grid": [int(xs.min()), int(ys.min()), int(xs.max()), int(ys.max())],
    }

    s2 = temporal.get("s2") or {}
    if s2.get("available") and s2.get("dates"):
        dates = s2["dates"]
        ndvi_curve = [
            round(float(np.nanmedian(s2["ndvi"][t][mask])), 3) if np.any(np.isfinite(s2["ndvi"][t][mask])) else 0.0
            for t in range(len(dates))
        ]
        evi2_curve = [
            round(float(np.nanmedian(s2["evi2"][t][mask])), 3) if np.any(np.isfinite(s2["evi2"][t][mask])) else 0.0
            for t in range(len(dates))
        ]
        bsi_curve = [
            round(float(np.nanmedian(s2["bsi"][t][mask])), 3) if np.any(np.isfinite(s2["bsi"][t][mask])) else 0.0
            for t in range(len(dates))
        ]
        drops = [round(ndvi_curve[i] - ndvi_curve[i + 1], 3) for i in range(len(ndvi_curve) - 1)]
        out.update({
            "dates": dates,
            "ndvi_curve": ndvi_curve,
            "evi2_curve": evi2_curve,
            "bsi_curve": bsi_curve,
            "farm_ref_ndvi": s2.get("farm_ref_ndvi") or [],
            "farm_ref_evi2": s2.get("farm_ref_evi2") or [],
            "ndvi_min": min(ndvi_curve),
            "ndvi_max": max(ndvi_curve),
            "ndvi_amp": round(max(ndvi_curve) - min(ndvi_curve), 3),
            "evi2_max": max(evi2_curve),
            "evi2_min": min(evi2_curve),
            "bsi_max": max(bsi_curve),
            "ndvi_recente": ndvi_curve[-1],
            "bsi_recente": bsi_curve[-1],
            "maior_queda_ndvi": max(drops) if drops else 0.0,
        })
        if "msavi" in s2:
            msavi_curve = [
                round(float(np.nanmedian(s2["msavi"][t][mask])), 3) if np.any(np.isfinite(s2["msavi"][t][mask])) else 0.0
                for t in range(len(dates))
            ]
            out.update({
                "msavi_curve": msavi_curve,
                "msavi_max": max(msavi_curve),
                "msavi_min": min(msavi_curve),
                "msavi_recente": msavi_curve[-1],
            })
        if "ndre" in s2:
            ndre_curve = [
                round(float(np.nanmedian(s2["ndre"][t][mask])), 3) if np.any(np.isfinite(s2["ndre"][t][mask])) else None
                for t in range(len(dates))
            ]
            ndre_valid = [v for v in ndre_curve if v is not None]
            if ndre_valid:
                out.update({
                    "ndre_curve": ndre_curve,
                    "ndre_max": max(ndre_valid),
                    "ndre_min": min(ndre_valid),
                    "ndre_recente": ndre_valid[-1],
                })

    s1 = temporal.get("s1") or {}
    if s1.get("available"):
        vh = s1["vh_db"][mask]
        vv = s1["vv_db"][mask]
        vh_vv = s1["vh_vv"][mask]
        out.update({
            "vh_db": round(float(np.nanmedian(vh)), 1) if np.any(np.isfinite(vh)) else None,
            "vv_db": round(float(np.nanmedian(vv)), 1) if np.any(np.isfinite(vv)) else None,
            "vh_vv_db": round(float(np.nanmedian(vh_vv)), 1) if np.any(np.isfinite(vh_vv)) else None,
            "farm_vh_med": s1.get("farm_vh_med"),
            "s1_dates": s1.get("dates") or [],
        })
    return out


def colorize_vh_db(vh_db: np.ndarray) -> np.ndarray:
    """Mapa de cor intuitivo para o Radar Sentinel-1 VH (em dB):
    bege (-23 dB = solo liso/área aberta), amarelo (-18 dB = pasto/cultura), verde-escuro (-12 dB = mata em pé)."""
    h = np.clip(np.nan_to_num(vh_db, nan=-18.0), -23.0, -10.5)
    stops = [
        (-23.0, 240, 232, 212),
        (-19.5, 234, 214, 145),
        (-16.5, 165, 206, 112),
        (-14.0, 62, 152, 74),
        (-10.5, 14, 72, 36),
    ]
    out = np.zeros((*h.shape, 3), dtype=np.uint8)
    for i in range(len(stops) - 1):
        h0, r0, g0, b0 = stops[i]
        h1, r1, g1, b1 = stops[i + 1]
        m = (h >= h0) & (h <= h1 if i == len(stops) - 2 else h < h1)
        if np.any(m):
            t = (h[m] - h0) / max(h1 - h0, 1e-5)
            out[m, 0] = (r0 + t * (r1 - r0)).astype(np.uint8)
            out[m, 1] = (g0 + t * (g1 - g0)).astype(np.uint8)
            out[m, 2] = (b0 + t * (b1 - b0)).astype(np.uint8)
    return out
