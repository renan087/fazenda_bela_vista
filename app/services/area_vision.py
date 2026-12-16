"""Detector determinístico de fileiras agrícolas multi-escala sobre CBERS-4A 2 m (CC-BY 4.0, INPE/BDC).

Como funciona (calibrado em Petrolina/PE, Patrocínio/MG, Mucuri/BA e Vale do São Francisco/BA, sem limiares
exclusivos de nenhum imóvel):
1. Busca cenas recentes CBERS-4A WPM 2 m (`CB4A-WPM-PCA-FUSED-1`, fallback `CB4A-WPM-L4-DN-1`) via STAC INPE/BDC.
2. Lê parcialmente o BigTIFF COG apenas no retângulo do imóvel, coalescendo intervalos HTTP Range próximos
   (lacuna <= 256 KB, bloco <= 8 MB), com semáforo global (<= 2 conexões), retries exponenciais para 429/5xx/timeout
   e cache local em `/tmp/sisgeo_cbers_cache` com teto de armazenamento.
3. Mascara pixels sem dado (`nodata`), nuvens brilhantes e sombras profundas; aplica equalização robusta `P2–P98`.
4. Varre o perímetro de forma INDEPENDENTE (não depende de dúvidas do classificador 10 m) em múltiplas escalas
   (`112 m` e `176 m`, passo `16 m`), combinando:
   - Concentração harmônica `fft_conc` e Z-score log-espectral `fft_log_z` na banda física de fileiras (`4,5 m a 20 m`);
   - Coerência direcional do Structure Tensor (`coherence`);
   - Rugosidade local em blocos de `10 m` (`local_std_10m`, descartando solo liso / água);
   - Fenologia Sentinel-2 (`evidence` / `solo_frac` / `ndvi_p10`) quando disponível, descartando pivôs de lavoura anual
     (alta circularidade ou fração relevante de solo exposto no ano) e pastagens arborizadas sem periodicidade harmônica.
5. Agrupa blocos candidatos contíguos na grade de 8 m, fecha falhas internas pequenas (ex.: pequenas clareiras/brejos
   internos) e vetoriza contornos ortogonais simplificados convertidos de UTM para WGS84 (`lon, lat`) recortados ao imóvel.
"""
from __future__ import annotations

import hashlib
import io
import logging
import math
import os
import struct
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from typing import Any

import httpx
import numpy as np
from PIL import Image, ImageDraw

from app.core.config import get_settings
from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

BDC_STAC_URL = "https://data.inpe.br/bdc/stac/v1"
CBERS_COLLECTIONS = ("CB4A-WPM-PCA-FUSED-1", "CB4A-WPM-L4-DN-1")
CBERS_LICENSE = "CC-BY 4.0"
CBERS_ATTRIBUTION = "Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)"

# Controle de rede e cache local
_NET_SEM = threading.Semaphore(6)
RANGE_GAP_BYTES = 262_144       # coalescência até 256 KB de lacuna
RANGE_MAX_BLOCK = 8_000_000     # blocos HTTP Range de no máximo 8 MB
MAX_RETRIES = 4
RETRY_STATUSES = {408, 425, 429, 500, 502, 503, 504}
CACHE_DIR = Path(os.environ.get("SISGEO_CBERS_CACHE_DIR", "/tmp/sisgeo_cbers_cache"))
CACHE_MAX_BYTES = 250 * 1024 * 1024  # 250 MB máximo em disco temporário
MAX_VISION_AREA_HA = 4_500.0         # proteção de memória/tempo para propriedades gigantescas

# Qualidade radiométrica da cena no recorte
MAX_NODATA_PCT = 25.0
MAX_CLOUD_PCT = 20.0

# Limiares multi-regionais invariantes à escala (validados em PE, MG e BA)
ROW_PERIOD_MIN_M = 4.5
ROW_PERIOD_MAX_M = 12.5         # espaçamento de fileiras agrícolas (café/citros/manga/uva: 4,5–12 m; evita rastos/bordas de >13 m)
MIN_RUGOSITY_10M = 0.042        # descarta solo nu liso / lâmina d'água
STRONG_LOG_Z = 5.50             # pico harmônico nítido de fileiras
STRONG_CONC_60 = 0.145          # concentração harmônica mínima na janela ~112 m
STRONG_CONC_96 = 0.125          # concentração harmônica mínima na janela ~176 m
BORDERLINE_LOG_Z = 4.95         # zona cinzenta -> candidato inconclusivo (escalonável para IA na Etapa 6)
BORDERLINE_CONC = 0.095
MIN_COHERENCE = 0.16            # anisotropia direcional mínima (ou compensada por alta concentração harmônica)
MIN_CANDIDATE_HA = 0.60         # área mínima de talhão perene detectado pela visão 2 m
PIVOT_CIRCULARITY = 0.78        # pivô central circular


# --------------------------------------------------------------------------- Projeção WGS84 <-> UTM (SIRGAS 2000 / WGS84)

def lonlat_to_utm(lon: float, lat: float, zone: int, south: bool = True) -> tuple[float, float]:
    """Converte WGS84 (lon, lat em graus) para UTM (easting, northing em metros)."""
    a = 6378137.0
    f = 1.0 / 298.257223563
    e2 = f * (2.0 - f)
    ep2 = e2 / (1.0 - e2)
    k0 = 0.9996
    lon0 = math.radians((zone - 1) * 6 - 180 + 3)
    phi = math.radians(lat)
    lam = math.radians(lon)
    sin_p, cos_p, tan_p = math.sin(phi), math.cos(phi), math.tan(phi)
    n_val = a / math.sqrt(1.0 - e2 * sin_p * sin_p)
    t_val = tan_p * tan_p
    c_val = ep2 * cos_p * cos_p
    a_val = cos_p * (lam - lon0)
    m_val = a * (
        (1.0 - e2 / 4.0 - 3.0 * e2**2 / 64.0 - 5.0 * e2**3 / 256.0) * phi
        - (3.0 * e2 / 8.0 + 3.0 * e2**2 / 32.0 + 45.0 * e2**3 / 1024.0) * math.sin(2.0 * phi)
        + (15.0 * e2**2 / 256.0 + 45.0 * e2**3 / 1024.0) * math.sin(4.0 * phi)
        - (35.0 * e2**3 / 3072.0) * math.sin(6.0 * phi)
    )
    x = k0 * n_val * (
        a_val
        + (1.0 - t_val + c_val) * a_val**3 / 6.0
        + (5.0 - 18.0 * t_val + t_val**2 + 72.0 * c_val - 58.0 * ep2) * a_val**5 / 120.0
    ) + 500_000.0
    y = k0 * (
        m_val
        + n_val * tan_p * (
            a_val**2 / 2.0
            + (5.0 - t_val + 9.0 * c_val + 4.0 * c_val**2) * a_val**4 / 24.0
            + (61.0 - 58.0 * t_val + t_val**2 + 600.0 * c_val - 330.0 * ep2) * a_val**6 / 720.0
        )
    )
    if south:
        y += 10_000_000.0
    return x, y


def utm_to_lonlat(easting: float, northing: float, zone: int, south: bool = True) -> tuple[float, float]:
    """Converte UTM (easting, northing em metros) de volta para WGS84 (lon, lat em graus), erro < 0,05 m."""
    a = 6378137.0
    f = 1.0 / 298.257223563
    e2 = f * (2.0 - f)
    ep2 = e2 / (1.0 - e2)
    k0 = 0.9996
    x = easting - 500_000.0
    y = (northing - 10_000_000.0) if south else northing
    lon0 = math.radians((zone - 1) * 6 - 180 + 3)

    m_val = y / k0
    mu = m_val / (a * (1.0 - e2 / 4.0 - 3.0 * e2**2 / 64.0 - 5.0 * e2**3 / 256.0))
    e1 = (1.0 - math.sqrt(1.0 - e2)) / (1.0 + math.sqrt(1.0 - e2))
    phi1 = (
        mu
        + (3.0 * e1 / 2.0 - 27.0 * e1**3 / 32.0) * math.sin(2.0 * mu)
        + (21.0 * e1**2 / 16.0 - 55.0 * e1**4 / 32.0) * math.sin(4.0 * mu)
        + (151.0 * e1**3 / 96.0) * math.sin(6.0 * mu)
        + (1097.0 * e1**4 / 512.0) * math.sin(8.0 * mu)
    )
    sin1, cos1, tan1 = math.sin(phi1), math.cos(phi1), math.tan(phi1)
    n1 = a / math.sqrt(1.0 - e2 * sin1 * sin1)
    t1 = tan1 * tan1
    c1 = ep2 * cos1 * cos1
    r1 = a * (1.0 - e2) / ((1.0 - e2 * sin1 * sin1) ** 1.5)
    d = x / (n1 * k0)

    lat = phi1 - (n1 * tan1 / r1) * (
        d**2 / 2.0
        - (5.0 + 3.0 * t1 + 10.0 * c1 - 4.0 * c1**2 - 9.0 * ep2) * d**4 / 24.0
        + (61.0 + 90.0 * t1 + 298.0 * c1 + 45.0 * t1**2 - 252.0 * ep2 - 3.0 * c1**2) * d**6 / 720.0
    )
    lon = lon0 + (
        d
        - (1.0 + 2.0 * t1 + c1) * d**3 / 6.0
        + (5.0 - 2.0 * c1 + 28.0 * t1 - 3.0 * c1**2 + 8.0 * ep2 + 24.0 * t1**2) * d**5 / 120.0
    ) / max(cos1, 1e-12)
    return math.degrees(lon), math.degrees(lat)


def epsg_to_utm_zone(epsg: int | None) -> tuple[int, bool]:
    """Extrai (zona_utm, hemisfério_sul) de códigos EPSG WGS84 / SIRGAS 2000 comuns no Brasil."""
    if not epsg:
        raise ValueError("Cena COG sem código EPSG GeoKey.")
    if 32701 <= epsg <= 32760:
        return epsg - 32700, True
    if 32601 <= epsg <= 32660:
        return epsg - 32600, False
    if 31978 <= epsg <= 31985:  # SIRGAS 2000 / UTM zone 18S..25S
        return epsg - 31960, True
    if 31972 <= epsg <= 31977:  # SIRGAS 2000 / UTM zone 18N..23N
        return epsg - 31954, False
    raise ValueError(f"EPSG não suportado para recorte CBERS: {epsg}")


# --------------------------------------------------------------------------- HTTP com retry/backoff e cache em disco

def _prune_cache(cache_dir: Path, max_bytes: int = CACHE_MAX_BYTES) -> None:
    try:
        if not cache_dir.exists():
            return
        files = [(p, p.stat()) for p in cache_dir.glob("*.npz") if p.is_file()]
        total = sum(st.st_size for _, st in files)
        if total <= max_bytes:
            return
        for p, st in sorted(files, key=lambda it: it[1].st_mtime):
            p.unlink(missing_ok=True)
            total -= st.st_size
            if total <= max_bytes * 0.8:
                break
    except Exception as exc:
        logger.debug("Limpeza de cache CBERS ignorada: %s", exc)


def _request_with_retry(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    max_retries: int = MAX_RETRIES,
    sleep_fn: Any = time.sleep,
) -> httpx.Response:
    """Executa requisição HTTP protegida por semáforo global (<= 2 conexões) e retry com backoff exponencial."""
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            with _NET_SEM:
                resp = client.request(method, url, headers=headers, json=json_body)
            if resp.status_code in RETRY_STATUSES:
                if attempt + 1 < max_retries:
                    retry_after = resp.headers.get("Retry-After")
                    wait = float(retry_after) if (retry_after and retry_after.isdigit()) else 0.9 * (2 ** attempt)
                    sleep_fn(min(wait, 12.0))
                    continue
            resp.raise_for_status()
            return resp
        except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as exc:
            last_exc = exc
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
            if status is not None and status not in RETRY_STATUSES:
                raise
            if attempt + 1 >= max_retries:
                raise
            sleep_fn(min(0.9 * (2 ** attempt), 12.0))
    assert last_exc is not None
    raise last_exc


def coalesce_byte_ranges(
    items: list[tuple[int, int, int]],
    offsets: dict[int, int],
    counts: dict[int, int],
    max_gap: int = RANGE_GAP_BYTES,
    max_block: int = RANGE_MAX_BLOCK,
) -> list[list[tuple[int, int, int]]]:
    """Agrupa tiles (ty, tx, tile_idx) contíguos no arquivo COG em poucos intervalos HTTP Range."""
    valid = [it for it in items if counts.get(it[2], 0) > 0]
    ordered = sorted(valid, key=lambda it: offsets[it[2]])
    groups: list[list[tuple[int, int, int]]] = []
    for it in ordered:
        ti = it[2]
        off, cnt = offsets[ti], counts[ti]
        if groups:
            first_off = offsets[groups[-1][0][2]]
            prev_ti = groups[-1][-1][2]
            prev_end = offsets[prev_ti] + counts[prev_ti]
            gap = off - prev_end
            span = (off + cnt) - first_off
            if 0 <= gap <= max_gap and span <= max_block:
                groups[-1].append(it)
                continue
        groups.append([it])
    return groups


# --------------------------------------------------------------------------- Leitor BigTIFF / Classic TIFF COG

class CogReader:
    """Leitor leve de Cloud-Optimized GeoTIFF (Classic TIFF magic=42 e BigTIFF magic=43, DEFLATE/uncompressed)."""

    def __init__(self, client: httpx.Client, url: str, *, sleep_fn: Any = time.sleep) -> None:
        self.client = client
        self.url = url
        self.sleep_fn = sleep_fn
        self.bytes_read = 0
        self.requests = 0
        self._lock = threading.Lock()

        head = self._range(0, 65536)
        if len(head) < 16 or head[:2] not in (b"II", b"MM"):
            raise ValueError("Cabeçalho TIFF inválido.")
        self.order = "<" if head[:2] == b"II" else ">"
        magic = struct.unpack(self.order + "H", head[2:4])[0]
        self.tags: dict[int, Any] = {}
        type_sizes = {1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 12: 8, 16: 8}
        type_codes = {1: "B", 2: "s", 3: "H", 4: "I", 12: "d", 16: "Q"}

        if magic == 43:  # BigTIFF
            off_sz, zero, ifd = struct.unpack(self.order + "HHQ", head[4:16])
            if off_sz != 8 or zero != 0:
                raise ValueError("Cabeçalho BigTIFF incompatível.")
            if ifd + 8 > len(head):
                buf = self._range(ifd, 8192)
                n = struct.unpack(self.order + "Q", buf[:8])[0]
                entries_raw = buf[8:8 + n * 20] if 8 + n * 20 <= len(buf) else self._range(ifd + 8, n * 20)
            else:
                n = struct.unpack(self.order + "Q", head[ifd:ifd + 8])[0]
                end_entries = ifd + 8 + n * 20
                entries_raw = head[ifd + 8:end_entries] if end_entries <= len(head) else self._range(ifd + 8, n * 20)
            entry_len, fmt, inline_max = 20, "HHQQ", 8
        elif magic == 42:  # Classic TIFF
            ifd = struct.unpack(self.order + "I", head[4:8])[0]
            if ifd + 2 > len(head):
                buf = self._range(ifd, 4096)
                n = struct.unpack(self.order + "H", buf[:2])[0]
                entries_raw = buf[2:2 + n * 12]
            else:
                n = struct.unpack(self.order + "H", head[ifd:ifd + 2])[0]
                end_entries = ifd + 2 + n * 12
                entries_raw = head[ifd + 2:end_entries] if end_entries <= len(head) else self._range(ifd + 2, n * 12)
            entry_len, fmt, inline_max = 12, "HHII", 4
        else:
            raise ValueError(f"Formato TIFF desconhecido (magic={magic}).")

        for i in range(n):
            entry = entries_raw[i * entry_len:(i + 1) * entry_len]
            tag, kind, cnt, val_or_off = struct.unpack(self.order + fmt, entry)
            sz = type_sizes.get(kind, 1) * cnt
            if sz <= inline_max:
                raw = entry[entry_len - inline_max:entry_len - inline_max + sz]
            elif val_or_off + sz <= len(head):
                raw = head[val_or_off:val_or_off + sz]
            elif tag in (324, 325):
                self.tags[tag] = ("LAZY", kind, cnt, val_or_off, sz)
                continue
            else:
                raw = self._range(val_or_off, sz)
            if kind == 2:
                self.tags[tag] = raw.decode("latin-1", errors="ignore").rstrip("\x00")
            elif kind in type_codes:
                self.tags[tag] = struct.unpack(self.order + type_codes[kind] * cnt, raw)
            else:
                self.tags[tag] = raw

        for req_tag in (256, 257, 322, 323, 324, 325, 33550, 33922):
            if req_tag not in self.tags:
                raise ValueError(f"Tag GeoTIFF obrigatória ausente: {req_tag}")

        self.width = int(self.tags[256][0])
        self.height = int(self.tags[257][0])
        self.tile_w = int(self.tags[322][0])
        self.tile_h = int(self.tags[323][0])
        self.samples = int(self.tags.get(277, (1,))[0])
        self.bits_per_sample = int(self.tags.get(258, (8,))[0])
        self.compression = int(self.tags.get(259, (1,))[0])  # 1=none, 8/32946=DEFLATE
        self.planar = int(self.tags.get(284, (1,))[0])
        self.predictor = int(self.tags.get(317, (1,))[0])
        scale = self.tags[33550]
        tie = self.tags[33922]
        self.step_x, self.step_y = float(scale[0]), float(scale[1])
        self.origin_x = float(tie[3]) - float(tie[0]) * self.step_x
        self.origin_y = float(tie[4]) + float(tie[1]) * self.step_y
        self.epsg = self._parse_epsg()

    def _parse_epsg(self) -> int | None:
        gk = self.tags.get(34735)
        if not gk:
            return None
        for i in range(4, len(gk) - 3, 4):
            key_id, loc, _cnt, val = gk[i:i + 4]
            if key_id == 3072 and loc == 0:
                return int(val)
        return None

    def _range(self, start: int, length: int) -> bytes:
        resp = _request_with_retry(
            self.client,
            "GET",
            self.url,
            headers={"Range": f"bytes={start}-{start + length - 1}"},
            sleep_fn=self.sleep_fn,
        )
        if resp.status_code == 200 and start > 0 and len(resp.content) > length * 2:
            data = resp.content[start:start + length]
        else:
            data = resp.content
        with self._lock:
            self.bytes_read += len(data)
            self.requests += 1
        return data

    def _load_tile_table(self, tag: int, indices: list[int]) -> dict[int, int]:
        val = self.tags[tag]
        if not (isinstance(val, tuple) and val and val[0] == "LAZY"):
            return {i: int(val[i]) for i in indices if 0 <= i < len(val)}
        _, kind, total_cnt, base_off, _sz = val
        item_sz = 8 if kind == 16 else 4
        code = "Q" if kind == 16 else "I"
        valid = [i for i in indices if 0 <= i < total_cnt]
        if not valid:
            return {}
        lo, hi = min(valid), max(valid)
        raw = self._range(base_off + lo * item_sz, (hi - lo + 1) * item_sz)
        out: dict[int, int] = {}
        for i in valid:
            pos = (i - lo) * item_sz
            if pos + item_sz > len(raw):
                raise ValueError("Tabela de tiles COG truncada.")
            out[i] = int(struct.unpack(self.order + code, raw[pos:pos + item_sz])[0])
        return out

    def _decode_tile(self, payload: bytes) -> np.ndarray:
        if self.compression in (8, 32946):
            raw = zlib.decompress(payload)
        elif self.compression == 1:
            raw = payload
        else:
            raise ValueError(f"Compressão TIFF não suportada: {self.compression}")

        dtype = np.uint16 if self.bits_per_sample == 16 else np.uint8
        expected = self.tile_h * self.tile_w * self.samples * (2 if dtype == np.uint16 else 1)
        if len(raw) < expected:
            raise ValueError("Tile COG incompleto/truncado.")
        arr = np.frombuffer(raw[:expected], dtype=dtype).reshape(self.tile_h, self.tile_w, self.samples)
        if self.predictor == 2:
            arr = np.cumsum(arr, axis=1, dtype=dtype)
        if dtype == np.uint16:
            # Converte DN 16-bit para escala 0..255 preservando contraste relativo por tile/banda
            arr_f = arr.astype(np.float32)
            hi = max(float(np.max(arr_f)), 1.0)
            arr = np.clip(arr_f / min(hi, 4095.0) * 255.0, 0, 255).astype(np.uint8)
        return arr

    def crop_lonlat(self, west: float, south: float, east: float, north: float) -> tuple[np.ndarray, dict[str, Any]]:
        """Recorta `[west, south, east, north]` da cena COG coalescendo HTTP Ranges."""
        zone, is_south = epsg_to_utm_zone(self.epsg)
        corners = [
            lonlat_to_utm(west, south, zone, south=is_south),
            lonlat_to_utm(east, south, zone, south=is_south),
            lonlat_to_utm(east, north, zone, south=is_south),
            lonlat_to_utm(west, north, zone, south=is_south),
        ]
        ux_min = min(c[0] for c in corners)
        ux_max = max(c[0] for c in corners)
        uy_min = min(c[1] for c in corners)
        uy_max = max(c[1] for c in corners)

        c0 = max(0, int(math.floor((ux_min - self.origin_x) / self.step_x)))
        c1 = min(self.width, int(math.ceil((ux_max - self.origin_x) / self.step_x)))
        r0 = max(0, int(math.floor((self.origin_y - uy_max) / self.step_y)))
        r1 = min(self.height, int(math.ceil((self.origin_y - uy_min) / self.step_y)))
        if c0 >= c1 or r0 >= r1:
            raise ValueError("Imóvel fora dos limites desta cena CBERS.")

        tiles_x = math.ceil(self.width / self.tile_w)
        if self.planar == 2 and self.samples > 1:
            raise ValueError("COG planar separado não suportado diretamente; use ativo RGB chunky ou banda única.")
        tx0, tx1 = c0 // self.tile_w, (c1 - 1) // self.tile_w
        ty0, ty1 = r0 // self.tile_h, (r1 - 1) // self.tile_h
        jobs = [(ty, tx, ty * tiles_x + tx) for ty in range(ty0, ty1 + 1) for tx in range(tx0, tx1 + 1)]
        t_indices = [it[2] for it in jobs]
        offs = self._load_tile_table(324, t_indices)
        cnts = self._load_tile_table(325, t_indices)
        groups = coalesce_byte_ranges(jobs, offs, cnts)

        out_ch = 3 if self.samples >= 3 else 1
        out = np.zeros((r1 - r0, c1 - c0, out_ch), dtype=np.uint8)

        def _fetch_and_decode(grp: list[tuple[int, int, int]]) -> list[tuple[int, int, np.ndarray]]:
            g_start = offs[grp[0][2]]
            g_end = max(offs[it[2]] + cnts[it[2]] for it in grp)
            blob = self._range(g_start, g_end - g_start)
            decoded_tiles: list[tuple[int, int, np.ndarray]] = []
            for ty, tx, ti in grp:
                rel = offs[ti] - g_start
                chunk = blob[rel:rel + cnts[ti]]
                if len(chunk) < cnts[ti]:
                    raise ValueError("Resposta HTTP Range menor que o tile esperado.")
                decoded_tiles.append((ty, tx, self._decode_tile(chunk)))
            return decoded_tiles

        if len(groups) > 1 and isinstance(self.client, httpx.Client):
            with ThreadPoolExecutor(max_workers=min(4, len(groups))) as pool:
                all_decoded = list(pool.map(_fetch_and_decode, groups))
        else:
            all_decoded = [_fetch_and_decode(grp) for grp in groups]

        for decoded_tiles in all_decoded:
            for ty, tx, tile_arr in decoded_tiles:
                pr0, pc0 = ty * self.tile_h, tx * self.tile_w
                ya, yb = max(r0, pr0), min(r1, pr0 + self.tile_h)
                xa, xb = max(c0, pc0), min(c1, pc0 + self.tile_w)
                out[ya - r0:yb - r0, xa - c0:xb - c0, :] = tile_arr[ya - pr0:yb - pr0, xa - pc0:xb - pc0, :out_ch]

        if out_ch == 1:
            out = np.repeat(out, 3, axis=2)

        geo = {
            "origin_ux": self.origin_x + c0 * self.step_x,
            "origin_uy": self.origin_y - r0 * self.step_y,
            "step_x": self.step_x,
            "step_y": self.step_y,
            "zone": zone,
            "south": is_south,
            "epsg": self.epsg,
            "range_groups": len(groups),
            "tiles_count": sum(len(g) for g in groups),
        }
        return out, geo


# --------------------------------------------------------------------------- Qualidade de imagem, nuvens e pré-processamento

def assess_radiometry(rgb: np.ndarray, inside_mask: np.ndarray | None = None) -> dict[str, Any]:
    """Detecta nodata, nuvens densas e sombras profundas dentro da máscara do imóvel."""
    valid_zone = inside_mask > 0 if inside_mask is not None else np.ones(rgb.shape[:2], dtype=bool)
    n_zone = int(np.sum(valid_zone))
    if n_zone <= 0:
        return {"nodata_pct": 100.0, "cloud_pct": 0.0, "shadow_pct": 0.0, "usable_pct": 0.0, "clear_mask": np.zeros(rgb.shape[:2], dtype=bool)}

    nodata = np.all(rgb == 0, axis=-1) | np.all(rgb == 255, axis=-1)
    # Nuvem brilhante e acromática: canais altos e baixa saturação cromática
    c_min = np.min(rgb, axis=-1).astype(np.int16)
    c_max = np.max(rgb, axis=-1).astype(np.int16)
    mean_rgb = np.mean(rgb, axis=-1)
    cloud = (~nodata) & (c_min >= 205) & ((c_max - c_min) <= 35) & (mean_rgb >= 215)
    # Sombra profunda de nuvem (não nodata, mas intensidade muito baixa nos 3 canais)
    non_nd_vals = mean_rgb[(~nodata) & valid_zone]
    p05 = float(np.percentile(non_nd_vals, 5)) if len(non_nd_vals) else 0.0
    shadow = (~nodata) & (~cloud) & (c_max <= min(22, max(8, int(p05 * 0.45))))

    clear = valid_zone & (~nodata) & (~cloud) & (~shadow)
    return {
        "nodata_pct": round(100.0 * float(np.sum(nodata & valid_zone)) / n_zone, 2),
        "cloud_pct": round(100.0 * float(np.sum(cloud & valid_zone)) / n_zone, 2),
        "shadow_pct": round(100.0 * float(np.sum(shadow & valid_zone)) / n_zone, 2),
        "usable_pct": round(100.0 * float(np.sum(clear)) / n_zone, 2),
        "clear_mask": clear,
    }


def stretch_rgb_cielab(
    rgb: np.ndarray,
    clear_mask: np.ndarray | None = None,
    *,
    gain_sat: float = 1.08,
) -> np.ndarray:
    """Normaliza contraste em CIELAB (apenas luminância L*, P2–P98), preservando matiz (a*, b*) fiel.

    Ao contrário do esticamento independente por canal RGB, evita distorcer o balanço de cores
    em propriedades dominadas por solo vermelho ou vegetação densa.
    """
    if rgb.ndim != 3 or rgb.shape[2] < 3:
        return rgb.astype(np.uint8)
    arr = np.clip(rgb[..., :3].astype(np.float32) / 255.0, 0.0, 1.0)
    mask = clear_mask if (clear_mask is not None and np.any(clear_mask)) else np.any(rgb[..., :3] > 0, axis=-1)
    if int(np.sum(mask)) < 16:
        return rgb[..., :3].astype(np.uint8)

    # sRGB -> RGB linear -> XYZ (D65) -> CIELAB
    lin = np.where(arr <= 0.04045, arr / 12.92, ((arr + 0.055) / 1.055) ** 2.4)
    X = 0.4124564 * lin[..., 0] + 0.3575761 * lin[..., 1] + 0.1804375 * lin[..., 2]
    Y = 0.2126729 * lin[..., 0] + 0.7151522 * lin[..., 1] + 0.0721750 * lin[..., 2]
    Z = 0.0193339 * lin[..., 0] + 0.1191920 * lin[..., 1] + 0.9503041 * lin[..., 2]

    def _f_lab(t: np.ndarray) -> np.ndarray:
        return np.where(t > 0.008856, np.cbrt(np.maximum(t, 1e-8)), 7.787 * t + 16.0 / 116.0)

    fx, fy, fz = _f_lab(X / 0.95047), _f_lab(Y), _f_lab(Z / 1.08883)
    L = 116.0 * fy - 16.0
    a = 500.0 * (fx - fy)
    b = 200.0 * (fy - fz)

    lo, hi = np.percentile(L[mask], [2, 98])
    span = float(hi - lo)
    if span > 4.0:
        # Limita o fator de amplificação (<= 2.5x) para não transformar cenas uniformes em preto/branco extremo
        scale = min(84.0 / span, 2.5)
        mid = float(lo + hi) * 0.5
        target_mid = float(np.clip(mid, 38.0, 62.0))
        L_st = np.clip((L - mid) * scale + target_mid, 6.0, 96.0)
    else:
        L_st = L
    # Mantém a cromaticidade dentro do gamut sRGB quando L* reduz
    chroma_scale = np.minimum(float(gain_sat), (L_st + 12.0) / np.maximum(L + 12.0, 1.0))
    a_st = a * chroma_scale
    b_st = b * chroma_scale

    fy2 = (L_st + 16.0) / 116.0
    fx2 = a_st / 500.0 + fy2
    fz2 = fy2 - b_st / 200.0

    def _f_inv(t: np.ndarray) -> np.ndarray:
        t3 = t ** 3
        return np.where(t3 > 0.008856, t3, (t - 16.0 / 116.0) / 7.787)

    X2, Y2, Z2 = 0.95047 * _f_inv(fx2), _f_inv(fy2), 1.08883 * _f_inv(fz2)
    r_lin = 3.2404542 * X2 - 1.5371385 * Y2 - 0.4985314 * Z2
    g_lin = -0.9692660 * X2 + 1.8760108 * Y2 + 0.0415560 * Z2
    b_lin = 0.0556434 * X2 - 0.2040259 * Y2 + 1.0572252 * Z2
    lin2 = np.clip(np.stack([r_lin, g_lin, b_lin], axis=-1), 0.0, 1.0)
    srgb = np.where(lin2 <= 0.0031308, 12.92 * lin2, 1.055 * (lin2 ** (1.0 / 2.4)) - 0.055)
    return np.clip(srgb * 255.0, 0.0, 255.0).astype(np.uint8)


def compute_excess_green(rgb: np.ndarray) -> np.ndarray:
    """Índice colorimétrico Excess Green (ExG = 2G - R - B) normalizado em [0..1].

    Realça o contraste entre copas verdes e entrelinhas de solo vermelho/arenoso na resolução de 2 m.
    """
    r = rgb[..., 0].astype(np.float32) / 255.0
    g = rgb[..., 1].astype(np.float32) / 255.0
    b = rgb[..., 2].astype(np.float32) / 255.0
    denom = np.maximum(r + g + b, 1e-4)
    exg = (2.0 * g - r - b) / denom
    return np.clip((exg + 0.5) / 1.5, 0.0, 1.0).astype(np.float32)


def stretch_rgb_robust(rgb: np.ndarray, clear_mask: np.ndarray | None = None) -> np.ndarray:
    """Equalização robusta preservando matiz (CIELAB) nos pixels limpos (sem nuvem/nodata)."""
    return stretch_rgb_cielab(rgb, clear_mask=clear_mask)


# --------------------------------------------------------------------------- Descritores espectrais e geométricos 2 m

def compute_row_descriptors(patch: np.ndarray, step_m: float = 2.0) -> dict[str, float]:
    """Mede periodicidade harmônica de fileiras (FFT 2D), coerência direcional (Structure Tensor) e rugosidade 10 m."""
    h, w = patch.shape
    if h < 24 or w < 24:
        return {"coherence": 0.0, "local_std_10m": 0.0, "fft_log_z": 0.0, "fft_conc": 0.0, "dominant_period_m": 0.0}

    gx = patch[1:-1, 2:] - patch[1:-1, :-2]
    gy = patch[2:, 1:-1] - patch[:-2, 1:-1]
    jxx = float(np.mean(gx * gx))
    jyy = float(np.mean(gy * gy))
    jxy = float(np.mean(gx * gy))
    trace = jxx + jyy
    coherence = math.hypot(jxx - jyy, 2.0 * jxy) / (trace + 1e-9)

    cell = max(2, round(10.0 / max(step_m, 0.5)))
    bh, bw = h // cell, w // cell
    if bh >= 2 and bw >= 2:
        blocks = patch[:bh * cell, :bw * cell].reshape(bh, cell, bw, cell)
        local_std = float(np.mean(np.std(blocks, axis=(1, 3))))
    else:
        local_std = float(np.std(patch))

    p0 = patch - float(np.mean(patch))
    win = np.outer(np.hanning(h), np.hanning(w))
    psd = np.abs(np.fft.fftshift(np.fft.fft2(p0 * win))) ** 2
    cy, cx = h // 2, w // 2
    yy, xx = np.ogrid[:h, :w]
    freq_m = np.sqrt(((yy - cy) / (h * step_m)) ** 2 + ((xx - cx) / (w * step_m)) ** 2)
    ring_mask = (freq_m >= (1.0 / ROW_PERIOD_MAX_M)) & (freq_m <= (1.0 / ROW_PERIOD_MIN_M))
    ring = psd[ring_mask]
    if len(ring) >= 16:
        med = float(np.median(ring))
        log_ring = np.log1p(ring / (med + 1e-12))
        l_mean = float(np.mean(log_ring))
        l_std = float(np.std(log_ring)) + 1e-9
        fft_log_z = float((np.max(log_ring) - l_mean) / l_std)
        k_top = min(6, len(ring))
        fft_conc = float(np.sum(np.sort(ring)[-k_top:]) / (np.sum(ring) + 1e-12))
        peak_idx = int(np.argmax(ring))
        dom_freq = float(freq_m[ring_mask][peak_idx])
        dom_period = round(1.0 / max(dom_freq, 1e-6), 1)
    else:
        fft_log_z, fft_conc, dom_period = 0.0, 0.0, 0.0

    return {
        "coherence": round(coherence, 4),
        "local_std_10m": round(local_std, 4),
        "fft_log_z": round(fft_log_z, 3),
        "fft_conc": round(fft_conc, 4),
        "dominant_period_m": dom_period,
    }


def _classify_patch_score(desc: dict[str, float], win_m: float) -> tuple[int, float]:
    """Retorna (nível, score_0_1): 2 = forte (fileiras nítidas), 1 = limítrofe/inconclusivo, 0 = negativo."""
    rug = desc["local_std_10m"]
    if rug < MIN_RUGOSITY_10M:
        return 0, 0.0
    log_z = desc["fft_log_z"]
    conc = desc["fft_conc"]
    coh = desc["coherence"]
    conc_min = STRONG_CONC_60 if win_m <= 140.0 else STRONG_CONC_96

    # Normalização suave 0..1 combinando periodicidade harmônica + anisotropia direcional
    z_norm = min(1.0, max(0.0, (log_z - 4.3) / 3.2))
    c_norm = min(1.0, max(0.0, (conc - 0.05) / 0.28))
    h_norm = min(1.0, max(0.0, (coh - 0.12) / 0.55))
    score = round(0.45 * z_norm + 0.35 * c_norm + 0.20 * h_norm, 3)

    is_strong = (
        log_z >= STRONG_LOG_Z
        and conc >= conc_min
        and (coh >= MIN_COHERENCE or conc >= conc_min * 1.45)
    )
    if is_strong:
        return 2, max(score, 0.65)

    is_borderline = (
        log_z >= BORDERLINE_LOG_Z
        and conc >= BORDERLINE_CONC
        and coh >= 0.14
    )
    if is_borderline:
        return 1, max(score, 0.40)
    return 0, score


# --------------------------------------------------------------------------- Morfologia, agrupamento e vetorização

def _binary_dilate(mask: np.ndarray, iters: int = 1) -> np.ndarray:
    out = mask.astype(bool)
    for _ in range(iters):
        p = np.pad(out, 1, mode="constant", constant_values=False)
        out = (
            p[1:-1, 1:-1] | p[:-2, 1:-1] | p[2:, 1:-1] | p[1:-1, :-2] | p[1:-1, 2:]
            | p[:-2, :-2] | p[:-2, 2:] | p[2:, :-2] | p[2:, 2:]
        )
    return out


def _binary_erode(mask: np.ndarray, iters: int = 1) -> np.ndarray:
    out = mask.astype(bool)
    for _ in range(iters):
        p = np.pad(out, 1, mode="constant", constant_values=False)
        out = (
            p[1:-1, 1:-1] & p[:-2, 1:-1] & p[2:, 1:-1] & p[1:-1, :-2] & p[1:-1, 2:]
            & p[:-2, :-2] & p[:-2, 2:] & p[2:, :-2] & p[2:, 2:]
        )
    return out


def _fill_small_holes(mask: np.ndarray, max_hole_cells: int) -> np.ndarray:
    """Fecha apenas buracos internos pequenos (ex.: falha de copa ou pequena ilha úmida dentro de um pomar)."""
    h, w = mask.shape
    inv = ~mask
    seen = np.zeros((h, w), dtype=bool)
    out = mask.copy()
    for y0 in range(h):
        for x0 in range(w):
            if not inv[y0, x0] or seen[y0, x0]:
                continue
            stack = [(y0, x0)]
            seen[y0, x0] = True
            cells = []
            touches_border = False
            while stack:
                y, x = stack.pop()
                cells.append((y, x))
                if y == 0 or y == h - 1 or x == 0 or x == w - 1:
                    touches_border = True
                for ny, nx in ((y - 1, x), (y + 1, x), (y, x - 1), (y, x + 1)):
                    if 0 <= ny < h and 0 <= nx < w and inv[ny, nx] and not seen[ny, nx]:
                        seen[ny, nx] = True
                        stack.append((ny, nx))
            if not touches_border and len(cells) <= max_hole_cells:
                for cy, cx in cells:
                    out[cy, cx] = True
    return out


def _circularity_and_rect(cells: list[tuple[int, int]]) -> tuple[float, float]:
    """Calcula circularidade isoperimétrica (4*pi*A / P^2) e retangularidade aproximada da componente."""
    cell_set = set(cells)
    area = float(len(cells))
    if area <= 0:
        return 0.0, 0.0
    perim = 0.0
    for x, y in cells:
        for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
            if (nx, ny) not in cell_set:
                perim += 1.0
    circ = min(1.0, (4.0 * math.pi * area) / max(perim * perim, 1e-6))
    from app.services import area_check as ac
    rect = ac.rectangularity(cells)
    return round(circ, 3), round(rect, 3)


def _box_mean(arr: np.ndarray, radius: int) -> np.ndarray:
    """Média em janela quadrada (2*radius+1)x(2*radius+1) em O(HW) via imagem integral."""
    p = np.pad(arr.astype(np.float64), ((radius + 1, radius), (radius + 1, radius)), mode="edge")
    ii = np.cumsum(np.cumsum(p, axis=0), axis=1)
    k = 2 * radius + 1
    return ((ii[k:, k:] - ii[:-k, k:] - ii[k:, :-k] + ii[:-k, :-k]) / float(k * k)).astype(np.float32)


def _douglas_peucker_closed(pts: list[tuple[int, int]], tol_px: float) -> list[tuple[int, int]]:
    """Simplifica um anel fechado removendo micro-degraus de 2 m abaixo de `tol_px` (ex.: 1,5 px = 3 m)."""
    if tol_px <= 0 or len(pts) <= 6:
        return pts

    def dp(seq: list[tuple[int, int]]) -> list[tuple[int, int]]:
        if len(seq) <= 2:
            return seq
        x0, y0 = seq[0]
        x1, y1 = seq[-1]
        dx, dy = x1 - x0, y1 - y0
        denom = math.hypot(dx, dy)
        best_d = -1.0
        best_i = 0
        for i in range(1, len(seq) - 1):
            px, py = seq[i]
            d = abs(dy * px - dx * py + x1 * y0 - y1 * x0) / denom if denom > 1e-9 else math.hypot(px - x0, py - y0)
            if d > best_d:
                best_d, best_i = d, i
        if best_d > tol_px:
            left = dp(seq[:best_i + 1])
            right = dp(seq[best_i:])
            return left[:-1] + right
        return [seq[0], seq[-1]]

    # Divide o anel fechado nos 2 pontos mais distantes entre si para simplificar sem artefato de costura
    p0 = pts[0]
    far_i = max(range(1, len(pts)), key=lambda i: (pts[i][0] - p0[0]) ** 2 + (pts[i][1] - p0[1]) ** 2)
    a = dp(pts[:far_i + 1])
    b = dp(pts[far_i:] + [pts[0]])
    merged = a[:-1] + b[:-1]
    return merged if len(merged) >= 3 else pts


def refine_boundary_2m(
    comp_grid: np.ndarray,
    cell_px: int,
    gray_2m: np.ndarray,
    inside_2m: np.ndarray,
    *,
    annual_2m: np.ndarray | None = None,
    step_m: float = 2.0,
) -> tuple[np.ndarray, int, int]:
    """Refina o contorno de uma componente da grade 8 m diretamente na resolução nativa 2 m (banda ±16 m).

    - Preserva o miolo seguro (`core`, erosão de 10 m) para nunca abrir fissuras em carreadores internos.
    - Na faixa de fronteira (±16 m), ajusta os pixels a 2 m usando gradiente macro de luminância,
      rugosidade local 10x10 m, limites radiométricos do próprio talhão (rejeita solo claro / pivô e água escura)
      e veto rígido à máscara de lavoura anual 10 m e ao exterior do perímetro 2 m.
    - Retorna `(mascara_2m_recortada, x0_px, y0_px)` apenas na janela local da componente (baixo consumo de RAM).
    """
    h_px, w_px = gray_2m.shape
    ys_g, xs_g = np.nonzero(comp_grid)
    if len(ys_g) == 0:
        return np.zeros((0, 0), dtype=bool), 0, 0

    pad_px = max(24, int(round(56.0 / max(step_m, 0.5))))
    y0 = max(0, int(ys_g.min()) * cell_px - pad_px)
    y1 = min(h_px, (int(ys_g.max()) + 1) * cell_px + pad_px)
    x0 = max(0, int(xs_g.min()) * cell_px - pad_px)
    x1 = min(w_px, (int(xs_g.max()) + 1) * cell_px + pad_px)

    # Upsample rápido da componente 8 m para 2 m na janela local [y0:y1, x0:x1]
    gy_idx = np.clip(np.arange(y0, y1) // cell_px, 0, comp_grid.shape[0] - 1)
    gx_idx = np.clip(np.arange(x0, x1) // cell_px, 0, comp_grid.shape[1] - 1)
    m = comp_grid[np.ix_(gy_idx, gx_idx)].copy()

    sub_in = inside_2m[y0:y1, x0:x1] > 0
    m &= sub_in
    if int(np.sum(m)) < 64:
        return m, x0, y0

    sub_gray = gray_2m[y0:y1, x0:x1]
    sub_an = annual_2m[y0:y1, x0:x1] if annual_2m is not None else np.zeros_like(m)

    # Textura local 10x10 m (r=2 -> 5x5 px a 2 m) + luminância 6x6 m + gradiente macro 10 m
    r_tex = max(1, int(round(4.0 / max(step_m, 0.5))))
    mu_g = _box_mean(sub_gray, r_tex)
    mu_g2 = _box_mean(sub_gray * sub_gray, r_tex)
    local_std = np.sqrt(np.maximum(mu_g2 - mu_g * mu_g, 0.0))
    lum_s = _box_mean(sub_gray, 1)
    lum_jump = np.hypot(
        np.pad(np.abs(mu_g[:, 2:] - mu_g[:, :-2]), ((0, 0), (1, 1)), mode="edge"),
        np.pad(np.abs(mu_g[2:, :] - mu_g[:-2, :]), ((1, 1), (0, 0)), mode="edge"),
    )

    erode_r = max(3, int(round(10.0 / max(step_m, 0.5))))
    band_r = max(5, int(round(16.0 / max(step_m, 0.5))))
    core = _binary_erode(m, erode_r)
    if int(np.sum(core)) < 150:
        core = m
    outer_lim = _binary_dilate(m, band_r) & sub_in

    in_lum_p04, in_lum_p92 = np.percentile(lum_s[core], [4, 92])
    in_std_p15 = float(np.percentile(local_std[core], 15))

    not_bright = lum_s <= min(0.71, float(in_lum_p92) + 0.04)
    not_water = lum_s >= max(0.14, float(in_lum_p04) - 0.03)
    has_rows = local_std >= max(0.055, min(0.090, in_std_p15 * 0.76))
    ok_border = sub_in & (~sub_an) & not_bright & not_water & has_rows & (lum_jump < 0.14)

    # Preserva o miolo seguro removendo apenas corpos d'água escuros e solo brilhante extremo (> 0.78, ex.: pivô/areia)
    core_clean = core & sub_in & (~sub_an) & (lum_s <= 0.78) & not_water
    refined = core_clean.copy()
    grow_zone = outer_lim & ok_border
    for _ in range(band_r + erode_r):
        nxt = refined | (_binary_dilate(refined, 1) & grow_zone)
        if np.array_equal(nxt, refined):
            break
        refined = nxt

    # Avanço curto de 2 px (4 m) para encostar na borda física real compensando meia largura da janela de textura
    touch_zone = outer_lim & sub_in & (~sub_an) & not_bright & not_water & (lum_jump < 0.17)
    for _ in range(2):
        refined = refined | (_binary_dilate(refined, 1) & touch_zone)

    refined = _binary_erode(_binary_dilate(refined, 2), 2) & sub_in & (~sub_an) & not_bright & not_water
    refined = refined | core_clean
    # Fechamento morfológico de 2 px sobre o conjunto final fecha fissuras estreitas (<= 8 m) em carreadores internos
    refined = _binary_erode(_binary_dilate(refined, 2), 2) & sub_in & (~sub_an) & (lum_s <= 0.78) & not_water
    max_micro_hole = max(16, int(round(1_500.0 / max(step_m * step_m, 0.25))))  # <= 0,15 ha
    refined = _fill_small_holes(refined, max_hole_cells=max_micro_hole) & sub_in
    return refined, x0, y0


def _trace_component_polygons_lonlat(
    comp_mask: np.ndarray,
    cell_m: float,
    origin_ux: float,
    origin_uy: float,
    zone: int,
    south: bool,
    *,
    simplify_tol_px: float = 0.0,
) -> dict[str, Any]:
    """Extrai o contorno externo exato (e buracos maiores preservados) da componente na grade `cell_m`
    e converte vértices simplificados (colineares removidos) de UTM para GeoJSON WGS84."""
    h, w = comp_mask.shape
    # Constrói arestas direcionadas no sentido horário (tela y para baixo -> anti-horário geográfico)
    outgoing: dict[tuple[int, int], list[tuple[int, int]]] = {}
    for y in range(h):
        for x in range(w):
            if not comp_mask[y, x]:
                continue
            if y == 0 or not comp_mask[y - 1, x]:
                outgoing.setdefault((x, y), []).append((x + 1, y))
            if x == w - 1 or not comp_mask[y, x + 1]:
                outgoing.setdefault((x + 1, y), []).append((x + 1, y + 1))
            if y == h - 1 or not comp_mask[y + 1, x]:
                outgoing.setdefault((x + 1, y + 1), []).append((x, y + 1))
            if x == 0 or not comp_mask[y, x - 1]:
                outgoing.setdefault((x, y + 1), []).append((x, y))

    loops: list[list[tuple[int, int]]] = []
    while outgoing:
        start = next(iter(outgoing))
        ring = [start]
        curr = start
        while True:
            nxt_list = outgoing.get(curr)
            if not nxt_list:
                break
            nxt = nxt_list.pop()
            if not nxt_list:
                del outgoing[curr]
            if nxt == start:
                break
            ring.append(nxt)
            curr = nxt
        if len(ring) >= 4:
            # Remove vértices colineares consecutivos para polígonos limpos e leves
            simp: list[tuple[int, int]] = []
            m = len(ring)
            for i in range(m):
                p_prev = ring[(i - 1) % m]
                p_curr = ring[i]
                p_next = ring[(i + 1) % m]
                cross = (p_curr[0] - p_prev[0]) * (p_next[1] - p_curr[1]) - (p_curr[1] - p_prev[1]) * (p_next[0] - p_curr[0])
                if cross != 0:
                    simp.append(p_curr)
            if len(simp) >= 3:
                if simplify_tol_px > 0:
                    simp = _douglas_peucker_closed(simp, simplify_tol_px)
                loops.append(simp)

    def signed_area(pts: list[tuple[int, int]]) -> float:
        acc = 0.0
        for i in range(len(pts)):
            x0, y0 = pts[i]
            x1, y1 = pts[(i + 1) % len(pts)]
            acc += x0 * y1 - x1 * y0
        return acc * 0.5

    def to_lonlat_ring(pts: list[tuple[int, int]]) -> list[list[float]]:
        coords = []
        for gx, gy in pts:
            ux = origin_ux + gx * cell_m
            uy = origin_uy - gy * cell_m
            lon, lat = utm_to_lonlat(ux, uy, zone, south=south)
            coords.append([round(lon, 7), round(lat, 7)])
        if coords and coords[0] != coords[-1]:
            coords.append(coords[0])
        return coords

    outers = [lp for lp in loops if signed_area(lp) > 0]
    holes = [lp for lp in loops if signed_area(lp) < 0]
    if not outers:
        return {"type": "MultiPolygon", "coordinates": []}

    outers.sort(key=lambda lp: -abs(signed_area(lp)))
    polys = [[to_lonlat_ring(outers[0])]]
    for hl in holes:
        polys[0].append(to_lonlat_ring(hl))
    for extra in outers[1:]:
        polys.append([to_lonlat_ring(extra)])
    return {"type": "MultiPolygon", "coordinates": polys}


def scan_cbers_perennial_candidates(
    rgb_raw: np.ndarray,
    geo: dict[str, Any],
    perimeter_shape: dict[str, Any],
    *,
    evidence_grid: tuple[bytes, int, int, float, float, float] | None = None,
    annual_pivot_mask_10m: tuple[bytes, int, int, float, float, float] | None = None,
) -> dict[str, Any]:
    """Executa a varredura independente multi-escala sobre um recorte CBERS-4A 2 m já carregado.

    evidence_grid opcional: `(evidence_bytes, width, height, left, top, step_deg)` do Sentinel-2/MapBiomas (bits EV_*).
    annual_pivot_mask_10m opcional: `(irrig_annual_bytes, width, height, left, top, step_deg)` onde 1 indica lavoura anual/pivô sazonal.
    """
    h_px, w_px, _ = rgb_raw.shape
    step_x, step_y = float(geo["step_x"]), float(geo["step_y"])
    step_m = 0.5 * (step_x + step_y)
    origin_ux, origin_uy = float(geo["origin_ux"]), float(geo["origin_uy"])
    zone, south = int(geo["zone"]), bool(geo["south"])

    # 1) Rasteriza o perímetro GeoJSON na grade de 2 m (UTM)
    mask_im = Image.new("L", (w_px, h_px), 0)
    draw = ImageDraw.Draw(mask_im)

    def lonlat_to_px(pt: list[float] | tuple[float, float]) -> tuple[float, float]:
        ux, uy = lonlat_to_utm(pt[0], pt[1], zone, south=south)
        return ((ux - origin_ux) / step_x, (origin_uy - uy) / step_y)

    for polygon in perimeter_shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([lonlat_to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([lonlat_to_px(p) for p in hole], fill=0)
    inside_2m = np.frombuffer(mask_im.tobytes(), dtype=np.uint8).reshape(h_px, w_px)

    rad = assess_radiometry(rgb_raw, inside_2m)
    clear_2m = rad["clear_mask"]
    rgb_st = stretch_rgb_robust(rgb_raw, clear_2m)
    gray_lum = (0.299 * rgb_st[:, :, 0] + 0.587 * rgb_st[:, :, 1] + 0.114 * rgb_st[:, :, 2]) / 255.0
    exg = compute_excess_green(rgb_st)
    # Combina luminância + Excess Green (ExG) para destacar fileiras verdes sobre solo vermelho/arenoso sem perder estabilidade
    gray = (0.78 * gray_lum + 0.22 * exg).astype(np.float32)

    # 2) Grade intermediária de agregação espacial (células de 8 m = 4 x 4 px a 2 m)
    cell_px = max(1, round(8.0 / max(step_m, 0.5)))
    cell_m = cell_px * step_m
    gh, gw = math.ceil(h_px / cell_px), math.ceil(w_px / cell_px)
    inside_g = np.zeros((gh, gw), dtype=bool)
    for gy in range(gh):
        y0, y1 = gy * cell_px, min(h_px, (gy + 1) * cell_px)
        for gx in range(gw):
            x0, x1 = gx * cell_px, min(w_px, (gx + 1) * cell_px)
            if float(np.mean(inside_2m[y0:y1, x0:x1])) >= 0.5:
                inside_g[gy, gx] = True

    strong_votes = np.zeros((gh, gw), dtype=np.int16)
    border_votes = np.zeros((gh, gw), dtype=np.int16)
    total_obs = np.zeros((gh, gw), dtype=np.int16)
    max_score_g = np.zeros((gh, gw), dtype=np.float32)
    best_logz_g = np.zeros((gh, gw), dtype=np.float32)
    best_conc_g = np.zeros((gh, gw), dtype=np.float32)
    best_coh_g = np.zeros((gh, gw), dtype=np.float32)
    best_period_g = np.zeros((gh, gw), dtype=np.float32)

    # 3) Varredura independente em duas escalas complementares: 96 m (talhões menores/bordas precisas) e 144 m (pomares espaçados)
    windows_scanned = 0
    for win_m, stride_m in ((96.0, 16.0), (144.0, 24.0)):
        win_px = max(32, int(round(win_m / step_m)))
        stride_px = max(8, int(round(stride_m / step_m)))
        if h_px < win_px or w_px < win_px:
            continue
        ys = list(range(0, h_px - win_px + 1, stride_px))
        if ys and ys[-1] < h_px - win_px:
            ys.append(h_px - win_px)
        xs = list(range(0, w_px - win_px + 1, stride_px))
        if xs and xs[-1] < w_px - win_px:
            xs.append(w_px - win_px)

        # Voto espacial concentrado no miolo (50% central da janela) para não vazar sobre pivôs ou estradas vizinhas!
        pad_px = win_px // 4
        for y0 in ys:
            for x0 in xs:
                sub_in = inside_2m[y0:y0 + win_px, x0:x0 + win_px]
                if float(np.mean(sub_in)) < 0.45:
                    continue
                sub_cl = clear_2m[y0:y0 + win_px, x0:x0 + win_px]
                if float(np.mean(sub_cl)) < 0.55:
                    continue
                windows_scanned += 1
                desc = compute_row_descriptors(gray[y0:y0 + win_px, x0:x0 + win_px], step_m=step_m)
                level, score = _classify_patch_score(desc, win_m)

                gy0 = max(0, (y0 + pad_px) // cell_px)
                gy1 = min(gh, math.ceil((y0 + win_px - pad_px) / cell_px))
                gx0 = max(0, (x0 + pad_px) // cell_px)
                gx1 = min(gw, math.ceil((x0 + win_px - pad_px) / cell_px))
                total_obs[gy0:gy1, gx0:gx1] += 1
                if level == 2:
                    strong_votes[gy0:gy1, gx0:gx1] += 1
                elif level == 1:
                    border_votes[gy0:gy1, gx0:gx1] += 1
                upd = score > max_score_g[gy0:gy1, gx0:gx1]
                if np.any(upd):
                    sub_sc = max_score_g[gy0:gy1, gx0:gx1]
                    sub_lz = best_logz_g[gy0:gy1, gx0:gx1]
                    sub_cc = best_conc_g[gy0:gy1, gx0:gx1]
                    sub_ch = best_coh_g[gy0:gy1, gx0:gx1]
                    sub_pd = best_period_g[gy0:gy1, gx0:gx1]
                    sub_sc[upd] = score
                    sub_lz[upd] = desc["fft_log_z"]
                    sub_cc[upd] = desc["fft_conc"]
                    sub_ch[upd] = desc["coherence"]
                    sub_pd[upd] = desc["dominant_period_m"]

    # 4) Consolidação morfológica + recorte fenológico por célula (descarta vazamento sobre solo nu/pivô anual/água!)
    from app.services import area_check as ac

    obs_safe = np.maximum(total_obs, 1)
    strong_cell = inside_g & (total_obs > 0) & ((strong_votes >= 2) & ((strong_votes / obs_safe) >= 0.45))

    # Se temos evidência Sentinel-2 10 m ou máscara de lavoura anual, filtra célula a célula ANTES de agrupar:
    # assim um pomar contíguo a um pivô ou reservatório jamais se funde com eles!
    if evidence_grid is not None:
        ev_bytes, ew, eh, e_left, e_top, e_step = evidence_grid
        ev_ok = np.ones((gh, gw), dtype=bool)
        for gy in range(gh):
            for gx in range(gw):
                if not strong_cell[gy, gx]:
                    continue
                ux = origin_ux + (gx + 0.5) * cell_m
                uy = origin_uy - (gy + 0.5) * cell_m
                lon, lat = utm_to_lonlat(ux, uy, zone, south=south)
                ex = int((lon - e_left) / e_step)
                ey = int((e_top - lat) / e_step)
                if 0 <= ex < ew and 0 <= ey < eh:
                    ev_val = ev_bytes[ey * ew + ex]
                    # Exige ao menos folhagem perene estável (EV_STABLE) OU já classificado perene (EV_PERENNIAL)
                    if not (ev_val & (ac.EV_STABLE | ac.EV_PERENNIAL)):
                        ev_ok[gy, gx] = False
        strong_cell = strong_cell & ev_ok

    if annual_pivot_mask_10m is not None:
        an_bytes, aw, ah, a_left, a_top, a_step = annual_pivot_mask_10m
        for gy in range(gh):
            for gx in range(gw):
                if not strong_cell[gy, gx]:
                    continue
                ux = origin_ux + (gx + 0.5) * cell_m
                uy = origin_uy - (gy + 0.5) * cell_m
                lon, lat = utm_to_lonlat(ux, uy, zone, south=south)
                ax = int((lon - a_left) / a_step)
                ay = int((a_top - lat) / a_step)
                if 0 <= ax < aw and 0 <= ay < ah and an_bytes[ay * aw + ax] > 0:
                    strong_cell[gy, gx] = False

    # Fechamento morfológico leve (1 célula = 8 m) + fechamento de pequenas ilhas internas (<= 0,8 ha)
    closed_strong = _binary_erode(_binary_dilate(strong_cell, 1), 1) & inside_g
    max_hole_cells = max(4, int(round(8_000.0 / (cell_m * cell_m))))
    closed_strong = _fill_small_holes(closed_strong, max_hole_cells=max_hole_cells) & inside_g

    # Células limítrofes (inconclusivas) fora das manchas fortes -> candidatas a escalonamento VLM (Etapa 6)
    weak_cell = (
        inside_g
        & (~closed_strong)
        & (total_obs > 0)
        & (((strong_votes + border_votes) / obs_safe) >= 0.45)
    )
    weak_cell = _binary_erode(_binary_dilate(weak_cell, 1), 1) & inside_g & (~closed_strong)

    # Pré-projeta máscara de lavoura anual 10 m para a grade 2 m (vetorizado) para o refinamento de bordas 2 m
    annual_2m: np.ndarray | None = None
    if annual_pivot_mask_10m is not None:
        an_bytes, aw, ah, a_left, a_top, a_step = annual_pivot_mask_10m
        lon_tl, lat_tl = utm_to_lonlat(origin_ux, origin_uy, zone, south=south)
        lon_tr, lat_tr = utm_to_lonlat(origin_ux + w_px * step_x, origin_uy, zone, south=south)
        lon_bl, lat_bl = utm_to_lonlat(origin_ux, origin_uy - h_px * step_y, zone, south=south)
        u_f = (np.arange(w_px) + 0.5) / max(w_px, 1)
        v_f = (np.arange(h_px) + 0.5) / max(h_px, 1)
        lon_g = lon_tl + (lon_tr - lon_tl) * u_f[None, :] + (lon_bl - lon_tl) * v_f[:, None]
        lat_g = lat_tl + (lat_tr - lat_tl) * u_f[None, :] + (lat_bl - lat_tl) * v_f[:, None]
        ax_i = np.clip(((lon_g - a_left) / a_step).astype(np.int32), 0, aw - 1)
        ay_i = np.clip(((a_top - lat_g) / a_step).astype(np.int32), 0, ah - 1)
        annual_2m = np.frombuffer(an_bytes, dtype=np.uint8).reshape(ah, aw)[ay_i, ax_i] > 0

    def extract_candidates(bin_mask: np.ndarray, tier: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        seen = np.zeros((gh, gw), dtype=bool)
        accepted: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        cell_ha = (cell_m * cell_m) / 10_000.0

        for sy in range(gh):
            for sx in range(gw):
                if not bin_mask[sy, sx] or seen[sy, sx]:
                    continue
                stack = [(sy, sx)]
                seen[sy, sx] = True
                cells: list[tuple[int, int]] = []
                while stack:
                    cy, cx = stack.pop()
                    cells.append((cx, cy))
                    for ny, nx in ((cy - 1, cx), (cy + 1, cx), (cy, cx - 1), (cy, cx + 1)):
                        if 0 <= ny < gh and 0 <= nx < gw and bin_mask[ny, nx] and not seen[ny, nx]:
                            seen[ny, nx] = True
                            stack.append((ny, nx))

                raw_ha = len(cells) * cell_ha
                if raw_ha < MIN_CANDIDATE_HA:
                    continue

                comp_arr = np.zeros((gh, gw), dtype=bool)
                for cx, cy in cells:
                    comp_arr[cy, cx] = True

                circ, rect = _circularity_and_rect(cells)
                mean_score = float(np.mean([max_score_g[cy, cx] for cx, cy in cells]))
                mean_logz = float(np.mean([best_logz_g[cy, cx] for cx, cy in cells]))
                mean_conc = float(np.mean([best_conc_g[cy, cx] for cx, cy in cells]))
                mean_coh = float(np.mean([best_coh_g[cy, cx] for cx, cy in cells]))
                med_period = float(np.median([best_period_g[cy, cx] for cx, cy in cells]))

                # Amostra fenologia Sentinel-2 / evidência 10 m e máscara de pivô/lavoura anual se fornecidas
                stable_frac = None
                irrig_frac = None
                history_frac = None
                annual_frac = None
                if evidence_grid is not None:
                    ev_bytes, ew, eh, e_left, e_top, e_step = evidence_grid
                    ev_vals = []
                    for cx, cy in cells:
                        ux = origin_ux + (cx + 0.5) * cell_m
                        uy = origin_uy - (cy + 0.5) * cell_m
                        lon, lat = utm_to_lonlat(ux, uy, zone, south=south)
                        ex = int((lon - e_left) / e_step)
                        ey = int((e_top - lat) / e_step)
                        if 0 <= ex < ew and 0 <= ey < eh:
                            ev_vals.append(ev_bytes[ey * ew + ex])
                    if ev_vals:
                        stable_frac = round(sum(1 for v in ev_vals if v & ac.EV_STABLE) / len(ev_vals), 3)
                        irrig_frac = round(sum(1 for v in ev_vals if v & ac.EV_IRRIGATED) / len(ev_vals), 3)
                        history_frac = round(sum(1 for v in ev_vals if v & ac.EV_HISTORY) / len(ev_vals), 3)

                if annual_pivot_mask_10m is not None:
                    an_bytes, aw, ah, a_left, a_top, a_step = annual_pivot_mask_10m
                    an_vals = []
                    for cx, cy in cells:
                        ux = origin_ux + (cx + 0.5) * cell_m
                        uy = origin_uy - (cy + 0.5) * cell_m
                        lon, lat = utm_to_lonlat(ux, uy, zone, south=south)
                        ax = int((lon - a_left) / a_step)
                        ay = int((a_top - lat) / a_step)
                        if 0 <= ax < aw and 0 <= ay < ah:
                            an_vals.append(an_bytes[ay * aw + ax])
                    if an_vals:
                        annual_frac = round(sum(1 for v in an_vals if v > 0) / len(an_vals), 3)

                # Regras determinísticas anti-falso-positivo:
                # 1) Pivô central de lavoura anual: geometria circular (circ >= 0.78) sem estabilidade perene no ano,
                #    ou dominado por lavoura anual de múltiplos ciclos / solo exposto sazonal.
                reject_reason = None
                if circ >= PIVOT_CIRCULARITY and (stable_frac is not None and stable_frac < 0.45):
                    reject_reason = "pivo_circular_sazonal"
                elif annual_frac is not None and annual_frac >= 0.60 and (stable_frac is not None and stable_frac < 0.35):
                    reject_reason = "lavoura_anual_sazonal"
                elif stable_frac is not None and stable_frac < 0.30 and (irrig_frac is not None and irrig_frac < 0.30):
                    reject_reason = "ausencia_fenologia_perene"
                elif stable_frac is not None and stable_frac < 0.25 and mean_conc < 0.28:
                    # Manchas em bordas de pivô/estrada têm irrigação parcial na seca, mas não mantêm cobertura estável no ano
                    reject_reason = "borda_sazonal_sem_estabilidade"

                # Refinamento de bordas em resolução nativa 2 m para candidatos confirmados (alta confiança)
                if tier == "alta_confianca" and not reject_reason:
                    ref_sub, rx0, ry0 = refine_boundary_2m(
                        comp_arr, cell_px, gray, inside_2m, annual_2m=annual_2m, step_m=step_m
                    )
                    if ref_sub.size > 0 and int(np.sum(ref_sub)) >= 64:
                        poly_geo = _trace_component_polygons_lonlat(
                            ref_sub,
                            step_m,
                            origin_ux + rx0 * step_x,
                            origin_uy - ry0 * step_y,
                            zone,
                            south,
                            simplify_tol_px=1.25,  # ~2,5 m: limpa degraus de pixel sem perder quinas!
                        )
                    else:
                        poly_geo = _trace_component_polygons_lonlat(comp_arr, cell_m, origin_ux, origin_uy, zone, south)
                else:
                    poly_geo = _trace_component_polygons_lonlat(comp_arr, cell_m, origin_ux, origin_uy, zone, south)
                # Recorta estritamente ao perímetro geodésico e mede hectares exatos do polígono enviado
                try:
                    norm_poly = aa.normalize_geometry(poly_geo)
                    exact_ha = round(aa.geometry_area_ha(norm_poly), 2)
                except Exception:
                    norm_poly = poly_geo
                    exact_ha = round(raw_ha, 2)

                cx_mean = sum(c[0] for c in cells) / len(cells)
                cy_mean = sum(c[1] for c in cells) / len(cells)
                c_lon, c_lat = utm_to_lonlat(origin_ux + (cx_mean + 0.5) * cell_m, origin_uy - (cy_mean + 0.5) * cell_m, zone, south=south)

                # Bounding box em pixels 2 m para recorte rápido na Etapa 6 (VLM) se inconclusivo
                xs_px = [c[0] * cell_px for c in cells]
                ys_px = [c[1] * cell_px for c in cells]
                bbox_px = [
                    max(0, min(xs_px) - 16),
                    max(0, min(ys_px) - 16),
                    min(w_px, max(xs_px) + cell_px + 16),
                    min(h_px, max(ys_px) + cell_px + 16),
                ]

                item = {
                    "hectares": exact_ha,
                    "tier": tier,
                    "score": round(mean_score, 3),
                    "fft_log_z": round(mean_logz, 2),
                    "fft_conc": round(mean_conc, 3),
                    "coherence": round(mean_coh, 3),
                    "row_spacing_m": round(med_period, 1),
                    "circularity": circ,
                    "rectangularity": rect,
                    "stable_green_frac": stable_frac,
                    "irrigated_frac": irrig_frac,
                    "history_frac": history_frac,
                    "annual_crop_frac": annual_frac,
                    "center": [round(c_lat, 6), round(c_lon, 6)],
                    "bbox_px": bbox_px,
                    "geometry": norm_poly,
                }
                if reject_reason:
                    item["reject_reason"] = reject_reason
                    rejected.append(item)
                else:
                    accepted.append(item)

        accepted.sort(key=lambda c: -c["hectares"])
        return accepted, rejected

    confirmed_polys, rejected_strong = extract_candidates(closed_strong, "alta_confianca")
    inconclusive_polys, rejected_weak = extract_candidates(weak_cell, "inconclusivo")

    for idx, item in enumerate(confirmed_polys, start=1):
        item["id"] = f"cv{idx}"
    for idx, item in enumerate(inconclusive_polys, start=1):
        item["id"] = f"cv_inc{idx}"

    return {
        "radiometry": {k: v for k, v in rad.items() if k != "clear_mask"},
        "windows_scanned": windows_scanned,
        "grid_cell_m": round(cell_m, 2),
        "candidates": confirmed_polys,
        "inconclusive": inconclusive_polys,
        "rejected": rejected_strong + rejected_weak,
        "rgb_stretched": rgb_st,
    }


# --------------------------------------------------------------------------- Consulta STAC INPE/BDC + Pipeline Completo

def search_cbers_scenes(
    client: httpx.Client,
    bbox: tuple[float, float, float, float],
    *,
    year: int | None = None,
    limit: int = 12,
    sleep_fn: Any = time.sleep,
) -> list[dict[str, Any]]:
    """Consulta o catálogo STAC do INPE/BDC buscando cenas recentes CBERS-4A WPM 2 m."""
    west, south, east, north = bbox
    start_year = max(2022, (year or 2024) - 1)
    end_year = max((year or 2026) + 2, 2026)
    dt_range = f"{start_year}-01-01T00:00:00Z/{end_year}-12-31T23:59:59Z"

    features: list[dict[str, Any]] = []
    for collection in CBERS_COLLECTIONS:
        resp = _request_with_retry(
            client,
            "POST",
            f"{BDC_STAC_URL}/search",
            json_body={
                "collections": [collection],
                "bbox": [west, south, east, north],
                "datetime": dt_range,
                "limit": limit,
            },
            sleep_fn=sleep_fn,
        )
        items = resp.json().get("features") or []
        for it in items:
            it["_collection"] = collection
        features.extend(items)
        if features:
            break  # prioriza CB4A-WPM-PCA-FUSED-1 (RGB 2 m já fusionado)

    def _scene_priority(f: dict[str, Any]) -> tuple[int, str]:
        props = f.get("properties") or {}
        raw_cc = props.get("eo:cloud_cover")
        try:
            cloudy_bucket = 0 if raw_cc is None or float(raw_cc) <= 25.0 else (1 if float(raw_cc) <= 50.0 else 2)
        except (TypeError, ValueError):
            cloudy_bucket = 0
        dt = str(props.get("datetime") or "")
        inv_dt = "".join(chr(255 - ord(ch)) for ch in dt[:19])
        return (cloudy_bucket, inv_dt)

    features.sort(key=_scene_priority)
    return features


def _scene_asset_href(feature: dict[str, Any]) -> str | None:
    assets = feature.get("assets") or {}
    for key in ("tci", "rgb", "BAND0"):
        href = (assets.get(key) or {}).get("href")
        if href:
            return str(href)
    return None


# --------------------------------------------------------------------------- Cache persistente Cloudflare R2 (dev vs prod)

def _r2_env_segment(settings: Any | None = None) -> str:
    """Separa estritamente o namespace de cache no Cloudflare R2 entre produção e desenvolvimento."""
    s = settings or get_settings()
    env = (s.environment or "development").strip().lower()
    return "prod" if env == "production" else "dev"


def _r2_bucket_name(settings: Any | None = None) -> str | None:
    s = settings or get_settings()
    bucket = (s.sisgeo_cbers_r2_bucket_name or s.r2_bucket_name or "").strip()
    return bucket or None


def r2_cache_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    if not s.sisgeo_cbers_r2_enabled:
        return False
    return all([s.r2_access_key_id, s.r2_secret_access_key, s.r2_endpoint_url, _r2_bucket_name(s)])


def r2_object_key(digest: str, settings: Any | None = None) -> str:
    """Chave isolada no R2 por ambiente (`prod` vs `dev`) e por prefixo configurado."""
    s = settings or get_settings()
    base_prefix = (s.sisgeo_cbers_r2_prefix or "sisgeo/cbers-cache").strip("/")
    env_seg = _r2_env_segment(s)
    return f"{base_prefix}/{env_seg}/{digest[:2]}/{digest}.npz"


@lru_cache(maxsize=2)
def _r2_client_for(endpoint: str, key_id: str, secret: str):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key_id,
        aws_secret_access_key=secret,
        region_name="auto",
        config=Config(
            signature_version="s3v4",
            connect_timeout=8,
            read_timeout=20,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )


def _r2_client(settings: Any | None = None):
    s = settings or get_settings()
    if not r2_cache_configured(s):
        return None
    return _r2_client_for(s.r2_endpoint_url, s.r2_access_key_id, s.r2_secret_access_key)


def _decode_npz_bytes(blob: bytes) -> tuple[np.ndarray, dict[str, Any]]:
    with np.load(io.BytesIO(blob), allow_pickle=False) as data:
        arr = data["rgb"]
        meta_vals = data["meta"]
        geo = {
            "origin_ux": float(meta_vals[0]),
            "origin_uy": float(meta_vals[1]),
            "step_x": float(meta_vals[2]),
            "step_y": float(meta_vals[3]),
            "zone": int(meta_vals[4]),
            "south": bool(int(meta_vals[5])),
            "epsg": int(meta_vals[6]),
            "range_groups": int(meta_vals[7]),
            "tiles_count": int(meta_vals[8]),
        }
    return arr, geo


def _encode_npz_bytes(arr: np.ndarray, geo: dict[str, Any]) -> bytes:
    meta_arr = np.array([
        geo["origin_ux"], geo["origin_uy"], geo["step_x"], geo["step_y"],
        geo["zone"], 1 if geo["south"] else 0, geo["epsg"] or 0,
        geo["range_groups"], geo["tiles_count"],
    ], dtype=np.float64)
    buf = io.BytesIO()
    np.savez_compressed(buf, rgb=arr, meta=meta_arr)
    return buf.getvalue()


def _load_or_fetch_crop(
    client: httpx.Client,
    scene_id: str,
    href: str,
    crop_bbox: tuple[float, float, float, float],
    *,
    cache_dir: Path | None = CACHE_DIR,
    r2_client: Any = None,
    use_r2: bool = True,
    sleep_fn: Any = time.sleep,
) -> tuple[np.ndarray, dict[str, Any], dict[str, Any]]:
    """Carrega recorte CBERS-4A 2 m em 3 níveis (disco local -> Cloudflare R2 persistente -> COG INPE/BDC)."""
    key_raw = f"{scene_id}:{crop_bbox[0]:.5f},{crop_bbox[1]:.5f},{crop_bbox[2]:.5f},{crop_bbox[3]:.5f}"
    digest = hashlib.sha256(key_raw.encode("utf-8")).hexdigest()[:20]
    cache_path = (cache_dir / f"{digest}.npz") if cache_dir else None

    # Nível 1: disco local (/tmp/sisgeo_cbers_cache)
    if cache_path and cache_path.is_file():
        try:
            arr, geo = _decode_npz_bytes(cache_path.read_bytes())
            return arr, geo, {"cache_hit": True, "cache_tier": "local", "bytes_downloaded": 0, "http_requests": 0}
        except Exception as exc:
            logger.debug("Cache CBERS local corrompido (%s), tentando próximo nível: %s", cache_path, exc)

    # Nível 2: cache persistente no Cloudflare R2 (isolado entre prod e dev)
    s = get_settings()
    bucket = _r2_bucket_name(s)
    r2_obj_key = r2_object_key(digest, s)
    s3 = r2_client if r2_client is not None else (_r2_client(s) if use_r2 else None)
    if s3 is not None and bucket:
        try:
            resp = s3.get_object(Bucket=bucket, Key=r2_obj_key)
            blob = resp["Body"].read()
            arr, geo = _decode_npz_bytes(blob)
            if cache_path and cache_dir:
                try:
                    cache_dir.mkdir(parents=True, exist_ok=True)
                    tmp_path = cache_path.with_suffix(".tmp.npz")
                    tmp_path.write_bytes(blob)
                    tmp_path.replace(cache_path)
                    _prune_cache(cache_dir)
                except Exception:
                    pass
            return arr, geo, {
                "cache_hit": True,
                "cache_tier": "r2",
                "r2_env": _r2_env_segment(s),
                "bytes_downloaded": len(blob),
                "http_requests": 1,
            }
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code") if hasattr(exc, "response") else None
            if code not in ("NoSuchKey", "404", "NotFound"):
                logger.info("Cache CBERS R2 indisponível ou sem objeto (%s): %s", r2_obj_key, type(exc).__name__)

    # Nível 3: download parcial BigTIFF COG via HTTP Range coalescido no INPE/BDC
    reader = CogReader(client, href, sleep_fn=sleep_fn)
    arr, geo = reader.crop_lonlat(*crop_bbox)
    stats: dict[str, Any] = {
        "cache_hit": False,
        "cache_tier": "inpe_cog",
        "bytes_downloaded": reader.bytes_read,
        "http_requests": reader.requests,
    }

    encoded: bytes | None = None
    if (cache_path and cache_dir) or (s3 is not None and bucket):
        try:
            encoded = _encode_npz_bytes(arr, geo)
        except Exception as exc:
            logger.debug("Não foi possível compactar cache CBERS: %s", exc)

    if encoded and cache_path and cache_dir:
        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            tmp_path = cache_path.with_suffix(".tmp.npz")
            tmp_path.write_bytes(encoded)
            tmp_path.replace(cache_path)
            _prune_cache(cache_dir)
        except Exception as exc:
            logger.debug("Não foi possível salvar cache CBERS local: %s", exc)

    max_r2_bytes = max(1, int(s.sisgeo_cbers_r2_max_object_mb)) * 1024 * 1024
    if encoded and s3 is not None and bucket and len(encoded) <= max_r2_bytes:
        try:
            s3.put_object(
                Bucket=bucket,
                Key=r2_obj_key,
                Body=encoded,
                ContentType="application/octet-stream",
                Metadata={
                    "scene_id": str(scene_id)[:120],
                    "env": _r2_env_segment(s),
                    "license": "CC-BY-4.0",
                },
            )
            stats["r2_saved"] = True
            stats["r2_env"] = _r2_env_segment(s)
        except Exception as exc:
            logger.info("Falha ao gravar recorte CBERS no R2 (%s): %s", r2_obj_key, type(exc).__name__)

    return arr, geo, stats


def prefetch_cbers_scene(
    geometry: Any,
    *,
    year: int | None = None,
    client: httpx.Client | None = None,
    cache_dir: Path | None = CACHE_DIR,
    sleep_fn: Any = time.sleep,
) -> dict[str, Any]:
    """Pré-busca no STAC INPE/R2 e baixa o recorte CBERS-4A 2 m (etapa de I/O executável em paralelo com AlphaEarth)."""
    t0 = time.monotonic()
    perimeter = aa.describe_perimeter(geometry, source="")
    area_ha = float(perimeter["area_ha"])
    shape = perimeter["geometry"]

    if area_ha > MAX_VISION_AREA_HA:
        return {
            "done": True,
            "response": {
                "status": "ignorado_area_grande",
                "available": False,
                "reason": f"Visão 2 m desativada acima de {int(MAX_VISION_AREA_HA)} ha para preservar memória.",
                "license": CBERS_LICENSE,
                "attribution": CBERS_ATTRIBUTION,
                "candidates": [],
                "inconclusive": [],
                "rejected": [],
                "elapsed_s": round(time.monotonic() - t0, 2),
            },
        }

    west, south, east, north = aa.geometry_bounds(shape)
    pad = 0.002  # ~220 m de borda para que janelas de 176 m cubram toda a divisa do imóvel
    crop_bbox = (west - pad, south - pad, east + pad, north + pad)

    own_client = client is None
    http_client = client or httpx.Client(
        timeout=httpx.Timeout(28.0, connect=10.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=8, max_keepalive_connections=6),
    )
    total_bytes = 0
    total_reqs = 0
    scenes_tried = 0

    try:
        scenes = search_cbers_scenes(http_client, (west, south, east, north), year=year, sleep_fn=sleep_fn)
        total_reqs += 1
        if not scenes:
            return {
                "done": True,
                "response": {
                    "status": "sem_cena",
                    "available": False,
                    "reason": "Nenhuma cena CBERS-4A WPM 2 m encontrada no catálogo INPE/BDC para este local.",
                    "license": CBERS_LICENSE,
                    "attribution": CBERS_ATTRIBUTION,
                    "candidates": [],
                    "inconclusive": [],
                    "rejected": [],
                    "elapsed_s": round(time.monotonic() - t0, 2),
                },
            }

        best_fallback: tuple[dict[str, Any], np.ndarray, dict[str, Any], dict[str, Any], dict[str, Any]] | None = None
        chosen_bundle: tuple[dict[str, Any], np.ndarray, dict[str, Any], dict[str, Any]] | None = None

        for feat in scenes[:5]:
            href = _scene_asset_href(feat)
            if not href:
                continue
            scenes_tried += 1
            try:
                arr, geo, dl_stats = _load_or_fetch_crop(
                    http_client, str(feat.get("id") or href), href, crop_bbox, cache_dir=cache_dir, sleep_fn=sleep_fn
                )
                total_bytes += dl_stats["bytes_downloaded"]
                total_reqs += dl_stats["http_requests"]

                h_px, w_px, _ = arr.shape
                m_im = Image.new("L", (w_px, h_px), 0)
                dr = ImageDraw.Draw(m_im)
                z_u, s_u = int(geo["zone"]), bool(geo["south"])
                for poly in shape["coordinates"]:
                    outer, *holes = poly
                    dr.polygon([((lonlat_to_utm(p[0], p[1], z_u, south=s_u)[0] - geo["origin_ux"]) / geo["step_x"],
                                 (geo["origin_uy"] - lonlat_to_utm(p[0], p[1], z_u, south=s_u)[1]) / geo["step_y"]) for p in outer], fill=1)
                    for hl in holes:
                        dr.polygon([((lonlat_to_utm(p[0], p[1], z_u, south=s_u)[0] - geo["origin_ux"]) / geo["step_x"],
                                     (geo["origin_uy"] - lonlat_to_utm(p[0], p[1], z_u, south=s_u)[1]) / geo["step_y"]) for p in hl], fill=0)
                in_2m = np.frombuffer(m_im.tobytes(), dtype=np.uint8).reshape(h_px, w_px)
                rad = assess_radiometry(arr, in_2m)

                if rad["nodata_pct"] <= MAX_NODATA_PCT and rad["cloud_pct"] <= MAX_CLOUD_PCT and rad["usable_pct"] >= 60.0:
                    chosen_bundle = (feat, arr, geo, dl_stats)
                    break
                if rad["usable_pct"] >= 35.0 and (best_fallback is None or rad["usable_pct"] > best_fallback[4]["usable_pct"]):
                    best_fallback = (feat, arr, geo, dl_stats, rad)
            except Exception as exc:
                logger.info("Cena CBERS %s ignorada (%s)", feat.get("id"), exc)
                continue

        if chosen_bundle is None and best_fallback is not None:
            chosen_bundle = best_fallback[:4]

        if chosen_bundle is None:
            return {
                "done": True,
                "response": {
                    "status": "nublado_ou_incompleto",
                    "available": False,
                    "reason": "As cenas CBERS-4A 2 m disponíveis apresentaram cobertura elevada de nuvens ou falha de borda.",
                    "scenes_checked": scenes_tried,
                    "bytes_downloaded": total_bytes,
                    "http_requests": total_reqs,
                    "license": CBERS_LICENSE,
                    "attribution": CBERS_ATTRIBUTION,
                    "candidates": [],
                    "inconclusive": [],
                    "rejected": [],
                    "elapsed_s": round(time.monotonic() - t0, 2),
                },
            }

        return {
            "done": False,
            "shape": shape,
            "chosen_bundle": chosen_bundle,
            "scenes_tried": scenes_tried,
            "total_bytes": total_bytes,
            "total_reqs": total_reqs,
            "io_elapsed_s": time.monotonic() - t0,
        }
    except Exception as exc:
        logger.warning("Visão CBERS-4A 2 m indisponível: %s", exc)
        return {
            "done": True,
            "response": {
                "status": "indisponivel",
                "available": False,
                "reason": f"Catálogo ou imagem CBERS-4A do INPE temporariamente indisponível ({type(exc).__name__}).",
                "bytes_downloaded": total_bytes,
                "http_requests": total_reqs,
                "license": CBERS_LICENSE,
                "attribution": CBERS_ATTRIBUTION,
                "candidates": [],
                "inconclusive": [],
                "rejected": [],
                "elapsed_s": round(time.monotonic() - t0, 2),
            },
        }
    finally:
        if own_client:
            http_client.close()


def analyze_cbers_vision(
    geometry: Any,
    *,
    year: int | None = None,
    evidence_grid: tuple[bytes, int, int, float, float, float] | None = None,
    annual_pivot_mask_10m: tuple[bytes, int, int, float, float, float] | None = None,
    client: httpx.Client | None = None,
    cache_dir: Path | None = CACHE_DIR,
    keep_image: bool = False,
    sleep_fn: Any = time.sleep,
    prefetched: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Componente central de visão computacional CBERS-4A 2 m do Motor 5 e Motor 6.

    Projetado com isolamento de falhas: qualquer indisponibilidade do INPE/BDC ou falta de cena sem nuvens
    devolve um dicionário estruturado com `status` explicativo sem interromper o restante da análise.
    """
    t0 = time.monotonic()
    stage = prefetched if prefetched is not None else prefetch_cbers_scene(
        geometry, year=year, client=client, cache_dir=cache_dir, sleep_fn=sleep_fn
    )
    if stage.get("done"):
        return dict(stage["response"])

    shape = stage["shape"]
    feat, rgb_raw, geo, dl_stats = stage["chosen_bundle"]
    scenes_tried = int(stage["scenes_tried"])
    total_bytes = int(stage["total_bytes"])
    total_reqs = int(stage["total_reqs"])
    io_elapsed = float(stage.get("io_elapsed_s") or 0.0)

    try:
        scan = scan_cbers_perennial_candidates(
            rgb_raw,
            geo,
            shape,
            evidence_grid=evidence_grid,
            annual_pivot_mask_10m=annual_pivot_mask_10m,
        )
        dt_str = str((feat.get("properties") or {}).get("datetime") or "")[:10]
        out: dict[str, Any] = {
            "status": "ok",
            "available": True,
            "scene_id": feat.get("id"),
            "collection": feat.get("_collection", CBERS_COLLECTIONS[0]),
            "scene_date": dt_str,
            "resolution_m": round(0.5 * (geo["step_x"] + geo["step_y"]), 2),
            "epsg": geo["epsg"],
            "size_px": [int(rgb_raw.shape[1]), int(rgb_raw.shape[0])],
            "cache_hit": bool(dl_stats["cache_hit"]),
            "cache_tier": dl_stats.get("cache_tier", "inpe_cog"),
            "bytes_downloaded": total_bytes,
            "http_requests": total_reqs,
            "range_groups": geo["range_groups"],
            "tiles_read": geo["tiles_count"],
            "scenes_checked": scenes_tried,
            "radiometry": scan["radiometry"],
            "windows_scanned": scan["windows_scanned"],
            "candidates": scan["candidates"],
            "inconclusive": scan["inconclusive"],
            "rejected": scan["rejected"],
            "detected_perennial_ha": round(sum(c["hectares"] for c in scan["candidates"]), 2),
            "license": CBERS_LICENSE,
            "attribution": CBERS_ATTRIBUTION,
            "elapsed_s": round(io_elapsed + (time.monotonic() - t0), 2),
        }
        if keep_image:
            out["_rgb_stretched"] = scan["rgb_stretched"]
            out["_geo"] = geo
        return out
    except Exception as exc:
        logger.warning("Visão CBERS-4A 2 m indisponível: %s", exc)
        return {
            "status": "indisponivel",
            "available": False,
            "reason": f"Catálogo ou imagem CBERS-4A do INPE temporariamente indisponível ({type(exc).__name__}).",
            "bytes_downloaded": total_bytes,
            "http_requests": total_reqs,
            "license": CBERS_LICENSE,
            "attribution": CBERS_ATTRIBUTION,
            "candidates": [],
            "inconclusive": [],
            "rejected": [],
            "elapsed_s": round(io_elapsed + (time.monotonic() - t0), 2),
        }


_ORIG_ANALYZE_CBERS_VISION = analyze_cbers_vision
