"""Altura do dossel a 10 m (Meta & WRI DINOv3 Global Canopy Height v2, CC BY 4.0) e fusão física multi-bioma.

Lê diretamente os arquivos públicos Cloud-Optimized GeoTIFF (AWS Open Data, `us-east-1`, sem conta no Google Earth Engine
nem credenciais AWS) derivados do modelo global de 1 m (DINOv3 + LiDAR GEDI):
- `mean`: altura média das 100 células de 1 m dentro de cada pixel de 10 m (em metros, `255 = sem dado`).
- `p95`: percentil 95 da altura de 1 m dentro de cada pixel de 10 m (em metros, `255 = sem dado`).

Por que usar `mean` e `p95` juntos com Radar Sentinel-1 (`VH dB`) e Fenologia Sentinel-2 (`NDVI`/`BSI` 2026):
1. **Mata nativa contínua vs. Pasto arborizado em todos os biomas (Cerrado, Mata Atlântica, Caatinga, Amazônia, Pantanal):**
   Pasto com árvores isoladas (ex.: Três Lagoas-MS) tem picos pontuais de `p95`, mas matriz rasteira (`mean = 0 m` na maior
   parte da mancha, fração `mean >= 3 m` < 25%). Já mata nativa, cerradão e caatinga arbórea têm dossel contínuo
   (`mean >= 4 m`, `p95 >= 5,5 m`, fração `mean >= 3 m` >= 55% e radar `VH >= -16,5 dB`).
2. **Café e pomar (`lavoura_perene`):**
   Talhões de café, citros e fruticultura apresentam porte arbustivo-arbóreo baixo e uniforme (`0,8 m <= p95 <= 7,5 m`,
   `IQR(p95) <= 3,0 m`), separando-se tanto de lavoura anual rasteira (95% com `p95 <= 0,5 m`) quanto de floresta alta /
   silvicultura adulta (`p95 >= 10,5 m`), resgatando lavouras perenes em curva de nível ou adensadas onde o modelo tinha
   probabilidade intermediária (`0,45 a 0,75`).
3. **Filtro pré-Haiku na Caatinga:**
   Descarta sem custo de IA manchas fisicamente rasteiras (`p95 <= 1,0 m` e `mean <= 0,3 m`) e dispensa perguntas onde o
   dossel arbóreo contínuo já comprova mata em pé.
"""

from __future__ import annotations

import logging
import math
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import numpy as np

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

CHM_V2_URL = (
    "https://dataforgood-fb-data.s3.amazonaws.com/forests/v2/global/"
    "dinov3_global_chm_v2_ml3_10m_{stat}/chm/{quad}.tif"
)
CHM_ATTRIBUTION = "Global Canopy Height Maps v2 (Meta e World Resources Institute, CC BY 4.0)"
CHM_QUAD_ZOOM = 7
CHM_NODATA = 255.0
MAX_CHM_TILES = 4


def quadkey(lon: float, lat: float, zoom: int = CHM_QUAD_ZOOM) -> str:
    """Chave quadtree Web Mercator (padrão Bing/Meta Data for Good) no nível `zoom`."""
    lat_c = max(-85.05112878, min(85.05112878, float(lat)))
    lon_c = ((float(lon) + 180.0) % 360.0) - 180.0
    s = math.sin(math.radians(lat_c))
    n = 1 << zoom
    x = min(n - 1, max(0, int((lon_c + 180.0) / 360.0 * n)))
    y = min(n - 1, max(0, int((0.5 - math.log((1.0 + s) / (1.0 - s)) / (4.0 * math.pi)) * n)))
    return "".join(str(((x >> i) & 1) + 2 * ((y >> i) & 1)) for i in range(zoom - 1, -1, -1))


def quadkeys_for_bounds(west: float, south: float, east: float, north: float, zoom: int = CHM_QUAD_ZOOM) -> list[str]:
    """Lista ordenada de quadkeys únicas que cobrem `[west, south, east, north]`."""
    keys = {
        quadkey(lon, lat, zoom)
        for lon in (west, (west + east) / 2.0, east)
        for lat in (south, (south + north) / 2.0, north)
    }
    return sorted(keys)


def fetch_canopy_10m(
    left: float,
    top: float,
    fstep: float,
    fw: int,
    fh: int,
    *,
    timeout_s: float = 12.0,
    client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Amostra `mean` e `p95` (metros, `float32`, `NaN` onde sem dado) na grade fina de 10 m (`fh x fw`).

    Falhas de rede ou ausência de tile degradam graciosamente (`available: False`) sem interromper a análise.
    """
    from app.services import area_temporal_2026 as at

    t0 = time.monotonic()
    if fw <= 0 or fh <= 0 or fw * fh > 16_000_000:
        return {"available": False, "reason": "grade_invalida"}

    west, east = left, left + fw * fstep
    north, south = top, top - fh * fstep
    quads = quadkeys_for_bounds(west, south, east, north, CHM_QUAD_ZOOM)
    if not quads or len(quads) > MAX_CHM_TILES:
        return {"available": False, "reason": "muitos_blocos"}

    own = client is None
    http = client or httpx.Client(
        timeout=httpx.Timeout(timeout_s, connect=6.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=8, max_keepalive_connections=6),
    )
    try:
        tasks = [(stat, q) for stat in ("mean", "p95") for q in quads]

        def _read_one(task: tuple[str, str]) -> tuple[str, np.ndarray | None]:
            stat, q = task
            url = CHM_V2_URL.format(stat=stat, quad=q)
            try:
                arr = at._GenericCogReader(http, url).sample_lonlat_grid(west, south, east, north, fw, fh)
                arr = np.where((arr >= 0.0) & (arr < CHM_NODATA), arr, np.nan).astype(np.float32)
                return stat, arr
            except Exception as exc:
                logger.debug("Bloco Canopy Height %s/%s indisponível: %s", stat, q, exc)
                return stat, None

        by_stat: dict[str, np.ndarray] = {
            "mean": np.full((fh, fw), np.nan, dtype=np.float32),
            "p95": np.full((fh, fw), np.nan, dtype=np.float32),
        }
        with ThreadPoolExecutor(max_workers=min(4, len(tasks))) as pool:
            for stat, arr in pool.map(_read_one, tasks):
                if arr is not None:
                    cur = by_stat[stat]
                    fill = np.isnan(cur) & np.isfinite(arr)
                    cur[fill] = arr[fill]

        valid_frac = float(np.mean(np.isfinite(by_stat["p95"])))
        if valid_frac < 0.15:
            return {"available": False, "reason": "sem_cobertura"}

        return {
            "available": True,
            "mean": by_stat["mean"],
            "p95": by_stat["p95"],
            "valid_frac": round(valid_frac, 3),
            "quads": quads,
            "attribution": CHM_ATTRIBUTION,
            "elapsed_s": round(time.monotonic() - t0, 2),
        }
    except Exception as exc:
        logger.warning("Altura do dossel 10 m indisponível: %s", exc)
        return {"available": False, "reason": type(exc).__name__}
    finally:
        if own:
            http.close()


_ORIG_FETCH_CANOPY_10M = fetch_canopy_10m


def _resample_temporal_to_10m(
    arr_2d: np.ndarray,
    t_bounds: tuple[float, float, float, float],
    left: float,
    top: float,
    fstep: float,
    fw: int,
    fh: int,
) -> np.ndarray:
    """Projeta uma matriz `(gh, gw)` de `area_temporal_2026` para a grade de 10 m `(fh, fw)` por vizinho mais próximo."""
    tw, ts, te, tn = t_bounds
    gh, gw = arr_2d.shape
    xs = np.floor(((left + (np.arange(fw) + 0.5) * fstep) - tw) / max(te - tw, 1e-9) * gw).astype(np.int64)
    ys = np.floor((tn - (top - (np.arange(fh) + 0.5) * fstep)) / max(tn - ts, 1e-9) * gh).astype(np.int64)
    valid_x = (xs >= 0) & (xs < gw)
    valid_y = (ys >= 0) & (ys < gh)
    out = np.full((fh, fw), np.nan, dtype=np.float32)
    if np.any(valid_x) and np.any(valid_y):
        sub = arr_2d[np.ix_(ys[valid_y], xs[valid_x])]
        out[np.ix_(valid_y, valid_x)] = sub
    return out


def _recent_temporal_grids_10m(
    temporal_data: dict[str, Any] | None,
    left: float,
    top: float,
    fstep: float,
    fw: int,
    fh: int,
) -> dict[str, Any]:
    """Extrai grades 10 m de `vh_db`, `ndvi_recente`, `ndvi_min`, `bsi_recente`, `bsi_max` e `maior_queda` quando presentes."""
    if not temporal_data or not temporal_data.get("available"):
        return {}
    t_bounds = temporal_data["bounds"]
    out: dict[str, Any] = {}
    s1 = temporal_data.get("s1") or {}
    if s1.get("available") and s1.get("vh_db") is not None:
        out["vh_db"] = _resample_temporal_to_10m(s1["vh_db"], t_bounds, left, top, fstep, fw, fh)
        out["farm_vh_med"] = s1.get("farm_vh_med")

    s2 = temporal_data.get("s2") or {}
    if s2.get("available") and s2.get("dates"):
        ndvi_stack = s2["ndvi"]
        bsi_stack = s2["bsi"]
        with np.errstate(all="ignore"):
            ndvi_min = np.nanmin(ndvi_stack, axis=0)
            bsi_max = np.nanmax(bsi_stack, axis=0)
            ndvi_rec = ndvi_stack[-1]
            bsi_rec = bsi_stack[-1]
            if len(ndvi_stack) >= 2:
                drops = np.nanmax(ndvi_stack[:-1] - ndvi_stack[1:], axis=0)
            else:
                drops = np.zeros_like(ndvi_rec)
        out["ndvi_min"] = _resample_temporal_to_10m(ndvi_min, t_bounds, left, top, fstep, fw, fh)
        out["bsi_max"] = _resample_temporal_to_10m(bsi_max, t_bounds, left, top, fstep, fw, fh)
        out["ndvi_rec"] = _resample_temporal_to_10m(ndvi_rec, t_bounds, left, top, fstep, fw, fh)
        out["bsi_rec"] = _resample_temporal_to_10m(bsi_rec, t_bounds, left, top, fstep, fw, fh)
        out["max_drop"] = _resample_temporal_to_10m(drops, t_bounds, left, top, fstep, fw, fh)
        ref_ndvi = s2.get("farm_ref_ndvi") or []
        out["farm_ref_ndvi_rec"] = float(ref_ndvi[-1]) if ref_ndvi else 0.0
    return out


def _connected_components_10m(mask_2d: np.ndarray, min_pixels: int) -> list[list[int]]:
    """Componentes conexos 4-vizinhos numa máscara booleana `(fh, fw)` com ao menos `min_pixels`."""
    fh, fw = mask_2d.shape
    flat = mask_2d.ravel()
    if not np.any(flat):
        return []
    seen = np.zeros(fh * fw, dtype=bool)
    comps: list[list[int]] = []
    for start in np.nonzero(flat)[0]:
        s = int(start)
        if seen[s]:
            continue
        stack = [s]
        seen[s] = True
        cells: list[int] = []
        while stack:
            i = stack.pop()
            cells.append(i)
            x, y = i % fw, i // fw
            if x + 1 < fw and flat[i + 1] and not seen[i + 1]:
                seen[i + 1] = True
                stack.append(i + 1)
            if x > 0 and flat[i - 1] and not seen[i - 1]:
                seen[i - 1] = True
                stack.append(i - 1)
            if y + 1 < fh and flat[i + fw] and not seen[i + fw]:
                seen[i + fw] = True
                stack.append(i + fw)
            if y > 0 and flat[i - fw] and not seen[i - fw]:
                seen[i - fw] = True
                stack.append(i - fw)
        if len(cells) >= min_pixels:
            comps.append(cells)
    return comps


def apply_physical_structure_rules(
    reading: dict[str, Any],
    engine: bytearray,
    grid: bytes,
    inside_10m: bytes,
    width: int,
    height: int,
    factor: int,
    left: float,
    top: float,
    step: float,
    *,
    canopy: dict[str, Any] | None,
    temporal_data: dict[str, Any] | None = None,
    engine_conf: int = 9,
) -> dict[str, Any]:
    """Aplica fusão física multi-bioma (Dossel 10 m + Radar S1 + Fenologia S2) sobre `engine` (10 m).

    1) **Mata nativa contínua em todos os biomas** (onde MapBiomas diz pasto/mosaico, AlphaEarth vê `nativa >= 0,28`,
       e o dossel é contínuo `mean >= 4 m, p95 >= 5,5 m, fração(mean >= 3 m) >= 55%` sem corte recente em 2026).
    2) **Café e pomar (`lavoura_perene`)** (onde AlphaEarth já aponta `lavoura_perene` em 1º lugar `0,45..0,75` com
       estabilidade interanual, e o dossel confirma porte arbustivo/pomar uniforme `0,8..7,5 m` sem solo arado anual).

    Retorna resumo diagnóstico e se a atribuição do Canopy Height deve constar nos créditos.
    """
    from app.services import area_model

    summary = {"native_promoted_px": 0, "perennial_promoted_px": 0, "used_canopy": False}
    if not canopy or not canopy.get("available"):
        return summary

    fw, fh = width * factor, height * factor
    fstep = step / factor
    chm_mean = canopy["mean"].ravel()
    chm_p95 = canopy["p95"].ravel()
    ins = np.frombuffer(bytes(inside_10m), dtype=np.uint8) > 0

    names = area_model.model_classes()
    prob_full = np.zeros((fw * fh, len(names)), dtype=np.float32)
    valid_mask = np.zeros(fw * fh, dtype=bool)
    agree_mask = np.zeros(fw * fh, dtype=bool)
    idx_valid = reading["index"][reading["valid"]]
    prob_full[idx_valid] = reading["prob"][reading["valid"]]
    valid_mask[idx_valid] = True
    if reading.get("agree") is not None:
        agree_mask[reading["index"][reading["agree"]]] = True

    grid_30 = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    yy_10, xx_10 = np.divmod(np.arange(fw * fh), fw)
    base_codes_10 = grid_30[np.minimum(height - 1, yy_10 // factor), np.minimum(width - 1, xx_10 // factor)]
    eng_arr = np.frombuffer(bytes(engine), dtype=np.uint8)
    unsure = (eng_arr & 15) < engine_conf

    t_grids = _recent_temporal_grids_10m(temporal_data, left, top, fstep, fw, fh)
    vh_10 = t_grids["vh_db"].ravel() if "vh_db" in t_grids else None
    bsi_rec_10 = t_grids["bsi_rec"].ravel() if "bsi_rec" in t_grids else None
    bsi_max_10 = t_grids["bsi_max"].ravel() if "bsi_max" in t_grids else None
    ndvi_min_10 = t_grids["ndvi_min"].ravel() if "ndvi_min" in t_grids else None

    px_area_ha = max(((fstep * 111_320.0) ** 2) * math.cos(math.radians(top - fh * fstep / 2.0)) / 10_000.0, 1e-4)
    min_patch_px = max(int(round(0.40 / px_area_ha)), 25)  # >= ~0,4 ha

    # ------------------------------------------------------------------
    # Regra A: Mata nativa contínua × Pasto arborizado (vale em qualquer bioma!)
    # ------------------------------------------------------------------
    p_veg = prob_full[:, names.index("vegetacao")] if "vegetacao" in names else np.zeros(fw * fh, dtype=np.float32)
    p_cnat = prob_full[:, names.index("campo_nativo")] if "campo_nativo" in names else np.zeros(fw * fh, dtype=np.float32)
    p_silv = prob_full[:, names.index("silvicultura")] if "silvicultura" in names else np.zeros(fw * fh, dtype=np.float32)
    p_per = prob_full[:, names.index("lavoura_perene")] if "lavoura_perene" in names else np.zeros(fw * fh, dtype=np.float32)
    p_nat = p_veg + p_cnat

    veg_code = aa.GROUP_INDEX["vegetacao"] + 1
    cnat_code = aa.GROUP_INDEX["campo_nativo"] + 1
    past_code = aa.GROUP_INDEX["pastagem"] + 1
    eng_cls_init = eng_arr >> 4
    already_sure_native = ((eng_arr & 15) >= engine_conf) & np.isin(eng_cls_init, [veg_code, cnat_code])
    can_override_to_native = (~already_sure_native) & (unsure | (eng_cls_init == past_code))

    # Abertura morfológica 3×3 (erosão seguida de dilatação em 10 m): remove árvores isoladas de pasto arborizado
    # (inclusive árvores soltas encostadas na cerca da mata) preservando 100% da borda contínua do maciço florestal.
    woody_2d = (np.isfinite(chm_mean) & (chm_mean >= 2.5) & np.isfinite(chm_p95) & (chm_p95 >= 3.5)).reshape(fh, fw)
    pad_e = np.pad(woody_2d, 1, mode="edge")
    eroded = (
        pad_e[:-2, :-2] & pad_e[:-2, 1:-1] & pad_e[:-2, 2:]
        & pad_e[1:-1, :-2] & pad_e[1:-1, 1:-1] & pad_e[1:-1, 2:]
        & pad_e[2:, :-2] & pad_e[2:, 1:-1] & pad_e[2:, 2:]
    )
    pad_d = np.pad(eroded, 1, mode="constant", constant_values=False)
    continuous_woody = (
        pad_d[:-2, :-2] | pad_d[:-2, 1:-1] | pad_d[:-2, 2:]
        | pad_d[1:-1, :-2] | pad_d[1:-1, 1:-1] | pad_d[1:-1, 2:]
        | pad_d[2:, :-2] | pad_d[2:, 1:-1] | pad_d[2:, 2:]
    ).ravel()

    cand_native = (
        ins
        & valid_mask
        & can_override_to_native
        & np.isin(base_codes_10, (15, 21))
        & (p_nat >= 0.28)
        & (p_silv < 0.20)
        & (p_per < 0.22)
        & continuous_woody
    )
    if vh_10 is not None:
        cand_native &= np.isnan(vh_10) | (vh_10 >= -17.5)
    if bsi_rec_10 is not None:
        cand_native &= np.isnan(bsi_rec_10) | (bsi_rec_10 < 0.14)
    for comp in _connected_components_10m(cand_native.reshape(fh, fw), min_patch_px):
        idxs = np.array(comp, dtype=np.int64)
        m_vals = chm_mean[idxs]
        p_vals = chm_p95[idxs]
        fin_m = m_vals[np.isfinite(m_vals)]
        fin_p = p_vals[np.isfinite(p_vals)]
        if len(fin_m) < 10 or len(fin_p) < 10:
            continue
        mean_med = float(np.median(fin_m))
        p95_med = float(np.median(fin_p))
        dense_frac = float(np.mean(fin_m >= 3.0))
        # Dossel contínuo (>= 55% dos pixels de 10 m com média >= 3 m) bloqueia pasto com árvores isoladas
        if mean_med < 4.0 or p95_med < 5.5 or dense_frac < 0.55:
            continue
        if vh_10 is not None:
            vh_fin = vh_10[idxs][np.isfinite(vh_10[idxs])]
            if len(vh_fin) >= 5 and float(np.median(vh_fin)) < -16.5:
                continue
        for px in idxs:
            cls_code = cnat_code if p_cnat[px] > p_veg[px] else veg_code
            engine[int(px)] = cls_code * 16 + 11
            summary["native_promoted_px"] += 1

    # ------------------------------------------------------------------
    # Regra B: Resgate estrutural de Café / Citros / Pomar (`lavoura_perene`)
    # ------------------------------------------------------------------
    eng_arr = np.frombuffer(bytes(engine), dtype=np.uint8)
    unsure = (eng_arr & 15) < engine_conf
    if "lavoura_perene" in names:
        i_per = names.index("lavoura_perene")
        is_top_per = prob_full.argmax(axis=1) == i_per
        cand_per = (
            ins
            & valid_mask
            & agree_mask
            & unsure
            & is_top_per
            & (p_per >= 0.45)
            & (p_per < 0.75)
            & (p_silv < 0.20)
            & np.isfinite(chm_p95)
            & (chm_p95 >= 0.8)
            & (chm_p95 <= 8.5)
        )
        if ndvi_min_10 is not None:
            cand_per &= np.isnan(ndvi_min_10) | (ndvi_min_10 >= 0.34)
        if bsi_max_10 is not None:
            cand_per &= np.isnan(bsi_max_10) | (bsi_max_10 <= 0.12)

        per_code = aa.GROUP_INDEX["lavoura_perene"] + 1
        for comp in _connected_components_10m(cand_per.reshape(fh, fw), min_patch_px):
            idxs = np.array(comp, dtype=np.int64)
            m_vals = chm_mean[idxs]
            p_vals = chm_p95[idxs]
            fin_p = p_vals[np.isfinite(p_vals)]
            fin_m = m_vals[np.isfinite(m_vals)]
            if len(fin_p) < 10:
                continue
            p95_med = float(np.median(fin_p))
            mean_med = float(np.median(fin_m)) if len(fin_m) else p95_med * 0.6
            iqr_p95 = float(np.percentile(fin_p, 75) - np.percentile(fin_p, 25))
            shrub_frac = float(np.mean((fin_p >= 1.0) & (fin_p <= 8.0)))
            # Porte arbustivo/arbóreo baixo e uniforme típico de café/pomar (exclui mata alta e lavoura anual rasteira)
            if not (1.0 <= p95_med <= 7.5 and mean_med <= 6.0 and iqr_p95 <= 3.2 and shrub_frac >= 0.50):
                continue
            for px in idxs:
                engine[int(px)] = per_code * 16 + 10
                summary["perennial_promoted_px"] += 1

    summary["used_canopy"] = bool(summary["native_promoted_px"] or summary["perennial_promoted_px"])
    return summary


def filter_caatinga_patches_with_canopy(
    patches: list[list[tuple[int, int]]],
    canopy: dict[str, Any] | None,
    veg_30m: np.ndarray,
    factor: int,
) -> list[list[tuple[int, int]]]:
    """Filtra manchas candidatas ao Haiku na Caatinga descartando pastos comprovadamente rasteiros no CHM 10 m."""
    if not patches or not canopy or not canopy.get("available"):
        return patches
    chm_mean = canopy["mean"]
    chm_p95 = canopy["p95"]
    fh, fw = chm_p95.shape
    kept: list[list[tuple[int, int]]] = []
    for cells in patches:
        v_med = float(np.median([veg_30m[y, x] for x, y in cells]))
        p95_vals: list[float] = []
        mean_vals: list[float] = []
        for x, y in cells:
            y0, y1 = min(fh, y * factor), min(fh, (y + 1) * factor)
            x0, x1 = min(fw, x * factor), min(fw, (x + 1) * factor)
            sub_p = chm_p95[y0:y1, x0:x1]
            sub_m = chm_mean[y0:y1, x0:x1]
            if np.any(np.isfinite(sub_p)):
                p95_vals.extend(sub_p[np.isfinite(sub_p)].tolist())
            if np.any(np.isfinite(sub_m)):
                mean_vals.extend(sub_m[np.isfinite(sub_m)].tolist())
        # Se há leitura de dossel cobrindo a mancha e ela é completamente rasteira (p95 <= 1 m e mean <= 0,3 m) com baixa prob veg, é pasto limpo
        if len(p95_vals) >= 8 and float(np.median(p95_vals)) <= 1.0 and (not mean_vals or float(np.median(mean_vals)) <= 0.3) and v_med < 0.28:
            continue
        kept.append(cells)
    return kept


def detect_post_alphaearth_clearing(
    engine: bytearray,
    grid: bytes,
    inside_10m: bytes,
    width: int,
    height: int,
    factor: int,
    left: float,
    top: float,
    step: float,
    area_ha: float,
    temporal_data: dict[str, Any] | None,
    *,
    existing_items: list[dict[str, Any]],
    inset: float = 0.25,
    engine_conf: int = 9,
    min_ha: float = 1.5,
    max_items: int = 2,
) -> list[dict[str, Any]]:
    """Detecta áreas que eram mata/silvicultura até 2024 (mesmo com `agree=True` no AlphaEarth), mas sofreram abertura
    ou corte raso em 2025/2026 segundo o Radar Sentinel-1 (`VH <= -18,2 dB`) + Sentinel-2 (`BSI` alto / queda de `NDVI`).

    Rebaixa o voto antigo de cobertura lenhosa em `engine` e devolve dúvidas `mudanca_recente` (`status='ia'`) com
    geometria `INSET` para avaliação imediata na Prancha Visual 2026 do Claude Haiku.
    """
    from app.services.area_check import _rasterize_geojson_to_grid, _rects

    if not temporal_data or not temporal_data.get("available"):
        return []
    fw, fh = width * factor, height * factor
    fstep = step / factor
    t_grids = _recent_temporal_grids_10m(temporal_data, left, top, fstep, fw, fh)
    if "ndvi_rec" not in t_grids and "vh_db" not in t_grids:
        return []

    ins = np.frombuffer(bytes(inside_10m), dtype=np.uint8) > 0
    if not np.any(ins):
        return []

    taken = np.zeros(fw * fh, dtype=bool)
    for item in existing_items:
        geom = item.get("geometry") or item.get("shape")
        if geom:
            m = np.frombuffer(_rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep), dtype=np.uint8) > 0
            taken |= m

    woody_mb = (3, 4, 5, 6, 9, 11, 12, 13, 49, 50)
    woody_groups = {
        aa.GROUP_INDEX["vegetacao"] + 1,
        aa.GROUP_INDEX["campo_nativo"] + 1,
        aa.GROUP_INDEX["silvicultura"] + 1,
    }
    grid_30 = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    yy_10, xx_10 = np.divmod(np.arange(fw * fh), fw)
    mb_10 = grid_30[np.minimum(height - 1, yy_10 // factor), np.minimum(width - 1, xx_10 // factor)]
    eng_arr = np.frombuffer(bytes(engine), dtype=np.uint8)
    eng_cls = eng_arr >> 4
    eng_sure = (eng_arr & 15) >= engine_conf

    was_woody = (eng_sure & np.isin(eng_cls, list(woody_groups))) | (
        np.isin(mb_10, woody_mb) & ~(eng_sure & ~np.isin(eng_cls, list(woody_groups)) & (eng_cls > 0))
    )

    vh_10 = t_grids["vh_db"].ravel() if "vh_db" in t_grids else None
    ndvi_rec = t_grids["ndvi_rec"].ravel() if "ndvi_rec" in t_grids else None
    bsi_rec = t_grids["bsi_rec"].ravel() if "bsi_rec" in t_grids else None
    max_drop = t_grids["max_drop"].ravel() if "max_drop" in t_grids else None
    ref_ndvi = float(t_grids.get("farm_ref_ndvi_rec") or 0.0)

    cleared = np.zeros(fw * fh, dtype=bool)
    if vh_10 is not None and bsi_rec is not None and ndvi_rec is not None:
        radar_flat = np.isfinite(vh_10) & (vh_10 <= -18.2)
        optical_open = (
            (np.isfinite(bsi_rec) & (bsi_rec >= 0.10))
            | (np.isfinite(ndvi_rec) & (ndvi_rec <= 0.34) & (ref_ndvi >= 0.52))
            | (max_drop is not None and (np.isfinite(max_drop) & (max_drop >= 0.38)))
        )
        cleared |= radar_flat & optical_open
    if bsi_rec is not None and ndvi_rec is not None:
        # Mesmo sem radar S1, solo arado/exposto forte quando a referência verde da fazenda está ativa (>= 0,55) indica conversão
        cleared |= np.isfinite(bsi_rec) & np.isfinite(ndvi_rec) & (bsi_rec >= 0.16) & (ndvi_rec <= 0.26) & (ref_ndvi >= 0.55)

    cand = ins & (~taken) & was_woody & cleared
    if not np.any(cand):
        return []

    row_weights = np.cos(np.radians(top - (np.arange(fh) + 0.5) * fstep))
    total_w = float(np.sum(row_weights[yy_10[ins]]))
    if total_w <= 0:
        return []

    min_px = max(int(round(min_ha / max(area_ha / max(int(np.sum(ins)), 1), 1e-4))), 25)
    patches: list[tuple[float, list[int]]] = []
    for comp in _connected_components_10m(cand.reshape(fh, fw), min_px):
        idxs = np.array(comp, dtype=np.int64)
        ha = area_ha * float(np.sum(row_weights[idxs // fw])) / total_w
        if ha >= min_ha:
            patches.append((ha, comp))
    if not patches:
        return []

    patches.sort(key=lambda it: -it[0])
    new_doubts: list[dict[str, Any]] = []
    for idx, (ha, comp) in enumerate(patches[:max_items], start=1):
        # Rebaixa confiança antiga de mata/silvicultura no motor 10 m para não sugerir mata onde já abriu
        for px in comp:
            if (engine[px] >> 4) in woody_groups and (engine[px] & 15) >= engine_conf:
                engine[px] = (engine[px] & 0xF0) + 5

        cells_xy = [(i % fw, i // fw) for i in comp]
        boxes = _rects(cells_xy)
        if not boxes:
            continue
        poly_in, poly_out = [], []
        for x0, y0, x1, y1 in boxes:
            iw, ie = round(left + (x0 + inset) * fstep, 7), round(left + (x1 - inset) * fstep, 7)
            inn, iss = round(top - (y0 + inset) * fstep, 7), round(top - (y1 - inset) * fstep, 7)
            poly_in.append([[[iw, inn], [ie, inn], [ie, iss], [iw, iss], [iw, inn]]])
            ow, oe = round(left + x0 * fstep, 7), round(left + x1 * fstep, 7)
            onn, oss = round(top - y0 * fstep, 7), round(top - y1 * fstep, 7)
            poly_out.append([[[ow, onn], [oe, onn], [oe, oss], [ow, oss], [ow, onn]]])

        x0, y0, x1, y1 = max(boxes, key=lambda b: (b[2] - b[0]) * (b[3] - b[1]))
        from_counts: dict[str, int] = {}
        for cx, cy in cells_xy:
            grp = aa._MB_TO_GROUP.get(int(grid_30[min(height - 1, cy // factor), min(width - 1, cx // factor)]))
            if grp is not None:
                k = aa.GROUPS[grp]["key"]
                from_counts[k] = from_counts.get(k, 0) + 1
        from_key = max(from_counts, key=from_counts.get) if from_counts else "vegetacao"
        bsi_med = float(np.nanmedian(bsi_rec[comp])) if bsi_rec is not None and np.any(np.isfinite(bsi_rec[comp])) else 0.0
        to_key = "lavoura" if bsi_med >= 0.14 else "pastagem"

        new_doubts.append({
            "id": f"pos26_{idx}",
            "from": from_key,
            "to": to_key,
            "kind": "mudanca_recente",
            "hectares": round(ha, 2),
            "score": 0.55,
            "reason": "Indício recente (2025/2026) de abertura ou colheita florestal detectado por radar Sentinel-1 e Sentinel-2.",
            "status": "ia",
            "center": [top - (y0 + y1) / 2 * fstep, left + (x0 + x1) / 2 * fstep],
            "geometry": {"type": "MultiPolygon", "coordinates": poly_in},
            "shape": {"type": "MultiPolygon", "coordinates": poly_out},
        })
    return new_doubts
