"""Fase 2 do Motor 6 do SiSGeo: Altura de Dossel 10 m (Meta/WRI CC BY 4.0, EPSG:3857 LZW),
separação Mata × Pasto Arborizado fora da Caatinga, resgate físico de Café/Pomar,
detecção de abertura pós-2024 (S1 VH + S2 BSI 2026) e manchas individuais em 10 m."""

from __future__ import annotations

import io
import struct

import httpx
import numpy as np
import pytest
from PIL import Image

from app.services import area_analysis as aa
from app.services import area_canopy as acp
from app.services import area_check
from app.services import area_model
from app.services import area_native_check as nc
from app.services import area_temporal_2026 as at
from tests.test_area_analysis import SQUARE


def _build_epsg3857_lzw_cog(arr_u8: np.ndarray, west: float, south: float, east: float, north: float, tile_sz: int = 32) -> bytes:
    """Gera um GeoTIFF tiled real em `EPSG:3857` com compressão LZW (`tag 259 = 5`) usando Pillow."""
    h, w = arr_u8.shape
    mx0, my0 = at.lonlat_to_web_mercator(np.array([west]), np.array([north]))
    mx1, my1 = at.lonlat_to_web_mercator(np.array([east]), np.array([south]))
    step_x = float((mx1[0] - mx0[0]) / w)
    step_y = float((my0[0] - my1[0]) / h)

    tiles_x = (w + tile_sz - 1) // tile_sz
    tiles_y = (h + tile_sz - 1) // tile_sz
    lzw_tiles: list[bytes] = []
    for ty in range(tiles_y):
        for tx in range(tiles_x):
            tile = np.full((tile_sz, tile_sz), 255, dtype=np.uint8)
            y0, x0 = ty * tile_sz, tx * tile_sz
            ya, xa = min(tile_sz, h - y0), min(tile_sz, w - x0)
            tile[:ya, :xa] = arr_u8[y0:y0 + ya, x0:x0 + xa]
            buf = io.BytesIO()
            Image.fromarray(tile).save(buf, format="TIFF", compression="tiff_lzw")
            tb = buf.getvalue()
            with Image.open(io.BytesIO(tb)) as im:
                s_offs = im.tag_v2[273]
                s_cnts = im.tag_v2[279]
                assert len(s_offs) == 1
                lzw_tiles.append(tb[s_offs[0]:s_offs[0] + s_cnts[0]])

    tags_spec: list[tuple[int, int, int, bytes]] = []
    extra = bytearray()
    extra_base = 320

    def add_tag(tag: int, kind: int, count: int, raw: bytes) -> None:
        if len(raw) <= 8:
            tags_spec.append((tag, kind, count, raw + b"\x00" * (8 - len(raw))))
        else:
            off = extra_base + len(extra)
            extra.extend(raw)
            tags_spec.append((tag, kind, count, struct.pack("<Q", off)))

    add_tag(256, 4, 1, struct.pack("<I", w))
    add_tag(257, 4, 1, struct.pack("<I", h))
    add_tag(258, 3, 1, struct.pack("<H", 8))
    add_tag(259, 3, 1, struct.pack("<H", 5))  # LZW
    add_tag(277, 3, 1, struct.pack("<H", 1))
    add_tag(317, 3, 1, struct.pack("<H", 1))
    add_tag(322, 4, 1, struct.pack("<I", tile_sz))
    add_tag(323, 4, 1, struct.pack("<I", tile_sz))
    add_tag(33550, 12, 3, struct.pack("<ddd", step_x, step_y, 0.0))
    add_tag(33922, 12, 6, struct.pack("<dddddd", 0.0, 0.0, 0.0, float(mx0[0]), float(my0[0]), 0.0))
    add_tag(34735, 3, 8, struct.pack("<8H", 1, 1, 0, 1, 3072, 0, 1, 3857))  # EPSG:3857

    n_tiles = len(lzw_tiles)
    counts_raw = struct.pack(f"<{n_tiles}Q", *(len(t) for t in lzw_tiles))
    tiles_start = extra_base + len(extra) + len(counts_raw) * 2
    cur = tiles_start
    offs = []
    for t in lzw_tiles:
        offs.append(cur)
        cur += len(t)
    add_tag(324, 16, n_tiles, struct.pack(f"<{n_tiles}Q", *offs))
    add_tag(325, 16, n_tiles, counts_raw)
    tags_spec.sort(key=lambda it: it[0])

    head = bytearray(struct.pack("<2sHHHQ", b"II", 43, 8, 0, 16))
    head.extend(struct.pack("<Q", len(tags_spec)))
    for tag, kind, cnt, val_b in tags_spec:
        head.extend(struct.pack("<HHQ", tag, kind, cnt))
        head.extend(val_b)
    head.extend(struct.pack("<Q", 0))
    head.extend(b"\x00" * (extra_base - len(head)))
    head.extend(extra)
    assert len(head) == tiles_start
    for t in lzw_tiles:
        head.extend(t)
    return bytes(head)


def test_quadkey_and_epsg3857_lzw_canopy_reader_decode_mean_and_p95_with_nodata():
    q_ba = acp.quadkey(-43.48, -13.88, 7)
    q_ms = acp.quadkey(-51.70, -20.78, 7)
    assert len(q_ba) == 7 and set(q_ba) <= {"0", "1", "2", "3"} and q_ba != q_ms

    west, south, east, north = -43.50, -13.90, -43.48, -13.88
    mean_src = np.full((64, 64), 8, dtype=np.uint8)
    mean_src[0:8, 0:8] = 255  # nodata
    p95_src = np.full((64, 64), 12, dtype=np.uint8)
    p95_src[0:8, 0:8] = 255

    mean_blob = _build_epsg3857_lzw_cog(mean_src, west - 0.005, south - 0.005, east + 0.005, north + 0.005)
    p95_blob = _build_epsg3857_lzw_cog(p95_src, west - 0.005, south - 0.005, east + 0.005, north + 0.005)

    class MockClient:
        def request(self, method: str, url: str, headers=None, **_kw):
            blob = mean_blob if "_10m_mean/" in url else p95_blob
            s, e = headers["Range"].removeprefix("bytes=").split("-")
            s_i, e_i = int(s), min(len(blob) - 1, int(e))
            return httpx.Response(206, content=blob[s_i:e_i + 1], request=httpx.Request(method, url))

        def close(self):
            pass

    fstep = (east - west) / 32
    res = acp.fetch_canopy_10m(west, north, fstep, 32, 32, client=MockClient())
    assert res["available"] is True and res["attribution"] == acp.CHM_ATTRIBUTION
    assert float(np.nanmedian(res["mean"])) == 8.0
    assert float(np.nanmedian(res["p95"])) == 12.0


def test_continuous_canopy_promotes_forest_in_any_biome_but_rejects_arborized_pasture():
    """Mata contínua vira vegetação em qualquer bioma, enquanto pasto arborizado (árvores isoladas em matriz 0 m) é rejeitado."""
    names = area_model.model_classes()
    w, h, f = 16, 8, 3
    fw, fh = w * f, h * f
    step = 0.00027
    left, top = -51.70, -20.78  # Três Lagoas - MS (Cerrado, fora da Caatinga!)

    grid = bytes([15] * (w * h))  # MapBiomas: tudo pastagem
    inside_10m = bytes([1] * (fw * fh))
    prob = np.zeros((fw * fh, len(names)), dtype=np.float32)
    # Metade esquerda e metade direita têm a MESMA probabilidade moderada de mata no AlphaEarth (0.36 < 0.50)
    prob[:, names.index("vegetacao")] = 0.36
    prob[:, names.index("pastagem")] = 0.64
    valid = np.ones(fw * fh, dtype=bool)
    reading = {"index": np.arange(fw * fh), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": valid}
    engine = area_model.engine_pixels(reading, fw, fh, area_check.V6_MIN_PROB)
    veg_code = aa.GROUP_INDEX["vegetacao"] + 1
    # Sem o dossel, como P(pastagem)=0,64 >= 0,50, o modelo sozinho deixaria tudo como pastagem!
    assert all((px >> 4) != veg_code for px in engine)

    # Metade esquerda (x < 24): mata/cerradão contínuo (mean=7 m, p95=10 m em 100% da mancha)
    # Metade direita (x >= 24): pasto arborizado com 15% de árvores isoladas (mean=8 m, p95=11 m) numa matriz de capim (0 m)
    chm_mean = np.zeros((fh, fw), dtype=np.float32)
    chm_p95 = np.full((fh, fw), 0.5, dtype=np.float32)
    chm_mean[:, :24] = 7.0
    chm_p95[:, :24] = 10.0
    rng = np.random.default_rng(3)
    isolated = rng.random((fh, fw - 24)) < 0.15
    chm_mean[:, 24:] = np.where(isolated, 8.0, 0.0)
    chm_p95[:, 24:] = np.where(isolated, 11.0, 0.5)

    canopy = {"available": True, "mean": chm_mean, "p95": chm_p95}
    info = acp.apply_physical_structure_rules(
        reading, engine, grid, inside_10m, w, h, f, left, top, step,
        canopy=canopy, temporal_data=None, engine_conf=area_check.ENGINE_CONF,
    )
    assert info["native_promoted_px"] > 0
    eng_2d = np.frombuffer(bytes(engine), dtype=np.uint8).reshape(fh, fw)
    veg_code = aa.GROUP_INDEX["vegetacao"] + 1
    # Metade esquerda virou mata segura; metade direita (pasto arborizado!) continuou sem falsa promoção a mata
    assert np.all((eng_2d[:, :24] >> 4 == veg_code) & ((eng_2d[:, :24] & 15) >= area_check.ENGINE_CONF))
    assert not np.any((eng_2d[:, 24:] >> 4 == veg_code) & ((eng_2d[:, 24:] & 15) >= area_check.ENGINE_CONF))


def test_canopy_and_phenology_rescue_perennial_coffee_orchard_below_075():
    """Café/pomar com P(lavoura_perene)=0,56 (< 0,75) é resgatado quando o dossel é arbustivo uniforme (1..6 m) e perene."""
    names = area_model.model_classes()
    w, h, f = 16, 8, 3
    fw, fh = w * f, h * f
    step = 0.00027
    left, top = -40.30, -19.00  # Vila Valério - ES

    grid = bytes([21] * (w * h))  # MapBiomas: Mosaico
    inside_10m = bytes([1] * (fw * fh))
    prob = np.zeros((fw * fh, len(names)), dtype=np.float32)
    prob[:, names.index("lavoura_perene")] = 0.52
    prob[:, names.index("pastagem")] = 0.48  # margem < 0.10 para não entrar pela regra de mosaico simples
    valid = np.ones(fw * fh, dtype=bool)
    reading = {"index": np.arange(fw * fh), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": valid}
    engine = area_model.engine_pixels(reading, fw, fh, area_check.V6_MIN_PROB)

    # Metade esquerda: talhão de café uniforme (mean=1.8 m, p95=2.8 m); metade direita: lavoura anual rasteira (0 m)
    chm_mean = np.zeros((fh, fw), dtype=np.float32)
    chm_p95 = np.zeros((fh, fw), dtype=np.float32)
    chm_mean[:, :24] = 1.8
    chm_p95[:, :24] = 2.8

    canopy = {"available": True, "mean": chm_mean, "p95": chm_p95}
    info = acp.apply_physical_structure_rules(
        reading, engine, grid, inside_10m, w, h, f, left, top, step,
        canopy=canopy, temporal_data=None, engine_conf=area_check.ENGINE_CONF,
    )
    assert info["perennial_promoted_px"] == 24 * fh
    eng_2d = np.frombuffer(bytes(engine), dtype=np.uint8).reshape(fh, fw)
    per_code = aa.GROUP_INDEX["lavoura_perene"] + 1
    assert np.all((eng_2d[:, :24] >> 4 == per_code) & ((eng_2d[:, :24] & 15) >= area_check.ENGINE_CONF))
    assert np.all((eng_2d[:, 24:] & 15) < area_check.ENGINE_CONF)


def test_post_2024_clearing_creates_ia_doubt_even_when_alphaearth_years_agreed(monkeypatch):
    """Área que era mata em 2024/2025 (`agree=True`), mas foi aberta em 2026 (`VH=-20,8 dB`, `BSI=0,25`), vira dúvida `pos26_1`."""
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)

    def worldcover_forest(west, south, east, north):
        step = 1 / 12000
        w, h = int((east - west) / step) + 2, int((north - south) / step) + 2
        return bytes([10]) * (w * h), w, h, west, north, step  # WorldCover 10 -> MapBiomas 3 (vegetação nativa)

    monkeypatch.setattr(aa, "_cached_read", lambda *a: a[-1](*a[:-1]))
    monkeypatch.setattr(aa, "_read_window", worldcover_forest)

    def classify_all_forest(inside, width, height, *_):
        names = area_model.model_classes()
        prob = np.zeros((width * height, len(names)), dtype=np.float32)
        prob[:, names.index("vegetacao")] = 0.90
        prob[:, names.index("pastagem")] = 0.10
        valid = np.ones(width * height, dtype=bool)
        return {"index": np.arange(width * height), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": valid}

    monkeypatch.setattr(area_model, "classify", classify_all_forest)

    # Simula evidência temporal 2026 mostrando metade oeste desmatada/arada recentemente (VH=-20,8 dB, BSI=0,25, NDVI=0,18)
    def fake_temporal(shape, **_kw):
        w0, s0, e0, n0 = aa.geometry_bounds(shape)
        gh = gw = 40
        vh = np.full((gh, gw), -13.5, dtype=np.float32)
        vh[:, :20] = -20.8
        ndvi_t1 = np.full((gh, gw), 0.78, dtype=np.float32)
        ndvi_t2 = np.full((gh, gw), 0.74, dtype=np.float32)
        ndvi_t2[:, :20] = 0.18
        bsi_t1 = np.full((gh, gw), -0.15, dtype=np.float32)
        bsi_t2 = np.full((gh, gw), -0.12, dtype=np.float32)
        bsi_t2[:, :20] = 0.25
        return {
            "available": True,
            "bounds": (w0, s0, e0, n0),
            "grid_shape": (gh, gw),
            "inside": np.ones((gh, gw), dtype=bool),
            "s2": {
                "available": True,
                "dates": ["2026-03-10", "2026-11-20"],
                "rgb": np.full((2, gh, gw, 3), 120, dtype=np.uint8),
                "ndvi": np.stack([ndvi_t1, ndvi_t2]),
                "evi2": np.stack([ndvi_t1 * 0.7, ndvi_t2 * 0.7]),
                "bsi": np.stack([bsi_t1, bsi_t2]),
                "farm_ref_ndvi": [0.80, 0.74],
                "farm_ref_evi2": [0.56, 0.52],
            },
            "s1": {
                "available": True,
                "dates": ["2026-11-15"],
                "vh_db": vh,
                "vv_db": vh + 7.0,
                "vh_vv": np.full((gh, gw), -7.0, dtype=np.float32),
                "farm_vh_med": -14.0,
            },
            "attribution": "Sentinel-2 · Sentinel-1",
            "elapsed_s": 0.1,
        }

    from app.services import area_vision

    monkeypatch.setattr(at, "fetch_temporal_evidence", fake_temporal)
    monkeypatch.setattr(area_vision, "analyze_cbers_vision", lambda *a, **k: {"status": "sem_cena", "available": False, "candidates": []})

    try:
        out = area_check.check_land_use(SQUARE, 6, False, ["sem_ia"])
        pos26 = [d for d in (out.get("doubts") or []) if str(d.get("id", "")).startswith("pos26_")]
        assert len(pos26) == 1
        assert pos26[0]["from"] == "vegetacao" and pos26[0]["to"] == "lavoura"
        assert pos26[0]["status"] == "ia" and pos26[0]["hectares"] >= 1.5
        assert pos26[0]["geometry"] != pos26[0]["shape"]
    finally:
        area_check.clear_consolidated_cache()


def test_narrow_10m_corridor_becomes_individual_suggestion_with_exact_confirmation_parity(monkeypatch):
    """Corredor estreito de mata ciliar ou café (~50 m de largura, >= 0,65 ha) descartado em 30 m vira sugestão individual `s10_1`."""
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)

    def cover_pasture(west, south, east, north):
        step = 1 / 12000
        w, h = int((east - west) / step) + 2, int((north - south) / step) + 2
        return bytes([30]) * (w * h), w, h, west, north, step

    monkeypatch.setattr(aa, "_cached_read", lambda *a: a[-1](*a[:-1]))
    monkeypatch.setattr(aa, "_read_window", cover_pasture)

    def classify_corridor(inside, width, height, *_):
        # Faixa estreita de 5 pixels de 10 m (~50 m de largura < 90 m exigidos por `cross` em 30 m!) atravessando a área
        names = ["pastagem"] * (width * height)
        for y in range(10, height - 10):
            for x in range(20, 25):
                names[y * width + x] = "vegetacao"
        valid = np.ones(width * height, dtype=bool)
        all_names = area_model.model_classes()
        prob = np.zeros((width * height, len(all_names)), dtype=np.float32)
        for i, nm in enumerate(names):
            prob[i, all_names.index(nm)] = 0.92
            prob[i, all_names.index("lavoura")] = 0.08
        return {"index": np.arange(width * height), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": valid}

    monkeypatch.setattr(area_model, "classify", classify_corridor)
    try:
        out = area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
        s10 = [s for s in out["suggestions"] if str(s["id"]).startswith("s10_")]
        assert len(s10) == 1 and s10[0]["to"] == "vegetacao" and s10[0]["hectares"] >= 0.65
        # Paridade matemática exata entre prévia `consolidated` e confirmação `/sisgeo/analisar`
        fixes = [{"geometry": s["geometry"], "to": s["to"], "reason": s["reason"]} for s in out["suggestions"]]
        done = aa.analyze_land_use(SQUARE, fixes)
        preview = {c["key"]: c["hectares"] for c in out["consolidated"]["classes"]}
        assert {c["key"]: c["hectares"] for c in done["classes"]} == pytest.approx(preview, abs=0.02)
    finally:
        area_check.clear_consolidated_cache()


def test_caatinga_flat_grass_patches_are_filtered_by_canopy_before_calling_haiku(monkeypatch):
    """Na Caatinga, manchas comprovadamente rasteiras no CHM (`p95 <= 1 m`, `mean <= 0,3 m`) não gastam chamadas Haiku."""
    w = h = 20
    f = 3
    step = 0.00027
    left, top = -43.50, -13.88
    names = area_model.model_classes()
    prob = np.zeros((w * f * h * f, len(names)), dtype=np.float32)
    prob[:, names.index("vegetacao")] = 0.18
    prob[:, names.index("pastagem")] = 0.82
    reading = {"index": np.arange(w * f * h * f), "prob": prob, "valid": np.ones(w * f * h * f, dtype=bool)}
    grid = bytes([15] * (w * h))
    inside = bytes([1] * (w * h))
    engine = bytearray([(aa.GROUP_INDEX["pastagem"] + 1) * 16 + 6] * (w * f * h * f))

    canopy_flat = {
        "available": True,
        "mean": np.zeros((h * f, w * f), dtype=np.float32),
        "p95": np.full((h * f, w * f), 0.2, dtype=np.float32),
    }
    calls = []
    info = nc.apply(
        reading, engine, grid, inside, w, h, f, left, top, step,
        "chave", "claude-haiku-5-5",
        imagery=lambda *_: (Image.new("RGB", (200, 200)), Image.new("RGB", (200, 200)), left, top, step),
        batch_asker=lambda png, cnt: calls.append(cnt) or [],
        canopy=canopy_flat,
    )
    assert info["manchas"] == 0 and info.get("descartadas_dossel", 0) >= 1 and calls == []
