"""Testes automatizados da visão computacional CBERS-4A WPM 2 m (Etapa 3 do SiSGeo)."""
from __future__ import annotations

import math
import struct
import zlib
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pytest

from app.services import area_analysis as aa
from app.services import area_check as ac
from app.services import area_vision as av


class _MockHttpClient:
    """Cliente HTTP leve de teste compatível com httpx.Client sem depender de httpx.Client.send."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler

    def request(self, method: str, url: str, headers: dict[str, str] | None = None, json: Any = None) -> httpx.Response:
        req = httpx.Request(method, url, headers=headers, json=json)
        resp = self._handler(req)
        resp._request = req
        return resp

    def close(self) -> None:
        return None


def _build_synthetic_bigtiff(rgb: np.ndarray, *, origin_ux: float = 640_000.0, origin_uy: float = 8_443_000.0,
                             step_m: float = 2.0, epsg: int = 32723, tile_sz: int = 64) -> bytes:
    """Constrói um arquivo BigTIFF COG válido em memória (magic=43, tiled, DEFLATE, predictor=2)."""
    h, w, samples = rgb.shape
    tiles_x = (w + tile_sz - 1) // tile_sz
    tiles_y = (h + tile_sz - 1) // tile_sz

    compressed_tiles: list[bytes] = []
    for ty in range(tiles_y):
        for tx in range(tiles_x):
            tile = np.zeros((tile_sz, tile_sz, samples), dtype=np.uint8)
            y0, x0 = ty * tile_sz, tx * tile_sz
            ya, xa = min(tile_sz, h - y0), min(tile_sz, w - x0)
            tile[:ya, :xa, :] = rgb[y0:y0 + ya, x0:x0 + xa, :]
            # Predictor=2 (diferença horizontal mod 256)
            diff = np.empty_like(tile)
            diff[:, 0, :] = tile[:, 0, :]
            diff[:, 1:, :] = (tile[:, 1:, :].astype(np.int16) - tile[:, :-1, :].astype(np.int16)) % 256
            compressed_tiles.append(zlib.compress(diff.tobytes(), level=6))

    # Layout do arquivo:
    # [0..16): cabeçalho BigTIFF
    # [16..16+8+N*20+8): IFD
    # em seguida: payloads extras (scale, tiepoints, geokeys, offsets, bytecounts) e dados dos tiles
    tags_spec: list[tuple[int, int, int, bytes]] = []
    extra_blobs = bytearray()

    # reserva espaço para IFD de 13 entradas: 16 + 8 + 13*20 + 8 = 292 -> alinhamos extras em 320
    extra_base = 320

    def add_tag(tag: int, kind: int, count: int, raw: bytes) -> None:
        if len(raw) <= 8:
            padded = raw + b"\x00" * (8 - len(raw))
            tags_spec.append((tag, kind, count, padded))
        else:
            off = extra_base + len(extra_blobs)
            extra_blobs.extend(raw)
            tags_spec.append((tag, kind, count, struct.pack("<Q", off)))

    add_tag(256, 4, 1, struct.pack("<I", w))                                  # ImageWidth
    add_tag(257, 4, 1, struct.pack("<I", h))                                  # ImageLength
    add_tag(258, 3, 3, struct.pack("<HHH", 8, 8, 8))                          # BitsPerSample
    add_tag(259, 3, 1, struct.pack("<H", 8))                                  # Compression = DEFLATE
    add_tag(277, 3, 1, struct.pack("<H", samples))                            # SamplesPerPixel
    add_tag(284, 3, 1, struct.pack("<H", 1))                                  # PlanarConfiguration = chunky
    add_tag(317, 3, 1, struct.pack("<H", 2))                                  # Predictor = 2
    add_tag(322, 4, 1, struct.pack("<I", tile_sz))                            # TileWidth
    add_tag(323, 4, 1, struct.pack("<I", tile_sz))                            # TileLength
    add_tag(33550, 12, 3, struct.pack("<ddd", step_m, step_m, 0.0))           # ModelPixelScaleTag
    add_tag(33922, 12, 6, struct.pack("<dddddd", 0.0, 0.0, 0.0, origin_ux, origin_uy, 0.0))  # ModelTiepointTag
    add_tag(34735, 3, 8, struct.pack("<8H", 1, 1, 0, 1, 3072, 0, 1, epsg))    # GeoKeyDirectoryTag

    n_tiles = len(compressed_tiles)
    # Placeholder para offsets (324) e counts (325): 15 tags no total
    counts_raw = struct.pack(f"<{n_tiles}Q", *(len(t) for t in compressed_tiles))
    # Calcula onde começarão os tiles após gravar offsets e counts
    offsets_pos = extra_base + len(extra_blobs)
    tiles_start = offsets_pos + len(counts_raw) * 2
    cur = tiles_start
    tile_offs = []
    for t in compressed_tiles:
        tile_offs.append(cur)
        cur += len(t)
    offsets_raw = struct.pack(f"<{n_tiles}Q", *tile_offs)
    add_tag(324, 16, n_tiles, offsets_raw)
    add_tag(325, 16, n_tiles, counts_raw)
    tags_spec.sort(key=lambda it: it[0])

    head = bytearray(struct.pack("<2sHHHQ", b"II", 43, 8, 0, 16))
    head.extend(struct.pack("<Q", len(tags_spec)))
    for tag, kind, cnt, val_bytes in tags_spec:
        head.extend(struct.pack("<HHQ", tag, kind, cnt))
        head.extend(val_bytes)
    head.extend(struct.pack("<Q", 0))
    assert len(head) <= extra_base
    head.extend(b"\x00" * (extra_base - len(head)))
    head.extend(extra_blobs)
    assert len(head) == tiles_start
    for t in compressed_tiles:
        head.extend(t)
    return bytes(head)


def test_utm_roundtrip_and_epsg_mapping():
    for zone, lon, lat in ((23, -43.702, -14.088), (22, -47.01, -18.95), (24, -39.92, -18.08)):
        ux, uy = av.lonlat_to_utm(lon, lat, zone, south=True)
        lon2, lat2 = av.utm_to_lonlat(ux, uy, zone, south=True)
        assert abs(lon - lon2) < 1e-6 and abs(lat - lat2) < 1e-6
    assert av.epsg_to_utm_zone(32723) == (23, True)
    assert av.epsg_to_utm_zone(31983) == (23, True)
    with pytest.raises(ValueError):
        av.epsg_to_utm_zone(4326)


def test_coalesce_byte_ranges_groups_adjacent_tiles_and_splits_large_gaps():
    items = [(0, 0, 0), (0, 1, 1), (0, 2, 2), (1, 0, 3)]
    offs = {0: 1000, 1: 50_000, 2: 500_000, 3: 520_000}
    cnts = {0: 40_000, 1: 30_000, 2: 15_000, 3: 25_000}
    groups = av.coalesce_byte_ranges(items, offs, cnts, max_gap=100_000, max_block=1_000_000)
    assert [[it[2] for it in g] for g in groups] == [[0, 1], [2, 3]]


def test_cog_reader_retries_429_coalesces_ranges_and_caches(tmp_path: Path):
    rng = np.random.default_rng(42)
    synth = rng.integers(40, 180, size=(128, 128, 3), dtype=np.uint8)
    origin_ux, origin_uy = 640_000.0, 8_443_000.0
    blob = _build_synthetic_bigtiff(synth, origin_ux=origin_ux, origin_uy=origin_uy, step_m=2.0, epsg=32723, tile_sz=64)

    calls = {"range": 0, "429_sent": False}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/search"):
            lon0, lat0 = av.utm_to_lonlat(origin_ux + 128, origin_uy - 128, 23, south=True)
            return httpx.Response(200, json={
                "features": [{
                    "id": "CBERS4A_TEST_SCENE",
                    "properties": {"datetime": "2026-10-19T13:00:00Z"},
                    "assets": {"tci": {"href": "https://fake.inpe.br/scene.tif"}},
                    "bbox": [lon0 - 0.01, lat0 - 0.01, lon0 + 0.01, lat0 + 0.01],
                }]
            })
        if not calls["429_sent"]:
            calls["429_sent"] = True
            return httpx.Response(429, headers={"Retry-After": "0"})
        calls["range"] += 1
        rng_hdr = request.headers.get("Range", "bytes=0-65535")
        start_s, end_s = rng_hdr.replace("bytes=", "").split("-")
        start, end = int(start_s), min(len(blob) - 1, int(end_s))
        return httpx.Response(206, content=blob[start:end + 1])

    client = _MockHttpClient(handler)
    w_lon, s_lat = av.utm_to_lonlat(origin_ux + 20, origin_uy - 230, 23, south=True)
    e_lon, n_lat = av.utm_to_lonlat(origin_ux + 230, origin_uy - 20, 23, south=True)

    arr1, geo1, stats1 = av._load_or_fetch_crop(
        client, "CBERS4A_TEST_SCENE", "https://fake.inpe.br/scene.tif",
        (w_lon, s_lat, e_lon, n_lat), cache_dir=tmp_path, use_r2=False, sleep_fn=lambda _: None
    )
    assert not stats1["cache_hit"] and stats1["bytes_downloaded"] > 0
    assert calls["429_sent"] and calls["range"] == 2  # 1 cabeçalho + 1 único bloco coalescido para os 4 tiles!
    assert geo1["range_groups"] == 1 and geo1["tiles_count"] == 4
    assert arr1.shape[2] == 3

    # Segunda leitura idêntica vem 100% do cache local sem novas requisições HTTP
    before = calls["range"]
    arr2, _geo2, stats2 = av._load_or_fetch_crop(
        client, "CBERS4A_TEST_SCENE", "https://fake.inpe.br/scene.tif",
        (w_lon, s_lat, e_lon, n_lat), cache_dir=tmp_path, use_r2=False, sleep_fn=lambda _: None
    )
    assert stats2["cache_hit"] and stats2["cache_tier"] == "local" and calls["range"] == before
    assert np.array_equal(arr1, arr2)


def test_cbers_r2_cache_isolates_dev_vs_prod_and_survives_r2_outage(tmp_path: Path, monkeypatch):
    from types import SimpleNamespace

    dev_cfg = SimpleNamespace(
        environment="development",
        sisgeo_cbers_r2_enabled=True,
        sisgeo_cbers_r2_bucket_name="sisgeo-dev",
        r2_bucket_name="fallback-bucket",
        sisgeo_cbers_r2_prefix="sisgeo/cbers-cache",
        sisgeo_cbers_r2_max_object_mb=40,
        r2_access_key_id="k",
        r2_secret_access_key="s",
        r2_endpoint_url="https://r2.example",
    )
    prod_cfg = SimpleNamespace(**{**dev_cfg.__dict__, "environment": "production", "sisgeo_cbers_r2_bucket_name": None})

    k_dev = av.r2_object_key("abcdef1234567890abcd", dev_cfg)
    k_prod = av.r2_object_key("abcdef1234567890abcd", prod_cfg)
    assert "/dev/" in k_dev and "/prod/" in k_prod and k_dev != k_prod
    assert av._r2_bucket_name(dev_cfg) == "sisgeo-dev"
    assert av._r2_bucket_name(prod_cfg) == "fallback-bucket"

    # Simula gravação no R2 e recuperação após perda do cache local (cenário de restart no Render)
    monkeypatch.setattr(av, "get_settings", lambda: prod_cfg)
    store: dict[str, bytes] = {}

    class FakeR2:
        def get_object(self, *, Bucket: str, Key: str):
            if Key not in store:
                err = RuntimeError("NoSuchKey")
                err.response = {"Error": {"Code": "NoSuchKey"}}
                raise err
            import io
            return {"Body": io.BytesIO(store[Key])}

        def put_object(self, *, Bucket: str, Key: str, Body: bytes, **_kw):
            assert Bucket == "fallback-bucket" and "/prod/" in Key
            store[Key] = Body

    rng = np.random.default_rng(11)
    synth = rng.integers(30, 190, size=(128, 128, 3), dtype=np.uint8)
    origin_ux, origin_uy = 640_000.0, 8_443_000.0
    blob = _build_synthetic_bigtiff(synth, origin_ux=origin_ux, origin_uy=origin_uy, step_m=2.0, epsg=32723, tile_sz=64)
    inpe_calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        inpe_calls["n"] += 1
        rng_hdr = request.headers.get("Range", "bytes=0-65535")
        start_s, end_s = rng_hdr.replace("bytes=", "").split("-")
        start, end = int(start_s), min(len(blob) - 1, int(end_s))
        return httpx.Response(206, content=blob[start:end + 1])

    client = _MockHttpClient(handler)
    w_lon, s_lat = av.utm_to_lonlat(origin_ux + 20, origin_uy - 230, 23, south=True)
    e_lon, n_lat = av.utm_to_lonlat(origin_ux + 230, origin_uy - 20, 23, south=True)
    fake_r2 = FakeR2()

    # 1ª leitura: baixa do INPE e grava no disco local + R2 (/prod/)
    arr1, _g1, st1 = av._load_or_fetch_crop(
        client, "CBERS_R2_TEST", "https://fake.inpe.br/s.tif", (w_lon, s_lat, e_lon, n_lat),
        cache_dir=tmp_path / "c1", r2_client=fake_r2, sleep_fn=lambda _: None
    )
    assert st1["cache_tier"] == "inpe_cog" and st1.get("r2_saved") is True and len(store) == 1
    inpe_after_first = inpe_calls["n"]

    # 2ª leitura com diretório local VAZIO (como após deploy/restart no Render): vem 100% do R2 sem chamar INPE!
    arr2, _g2, st2 = av._load_or_fetch_crop(
        client, "CBERS_R2_TEST", "https://fake.inpe.br/s.tif", (w_lon, s_lat, e_lon, n_lat),
        cache_dir=tmp_path / "c2_fresh", r2_client=fake_r2, sleep_fn=lambda _: None
    )
    assert st2["cache_hit"] is True and st2["cache_tier"] == "r2" and st2["r2_env"] == "prod"
    assert inpe_calls["n"] == inpe_after_first
    assert np.array_equal(arr1, arr2)

    # 3ª leitura com R2 fora do ar: degrada graciosamente para o INPE sem quebrar a análise
    class BrokenR2:
        def get_object(self, **_kw):
            raise TimeoutError("R2 fora do ar")

        def put_object(self, **_kw):
            raise TimeoutError("R2 fora do ar")

    arr3, _g3, st3 = av._load_or_fetch_crop(
        client, "CBERS_R2_TEST", "https://fake.inpe.br/s.tif", (w_lon, s_lat, e_lon, n_lat),
        cache_dir=tmp_path / "c3_fresh", r2_client=BrokenR2(), sleep_fn=lambda _: None
    )
    assert st3["cache_tier"] == "inpe_cog" and np.array_equal(arr1, arr3)


def test_radiometry_detects_nodata_clouds_and_shadows():
    img = np.full((100, 100, 3), 90, dtype=np.uint8)
    img[:20, :, :] = 0          # 20% nodata
    img[20:35, :, :] = 240      # 15% nuvem brilhante acromática
    img[35:45, :, :] = 5        # 10% sombra profunda
    rad = av.assess_radiometry(img)
    assert rad["nodata_pct"] == 20.0
    assert rad["cloud_pct"] == 15.0
    assert rad["shadow_pct"] == 10.0
    assert rad["usable_pct"] == 55.0


def test_row_descriptors_separate_orchard_rows_from_forest_and_arborized_pasture():
    rng = np.random.default_rng(7)
    h, w = 96, 96
    yy, xx = np.mgrid[0:h, 0:w]

    # 1) Pomar/café em linhas paralelas espaçadas a cada 8 m (4 px a 2 m)
    orchard = 0.5 + 0.28 * np.sin(2.0 * math.pi * (xx * 0.85 + yy * 0.52) / 4.0) + rng.normal(0, 0.04, (h, w))
    orchard = np.clip(orchard, 0.0, 1.0)
    d_orc = av.compute_row_descriptors(orchard, step_m=2.0)

    # 2) Mata nativa isotrópica (textura rugosa sem periodicidade harmônica de linhas)
    forest = np.clip(0.45 + rng.normal(0, 0.16, (h, w)), 0.0, 1.0)
    d_for = av.compute_row_descriptors(forest, step_m=2.0)

    # 3) Pastagem arborizada (fundo suave + árvores isoladas em posições aleatórias)
    pasture = np.clip(0.55 + rng.normal(0, 0.03, (h, w)), 0.0, 1.0)
    for _ in range(35):
        cy, cx = int(rng.integers(4, h - 4)), int(rng.integers(4, w - 4))
        pasture[cy - 2:cy + 2, cx - 2:cx + 2] = 0.18
    d_pas = av.compute_row_descriptors(pasture, step_m=2.0)

    lvl_orc, _ = av._classify_patch_score(d_orc, 176.0)
    lvl_for, _ = av._classify_patch_score(d_for, 176.0)
    lvl_pas, _ = av._classify_patch_score(d_pas, 176.0)

    assert lvl_orc == 2 and 7.0 <= d_orc["dominant_period_m"] <= 9.0
    assert lvl_for == 0 and lvl_pas == 0
    assert d_orc["fft_log_z"] > d_for["fft_log_z"] + 2.0
    assert d_orc["fft_conc"] > d_pas["fft_conc"] * 3.0


def test_scan_vectorizes_orchard_polygon_and_rejects_seasonal_circular_pivot():
    rng = np.random.default_rng(12)
    h, w = 260, 420  # 520 m x 840 m (~43,6 ha)
    base = rng.integers(70, 130, size=(h, w, 3), dtype=np.uint8)
    yy, xx = np.mgrid[0:h, 0:w]

    # Metade esquerda (x: 30..180, y: 30..230 -> 300 m x 400 m = 12 ha): talhão retangular de pomar em linhas de 8 m
    stripes = (115 + 55 * np.sin(2.0 * math.pi * xx / 4.0)).astype(np.int16)
    for ch, gain in enumerate((0.8, 1.1, 0.7)):
        patch = np.clip(stripes[30:230, 30:180] * gain + rng.integers(-8, 9, size=(200, 150)), 15, 240).astype(np.uint8)
        base[30:230, 30:180, ch] = patch

    # Metade direita (centro x=310, y=130, raio=85 px = 170 m -> ~9 ha): pivô circular com sulcos de plantio anual
    circle = ((xx - 310) ** 2 + (yy - 130) ** 2) <= 85 ** 2
    for ch in range(3):
        vals = np.clip(stripes * 0.95 + rng.integers(-6, 7, size=(h, w)), 15, 240).astype(np.uint8)
        plane = base[:, :, ch]
        plane[circle] = vals[circle]

    origin_ux, origin_uy = 640_000.0, 8_443_000.0
    geo = {"origin_ux": origin_ux, "origin_uy": origin_uy, "step_x": 2.0, "step_y": 2.0, "zone": 23, "south": True, "epsg": 32723}
    w_lon, s_lat = av.utm_to_lonlat(origin_ux + 10, origin_uy - (h * 2 - 10), 23, south=True)
    e_lon, n_lat = av.utm_to_lonlat(origin_ux + (w * 2 - 10), origin_uy - 10, 23, south=True)
    perim = aa.normalize_geometry({
        "type": "Polygon",
        "coordinates": [[[w_lon, s_lat], [e_lon, s_lat], [e_lon, n_lat], [w_lon, n_lat], [w_lon, s_lat]]],
    })

    # Grade de evidência Sentinel-2: apenas o retângulo do pomar (e sua imediata vizinhança) é perene estável; o pivô à direita é anual (0)
    ew, eh = 84, 52
    e_step = max((e_lon - w_lon) / ew, (n_lat - s_lat) / eh) + 1e-7
    ev = bytearray(ew * eh)
    orc_w, orc_s = av.utm_to_lonlat(origin_ux + 30 * 2.0, origin_uy - 230 * 2.0, 23, south=True)
    orc_e, orc_n = av.utm_to_lonlat(origin_ux + 180 * 2.0, origin_uy - 30 * 2.0, 23, south=True)
    for ey in range(eh):
        for ex in range(ew):
            lon = w_lon + (ex + 0.5) * e_step
            lat = n_lat - (ey + 0.5) * e_step
            ev[ey * ew + ex] = (ac.EV_STABLE | ac.EV_HISTORY) if (orc_w <= lon <= orc_e and orc_s <= lat <= orc_n) else 0

    out = av.scan_cbers_perennial_candidates(base, geo, perim, evidence_grid=(bytes(ev), ew, eh, w_lon, n_lat, e_step))
    assert len(out["candidates"]) == 1
    cand = out["candidates"][0]
    assert 9.5 <= cand["hectares"] <= 14.0
    # hectares deve ser exatamente a área geodésica do polígono refinado enviado (não a grade bruta 8 m)
    assert cand["hectares"] == round(aa.geometry_area_ha(cand["geometry"]), 2)
    assert cand["stable_green_frac"] > 0.8
    assert cand["geometry"]["type"] in ("Polygon", "MultiPolygon")
    # O pivô circular sazonal da direita não foi aceito como lavoura perene!
    assert all(c["center"][1] < (w_lon + e_lon) / 2.0 for c in out["candidates"])


def test_analyze_cbers_vision_graceful_fallback_on_network_failure():
    def broken_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("STAC INPE fora do ar")

    client = _MockHttpClient(broken_handler)
    square = {"type": "Polygon", "coordinates": [[[-43.70, -14.09], [-43.69, -14.09], [-43.69, -14.08], [-43.70, -14.08], [-43.70, -14.09]]]}
    res = av.analyze_cbers_vision(square, client=client, sleep_fn=lambda _: None)
    assert res["status"] == "indisponivel" and res["available"] is False and res["candidates"] == []
    assert "CC-BY 4.0" in res["attribution"]


def test_refine_boundary_2m_snaps_to_bright_pivot_and_dark_pond_edges():
    """Refinamento 2 m deve podar invasões sobre solo brilhante/pivô e água escura sem corroer o talhão em fileiras."""
    rng = np.random.default_rng(99)
    h, w = 200, 200
    yy, xx = np.mgrid[0:h, 0:w]
    # Fundo de solo claro liso (ex.: pivô/estrada com brilho alto ~0.88)
    gray = np.clip(0.88 + rng.normal(0, 0.01, (h, w)), 0.0, 1.0).astype(np.float32)
    # Talhão real de pomar em linhas (x: 40..140, y: 40..160 -> 200 m x 240 m) com textura periódica forte
    rows = np.clip(0.45 + 0.22 * np.sin(2.0 * math.pi * xx / 4.0) + rng.normal(0, 0.02, (h, w)), 0.0, 1.0).astype(np.float32)
    gray[40:160, 40:140] = rows[40:160, 40:140]
    # Açude escuro no canto NE do talhão (x: 120..140, y: 40..60)
    gray[40:60, 120:140] = 0.06

    # Máscara bruta na grade 8 m (cell_px=4) propositalmente borrada: invade 12 px (24 m) à direita no pivô e recua 8 px à esquerda
    gh, gw = h // 4, w // 4
    coarse = np.zeros((gh, gw), dtype=bool)
    coarse[10:40, 12:38] = True  # x: 48..152 (invade 12 px no solo claro e perde 8 px na esquerda)

    inside = np.ones((h, w), dtype=np.uint8)
    ref_sub, rx0, ry0 = av.refine_boundary_2m(coarse, 4, gray, inside, step_m=2.0)
    refined = np.zeros((h, w), dtype=bool)
    refined[ry0:ry0 + ref_sub.shape[0], rx0:rx0 + ref_sub.shape[1]] = ref_sub

    truth = np.zeros((h, w), dtype=bool)
    truth[40:160, 40:140] = True
    truth[40:60, 120:140] = False

    coarse_2m = np.repeat(np.repeat(coarse, 4, axis=0), 4, axis=1)
    iou_before = float(np.sum(coarse_2m & truth)) / float(np.sum(coarse_2m | truth))
    iou_after = float(np.sum(refined & truth)) / float(np.sum(refined | truth))

    assert iou_after > iou_before + 0.05
    assert iou_after >= 0.90
    # Solo brilhante à direita (x >= 144) foi podado e açude escuro foi rejeitado
    assert np.mean(refined[50:150, 144:152]) < 0.15
    assert np.mean(refined[42:58, 122:138]) < 0.20

    # Simplificação Douglas-Peucker reduz drasticamente vértices mantendo a geometria válida
    dense_ring = [(i, 0) for i in range(0, 40)] + [(40, j) for j in range(0, 30)] + [(i, 30) for i in range(40, 0, -1)] + [(0, j) for j in range(30, 0, -1)]
    simp = av._douglas_peucker_closed(dense_ring, tol_px=1.25)
    assert len(simp) <= 8 and len(simp) >= 4


def test_cielab_stretch_preserves_hue_and_exg_highlights_green_over_red_soil():
    # Imagem dominada por solo vermelho (R > G > B) com uma faixa de copa verde no centro
    img = np.zeros((64, 64, 3), dtype=np.uint8)
    img[:, :, 0] = 150
    img[:, :, 1] = 85
    img[:, :, 2] = 60
    img[20:44, 20:44, 0] = 65
    img[20:44, 20:44, 1] = 130
    img[20:44, 20:44, 2] = 55

    st = av.stretch_rgb_cielab(img)
    # Solo vermelho deve continuar com R > G > B (sem distorcer matiz para verde!)
    assert int(st[5, 5, 0]) > int(st[5, 5, 1]) > int(st[5, 5, 2])
    # Copa verde deve continuar com G > R
    assert int(st[32, 32, 1]) > int(st[32, 32, 0])

    exg = av.compute_excess_green(st)
    assert float(exg[32, 32]) > float(exg[5, 5]) + 0.25
