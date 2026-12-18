"""Testes automatizados do Motor 7 (Esri Local + Dossel 10 m + ESA WorldCover 10 m + SLIC)."""
from __future__ import annotations

import io
import json
import math
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
from PIL import Image

from app.core.config import get_settings
from app.services import area_analysis as aa
from app.services import area_canopy
from app.services import area_check as ac
from app.services import area_esri_engine as v7
from app.services import sisgeo_executors
from tests.test_area_analysis import ADMIN, SQUARE, area_app  # noqa: F401


def _jpeg_tile(rgb: tuple[int, int, int]) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (256, 256), rgb).save(buf, format="JPEG", quality=85)
    return buf.getvalue()


def test_pick_zoom_adapts_to_property_size():
    # ~150 ha -> zoom 17
    assert v7.pick_zoom(-40.50, -18.90, -40.49, -18.89) == 17
    # ~1.500 ha -> zoom 16 fora do executor (MAX_TILES=144) e zoom 17 no executor
    assert v7.pick_zoom(-48.30, -18.60, -48.26, -18.56) == 16
    assert v7.pick_zoom(-48.30, -18.60, -48.26, -18.56, max_tiles=v7.EXECUTOR_MAX_TILES) == 17
    # ~4.000 ha compactos cabem em zoom 17 no executor
    assert v7.pick_zoom(-41.03, -9.56, -40.97, -9.50, max_tiles=v7.EXECUTOR_MAX_TILES) == 17
    # Área imensa -> recua até zoom 14
    assert v7.pick_zoom(-50.0, -20.0, -48.0, -18.0) == 14


def test_pick_v7_factor_caps_memory():
    # Até ~4.500 ha no Workflows -> 10 m cheio (fator 3)
    assert v7._pick_v7_factor(220, 220) == 3
    # Grade muito extensa -> 15 m (fator 2)
    assert v7._pick_v7_factor(320, 320) == 2
    # Grade extrema -> 30 m (fator 1)
    assert v7._pick_v7_factor(400, 400) == 1


def test_fetch_esri_mosaic_downloads_and_caches_tiles():
    v7.clear_tile_cache()
    calls = []
    blob = _jpeg_tile((45, 110, 42))

    class FakeResp:
        status_code = 200
        content = blob

    class FakeClient:
        def get(self, url: str):
            calls.append(url)
            return FakeResp()

    m1 = v7.fetch_esri_mosaic(-40.502, -18.902, -40.498, -18.898, margin_m=20.0, client=FakeClient())
    assert m1["zoom"] == 17
    assert m1["rgb"].ndim == 3 and m1["rgb"].shape[2] == 3
    assert m1["mpp"] > 0 and len(calls) == m1["tiles"]


def test_fetch_esri_mosaic_retries_then_refuses_incomplete(monkeypatch):
    """Uma parte que falha ganha nova rodada. Se continuar faltando, a análise é recusada, nunca preenchida de cinza."""
    from app.services import area_check as ac

    v7.clear_tile_cache()
    monkeypatch.setattr(v7.time, "sleep", lambda _s: None)
    blob = _jpeg_tile((45, 110, 42))
    calls: dict[str, int] = {}

    class Resp:
        def __init__(self, ok):
            self.status_code, self.content = (200, blob) if ok else (503, b"")

    def client(failures):
        class FakeClient:
            def get(self, url: str):
                calls[url] = calls.get(url, 0) + 1
                first = next(iter(calls))
                return Resp(url != first or calls[url] > failures)
        return FakeClient()

    # Falha nas três tentativas da primeira rodada e responde na segunda.
    ok = v7.fetch_esri_mosaic(-40.502, -18.902, -40.498, -18.898, margin_m=20.0, client=client(3))
    assert ok["retried_tiles"] == 1 and ok["missing_tiles"] == 0
    calls.clear()
    with pytest.raises(ac._EngineComputeError):
        v7.fetch_esri_mosaic(-40.502, -18.902, -40.498, -18.898, margin_m=20.0, client=client(99))


def test_extract_features_and_slic_detect_rows_and_forest_vs_pasture():
    # Cria mosaico sintético 256x256 (1,5 m/px): metade esquerda pasto liso, metade direita fileiras de café
    h, w = 256, 256
    rgb = np.zeros((h, w, 3), dtype=np.uint8)
    rgb[:, :128] = (145, 165, 95)  # pasto uniforme
    # Metade direita: fileiras verdes alternadas com solo a cada 4 pixels (~6 m)
    for x in range(128, w):
        if (x % 4) < 2:
            rgb[:, x] = (35, 95, 35)
        else:
            rgb[:, x] = (140, 110, 75)

    west, south, east, north = -40.504, -18.904, -40.496, -18.896
    mx0, my0 = v7.at.lonlat_to_web_mercator(np.array([west]), np.array([north]))
    mx1, my1 = v7.at.lonlat_to_web_mercator(np.array([east]), np.array([south]))
    mosaic = {
        "rgb": rgb, "zoom": 17, "tiles": 1,
        "mx0": float(mx0[0]), "my0": float(my0[0]),
        "mx1": float(mx1[0]), "my1": float(my1[0]),
        "mpp": 1.5, "elapsed_s": 0.05,
    }
    fw, fh = 24, 24
    fstep = (east - west) / fw
    # Dossel 10 m: bloco contínuo 6x6 no canto superior esquerdo + 1 árvore isolada em (18, 4)
    cm = np.zeros((fh, fw), dtype=np.float32)
    cp = np.zeros((fh, fw), dtype=np.float32)
    cm[2:8, 2:8] = 11.0
    cp[2:8, 2:8] = 14.0
    cm[18, 4] = 8.0
    cp[18, 4] = 10.0
    canopy = {"available": True, "mean": cm, "p95": cp}
    wc = np.full((fh, fw), 30, dtype=np.uint8)
    wc[2:8, 2:8] = 10

    feats_no_wc, aux = v7.extract_esri_features_10m(mosaic, west, north, fstep, fw, fh, canopy=canopy, worldcover=None)
    assert feats_no_wc.shape == (fw * fh, 35)

    feats_wc, aux_wc = v7.extract_esri_features_10m(mosaic, west, north, fstep, fw, fh, canopy=canopy, worldcover=wc)
    assert feats_wc.shape == (fw * fh, 51)
    assert bool(aux_wc["wc_avail"][0]) is True

    # Abertura morfológica 3x3 preserva o bloco contínuo de mata e elimina a árvore isolada
    cont = aux_wc["cont_woody"].reshape(fh, fw)
    assert cont[4, 4] == 1.0
    assert cont[18, 4] == 0.0

    # Fileiras à direita geram coerência direcional muito maior que o pasto liso à esquerda
    coh_exg = aux_wc["coh_exg_21"].reshape(fh, fw)
    assert float(coh_exg[12, 16:22].mean()) > float(coh_exg[12, 2:8].mean()) + 0.25

    periodic = aux_wc["row_periodicity"].reshape(fh, fw)
    assert periodic[12, 18] > 0.02
    assert periodic[12, 4] < 1e-6

    # SLIC vetorizado devolve 1 rótulo por pixel sem NaN e com múltiplos superpixels
    labels = v7.segment_superpixels_slic(aux_wc, fh, fw, step_px=6, iterations=3)
    assert labels.shape == (fw * fh,)
    assert int(labels.max()) >= 4


def test_faixas_preservam_textura_nas_emendas():
    rgb = np.random.default_rng(11).integers(0, 256, (410, 84, 3), dtype=np.uint8)
    cy = np.array([0, 185, 191, 192, 196, 384, 409])
    cx = np.arange(0, rgb.shape[1], 4)
    esperado = [plane[np.ix_(cy, cx)] for plane in v7.compute_hi_feature_maps(rgb, 1.2)]
    for faixa, inteiro in zip(v7._native_features(rgb, 1.2, cy, cx), esperado, strict=True):
        np.testing.assert_allclose(faixa, inteiro, atol=1e-5)


def test_motor7_consulta_so_mapbiomas_em_cache(monkeypatch):
    bounds = (-40.51, -18.91, -40.50, -18.90)
    grade = (bytes([15]), 1, 1, bounds[0], bounds[3], 0.01, 2024, "10")
    monkeypatch.setattr(aa, "_ee_credentials", lambda: pytest.fail("consultou credenciais do GEE"))
    monkeypatch.setattr(aa, "_READ_CACHE", {(*bounds, aa._read_mapbiomas): grade})
    assert ac._v6_base(bounds, cached_mapbiomas_only=True)["grid"] == grade[0]
    aa._READ_CACHE.clear()
    monkeypatch.setattr(aa, "_read_window", lambda *args: (bytes([40]), 1, 1, bounds[0], bounds[3], 0.01))
    assert ac._v6_base(bounds, cached_mapbiomas_only=True)["key"] == "worldcover"


def test_national_esri_model_loads_and_outputs_calibrated_probs():
    model = v7._load_national_esri_model()
    assert model is not None
    x = np.zeros((16, len(model["mu"])), dtype=np.float32)
    p = v7.predict_national_esri(x)
    assert p is not None and p.shape == (16, len(v7.V7_CLASSES))
    assert np.all(np.isfinite(p))
    assert np.allclose(p.sum(axis=1), 1.0, atol=1e-4)


def test_anti_water_and_pasture_to_crop_guards():
    # Grade 4x4 (30 m) -> 12x12 (10 m) toda marcada como pastagem (15) no MapBiomas
    w, h, factor = 4, 4, 3
    n = (w * factor) * (h * factor)
    grid = bytes([15] * (w * h))

    # Cenário: lavoura anual com probabilidade 0,62 sem WorldCover 40 deve ficar barrada (< 0,72)
    probs = np.full((n, len(v7.V7_CLASSES)), 0.05, dtype=np.float32)
    probs[:, v7._V7_INDEX["lavoura"]] = 0.62
    probs[:, v7._V7_INDEX["pastagem"]] = 0.08
    probs /= probs.sum(axis=1, keepdims=True)
    eng_guarded = v7.probabilities_to_engine_bytes(probs, grid, w, h, factor, wc_crop=np.zeros(n, dtype=bool))
    assert all((b & 0x0F) < v7.ENGINE_CONF for b in eng_guarded)

    # Com WorldCover confirmando lavoura (40), 0,62 passa com segurança
    eng_confirmed = v7.probabilities_to_engine_bytes(probs, grid, w, h, factor, wc_crop=np.ones(n, dtype=bool))
    assert all((b & 0x0F) >= v7.ENGINE_CONF for b in eng_confirmed)


def test_check_land_use_v7_end_to_end_and_confirm_parity(monkeypatch):
    """End-to-end do Motor 7 com mocks offline: gera sugestões limpas e fecha exatamente ao confirmar."""
    shape = aa.describe_perimeter(SQUARE, source="")["geometry"]
    west, south, east, north = aa.geometry_bounds(shape)
    step = aa.MAPBIOMAS_STEP
    col0, row0 = math.floor(west / step), math.floor(-north / step)
    width, height = math.ceil(east / step) - col0, math.ceil(-south / step) - row0
    left, top = col0 * step, -row0 * step

    # Metade norte pastagem (15), metade sul floresta (3) no MapBiomas
    grid = bytearray(width * height)
    for y in range(height):
        for x in range(width):
            grid[y * width + x] = 15 if y < height // 2 else 3

    fake_base = {
        "grid": bytes(grid), "width": width, "height": height,
        "left": left, "top": top, "step": step,
        "year": 2024, "collection": "10", "key": "mapbiomas",
        "name": "o MapBiomas 2024 (Coleção 10)", "source": "MapBiomas 2024",
    }
    monkeypatch.setattr(ac, "_v6_base", lambda bounds, *, cached_mapbiomas_only: fake_base)
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "test@local"})
    monkeypatch.setattr(aa, "_read_mapbiomas", lambda *a: (bytearray(grid), width, height, left, top, step, 2024, "10"))
    aa._READ_CACHE.clear()

    # Mosaico Esri sintético: metade norte verde-escuro rugoso (mata!) + metade sul mata densa
    rng = np.random.default_rng(1)
    rgb = np.clip(rng.normal(loc=[35, 68, 32], scale=18, size=(128, 128, 3)), 0, 255).astype(np.uint8)
    mx0, my0 = v7.at.lonlat_to_web_mercator(np.array([west]), np.array([north]))
    mx1, my1 = v7.at.lonlat_to_web_mercator(np.array([east]), np.array([south]))
    fake_mosaic = {
        "rgb": rgb, "zoom": 17, "tiles": 2,
        "mx0": float(mx0[0]), "my0": float(my0[0]),
        "mx1": float(mx1[0]), "my1": float(my1[0]),
        "mpp": 1.5, "elapsed_s": 0.12,
    }
    monkeypatch.setattr(v7, "fetch_esri_mosaic", lambda *a, **kw: fake_mosaic)
    # Dossel alto (12 m) na fazenda inteira -> deve sugerir trocar a metade norte (pasto no MB) para vegetação!
    monkeypatch.setattr(
        area_canopy, "fetch_canopy_10m",
        lambda _l, _t, _s, fw, fh: {"available": True, "mean": np.full((fh, fw), 12.0, np.float32), "p95": np.full((fh, fw), 15.0, np.float32)},
    )
    monkeypatch.setattr(
        v7, "fetch_worldcover_10m",
        lambda _w, _s, _e, _n, _l, _t, _st, fw, fh: np.full((fh, fw), 10, dtype=np.uint8),
    )

    out = ac.check_land_use(SQUARE, version=7)
    assert out["engine_version"] == 7
    assert out["eecu_s"] == 0.0
    assert "esri_world_imagery" in out["engine"]["fontes"]
    assert "dossel_10m" in out["engine"]["fontes"]
    assert "esa_worldcover_10m" in out["engine"]["fontes"]
    assert out["engine"]["classifier"] == "motor_esri_local_slic"

    # Paridade de confirmação: aceitar todas as sugestões fecha exatamente (abs=0.02 ha) com consolidated!
    corrs = [
        {"geometry": s["geometry"], "to": s["to"], "reason": s["reason"]}
        for s in out["suggestions"]
    ]
    assert len(corrs) >= 1
    confirmed = aa.analyze_land_use(SQUARE, corrections=corrs)
    cons_ha = {c["key"]: c["hectares"] for c in out["consolidated"]["classes"]}
    conf_ha = {c["key"]: c["hectares"] for c in confirmed["classes"]}
    for key in set(cons_ha) | set(conf_ha):
        assert cons_ha.get(key, 0.0) == pytest.approx(conf_ha.get(key, 0.0), abs=0.02)


def test_engine_7_enqueues_in_render_workflows_and_protects_web_ram(area_app, monkeypatch):  # noqa: F811
    """Motor 7 entra na fila do Render Workflows (status 202) quando o executor está ligado, preservando a RAM do Web."""
    from app.services import sisgeo_jobs
    from sisgeo_worker import contract, runner

    seen = []
    fake_exec = object()
    monkeypatch.setattr(ac, "check_land_use", lambda g, version=1, *a: seen.append(version) or {"engine": {}, "engine_version": version})
    monkeypatch.setattr(sisgeo_executors, "get_executor", lambda: fake_exec)  # fila ligada!
    monkeypatch.setattr(sisgeo_jobs, "get_executor", lambda: fake_exec)

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    form = {"csrf_token": csrf, "geometry": json.dumps(SQUARE)}

    # Admin pedindo ?motor=7 com fila ativa -> enfileira no Render Workflows (202) sem rodar no Web!
    r_admin = area_app.post("/sisgeo/conferir", data={**form, "motor": "7"})
    assert r_admin.status_code == 202 and r_admin.json()["data"]["status"] == "na_fila"
    assert seen == []

    # Sem fila no Web, usuário não-admin com SISGEO_DEFAULT_ENGINE=7 cai com segurança para motor 4 (protege RAM do Web)
    monkeypatch.setattr(sisgeo_executors, "get_executor", lambda: None)
    monkeypatch.setattr(sisgeo_jobs, "get_executor", lambda: None)
    made = area_app.post(
        "/sisgeo/acessos/criar",
        data={"csrf_token": csrf, "name": "Produtor V7", "email": "produtor_v7@exemplo.com"},
    ).json()
    csrf_u = area_app.post("/test-session", params={"email": made["login"]}).json()["csrf_token"]
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "7")
    r_user = area_app.post("/sisgeo/conferir", data={"csrf_token": csrf_u, "geometry": json.dumps(SQUARE)})
    assert r_user.status_code == 200
    assert seen == [4]

    # No executor (sisgeo_worker.runner), engine=7 é aceito e executado pelo contrato
    job_in = contract.JobInput("tarefa-v7", SQUARE, 7).to_dict()
    out = runner.run(job_in)
    assert out["status"] == "ok" and out["data"]["engine_version"] == 7
    assert seen == [4, 7]


def test_area_esri_engine_does_not_import_web_or_db():
    """Garante isolamento limpo do Motor 7 (compatível com o contrato do worker)."""
    root = str(Path(__file__).resolve().parents[1])
    code = (
        "import sys; import app.services.area_esri_engine; "
        "bad = [m for m in ('fastapi', 'sqlalchemy', 'app.db', 'app.models', 'app.main', 'boto3', 'openai') if m in sys.modules]; "
        "assert not bad, bad"
    )
    res = subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_orchard_grid_preserves_interior_across_scales_and_crops():
    from app.services.area_esri_engine import _orchard_grid

    for step in (10, 15, 30):
        y, x = np.mgrid[-600:601:step, -600:601:step]
        patch = (abs(x) < 180) & (abs(y) < 180)
        # Borda isolada e sulcos paralelos não formam grade de copas.
        signal = patch | (x == 300) | (x < -300)
        planes = {
            "row_periodicity": signal * 0.035,
            "std_9": signal * 0.07,
            "coh_21": np.where(x < -300, 0.85, 0.25),
            "exg": signal * 0.12,
        }

        def detect(section):
            shape = x[section].shape
            return _orchard_grid({k: v[section].ravel() for k, v in planes.items()}, shape, step).reshape(shape)

        full = detect(np.s_[:, :])
        assert full[(abs(x) < 90) & (abs(y) < 90)].all()
        assert not full[abs(x) >= 300].any()
        crop = np.s_[4:-4, 4:-4]
        np.testing.assert_array_equal(full[crop], detect(crop))
