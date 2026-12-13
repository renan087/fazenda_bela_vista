"""Testes unitários do módulo `area_temporal_2026.py` (Sentinel-2 AWS + Sentinel-1 Planetary Computer, 100% Python puro)."""
from __future__ import annotations

import httpx
import numpy as np

from app.services import area_analysis as aa
from app.services import area_temporal_2026 as at


SQUARE = {
    "type": "Polygon",
    "coordinates": [[[-43.46, -13.95], [-43.45, -13.95], [-43.45, -13.94], [-43.46, -13.94], [-43.46, -13.95]]],
}


def test_unpredict_tile_decodes_uint16_predictor2_and_float32_predictor3():
    # 1) uint16 com horizontal differencing (predictor=2, típico Sentinel-2 COG)
    orig_u16 = np.array([[100, 120, 115, 200], [50, 50, 75, 90]], dtype=np.uint16)
    diff_u16 = orig_u16.copy()
    diff_u16[:, 1:] = (orig_u16[:, 1:] - orig_u16[:, :-1]).astype(np.uint16)
    dec_u16 = at._unpredict_tile(diff_u16.tobytes(), 2, 4, 16, 1, 2)
    assert np.allclose(dec_u16, orig_u16.astype(np.float32))

    # 2) float32 com predictor=3 (TIFF Tech Note 3, usado pelo Sentinel-1 RTC da Planetary Computer!)
    orig_f32 = np.array([[0.015, 0.042, 0.125, 0.008], [0.021, 0.033, 0.075, 0.011]], dtype=np.float32)
    be_bytes = orig_f32.astype(">f4").view(np.uint8).reshape(2, 4, 4)  # (h, w, 4)
    planar = be_bytes.transpose(0, 2, 1).reshape(2, 16).copy()        # (h, 4*w) MSB -> LSB
    diff_b = planar.copy()
    diff_b[:, 1:] = (planar[:, 1:] - planar[:, :-1]).astype(np.uint8)
    dec_f32 = at._unpredict_tile(diff_b.tobytes(), 2, 4, 32, 3, 3)
    assert np.allclose(dec_f32, orig_f32, atol=1e-6)


def test_pick_spaced_monthly_features_prefers_lowest_cloud_and_keeps_latest():
    feats = [
        {"id": "jan_cloud", "properties": {"datetime": "2026-01-10T13:00:00Z", "eo:cloud_cover": 22.0}},
        {"id": "jan_clean", "properties": {"datetime": "2026-01-20T13:00:00Z", "eo:cloud_cover": 2.0}},
        {"id": "mar", "properties": {"datetime": "2026-03-11T13:00:00Z", "eo:cloud_cover": 1.0}},
        {"id": "jun", "properties": {"datetime": "2026-06-24T13:00:00Z", "eo:cloud_cover": 0.5}},
        {"id": "set", "properties": {"datetime": "2026-09-04T13:00:00Z", "eo:cloud_cover": 0.0}},
        {"id": "dez", "properties": {"datetime": "2026-12-06T13:00:00Z", "eo:cloud_cover": 0.4}},
    ]
    picked = at._pick_spaced_monthly_features(feats, max_dates=4)
    ids = [f["id"] for f in picked]
    assert len(ids) == 4
    assert "jan_clean" in ids and "jan_cloud" not in ids
    assert ids[-1] == "dez"


def test_summarize_polygon_temporal_computes_evi2_ndvi_bsi_and_radar():
    w, s, e, n = -43.465, -13.955, -43.445, -13.935
    gh, gw = 40, 40
    ndvi = np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (0.82, 0.35, 0.20, 0.18)], axis=0)
    evi2 = np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (0.55, 0.21, 0.12, 0.11)], axis=0)
    bsi = np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (-0.15, 0.18, 0.27, 0.31)], axis=0)
    rgb = np.full((4, gh, gw, 3), 120, dtype=np.uint8)
    temporal = {
        "available": True,
        "bounds": (w, s, e, n),
        "grid_shape": (gh, gw),
        "inside": np.ones((gh, gw), dtype=bool),
        "s2": {
            "available": True,
            "dates": ["2026-03-11", "2026-04-20", "2026-09-04", "2026-12-06"],
            "rgb": rgb,
            "ndvi": ndvi,
            "evi2": evi2,
            "bsi": bsi,
            "farm_ref_ndvi": [0.85, 0.65, 0.30, 0.75],
            "farm_ref_evi2": [0.58, 0.42, 0.18, 0.48],
        },
        "s1": {
            "available": True,
            "dates": ["2026-10-01", "2026-12-12"],
            "vh_db": np.full((gh, gw), -21.2, dtype=np.float32),
            "vv_db": np.full((gh, gw), -13.0, dtype=np.float32),
            "vh_vv": np.full((gh, gw), -8.2, dtype=np.float32),
            "farm_vh_med": -16.5,
        },
    }
    summary = at.summarize_polygon_temporal(temporal, SQUARE)
    assert summary is not None
    assert summary["ndvi_max"] == 0.82 and summary["ndvi_recente"] == 0.18
    assert summary["evi2_max"] == 0.55 and summary["bsi_recente"] == 0.31
    assert summary["maior_queda_ndvi"] == 0.47
    assert summary["vh_db"] == -21.2 and summary["farm_vh_med"] == -16.5


def test_fetch_temporal_evidence_degrades_gracefully_on_network_failure():
    class DownClient:
        def request(self, *_a, **_k):
            raise httpx.ConnectTimeout("fora do ar")

        def close(self):
            pass

    res = at.fetch_temporal_evidence(SQUARE, client=DownClient())
    assert res["available"] is False
    assert res["s2"]["available"] is False and res["s1"]["available"] is False


def test_sign_mpc_href_caches_sas_token_per_container():
    at.clear_sas_cache()
    calls: list[str] = []

    class FakeResp:
        status_code = 200

        def __init__(self, payload: dict):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    class FakeClient:
        def request(self, method: str, url: str, **_kwargs):
            calls.append(url)
            token = f"sv=2024&sig=tok{len(calls)}"
            # Extrai o href original da query
            from urllib.parse import parse_qs, urlsplit
            orig = parse_qs(urlsplit(url).query)["href"][0]
            return FakeResp({"href": f"{orig}?{token}"})

    client = FakeClient()
    u1 = "https://s1rtc.blob.core.windows.net/sentinel1-rtc/scene1/vh.tif"
    u2 = "https://s1rtc.blob.core.windows.net/sentinel1-rtc/scene1/vv.tif"
    u3 = "https://s1rtc.blob.core.windows.net/sentinel1-rtc/scene2/vh.tif"
    u_other = "https://s1rtc.blob.core.windows.net/outro-container/scene1/vh.tif"

    s1 = at._sign_mpc_href(client, u1)
    s2 = at._sign_mpc_href(client, u2)
    s3 = at._sign_mpc_href(client, u3)
    assert len(calls) == 1
    assert s1.endswith("?sv=2024&sig=tok1")
    assert s2 == f"{u2}?sv=2024&sig=tok1"
    assert s3 == f"{u3}?sv=2024&sig=tok1"

    # Outro container gera nova assinatura
    s_other = at._sign_mpc_href(client, u_other)
    assert len(calls) == 2
    assert s_other.endswith("?sv=2024&sig=tok2")

    # force_refresh renova o token do container
    s1_refreshed = at._sign_mpc_href(client, u1, force_refresh=True)
    assert len(calls) == 3
    assert s1_refreshed.endswith("?sv=2024&sig=tok3")

    at.clear_sas_cache()
    at._sign_mpc_href(client, u1)
    assert len(calls) == 4
    at.clear_sas_cache()


def test_fetch_s2_series_uses_cloud_lt_60_computes_msavi_ndre_and_handles_nan_without_warning(monkeypatch):
    import warnings

    stac_queries: list[dict] = []

    class FakeResp:
        status_code = 200

        def __init__(self, payload: dict):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    class FakeClient:
        def request(self, _method: str, _url: str, *, json=None, **_kwargs):
            if json is not None:
                stac_queries.append(json)
            return FakeResp({
                "features": [
                    {
                        "id": "s2_scene_1",
                        "properties": {"datetime": "2026-05-10T13:00:00Z", "eo:cloud_cover": 45.0},
                        "assets": {
                            "scl": {"href": "mock://scl"},
                            "red": {"href": "mock://red"},
                            "green": {"href": "mock://green"},
                            "blue": {"href": "mock://blue"},
                            "nir": {"href": "mock://nir"},
                            "swir16": {"href": "mock://swir16"},
                            "nir08": {"href": "mock://nir08"},
                            "rededge1": {"href": "mock://rededge1"},
                        },
                    }
                ]
            })

    band_values = {
        "mock://scl": 4.0,
        "mock://red": 1000.0,       # 0.10
        "mock://green": 1200.0,     # 0.12
        "mock://blue": 800.0,       # 0.08
        "mock://nir": 5000.0,       # 0.50
        "mock://swir16": 2000.0,    # 0.20
        "mock://nir08": 4800.0,     # 0.48
        "mock://rededge1": 1600.0,  # 0.16
    }

    class FakeCogReader:
        def __init__(self, _client, url: str, **_kwargs):
            self.url = url

        def sample_lonlat_grid(self, _w, _s, _e, _n, gw: int, gh: int) -> np.ndarray:
            arr = np.full((gh, gw), band_values[self.url], dtype=np.float32)
            # Introduz NaN em um pixel fora de borda para testar ausência de RuntimeWarning no cast uint8
            if self.url in ("mock://red", "mock://green", "mock://blue"):
                arr[0, 0] = np.nan
            return arr

    monkeypatch.setattr(at, "_GenericCogReader", FakeCogReader)

    inside = np.ones((16, 16), dtype=bool)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        res = at._fetch_s2_series(
            FakeClient(),
            (-43.46, -13.95, -43.45, -13.94),
            (-43.465, -13.955, -43.445, -13.935),
            16,
            16,
            inside,
            max_dates=2,
        )

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
    assert stac_queries and stac_queries[0]["query"] == {"eo:cloud_cover": {"lt": 60}}
    assert res["available"] is True
    assert "msavi" in res and "ndre" in res
    # NDRE esperado: (0.48 - 0.16) / (0.48 + 0.16) = 0.50
    assert np.isclose(float(np.nanmedian(res["ndre"][0])), 0.50, atol=1e-3)
    # MSAVI esperado para NIR=0.50, RED=0.10: 0.5 * (2.0 - sqrt(4.0 - 3.2)) ≈ 0.5528
    assert np.isclose(float(np.nanmedian(res["msavi"][0])), 0.5528, atol=1e-3)


def test_summarize_and_prompt_include_msavi_and_ndre():
    from app.services import area_vision_ai as avai

    w, s, e, n = -43.465, -13.955, -43.445, -13.935
    gh, gw = 20, 20
    temporal = {
        "available": True,
        "bounds": (w, s, e, n),
        "grid_shape": (gh, gw),
        "inside": np.ones((gh, gw), dtype=bool),
        "s2": {
            "available": True,
            "dates": ["2026-03-11", "2026-09-04"],
            "rgb": np.full((2, gh, gw, 3), 120, dtype=np.uint8),
            "ndvi": np.stack([np.full((gh, gw), 0.78, np.float32), np.full((gh, gw), 0.22, np.float32)]),
            "evi2": np.stack([np.full((gh, gw), 0.52, np.float32), np.full((gh, gw), 0.14, np.float32)]),
            "bsi": np.stack([np.full((gh, gw), -0.10, np.float32), np.full((gh, gw), 0.25, np.float32)]),
            "msavi": np.stack([np.full((gh, gw), 0.61, np.float32), np.full((gh, gw), 0.19, np.float32)]),
            "ndre": np.stack([np.full((gh, gw), 0.44, np.float32), np.full((gh, gw), 0.12, np.float32)]),
            "farm_ref_ndvi": [0.80, 0.35],
            "farm_ref_evi2": [0.55, 0.20],
        },
        "s1": {"available": False},
    }
    summary = at.summarize_polygon_temporal(temporal, SQUARE)
    assert summary is not None
    assert summary["msavi_curve"] == [0.61, 0.19]
    assert summary["ndre_curve"] == [0.44, 0.12]
    assert summary["ndre_max"] == 0.44 and summary["msavi_max"] == 0.61

    prompt = avai._build_user_prompt({"hectares": 12.5, "from": "pastagem", "to": "lavoura_perene"}, summary)
    assert '"msavi_curva": [0.61, 0.19]' in prompt
    assert '"ndre_curva": [0.44, 0.12]' in prompt
