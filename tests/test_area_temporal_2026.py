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
