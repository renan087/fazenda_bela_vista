import json

import numpy as np
import pytest

from app.services import area_analysis as aa, area_motor8 as m, area_seasons as s
from sisgeo_worker import contract


def test_global_centers_do_not_move():
    d = s.STEP / 3
    x, y = m.axes(-44, -17, d, 120, 120)
    a, b = m.axes(-44 + d*9, -17 - d*12, d, 40, 50)
    assert np.array_equal(x[9:49], a)
    assert np.array_equal(y[12:62], b)


def test_cached_boundaries_and_transport(monkeypatch, tmp_path):
    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    for x, value in [(-512, 1), (-256, 2)]:
        s._path(x, 0, s.year()).write_bytes(bytes([value]) * s.SIDE**2)
    d = s.STEP
    z = s.pack((-257*d, -d, -255*d, 0))
    job = contract.JobInput("test", {"type": "Polygon"}, 8, seasons=z)
    payload = contract.parse_input(json.dumps(job.to_dict())).seasons
    token = s.incoming.set(payload)
    try:
        assert s.read(-257*d, 0, d, 2, 1).tolist() == [[1, 2]]
        with pytest.raises(aa.AreaAnalysisError):
            s.read(-256*d, 0, d, 2, 1)
        payload["digest"] = ""
        with pytest.raises(aa.AreaAnalysisError):
            s.read(-257*d, 0, d, 2, 1)
    finally:
        s.incoming.reset(token)


def test_no_detail_for_native_hd_or_missing_canopy(monkeypatch, tmp_path):
    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    for zoom, canopy in [(17, True), (15, False)]:
        f = m.Fields({"chm_avail": [canopy]}, zoom, 0, 0, s.STEP, 2, 2, 3, None, None, None)
        assert f.future is None
        assert f.meta["s2_cells"] == 0


def test_refinement_respects_mask_and_mass():
    from concurrent.futures import Future
    obj = object.__new__(m.Fields)
    obj.future = Future()
    obj.future.set_result({1: np.ones((256, 256), bool)})
    obj.x = obj.y = np.arange(9)
    obj.ids = np.ones(81, int)
    obj.period = np.tile([0, 1, 2], (3, 1))
    obj.meta = {"detail_tiles": 0}
    inside = np.ones((9, 9), bool)
    inside[0] = False
    aux = dict(field_context=np.ones((4, 9, 9)), chm_p95=np.zeros(81))
    p = np.zeros((81, 7))
    p[:, 2] = 1
    obj.refine(aux, p, inside, 10, inside, 3)
    assert np.allclose(p.sum(axis=1), 1)
    assert not p[:9, 3].any()
    assert p[9, 3] > p[12, 3] > .5
    assert p[15, 3] > p[9, 3]
