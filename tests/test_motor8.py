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


def test_crops_same_pixels_across_boundary(tmp_path, monkeypatch):
    from app.services import area_crop_grid as grid
    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    for x, code in [(-grid.SIDE, 1), (0, 2)]:
        grid.path(x, 0).write_bytes(bytes([code]) * (grid.SIDE * 3)**2)
    larger = grid.cached(-2, 0, 4, 3)
    small = grid.cached(-1, 1, 2, 1)
    assert np.array_equal(larger[3:6, 3:9], small)
    assert small[0].tolist() == [1, 1, 1, 2, 2, 2]
    token = s.incoming.set({"crops": grid.pack(-1, 1, 2, 1)})
    try:
        assert np.array_equal(grid.read(-s.STEP, -s.STEP, s.STEP, 2, 1, 3), small)
        s.incoming.get()["crops"][0] = "corrompido"
        with pytest.raises(aa.AreaAnalysisError):
            grid.read(-s.STEP, -s.STEP, s.STEP, 2, 1, 3)
    finally:
        s.incoming.reset(token)


def test_crops_keep_non_agricultural_and_outside():
    from app.services import area_crop_grid as grid
    p = np.eye(4)[[0, 1, 2, 3, 2, 1]]
    old = p.copy()
    n = grid.reconcile(np.array([2, 2, 1, 1, 0, 2]), p, np.arange(6) < 5, 1, 2)
    assert n == 2
    assert p.argmax(axis=1).tolist() == [0, 2, 1, 3, 2, 1]
    assert np.array_equal(p.sum(axis=1), old.sum(axis=1))


def test_crop_grid_reads_halo_before_clipping(tmp_path, monkeypatch):
    import base64
    import io

    from PIL import Image
    from app.services import area_crop_grid as grid

    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    side = (grid.SIDE + 2 * grid.PAD) * grid.K
    offset = grid.PAD * grid.K
    im = Image.new("P", (side, side), aa.GROUP_INDEX["lavoura"] + 1)
    im.putpixel((offset - 1, offset + 10), aa.GROUP_INDEX["pastagem"] + 1)
    buf = io.BytesIO()
    im.putpalette(bytes(range(256)) * 3)
    im.save(buf, format="PNG")
    origin = grid.PAD * s.STEP
    meta = dict(esri_zoom=17, base="worldcover", fontes=["esri_world_imagery", "dossel_10m", "esa_worldcover_10m"])
    result = dict(engine=meta, consolidated=dict(overlay_bounds=[[0, -origin], [origin, 0]],
                  overlay="data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()))
    grid.store(0, 0, result)
    core = grid.cached(0, 0, 5, 5)
    assert core[10, 0] == 0 and core[10, 2] == 1 and core[0, 0] == 1
    meta["esri_missing_tiles"] = 1
    with pytest.raises(ValueError):
        grid.store(0, 0, result)


def test_cache_survives_new_year(monkeypatch, tmp_path):
    """Em 1º de janeiro a safra nova ainda não existe: a anterior continua sendo lida e enviada."""
    from app.services import area_crop_grid as grid
    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    prepared = s.year()
    s._path(0, 0, prepared).write_bytes(bytes([2]) * s.SIDE**2)
    grid.path(0, 0, prepared).write_bytes(bytes([1]) * (grid.SIDE * 3)**2)
    monkeypatch.setattr(s, "year", lambda: prepared + 1)
    d = s.STEP
    values, season, origin = s.read_period(0, 0, d, 2, 2)
    assert (season, origin, values.tolist()) == (prepared, "disco", [[2, 2], [2, 2]])
    assert grid.read(0, 0, d, 2, 2, 3, season).all()
    payload = s.pack((0, -2*d, 2*d, 0))
    assert payload["key"].endswith(f":{prepared}") and "crops" in payload
    token = s.incoming.set(payload)
    try:
        # O executor pode já ter virado o ano, ou ainda não: o pacote diz de que safra é.
        assert s.read_period(0, 0, d, 2, 2)[1:] == (prepared, "tarefa")
        monkeypatch.setattr(s, "year", lambda: prepared)
        assert s.read_period(0, 0, d, 2, 2)[1:] == (prepared, "tarefa")
        monkeypatch.setattr(s, "year", lambda: prepared + 2)
        with pytest.raises(aa.AreaAnalysisError):
            s.read_period(0, 0, d, 2, 2)
    finally:
        s.incoming.reset(token)
    # Com a safra nova preparada, ela passa na frente.
    monkeypatch.setattr(s, "year", lambda: prepared + 1)
    s._path(0, 0, prepared + 1).write_bytes(bytes([1]) * s.SIDE**2)
    assert s.read_period(0, 0, d, 1, 1)[1] == prepared + 1


def test_sources_are_recorded(monkeypatch, tmp_path):
    from app.services import area_crop_grid as grid
    monkeypatch.setenv("SISGEO_SEASONS_DIR", str(tmp_path))
    args = ({"chm_avail": [True]}, 17, 0, 0, s.STEP, 2, 2, 3, None, None, None)
    empty = m.Fields(*args).meta
    assert (empty["s2_source"], empty["crop_source"]) == ("ausente", "ausente")
    s._path(0, 0, s.year()).write_bytes(bytes([1]) * s.SIDE**2)
    grid.path(0, 0).write_bytes(bytes([2]) * (grid.SIDE * 3)**2)
    disk = m.Fields(*args).meta
    assert (disk["s2_source"], disk["crop_source"], disk["s2_year"]) == ("disco", "disco", s.year())
    token = s.incoming.set(s.pack((0, -2*s.STEP, 2*s.STEP, 0)))
    try:
        sent = m.Fields(*args).meta
    finally:
        s.incoming.reset(token)
    assert (sent["s2_source"], sent["crop_source"]) == ("tarefa", "tarefa")


def test_missing_detail_image_refuses_analysis():
    from concurrent.futures import Future
    from app.services import area_check as ac
    obj = object.__new__(m.Fields)
    obj.future = Future()
    obj.future.set_result({1: np.ones((256, 256), bool), 2: None})
    obj.meta = {"detail_tiles": 0}
    with pytest.raises(ac._EngineComputeError):
        obj.refine({}, None, None, 10, None, 3)


def test_summary_names_sources_and_reduced_detail():
    engine = dict(esri_zoom=15, esri_mpp=4.63, esri_tiles=49, esri_retried_tiles=2, esri_full_detail=False,
                  multiscale=dict(detail_tiles=18, detail_requested=18, s2_source="ausente", crop_source="tarefa"),
                  fontes=["esri_world_imagery", "dossel_10m"], fontes_faltando=["mapbiomas", "sentinel_2_sr"], build="abc12345")
    line = contract.summary({"engine_version": 8, "engine": engine})
    for piece in ("motor=8", "esri=z15", "repetidas=2", "DEFINICAO_REDUZIDA", "detalhe=18/18", "s2=ausente", "grade=tarefa",
                  "faltando=mapbiomas,sentinel_2_sr", "versao=abc12345"):
        assert piece in line
    assert contract.summary({"engine_version": 4, "engine": {"reserva": True, "reserva_de": 8}}).startswith("motor=4 reserva_de=8")
