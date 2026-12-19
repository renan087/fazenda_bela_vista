"""Construções do Google Open Buildings na revisão do SiSGeo (motores 7 e 8): a área segue a medida do Google."""

import json

import numpy as np
import pytest

from app.services import area_analysis as aa
from app.services import area_buildings, area_check, area_esri_engine
from sisgeo_worker import contract, runner
from tests.test_area_analysis import SQUARE
from tests.test_sisgeo_jobs import FakeExecutor, sessions  # noqa: F401  (fixture)
from tests.test_sisgeo_jobs import jobs

STEP = 0.0003  # ~33 m por célula da base; com fator 3, ~11 m por pixel
LEFT, TOP = -47.0, -20.0
FSTEP = STEP / 3


def _square(x0, y0, side):
    """Contorno de lado `side` (em graus) a partir do canto (x0, y0) da grade fina, contado do canto noroeste."""
    lon, lat = LEFT + x0 * FSTEP, TOP - y0 * FSTEP
    return [[lon, lat], [lon + side, lat], [lon + side, lat - side], [lon, lat - side], [lon, lat]]


def test_mask_follows_the_google_size():
    fw = fh = 12
    four = _square(2, 2, 2 * FSTEP)  # cobre 2 x 2 pixels inteiros
    small = _square(8.1, 8.1, 0.8 * FSTEP)  # 64% de um pixel: fica com um pixel
    tiny = _square(8.1, 2.1, 0.5 * FSTEP)  # 25% de um pixel: menor que meio pixel, fica de fora
    mask = area_buildings.mask_10m([four, small, tiny], fw, fh, LEFT, TOP, FSTEP).reshape(fh, fw)
    assert mask.sum() == 5
    assert mask[2:4, 2:4].all() and mask[8, 8]
    near = area_buildings.near_10m(mask.reshape(-1), fw, fh).reshape(fh, fw)
    assert not (near & mask).any() and near[1, 1] and near[5, 5] and not near[11, 0]


def test_task_polygons_refuse_a_cut_list():
    feat = {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [_square(0, 0, FSTEP)]}, "properties": {}}
    assert len(area_buildings.task_polygons({"count": 1, "buildings": [feat]})) == 1
    assert area_buildings.task_polygons({"count": 2, "buildings": [feat]}) is None  # lista cortada: não serve
    assert area_buildings.task_polygons({"count": 0, "buildings": []}) == []
    assert area_buildings.task_polygons(None) is None


def test_engine_uses_google_and_clears_the_yard():
    fw = fh = 12
    n_cls = len(area_esri_engine.V7_CLASSES)
    i_bld, i_pas = area_esri_engine._V7_INDEX["construcoes"], area_esri_engine._V7_INDEX["pastagem"]
    probs = np.full((fw * fh, n_cls), 0.01, dtype=np.float32)
    probs[:, i_bld] = 0.9  # a foto viu "construção" em tudo (terreiro claro)
    probs[:, i_pas] = 0.5
    inside = bytes([1]) * (fw * fh)
    token = area_buildings.incoming.set([_square(2, 2, 2 * FSTEP)])
    try:
        mask, meta = area_esri_engine._google_buildings(probs, inside, fw, fh, LEFT, TOP, FSTEP)
    finally:
        area_buildings.incoming.reset(token)
    best = probs.argmax(axis=1).reshape(fh, fw)
    assert meta == {"usado": True, "poligonos": 1, "pixels": 4}
    assert (best[2:4, 2:4] == i_bld).all()
    assert best[1, 1] == i_pas and best[5, 5] == i_pas  # quintal a até 30 m: não é construção
    assert best[11, 11] == i_bld  # longe: obra nova vista na foto continua valendo
    assert area_esri_engine._google_buildings(probs, inside, fw, fh, LEFT, TOP, FSTEP) == (None, {"usado": False})


def test_consolidated_map_keeps_only_what_google_confirms():
    """A base dizia construção no imóvel todo; fica só a área do Google, o resto volta à leitura do motor (pasto)."""
    w = h = 4
    shape = {"type": "MultiPolygon", "coordinates": [[[[LEFT, TOP], [LEFT + w * STEP, TOP], [LEFT + w * STEP, TOP - h * STEP],
                                                       [LEFT, TOP - h * STEP], [LEFT, TOP]]]]}
    urban = next(code for code, grp in aa._MB_TO_GROUP.items() if aa.GROUPS[grp]["key"] == "construcoes")
    grid = bytes([urban]) * (w * h)
    pas = (aa.GROUP_INDEX["pastagem"] + 1) * 16 + 15
    engine = bytes([pas]) * (w * h * 9)
    mask = area_buildings.mask_10m([_square(2, 2, 2 * FSTEP)], w * 3, h * 3, LEFT, TOP, FSTEP)
    area_ha = aa.geometry_area_ha(shape)
    args = (grid, engine, bytes(w * h * 9), shape, w, h, LEFT, TOP, STEP, area_ha, 3, [], [])
    before = {c["key"]: c["hectares"] for c in area_check.build_consolidated_10m(*args, trust_engine=True)["classes"]}
    after = {c["key"]: c["hectares"] for c in area_check.build_consolidated_10m(
        *args, trust_engine=True, buildings_mask_10m=mask.astype(np.uint8).tobytes())["classes"]}
    assert before == {"construcoes": pytest.approx(area_ha, abs=0.01)}
    assert after["construcoes"] == pytest.approx(area_ha * 4 / 144, abs=0.01)
    assert after["pastagem"] == pytest.approx(area_ha * 140 / 144, abs=0.01)


def test_contract_carries_buildings_only_for_motors_7_and_8(monkeypatch):
    ring = _square(0, 0, FSTEP)
    job = contract.JobInput("tarefa-1", SQUARE, 8, buildings=[ring])
    assert contract.parse_input(json.dumps(job.to_dict())) == job
    assert "buildings" not in contract.JobInput("tarefa-1", SQUARE, 8).to_dict()
    for engine, buildings in ((6, [ring]), (8, "x"), (8, [[[1, 2]]]), (8, [[["a", 2]] * 4])):
        with pytest.raises(contract.ContractError):
            contract.parse_input({**contract.JobInput("t", SQUARE, engine).to_dict(), "buildings": buildings})

    seen = []
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: seen.append(area_buildings.incoming.get()) or {"ok": 1})
    assert runner.run(job.to_dict())["status"] == "ok"
    assert seen == [[ring]] and area_buildings.incoming.get() is None


def test_queue_sends_the_buildings_to_the_executor(sessions, monkeypatch):  # noqa: F811
    monkeypatch.setattr(jobs, "get_executor", lambda: FakeExecutor())
    ring = _square(0, 0, FSTEP)
    with sessions() as db:
        job7 = jobs.enqueue(db, user_id=11, organization_id=1, geometry=SQUARE, area_ha=10, engine=7, buildings=[ring])
        job6 = jobs.enqueue(db, user_id=11, organization_id=1, geometry=SQUARE, area_ha=10, engine=6, buildings=[ring])
        assert json.loads(job7.payload)["buildings"] == [ring]
        assert "buildings" not in json.loads(job6.payload)
