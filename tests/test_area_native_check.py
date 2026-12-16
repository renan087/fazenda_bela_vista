"""Mata ou pasto: a Haiku confere as manchas em que o MapBiomas diz pasto e o modelo vê mata (sem rede nem cobrança)."""

from __future__ import annotations

import numpy as np
import pytest
from PIL import Image

from app.services import area_analysis as aa
from app.services import area_model
from app.services import area_native_check as nc

W = H = 30
F = 3
STEP = 0.00027  # ~30 m
LEFT, TOP = -43.5, -13.88


def _reading(veg_chance: float) -> dict:
    names = area_model.model_classes()
    fw, fh = W * F, H * F
    prob = np.zeros((fw * fh, len(names)), dtype=np.float32)
    prob[:, names.index("vegetacao")] = veg_chance
    prob[:, names.index("pastagem")] = 1 - veg_chance
    return {"index": np.arange(fw * fh), "prob": prob, "valid": np.ones(fw * fh, dtype=bool)}


def _scene(veg_chance: float = 0.45):
    grid = bytes([15] * (W * H))  # MapBiomas: tudo pasto
    inside = bytes([1] * (W * H))
    reading = _reading(veg_chance)
    pasture = (aa.GROUP_INDEX["pastagem"] + 1) * 16 + 6  # leitura sem certeza
    engine = bytearray([pasture] * (W * F * H * F))
    return grid, inside, reading, engine


def _imagery(*_args):
    img = Image.new("RGB", (400, 400), (90, 110, 60))
    return img, img, LEFT - 0.01, TOP + 0.01, STEP / 3


@pytest.fixture(autouse=True)
def _no_photo(monkeypatch):
    monkeypatch.setattr(nc, "_photo", lambda client, lon, lat: Image.new("RGB", (520, 520), (60, 90, 40)))


def _run(answer, veg_chance=0.45):
    grid, inside, reading, engine = _scene(veg_chance)
    calls = []

    def asker(png):
        assert png[:4] == b"\x89PNG"
        calls.append(png)
        return dict(answer(len(calls)), custo_usd=0.0003)

    info = nc.apply(reading, engine, grid, inside, W, H, F, LEFT, TOP, STEP, "chave", "claude-haiku-5-5", asker=asker, imagery=_imagery)
    return info, engine, calls


def test_five_native_votes_turn_the_patch_into_native_vegetation():
    info, engine, calls = _run(lambda n: {"classe": "nativa", "confianca": 0.85})
    assert info["trocadas"] >= 1 and info["hectares"] > 0
    assert len(calls) == info["perguntas"] and len(calls) % nc.VOTES == 0
    assert len(calls) <= nc.VOTES * nc.MAX_PATCHES
    veg = aa.GROUP_INDEX["vegetacao"] + 1
    assert sum(1 for v in engine if v >> 4 == veg and v & 15 >= 9) > 0
    assert info["custo_usd"] == pytest.approx(0.0003 * len(calls))


@pytest.mark.parametrize("answer", [
    lambda n: {"classe": "aberta" if n % 5 == 0 else "nativa", "confianca": 0.9},  # um quadro discorda
    lambda n: {"classe": "nativa", "confianca": 0.75},  # confiança baixa
    lambda n: {"classe": "incerto", "confianca": 0.9},
])
def test_any_doubt_keeps_what_the_engine_said(answer):
    info, engine, _calls = _run(answer)
    assert info["trocadas"] == 0 or info["trocadas"] < info["manchas"]
    if info["trocadas"] == 0:
        assert all(v >> 4 == aa.GROUP_INDEX["pastagem"] + 1 for v in engine)


def test_patches_with_low_vegetation_chance_are_not_asked():
    info, engine, calls = _run(lambda n: {"classe": "nativa", "confianca": 0.95}, veg_chance=0.2)
    assert info["manchas"] == 0 and not calls


def test_sample_points_are_spread_and_inside_the_patch():
    cells = [(x, y) for x in range(20) for y in range(10)]
    pts = nc.sample_points(cells)
    assert len(set(pts)) == 5 and all(p in cells for p in pts)
    xs = [p[0] for p in pts]
    assert max(xs) - min(xs) >= 10


def test_big_areas_are_split_in_blocks_and_capped():
    veg = np.full((H * 4, W * 4), 0.5)
    grid = bytes([15] * (W * 4 * H * 4))
    inside = bytes([1] * (W * 4 * H * 4))
    patches = nc.candidate_patches(veg, np.zeros_like(veg, dtype=bool), grid, inside, W * 4, H * 4, STEP, TOP)
    assert len(patches) == nc.MAX_PATCHES
    assert all(len(p) >= nc.MIN_CELLS for p in patches)


def test_is_native_needs_every_vote():
    yes = {"classe": "nativa", "confianca": 0.8}
    assert nc.is_native([yes] * 5)
    assert not nc.is_native([yes] * 4)
    assert not nc.is_native([yes] * 4 + [{"classe": "nativa", "confianca": 0.79}])
