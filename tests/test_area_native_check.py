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
    lambda n: {"classe": "aberta", "confianca": 0.9},
    lambda n: {"classe": "nativa", "confianca": 0.65},  # confiança baixa
    lambda n: {"classe": "incerto", "confianca": 0.9},
])
def test_without_a_majority_the_engine_keeps_what_it_said(answer):
    info, engine, _calls = _run(answer)
    assert info["trocadas"] == 0
    assert all(v >> 4 == aa.GROUP_INDEX["pastagem"] + 1 for v in engine)


def test_with_a_majority_only_the_part_near_the_native_frames_changes():
    cells = [(x, y) for x in range(20) for y in range(10)]
    points = [(10, 5), (1, 5), (19, 5), (10, 0), (10, 9)]
    nat, opn = {"classe": "nativa", "confianca": 0.8}, {"classe": "aberta", "confianca": 0.8}
    chosen = nc.native_cells(cells, points, [nat, opn, nat, nat, nat])
    assert 0 < len(chosen) < len(cells)
    assert (0, 5) not in chosen and (19, 5) in chosen
    assert nc.native_cells(cells, points, [nat] * 5) == cells
    assert nc.native_cells(cells, points, [nat] * 4) == []  # faltou um quadro


def test_small_pasture_hole_inside_native_vegetation_is_filled():
    names = area_model.model_classes()
    width = height = 12
    codes = bytearray([3] * (width * height))  # MapBiomas: mata
    for y in (5, 6):
        for x in (5, 6):
            codes[y * width + x] = 15  # buraco de pasto de 4 células (~0,36 ha)
    inside = bytes([1] * (width * height))
    eng = bytearray((aa.GROUP_INDEX["pastagem"] + 1) * 16 + 12 if codes[(y // F) * width + x // F] == 15 else 0
                    for y in range(height * F) for x in range(width * F))
    prob = np.zeros((width * F * height * F, len(names)), dtype=np.float32)
    filled = nc._fill_holes(eng, prob, names, bytes(codes), inside, width, height, F, 0.09)
    assert filled == pytest.approx(0.36)
    assert all(v >> 4 == aa.GROUP_INDEX["vegetacao"] + 1 for v in eng if v)


def test_patches_with_low_vegetation_chance_are_not_asked():
    info, engine, calls = _run(lambda n: {"classe": "nativa", "confianca": 0.95}, veg_chance=0.05)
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


def test_engine_only_asks_inside_the_caatinga(monkeypatch):
    from app.services import area_check, area_vision_ai

    monkeypatch.setattr(area_vision_ai, "resolve_vision_ai_config", lambda: ("chave", "claude-haiku-5-5", ""))
    called = []
    monkeypatch.setattr(nc, "apply", lambda *a, **k: called.append(1) or {"manchas": 0})
    grid, inside, reading, engine = _scene()
    monkeypatch.setattr(nc, "in_scope", lambda lon, lat: False)
    assert area_check._native_step(reading, engine, grid, inside, W, H, F, LEFT, TOP, STEP) is None and not called
    monkeypatch.setattr(nc, "in_scope", lambda lon, lat: True)
    assert area_check._native_step(reading, engine, grid, inside, W, H, F, LEFT, TOP, STEP) == {"manchas": 0} and called
