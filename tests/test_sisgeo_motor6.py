"""Motor 6 do SiSGeo: modelo próprio, leitura do arquivo público, mapa de base sem Earth Engine e reservas."""

import struct

import httpx
import numpy as np
import pytest
import zstandard

from app.services import area_analysis, area_check, area_model, area_vision
from tests.test_area_analysis import SQUARE


def _reading(width, height, classes, agree=True, prob=0.9):
    """Leitura pronta do modelo: `classes` traz o nome da classe de cada pixel."""
    names = area_model.model_classes()
    out = np.full((width * height, len(names)), (1 - prob) / (len(names) - 1), dtype=np.float32)
    for i, name in enumerate(classes):
        out[i, names.index(name)] = prob
    valid = np.ones(width * height, dtype=bool)
    return {"index": np.arange(width * height), "prob": out, "valid": valid, "years": [2024, 2025], "agree": valid & agree}


def test_model_gives_one_probability_per_class():
    vectors = np.random.default_rng(1).integers(-127, 128, (50, 64)).astype(np.int8)
    prob = area_model.predict(vectors)
    assert prob.shape == (50, 8) and np.allclose(prob.sum(axis=1), 1, atol=1e-4)
    assert np.allclose(prob, area_model.predict(vectors, batch=7), atol=1e-5)
    assert {"lavoura", "lavoura_perene", "pastagem", "vegetacao", "agua"} <= set(area_model.model_classes())
    assert area_model.available_years()[0] >= 2025


def test_confidence_drops_when_the_years_disagree_or_the_class_is_hard():
    lavoura = (area_analysis.GROUP_INDEX["lavoura"] + 1) * 16
    sure = area_model.engine_pixels(_reading(2, 1, ["lavoura"] * 2), 2, 1)
    assert all(p & 0xF0 == lavoura and p % 16 >= area_check.ENGINE_CONF for p in sure)
    assert all(p % 16 < area_check.ENGINE_CONF for p in area_model.engine_pixels(_reading(2, 1, ["lavoura"] * 2, agree=False), 2, 1))
    hard = _reading(1, 1, ["lavoura_perene"], prob=0.6)
    assert area_model.engine_pixels(hard, 1, 1)[0] % 16 >= area_check.ENGINE_CONF
    assert area_model.engine_pixels(hard, 1, 1, area_check.V6_MIN_PROB)[0] % 16 < area_check.ENGINE_CONF
    assert area_model.engine_pixels(_reading(1, 1, ["outros"]), 1, 1)[0] == 0  # “outros” não vota
    assert area_model.chance_mask(hard, "lavoura_perene", 0.35, 1, 1).all()


def _tiff(value):
    """BigTIFF mínimo no formato do arquivo público: 1 bloco de 1024 × 1024, 64 bandas separadas, ZSTD."""
    block = zstandard.ZstdCompressor().compress(np.full((1024, 1024), value, np.int8).tobytes())
    tags = [(256, 4, [1024]), (257, 4, [1024]), (259, 3, [50000]), (277, 3, [64]), (284, 3, [2]), (317, 3, [1]), (322, 3, [1024]), (323, 3, [1024])]
    size = 16 + 8 + 20 * (len(tags) + 2) + 8
    offsets_at, counts_at, data_at = size, size + 64 * 8, size + 64 * 16
    out = b"II" + struct.pack("<HHHQ", 43, 8, 0, 16) + struct.pack("<Q", len(tags) + 2)
    for tag, kind, values in tags:
        out += struct.pack("<HHQ", tag, kind, 1) + struct.pack("<Q", values[0])
    out += struct.pack("<HHQQ", 324, 16, 64, offsets_at) + struct.pack("<HHQQ", 325, 16, 64, counts_at) + struct.pack("<Q", 0)
    return out + struct.pack("<64Q", *[data_at] * 64) + struct.pack("<64Q", *[len(block)] * 64) + block


class _Client:
    """Só o `get` por partes, sem rede."""

    def __init__(self, content, status=206):
        self.content, self.status, self.calls = content, status, 0

    def get(self, url, headers):
        self.calls += 1
        start, end = headers["Range"].removeprefix("bytes=").split("-")
        return httpx.Response(self.status, content=self.content[int(start):int(end) + 1], request=httpx.Request("GET", url))


def test_public_file_is_read_in_parts(monkeypatch):
    lon, lat = np.array([-45.0001, -44.9]), np.array([-12.0001, -12.0])
    x, y = area_model.lonlat_to_utm(lon, lat, 23, True)
    west, south = float(x[0]) - 100, float(y[0]) - 100
    monkeypatch.setattr(area_model, "_index", lambda: {"2025": {"23S": [[west, south, "bloco"]]}})
    ok_client = _Client(_tiff(7))
    assert (area_model.read_vectors(lon[:1], lat[:1], 2025, ok_client) == np.full((1, 64), 7)).all()
    # Coalescência de Range HTTP: 1 leitura de cabeçalho + 1 única leitura coalescida para as 64 bandas contíguas/iguais (em vez de 65 GETs)
    assert ok_client.calls == 2
    assert (area_model.read_vectors(lon[:1], lat[:1], 2025, _Client(_tiff(-128))) == area_model.NODATA).all()  # sem imagem no pixel
    for broken in (_Client(b"nao e um tiff" * 99), _Client(_tiff(7), status=403)):
        with pytest.raises(area_model.AreaModelError):
            area_model.read_vectors(lon[:1], lat[:1], 2025, broken)


def test_too_big_area_is_refused_before_downloading():
    many = np.zeros(area_model.MAX_PIXELS + 1)
    with pytest.raises(area_model.AreaModelError):
        area_model.read_vectors(many, many, 2025)


@pytest.fixture
def offline(monkeypatch):
    """Sem Earth Engine e sem rede: o WorldCover diz pastagem em tudo e o modelo vê lavoura na metade oeste."""
    monkeypatch.setattr(area_analysis, "_ee_credentials", lambda: None)

    def cover(west, south, east, north):
        step = 1 / 12000
        width, height = int((east - west) / step) + 2, int((north - south) / step) + 2
        return bytes([30]) * (width * height), width, height, west, north, step

    monkeypatch.setattr(area_analysis, "_cached_read", lambda *a: a[-1](*a[:-1]))
    monkeypatch.setattr(area_analysis, "_read_window", cover)

    def classify(inside, width, height, *_):
        return _reading(width, height, ["lavoura" if x < width // 2 else "pastagem" for _ in range(height) for x in range(width)])

    monkeypatch.setattr(area_model, "classify", classify)
    yield monkeypatch
    area_check.clear_consolidated_cache()  # não deixa a base de confirmação para outros testes


def test_engine_6_works_without_earth_engine(offline):
    out = area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
    assert out["engine_version"] == 6 and out["eecu_s"] == 0.0
    assert out["engine"]["base"] == "worldcover" and "reserva" not in out["engine"]
    assert {(s["from"], s["to"]) for s in out["suggestions"]} == {("pastagem", "lavoura")}
    assert "WorldCover" in out["source"] and "Google DeepMind" in out["source"]
    assert out["note"].startswith("Estimativa")


def test_nothing_changes_on_the_map_without_a_suggestion(offline):
    """Toda mudança da prévia está em alguma sugestão; sem marcar nenhuma, vale o mapa de referência."""
    def classify(inside, width, height, *_):  # um talhão grande e manchas de 5 × 6 pixels (0,3 ha) que não viram sugestão em 30 m
        names = ["pastagem"] * (width * height)
        for y in range(height):
            for x in range(width):
                if (10 <= x < 40 and 10 <= y < 40) or (60 <= x < 65 and 20 <= y < 26) or (71 <= x < 76 and 50 <= y < 56):
                    names[y * width + x] = "lavoura"
        return _reading(width, height, names)

    offline.setattr(area_model, "classify", classify)
    out = area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
    fine = [s for s in out["suggestions"] if s["kind"] == "ajuste_fino"]
    assert len(fine) == 1 and fine[0]["note"] and 0.4 < fine[0]["hectares"] < 1.2
    shape = area_analysis.describe_perimeter(SQUARE, source="")["geometry"]
    entry = area_check._get_consolidated_base(shape)
    pasture = area_analysis.GROUP_INDEX["pastagem"] + 1
    assert {v for v, i in zip(entry["base_cls_map"], entry["inside_10m"]) if i} == {pasture}
    # Marcar todas dá exatamente a prévia.
    fixes = [{"geometry": s["geometry"], "to": s["to"], "reason": s["reason"]} for s in out["suggestions"]]
    done = area_analysis.analyze_land_use(SQUARE, fixes)
    preview = {c["key"]: c["hectares"] for c in out["consolidated"]["classes"]}
    assert {c["key"]: c["hectares"] for c in done["classes"]} == pytest.approx(preview, abs=0.02)


def test_missing_2m_image_does_not_stop_the_analysis(offline):
    offline.setattr(area_vision, "analyze_cbers_vision", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("fora do ar")))
    out = area_check.check_land_use(SQUARE, 6)
    assert out["vision"]["available"] is False and out["suggestions"]


def test_worldcover_replaces_mapbiomas_when_earth_engine_is_down(offline):
    offline.setattr(area_analysis, "_ee_credentials", lambda: {"client_email": "x"})
    offline.setattr(area_analysis, "_read_mapbiomas", lambda *a: (_ for _ in ()).throw(RuntimeError("fora do ar")))
    shape = area_analysis.describe_perimeter(SQUARE, source="")["geometry"]
    assert area_check._v6_base(area_analysis.geometry_bounds(shape))["key"] == "worldcover"


def test_confirmation_keeps_the_worldcover_source(offline):
    area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
    base = area_check.export_confirm_base(area_analysis.describe_perimeter(SQUARE, source="")["geometry"])
    assert base["source_key"] == "worldcover" and "WorldCover" in base["source"]


def test_without_earth_engine_there_is_no_old_engine_to_call(offline):
    offline.setattr(area_model, "classify", lambda *a: (_ for _ in ()).throw(area_model.AreaModelError("fora do ar")))
    with pytest.raises(area_check._EngineComputeError, match="Tente de novo"):
        area_check.check_land_use(SQUARE, 6)


def test_recent_change_disagreement_becomes_ia_doubt_without_changing_map(offline):
    """Grandes áreas (>= 5 ha) onde os 2 anos do AlphaEarth discordam viram dúvida 'mudanca_recente' para o Haiku."""
    def classify_changing(inside, width, height, *_):
        names = ["lavoura" if x < width // 2 else "pastagem" for _ in range(height) for x in range(width)]
        rec = _reading(width, height, names)
        # Simula mudança recente (anos discordam) na metade direita inteira (~50 ha)
        agree = np.array([x < width // 2 for _ in range(height) for x in range(width)], dtype=bool)
        rec["agree"] = agree
        return rec

    offline.setattr(area_model, "classify", classify_changing)
    out = area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
    recent = [d for d in (out.get("doubts") or []) if d.get("kind") == "mudanca_recente"]
    assert len(recent) >= 1 and recent[0]["status"] == "ia" and recent[0]["hectares"] >= 5.0
    assert recent[0].get("shape") is not None and recent[0].get("geometry") is not None
    # A geometria de confirmação usa recuo INSET para não sangrar nas células vizinhas
    assert recent[0]["geometry"] != recent[0]["shape"]


def test_hierarchical_sibling_fusion_rescues_savanna_and_mixed_crop_without_bypassing_perennial_gate():
    """Subclasses irmãs (vegetacao+campo_nativo e lavoura+lavoura_perene na zona morta) não se canibalizam."""
    names = area_model.model_classes()
    valid = np.ones(3, dtype=bool)
    prob = np.zeros((3, len(names)), dtype=np.float32)
    # Pixel 0: Cerrado/caatinga dividido entre vegetacao (0.38) e campo_nativo (0.28) => nativa 0.66
    prob[0, names.index("vegetacao")] = 0.38
    prob[0, names.index("campo_nativo")] = 0.28
    prob[0, names.index("pastagem")] = 0.34
    # Pixel 1: Área agrícola na zona morta (lavoura=0.40, lavoura_perene=0.24 < 0.35 => agrícola 0.64)
    prob[1, names.index("lavoura")] = 0.40
    prob[1, names.index("lavoura_perene")] = 0.24
    prob[1, names.index("pastagem")] = 0.36
    # Pixel 2: Suspeita forte de pomar (lavoura_perene=0.58 >= 0.35, lavoura=0.10) => deve continuar < ENGINE_CONF para ir à dúvida 2m/IA
    prob[2, names.index("lavoura_perene")] = 0.58
    prob[2, names.index("lavoura")] = 0.10
    prob[2, names.index("pastagem")] = 0.32

    # Mesmo oscilando entre vegetacao (ano 1) e campo_nativo (ano 2), _years_agree reconhece estabilidade macro nativa
    y1, y2 = prob.copy(), prob.copy()
    y2[0, names.index("vegetacao")], y2[0, names.index("campo_nativo")] = 0.29, 0.37
    agree = area_model._years_agree({2024: y1, 2025: y2}, valid)
    assert agree.all()

    reading = {"index": np.arange(3), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": agree}
    px = area_model.engine_pixels(reading, 3, 1, area_check.V6_MIN_PROB)
    veg_code = area_analysis.GROUP_INDEX["vegetacao"] + 1
    lav_code = area_analysis.GROUP_INDEX["lavoura"] + 1
    assert (px[0] // 16 == veg_code) and (px[0] % 16 >= area_check.ENGINE_CONF)
    assert (px[1] // 16 == lav_code) and (px[1] % 16 >= area_check.ENGINE_CONF)
    assert px[2] % 16 < area_check.ENGINE_CONF


def test_mosaic_base_pixels_are_resolved_into_confirmable_suggestions_with_exact_parity(offline):
    """Onde o MapBiomas traz Mosaico (21), vencedor líquido >= 0,38 com margem >= 0,10 vira sugestão mantendo paridade 100%."""
    offline.setattr(area_analysis, "_ee_credentials", lambda: {"client_email": "x"})

    def read_mb_mosaic(west, south, east, north):
        step = area_analysis.MAPBIOMAS_STEP
        w, h = int((east - west) / step) + 2, int((north - south) / step) + 2
        return bytes([21]) * (w * h), w, h, west, north, step, 2024, "10"

    offline.setattr(area_analysis, "_read_mapbiomas", read_mb_mosaic)

    def classify_moderate(inside, width, height, *_):
        names = area_model.model_classes()
        prob = np.zeros((width * height, len(names)), dtype=np.float32)
        prob[:, names.index("lavoura")] = 0.45
        prob[:, names.index("pastagem")] = 0.28
        prob[:, names.index("vegetacao")] = 0.27
        valid = np.ones(width * height, dtype=bool)
        return {"index": np.arange(width * height), "prob": prob, "valid": valid, "years": [2024, 2025], "agree": valid}

    offline.setattr(area_model, "classify", classify_moderate)
    out = area_check.check_land_use(SQUARE, 6, False, ["sem_visao"])
    assert any(s["from"] == "mosaico" and s["to"] == "lavoura" for s in out["suggestions"])
    # Paridade: sem aceitar sugestões continua mosaico; aceitando todas fecha exatamente com `consolidated`
    fixes = [{"geometry": s["geometry"], "to": s["to"], "reason": s["reason"]} for s in out["suggestions"]]
    done = area_analysis.analyze_land_use(SQUARE, fixes)
    preview = {c["key"]: c["hectares"] for c in out["consolidated"]["classes"]}
    assert {c["key"]: c["hectares"] for c in done["classes"]} == pytest.approx(preview, abs=0.02)
