import base64
import io
import json

import pytest
from PIL import Image

from app.services.sisgeo_executors import Poll
from scripts import sisgeo_teste_imoveis as teste
from sisgeo_worker import contract

WINDOW = [-40.6, -9.36, -40.59, -9.35]
SQUARE = {"type": "Polygon", "coordinates": [[[-40.6, -9.36], [-40.59, -9.36], [-40.59, -9.35], [-40.6, -9.35], [-40.6, -9.36]]]}


def _code(key):
    return next(i + 1 for i, g in enumerate(teste.aa.GROUPS) if g["key"] == key)


def _consolidated():
    """Mapa 4 × 4 com o dobro da janela: pomar no quarto noroeste da janela e pastagem no resto."""
    image = Image.new("P", (4, 4), _code("pastagem"))
    image.putpalette([0, 0, 0] * 256)
    image.putpixel((1, 1), _code("lavoura_perene"))
    buf = io.BytesIO()
    image.save(buf, format="PNG")
    return {"overlay": "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode(), "overlay_bounds": [[-9.365, -40.605], [-9.345, -40.585]],
            "classes": [{"key": "pastagem", "hectares": 90.0}], "perimeter_area_ha": 120.0, "by_status_ha": {"duvida_pendente": 12.0}}


class Fake:
    def __init__(self, outputs):
        self.outputs, self.sent, self.canceled = list(outputs), [], []

    def submit(self, payload, key):
        assert contract.parse_input(payload).profile and key == payload["job_id"]
        self.sent.append(payload["job_id"])
        return f"trn-{len(self.sent)}"

    def poll(self, ref):
        out = self.outputs.pop(0)
        if isinstance(out, BaseException):
            raise out
        return out if isinstance(out, Poll) else Poll("terminou", {**out, "job_id": self.sent[-1]})

    def cancel(self, ref):
        self.canceled.append(ref)
        return len(self.canceled) > 1

    def _details(self, ref):
        return {"startedAt": "a", "completedAt": "b"}


@pytest.fixture
def folder(tmp_path, monkeypatch):
    monkeypatch.setattr(teste, "FOLDER", tmp_path)
    monkeypatch.setattr(teste.time, "sleep", lambda s: None)
    monkeypatch.setattr("builtins.input", lambda *_: "RODAR")
    (tmp_path / "areas.json").write_text(json.dumps([{"id": i, "nome": i, "area_ha": 120.0, "geometry": SQUARE, "janela": WINDOW} for i in ("a", "b")]))
    truth = Image.new("RGB", (4, 4), (3, 3, 3))  # pastagem
    for x in (0, 1):
        for y in (0, 1):
            truth.putpixel((x, y), (1, 3, 3))  # o gabarito tem pomar a noroeste; MapBiomas e motor 4 dizem pasto
    truth.putpixel((3, 3), (0, 3, 3))
    for i in ("a", "b"):
        truth.save(tmp_path / f"gabarito_{i}.png")
    return tmp_path


def _ok():
    data = {"engine_version": 5, "engine": {}, "suggestions": [], "eecu_s": 900, "vision": {"available": True},
            "vision_ai": {"total_cost_usd": 0.01, "resolved": [{}, {}], "fast_model": "claude-haiku-5-5"}, "consolidated": _consolidated()}
    return contract.success("x", data, {"elapsed_s": 90, "cpu_s": 36, "peak_mb": 512})


def test_measures_cost_memory_time_and_quality(folder):
    fake = Fake([Poll("rodando"), ConnectionError(), _ok(), _ok()])
    assert teste.main(["rodar"], executor=fake) == 0
    row = json.loads((folder / "medicao_a.json").read_text())
    assert row["memoria_mb"] == 512 and row["tempo"]["analise_s"] == 90 and row["duvida_pct"] == 10
    assert row["custo_usd"]["cobrado"] == pytest.approx(0.002 + 0.000625 + 0.01) and row["custo_usd"]["earth_engine_se_comercial"] == pytest.approx(0.1)
    assert row["ia_consultas"] == 2 and "haiku" in row["ia_modelo"]
    q = row["qualidade"]
    assert q["motor5"] == {"pontos": 15, "acerto_pct": 100, "perene_iou_pct": 100, "por_classe_pct": {"perene": 100, "pastagem": 100}}
    assert q["motor4"]["acerto_pct"] == 73.3 and q["motor4"]["perene_iou_pct"] == 0
    assert "100,0%" in (folder / "relatorio.md").read_text() and len(fake.sent) == 2
    assert teste.main(["rodar"], executor=fake) == 0 and len(fake.sent) == 2  # o que já tem resultado não é cobrado de novo


def test_nothing_runs_without_confirmation_or_above_the_budget(folder, monkeypatch):
    fake = Fake([])
    assert teste.main([], executor=fake) == 0
    assert teste.main(["rodar", "--teto", "0.10"], executor=fake) == 0
    monkeypatch.setattr("builtins.input", lambda *_: "sim")
    assert teste.main(["rodar"], executor=fake) == 1 and not fake.sent


def test_first_failure_stops_the_batch(folder):
    fake = Fake([Poll("perdido")])
    teste.main(["rodar"], executor=fake)
    assert len(fake.sent) == 1 and json.loads((folder / "medicao_a.json").read_text())["situacao"] == "erro"
    fake = Fake([contract.failure("x", "analise_recusada", "Recusada.", retryable=False, metrics={"elapsed_s": 1})])
    teste.main(["rodar", "b"], executor=fake)
    assert "Recusada." in (folder / "relatorio.md").read_text()


def test_interrupting_cancels_the_run(folder):
    fake = Fake([KeyboardInterrupt()])
    assert teste.main(["rodar"], executor=fake) == 130
    assert fake.canceled == ["trn-1", "trn-1"] and not (folder / "medicao_a.json").exists()


def test_three_classes_ignore_the_crop_and_list_where_the_map_erred(folder):
    g = {name: i + 1 for i, name in enumerate(teste.GROUPS)}
    truth = bytes(g[x] for x in ("perene", "perene", "lavoura", "pastagem", "vegetacao", "agua")) + b"\0"
    predicted = bytes(g[x] for x in ("lavoura", "mosaico", "pastagem", "pastagem", "solo", "agua", "pastagem"))
    matrix = teste.confusion(truth, predicted)
    assert matrix == [[1, 1, 0, 1, 0], [0, 1, 0, 0, 0], [0, 0, 0, 0, 1]]
    assert teste.summary(matrix) == {"acerto_pct": 40.0, "acerto_respondidos_pct": 66.7, "respondido_pct": 60.0}
    teste.main(["rodar"], executor=Fake([_ok(), _ok()]))
    text = (folder / "relatorio.md").read_text()
    assert "Matriz de confusão do Motor 5: a" in text and "Todas as áreas juntas" in text
