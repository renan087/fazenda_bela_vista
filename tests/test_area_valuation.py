"""Avaliação do imóvel rural: terra nua por classes, benfeitorias pelo fator de conservação e uso, e o laudo com anexos."""

import json

from app.services import area_valuation as av
from test_area_analysis import area_app  # noqa: F401
from test_area_cessions import Office
from test_area_livestock import _pdf_text
from test_document_reader import MATRICULA, make_pdf


def _save(o, prop, parte, valor):
    r = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": parte, "valor": json.dumps(valor)})
    assert r.status_code == 200, r.text
    return r.json()["data"]["calc"]


def test_land_value_uses_class_and_access_factors_and_improvements_depreciate():
    data = {"ideal_ha": 11000, "classes": [av._clean_classe({"name": "Lavoura", "area": 62.4, "classe": "II", "acesso": "Ótima"}),
                                           av._clean_classe({"name": "Mata", "area": 45.88, "classe": "VIII", "acesso": "Boa"})],
            "benfeitorias": [av._clean_benf({"nome": "Casa sede", "tipo": "construcao", "qtd": 140, "custo": 1700, "estado": 1, "uso": 0}, set())]}
    calc = av.compute(data)
    assert calc["classes"][0]["valor"] == round(62.4 * 11000 * 0.9, 2)
    assert calc["classes"][1]["valor"] == round(45.88 * 11000 * 0.15 * 0.9, 2)
    assert calc["benf"] == 140 * 1700 * 0.8 and calc["benfeitorias"][0]["novo"] == 238000
    assert calc["valor"] == round((calc["terra"] + calc["benf"]) / 1000) * 1000


def test_page_saves_parts_and_emits_the_report_with_the_attached_document(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    assert "Avaliação do imóvel rural" in o.app.get(f"/sisgeo/imoveis/{prop}/avaliacao").text
    calc = _save(o, prop, "amostras", [{"nome": "Fazenda A", "area": "100,00", "preco": "900.000,00"}, {"nome": "Sítio B", "area": "50", "preco": "500000"}])
    assert calc["media_ha"] == 9500 and calc["ideal_ha"] == 9500
    calc = _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])
    assert calc["terra"] == 100 * 9500 * 0.8
    calc = _save(o, prop, "benfeitoria", {"id": "c1", "tipo": "curral", "nome": "Curral", "unidade": "m linear", "qtd": "180", "custo": "420", "ano": 2016, "estado": 1, "uso": 0})
    assert calc["benfeitorias"][0]["unidade"] == "m linear" and calc["benf"] == 180 * 420 * 0.8
    _save(o, prop, "benfeitoria", {"id": "c2", "tipo": "cerca", "nome": "Cercas", "unidade": "km", "qtd": "9,20", "custo": "11500", "estado": 1, "uso": 0, "cessao": True})
    melhorias = o.app.get(f"/sisgeo/imoveis/{prop}/cessoes").json()["data"]["improvements"]
    assert melhorias[0] == "Cercas (9,20 km)" and "Curral (180 m linear)" not in melhorias
    _save(o, prop, "excluir_benfeitoria", "c2")
    bad = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "benfeitoria", "valor": json.dumps({"nome": "X", "qtd": 0, "custo": 1})})
    assert bad.status_code == 422

    o.app.post(f"/sisgeo/imoveis/{prop}/documentos/guardar", data={"csrf_token": o.csrf, "tipo": "matricula:10001", "campos": "{}"},
               files={"arquivo": ("m.pdf", make_pdf(MATRICULA), "application/pdf")})
    out = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Garantia de crédito rural", "anexos": json.dumps(["matricula:10001"])}).json()
    assert out["ok"] and out["data"]["number"].endswith("/001")
    pdf = o.app.get(out["data"]["url"]).content
    _, text = _pdf_text(pdf)
    assert "Laudo de avaliação do imóvel rural" in text and "Garantia de crédito rural" in text and "DOCUMENTOS ANEXADOS" in text and "CERTIDÃO DE INTEIRO TEOR" in text
    hist = o.app.get(f"/sisgeo/imoveis/{prop}/documentos/historico", params={"tipo": "matricula:10001"}).json()["data"]
    assert hist["laudos"] == 1 and hist["events"][0]["kind"] == "laudo"


def test_car_number_gets_the_standard_punctuation():
    from app.services.area_valuation_pdf import fmt_car

    assert fmt_car("BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80") == "BA-2906907-0A1B.2C3D.4E5F.4071.829A.3B4C.5D6E.7F80"
