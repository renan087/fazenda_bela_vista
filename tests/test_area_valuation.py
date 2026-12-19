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
    assert calc["valor"] == round(calc["terra"] + calc["benf"], 2)  # exato, sem arredondar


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
    assert out["ok"] and out["data"]["number"].endswith("/0001") and out["data"]["number"].startswith("LA-")
    pdf = o.app.get(out["data"]["url"]).content
    _, text = _pdf_text(pdf)
    assert "Laudo de avaliação do imóvel rural" in text and "Garantia de crédito rural" in text and "DOCUMENTOS ANEXADOS" in text and "CERTIDÃO DE INTEIRO TEOR" in text
    hist = o.app.get(f"/sisgeo/imoveis/{prop}/documentos/historico", params={"tipo": "matricula:10001"}).json()["data"]
    assert hist["laudos"] == 1 and hist["events"][0]["kind"] == "laudo"


def test_car_number_gets_the_standard_punctuation():
    from app.services.area_valuation_pdf import fmt_car

    assert fmt_car("BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80") == "BA-2906907-0A1B.2C3D.4E5F.4071.829A.3B4C.5D6E.7F80"


def _analise(o, prop, app_ha=12.46):
    from app.models.area_record import AreaProperty
    from app.services import sisgeo_saved
    from app.services.area_records import Scope
    from test_area_analysis import ADMIN, SQUARE
    from app.db.session import get_db

    db = next(o.app.app.dependency_overrides[get_db]())
    p = db.get(AreaProperty, prop)
    p.geometry, p.app_ha = SQUARE, app_ha
    db.commit()
    cls = [("lavoura", "Lavoura anual", 48.12), ("lavoura_perene", "Lavoura perene", 14.28), ("pastagem", "Pastagem", 90.3), ("campo_nativo", "Campo nativo", 7.85),
           ("vegetacao", "Vegetação nativa", 58.34), ("construcoes", "Construções", 4.2), ("agua", "Água", 3.3)]
    sisgeo_saved.keep(db, Scope(1, ADMIN), SQUARE, "uso", {"classes": [{"key": k, "name": n, "color": "#123456", "hectares": h} for k, n, h in cls]})
    db.close()


def test_land_use_comes_in_groups_with_the_app_from_the_car_and_the_chosen_mapping(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    _analise(o, prop)
    base = f"/sisgeo/imoveis/{prop}/avaliacao"
    prev = o.app.get(base + "/uso-da-analise").json()["data"]
    assert prev["mapa"]["lavoura_perene"] == "lavoura" and prev["mapa"]["campo_nativo"] == "pastagem" and prev["app_ha"] == 12.46
    data = o.post(base + "/trazer-uso").json()["data"]
    g = {c["key"]: c for c in data["calc"]["classes"]}
    assert round(g["lavoura"]["area"], 4) == 62.4 and round(g["pastagem"]["area"], 4) == 98.15
    assert round(g["reserva"]["area"], 4) == 45.88 and g["app"]["area"] == 12.46 and round(g["sede"]["area"], 4) == 7.5
    assert g["lavoura"]["classe"] == "II" and g["reserva"]["classe"] == "VIII" and g["lavoura"]["origem"] == "analise"
    assert [p["name"] for p in g["lavoura"]["partes"]] == ["Lavoura anual", "Lavoura perene"]
    # a classe escolhida pelo técnico fica ao trocar o mapeamento; a água sai da avaliação
    _save(o, prop, "classes", [{**c, "classe": "III"} if c["key"] == "lavoura" else c for c in data["calc"]["classes"]])
    data = o.post(base + "/trazer-uso", mapa={"agua": "fora", "campo_nativo": "reserva"}).json()["data"]
    g = {c["key"]: c for c in data["calc"]["classes"]}
    assert g["lavoura"]["classe"] == "III" and round(g["sede"]["area"], 4) == 4.2 and round(g["reserva"]["area"], 4) == 53.73
    assert data["checklist"][0]["ok"] and "Da análise do SiSGeo" in data["checklist"][0]["sub"]


def test_new_valuation_from_this_keeps_the_old_one_and_delete_brings_it_back(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    base = f"/sisgeo/imoveis/{prop}/avaliacao"
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III"}])
    _save(o, prop, "ideal_ha", 10000)
    first = o.app.get(base + "/uso-da-analise")  # sem análise: mensagem clara
    assert first.status_code == 422 and "análise" in first.json()["message"]
    data = o.post(base + "/nova").json()["data"]
    assert len(data["history"]) == 2 and data["calc"]["terra"] == 800000 and data["valuation"]["laudo"] is None
    _save(o, prop, "ideal_ha", 12000)
    data = o.post(base + "/excluir").json()["data"]
    assert len(data["history"]) == 1 and data["calc"]["ideal_ha"] == 10000
    data = o.post(base + "/excluir").json()["data"]
    assert data["history"] == [] and data["calc"]["classes"] == []
    assert o.post(base + "/excluir").status_code == 422


def test_checklist_and_emission_with_bank_and_art(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    base = f"/sisgeo/imoveis/{prop}/avaliacao"
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III"}])
    _save(o, prop, "benfeitoria", {"id": "c1", "tipo": "curral", "nome": "Curral", "qtd": "180", "custo": "420", "estado": 1, "uso": 0})
    state = o.post(base + "/salvar", parte="ideal_ha", valor="9000").json()["data"]
    ck = {c["key"]: c for c in state["checklist"]}
    assert ck["uso"]["ok"] and ck["valor"]["ok"] and ck["benf"]["ok"] and ck["prop"]["ok"]
    assert not ck["dados"]["ok"] and "confrontações" in ck["dados"]["sub"] and ck["fotos"]["sub"].startswith("Falta 1")
    assert state["grau"] == "" and state["valuation"]["laudo"] is None
    out = o.post(base + "/emitir", finalidade="Garantia de crédito rural", banco="Banco Exemplo · agência Centro", solicitante="Ana Exemplo", art="BA20260001", mapa="0").json()
    assert out["ok"]
    _, text = _pdf_text(o.app.get(out["data"]["url"]).content)
    assert "Banco Exemplo" in text and "Ana Exemplo" in text and "ART nº BA20260001" in text
    assert "arredondado" not in text and " reais" in text  # conclusão: valor exato, com centavos e por extenso
    state = o.app.get(base).text
    assert "Avaliação do imóvel rural" in state and "ax-rola" in state
    data = o.post(base + "/salvar", parte="ideal_ha", valor="9000").json()["data"]
    assert data["valuation"]["laudo"]["number"] == out["data"]["number"] and data["valuation"]["emissao"]["banco"].startswith("Banco Exemplo")
    assert data["history"][0]["laudos"][0]["number"] == out["data"]["number"]


def test_bank_improvement_names_are_suggested_with_type_and_unit_and_rta_stays_hidden(area_app):  # noqa: F811
    from app.db.session import get_db
    from app.models.area_record import AreaImprovementCatalog

    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    base = f"/sisgeo/imoveis/{prop}/avaliacao"
    data = o.post(base + "/salvar", parte="ideal_ha", valor="9000").json()["data"]
    cat = {c["nome"]: c for c in data["options"]["catalogo"]}
    assert len(cat) == 139 and set(next(iter(cat.values()))) == {"nome", "tipo", "unidade"}
    assert cat["Secador"] == {"nome": "Secador", "tipo": "armazem", "unidade": "tonelada"}
    assert cat["Curral em cordoalha"]["unidade"] == "m linear" and cat["Free stall"]["tipo"] == "animais"
    assert cat["Tanque escavado para aquicultura"]["unidade"] == "ha de lâmina d'água"
    assert sum(1 for n in cat if n.startswith("Silo trincheira")) == 1
    tipos = {t["key"] for t in data["options"]["tipos"]}
    assert {"animais", "armazem"} <= tipos and {c["tipo"] for c in cat.values()} <= tipos
    db = next(o.app.app.dependency_overrides[get_db]())
    assert db.query(AreaImprovementCatalog).count() == 139 and db.query(AreaImprovementCatalog).filter_by(code=213).one().rta
    db.close()
    # tipo novo com a unidade do banco; a pessoa pode ter trocado o tipo, e o que ela marcou é o que fica
    _save(o, prop, "benfeitoria", {"id": "s1", "tipo": "armazem", "nome": "Silo metálico", "unidade": "tonelada", "qtd": "500", "custo": "300", "estado": 1, "uso": 0})
    calc = _save(o, prop, "benfeitoria", {"id": "s2", "tipo": "construcao", "nome": "Silo de madeira", "unidade": "tonelada", "qtd": "100", "custo": "200", "estado": 1, "uso": 0})
    b = {x["id"]: x for x in calc["benfeitorias"]}
    assert b["s1"]["tipo"] == "armazem" and b["s1"]["unidade"] == "tonelada" and b["s2"]["tipo"] == "construcao"


def test_topico_do_laudo_nunca_fica_sozinho_no_fim_da_folha():
    """Se o tópico e o que vem depois não cabem no fim da folha, o tópico vai junto para a próxima; e há respiro antes dele."""
    from app.services.area_cession_pdf import BOTTOM
    from app.services.area_valuation_pdf import _Laudo

    d = _Laudo(1, "Laudo de teste", 0, {"logo": None, "name": "", "document": "", "city": ""})
    d.y = BOTTOM - 60  # cabe o título do tópico, mas não o quadro que vem depois
    d.heading(2, "Identificação do imóvel")
    assert d.page == 1
    d.kv([("Imóvel", "Fazenda Exemplo", 2), ("Município", "Piatã (BA)", 1), ("Área total", "48,5000 ha", 1)])
    assert d.page == 2
    topo = d.y
    d.heading(3, "Localização e ambiente")
    d.para("Texto do tópico.")
    assert d.page == 2 and d.y > topo + 28 + 12
    assert d.finish()[:5] == b"%PDF-"


def test_valuation_map_uses_the_legend_colors():
    """No anexo do laudo, cada camada do mapa tem a cor do grupo, a mesma da legenda e da terra nua (cores do SiSGeo)."""
    import base64
    import io

    from PIL import Image

    from app.services import area_valuation as av

    def png(color, alpha):
        img = Image.new("RGBA", (4, 4), (0, 0, 0, 0))
        img.putpixel((1, 1), (*color, alpha))
        buf = io.BytesIO()
        img.save(buf, "PNG")
        return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()

    def pixel(item):
        return Image.open(io.BytesIO(base64.b64decode(item["image"].split(",", 1)[1]))).convert("RGBA").getpixel((1, 1))

    overlays = [{"key": "pastagem", "image": png((242, 194, 48), 200)}, {"key": "campo_nativo", "image": png((1, 2, 3), 180)},
                {"key": "agua", "image": png((9, 9, 9), 255)}]
    out = av.map_overlays(overlays, {"campo_nativo": "reserva", "agua": av.FORA})
    assert [o["key"] for o in out] == ["pastagem", "campo_nativo"]  # o uso fora da avaliação some do mapa
    assert pixel(out[0]) == (0xF2, 0xC2, 0x30, 200)  # pastagem no amarelo do SiSGeo, o mesmo da legenda
    assert pixel(out[1]) == (0x2F, 0x8F, 0x4E, 180)  # o técnico pôs o campo nativo na reserva: verde-escuro da reserva
    assert av.GRUPO["lavoura"][2] == "#C35FAA"  # lavoura roxa, como no SiSGeo


def test_issued_report_shows_open_and_a_later_change_asks_for_the_updated_one(area_app):  # noqa: F811
    from datetime import datetime, timedelta

    from app.models.area_record import AreaValuation

    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    _save(o, prop, "amostras", [{"nome": "Fazenda A", "area": "100,00", "preco": "900.000,00"}])
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])
    def laudo_da_pagina():
        page = o.app.get(f"/sisgeo/imoveis/{prop}/avaliacao").text
        assert "data-av-acoes" in page
        return json.loads(page.split('id="av-data">', 1)[1].split("</script>", 1)[0])["valuation"]["laudo"]

    assert laudo_da_pagina() is None
    out = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Garantia de crédito rural"}).json()["data"]
    laudo = laudo_da_pagina()
    assert laudo["number"] == out["number"] and laudo["mudou"] is False and laudo["value"] == "720.000,00" and " às " in laudo["date"]
    with area_app.sessions() as db:  # o laudo saiu um minuto antes da próxima mudança
        v = db.query(AreaValuation).filter(AreaValuation.property_id == prop).one()
        v.data = {**v.data, "laudo_em": (datetime.now() - timedelta(minutes=1)).replace(microsecond=0).isoformat()}
        db.commit()
    r = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "classes",
                                                                     "valor": json.dumps([{"key": "pastagem", "name": "Pastagem", "area": 110, "classe": "III", "acesso": "Ótima"}])})
    laudo = r.json()["data"]["valuation"]["laudo"]
    assert laudo["mudou"] and laudo["number"] == out["number"] and laudo["value"] == "720.000,00" and laudo["alterada"]


def test_saved_valuation_reopens_without_a_copy_and_new_edits_go_to_it(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    base = f"/sisgeo/imoveis/{prop}/avaliacao"
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III"}])
    _save(o, prop, "ideal_ha", 10000)
    antiga = o.post(base + "/nova").json()["data"]["history"][1]["id"]
    _save(o, prop, "ideal_ha", 12000)
    data = o.post(base + "/abrir", de=str(antiga)).json()["data"]
    assert len(data["history"]) == 2 and data["valuation"]["id"] == antiga and data["calc"]["ideal_ha"] == 10000
    assert [h["aberta"] for h in data["history"]] == [False, True]
    assert _save(o, prop, "ideal_ha", 11000)["ideal_ha"] == 11000  # a edição vai para a reaberta
    data = o.post(base + "/abrir", de=str(data["history"][0]["id"])).json()["data"]
    assert data["calc"]["ideal_ha"] == 12000 and [h["aberta"] for h in data["history"]] == [True, False]
    assert o.post(base + "/abrir", de="999").status_code == 422
