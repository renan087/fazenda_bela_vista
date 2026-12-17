"""Editor das cláusulas do contrato de cessão: ordem, numeração automática, cláusulas próprias, Minhas cláusulas e o PDF."""

import json
from datetime import date

import pytest

from app.db.session import get_db
from app.services import area_cession_clauses as cl
from app.services import area_cession_pdf, area_cessions
from app.services.area_records import AreaRecordError, Scope
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401
from test_area_cessions import Office, office  # noqa: F401
from test_area_livestock import _pdf_text


def _data(kind="comodato", grantors=2, **extra):
    person = {"name": "João da Silva", "document_label": "123.456.789-09", "marital_status": "Casado", "identity": "1234567 SSP/BA", "address": "Rua A, 1 · Piatã, BA"}
    return {"kind": kind, "labels": area_cessions.KINDS[kind], "grantors": [person] * grantors, "lessee": {**person, "name": "Pedro da Silva"},
            "property": {"name": "Fazenda Água Limpa", "location": "Piatã, BA", "access": "", "total": 100.0, "parcels": [{"registration": "1.234", "office": "Cartório"}]},
            "area_ha": 100.0, "uses": ["Agricultura"], "improvements": [], "start": date(2026, 1, 1), "end": date(2031, 1, 1),
            "harvests": area_cessions.harvests(date(2026, 1, 1), date(2031, 1, 1)), "witnesses": [], "sign_place": "Piatã, BA", "sign_date": date(2026, 1, 1),
            "company": {"name": "", "document": "", "city": "", "technician": None}, "logo": None, "price": {}, **extra}


def _flat(text):
    return " ".join(text.split())


def test_numeracao_e_paragrafos():
    assert [cl.ordinal(i) for i in (0, 2, 9, 10, 19, 20)] == ["primeira", "terceira", "décima", "décima primeira", "vigésima", "vigésima primeira"]
    assert [cl.paragraph_label(j, 2) for j in (0, 1)] == ["", "Parágrafo único."]
    assert [cl.paragraph_label(j, 4) for j in (1, 3)] == ["Parágrafo primeiro.", "Parágrafo terceiro."]


def test_sem_lista_salva_vale_o_modelo_com_os_dados():
    data = _data()
    titles = [t for t, _ in area_cession_pdf._clauses(data)]
    assert titles == ["Objeto", "Responsabilidades do comodatário", "Vigência"]
    objeto = dict(area_cession_pdf._clauses(data))["Objeto"]
    assert objeto[0].startswith("Os COMODANTES cedem ao COMODATÁRIO") and "[[" not in " ".join(objeto)
    assert "das safras 2026/2027" in objeto[3]
    um = dict(area_cession_pdf._clauses(_data(grantors=1)))["Objeto"][0]
    assert um.startswith("O COMODANTE cede ao COMODATÁRIO")


def test_arrendamento_paga_aos_arrendadores():
    data = _data("arrendamento", price={"value": "R$ 12.000,00 por ano", "payment": "Em dinheiro", "due": "todo dia 30 de junho", "place": "Piatã-BA", "readjust": "Pelo IPCA"})
    preco = dict(area_cession_pdf._clauses(data))["Preço e pagamento"]
    assert preco[0] == "O ARRENDATÁRIO pagará aos ARRENDADORES R$ 12.000,00 por ano, em dinheiro."
    assert preco[1] == "O pagamento vence todo dia 30 de junho, em Piatã-BA." and preco[2] == "O valor será reajustado pelo IPCA."


def test_clean_guarda_ordem_mudancas_e_clausulas_proprias():
    data = _data()
    model = cl.model(data)
    assert cl.clean(data, [{"key": m["key"], "title": m["title"], "paras": m["paras"]} for m in model]) is None
    reordered = cl.clean(data, [{"key": "vig"}, {"key": "objeto"}, {"key": "resp"}])
    assert reordered == [{"key": "vig"}, {"key": "objeto"}, {"key": "resp"}]
    own = cl.clean(data, [{"key": "x", "title": "Cercas e porteiras", "paras": ["O [[cessionario]] cuida das cercas.", "  Reparos por conta dele. "]}, {"key": "objeto"},
                          {"key": "preco"}, {"key": "resp", "title": "Responsabilidades", "paras": ["Texto novo."]}])
    assert own[0]["key"].startswith("c-") and own[0]["mine"] and own[0]["paras"][1] == "Reparos por conta dele."
    assert {"key": "preco"} not in own  # do arrendamento: não entra no comodato
    assert own[2] == {"key": "resp", "title": "Responsabilidades", "paras": ["Texto novo."]}
    with pytest.raises(AreaRecordError, match="nome"):
        cl.clean(data, [{"key": "x", "title": "", "paras": ["a"]}])
    with pytest.raises(AreaRecordError, match="pelo menos uma"):
        cl.clean(data, [])


def test_pdf_renumera_e_preenche_os_dados():
    data = _data(clauses=[{"key": "c-1", "title": "Cercas e porteiras", "paras": ["O [[cessionario]] cuida das cercas da [[imovel]].", "Reparos por conta dele."], "mine": True},
                          {"key": "vig"}, {"key": "objeto"}])
    _, text = _pdf_text(area_cession_pdf.build(data))
    text = _flat(text)
    assert "Cláusula primeira · Cercas e porteiras" in text and "O COMODATÁRIO cuida das cercas da Fazenda Água Limpa." in text
    assert "Parágrafo único. Reparos por conta dele." in text
    assert "Cláusula segunda · Vigência" in text and "Cláusula terceira · Objeto" in text
    assert "Responsabilidades do comodatário" not in text


def _cid(office):  # noqa: F811
    return office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]


def test_pagina_salvar_previa_e_contrato_emitido(office):  # noqa: F811
    cid = _cid(office)
    html = office.app.get(f"/sisgeo/cessoes/{cid}/clausulas")
    assert html.status_code == 200 and "sisgeo_contrato_clausulas.js" in html.text and "Contrato de comodato rural" in html.text
    clauses = json.dumps([{"key": "novo", "title": "Cercas e porteiras", "paras": ["O [[cessionario]] cuida das cercas."], "mine": True}, {"key": "objeto"}, {"key": "vig"}])
    prev = office.app.post(f"/sisgeo/cessoes/{cid}/clausulas/previa", data={"csrf_token": office.csrf, "clauses": clauses})
    assert prev.status_code == 200 and prev.headers["content-type"] == "application/pdf"
    assert "Cláusula primeira · Cercas e porteiras" in _flat(_pdf_text(prev.content)[1])
    office.post(f"/sisgeo/cessoes/{cid}/estado-civil", client_id=office.paulo, marital_status="Solteiro")
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    saved = office.app.post(f"/sisgeo/cessoes/{cid}/clausulas/salvar", data={"csrf_token": office.csrf, "clauses": clauses}).json()
    assert saved["ok"] and saved["reopened"] and saved["data"]["cession"]["status"] == "rascunho"
    assert [c["title"] for c in saved["data"]["clauses"]] == ["Cercas e porteiras", "Objeto", "Vigência"]
    card = next(c for c in office.records()["properties"] if c["id"] == office.p)["cessions"][0]
    assert card["clauses_count"] == 3 and card["clauses_mine"] == 1
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    text = _flat(_pdf_text(office.app.get(f"/sisgeo/cessoes/{cid}/contrato").content)[1])
    assert "Cláusula primeira · Cercas e porteiras" in text and "O COMODATÁRIO cuida das cercas." in text and "Cláusula terceira · Vigência" in text
    office.app.post(f"/sisgeo/cessoes/{cid}/assinado", data={"csrf_token": office.csrf}, files={"arquivo": ("a.pdf", b"%PDF-1.4 x", "application/pdf")})
    refused = office.app.post(f"/sisgeo/cessoes/{cid}/clausulas/salvar", data={"csrf_token": office.csrf, "clauses": "[]"})
    assert refused.status_code == 422 and "assinado" in refused.json()["message"]
    renewed = office.post(f"/sisgeo/cessoes/{cid}/renovar").json()
    db = next(office.app.app.dependency_overrides[get_db]())
    assert [c["key"] for c in area_cessions.get_cession(db, Scope(1, ADMIN), renewed["cession_id"]).clauses][1:] == ["objeto", "vig"]


def test_minhas_clausulas(office):  # noqa: F811
    out = office.app.post("/sisgeo/clausulas/salvar", data={"csrf_token": office.csrf, "title": "Cercas", "paras": json.dumps(["O [[cessionario]] cuida das cercas."])}).json()
    assert out["ok"] and out["mine"] == [{"id": out["id"], "title": "Cercas", "paras": ["O [[cessionario]] cuida das cercas."]}]
    edited = office.app.post("/sisgeo/clausulas/salvar", data={"csrf_token": office.csrf, "title": "Cercas e porteiras", "paras": json.dumps(["Novo."]), "id": out["id"]}).json()
    assert [m["title"] for m in edited["mine"]] == ["Cercas e porteiras"]
    assert office.app.post("/sisgeo/clausulas/salvar", data={"csrf_token": office.csrf, "title": "Sem texto", "paras": "[]"}).status_code == 422
    db = next(office.app.app.dependency_overrides[get_db]())
    assert cl.list_mine(db, Scope(1, OTHER)) == []
    with pytest.raises(AreaRecordError):
        cl.get_mine(db, Scope(1, OTHER), out["id"])
    cid = _cid(office)
    assert "Cercas e porteiras" in office.app.get(f"/sisgeo/cessoes/{cid}/clausulas").text
    gone = office.app.post(f"/sisgeo/clausulas/{out['id']}/excluir", data={"csrf_token": office.csrf}).json()
    assert gone["ok"] and gone["mine"] == []


def test_contratos_do_cliente_levam_ao_editor():
    js = open("app/static/js/sisgeo_cliente_contratos.js", encoding="utf-8").read()
    assert "/clausulas" in js and "Cláusulas do contrato" in js
