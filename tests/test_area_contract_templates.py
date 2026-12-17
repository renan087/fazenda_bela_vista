"""Contrato padrão do SiSGeo: versão 1 = modelo do SiSGeo, rascunho, aprovar, voltar a usar, excluir e o efeito nos contratos."""

import json

import pytest

from app.db.session import get_db
from app.services import area_cessions
from app.services import area_contract_templates as tpl
from app.services.area_records import AreaRecordError, Scope
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401
from test_area_cessions import Office, office  # noqa: F401
from test_area_livestock import _pdf_text

BASE = "/sisgeo/configuracoes/contratos"
CERCAS = {"key": "novo", "title": "Cercas e porteiras", "paras": ["O [[cessionario]] cuida das cercas da [[imovel]]."], "mine": True}


def _db(office):  # noqa: F811
    return next(office.app.app.dependency_overrides[get_db]())


def _kind(page, kind="comodato"):
    return next(k for k in page["kinds"] if k["kind"] == kind)


def _flat(pdf):
    return " ".join(_pdf_text(pdf)[1].split())


def _emitted(office, cid):  # noqa: F811
    office.post(f"/sisgeo/cessoes/{cid}/estado-civil", client_id=office.paulo, marital_status="Solteiro")
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    return _flat(office.app.get(f"/sisgeo/cessoes/{cid}/contrato").content)


def _draft(office, clauses):  # noqa: F811
    assert office.app.get(f"{BASE}/comodato/editar").status_code == 200
    out = office.app.post(f"{BASE}/comodato/rascunho", data={"csrf_token": office.csrf, "clauses": json.dumps(clauses)}).json()
    assert out["ok"], out
    return out


def test_pagina_cria_a_versao_1_de_cada_tipo_e_o_menu_leva_a_ela(office):  # noqa: F811
    html = office.app.get(BASE)
    assert html.status_code == 200 and "sisgeo_configuracoes_contratos.js" in html.text and 'href="/sisgeo/configuracoes"' in html.text
    page = tpl.overview(_db(office), Scope(1, ADMIN))
    for k in tpl.KIND_KEYS:
        kind = _kind(page, k)
        assert [v["number"] for v in kind["versions"]] == [1] and kind["active"]["sisgeo"] and kind["draft"] is None
    assert _kind(page)["active"]["clauses"][0] == {"title": "Objeto", "origin": "Do modelo do SiSGeo"}
    assert office.app.get("/sisgeo/configuracoes", follow_redirects=False).headers["location"].endswith(BASE)


def test_rascunho_aprovado_vira_padrao_dos_contratos_novos(office):  # noqa: F811
    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    office.post(f"/sisgeo/cessoes/{cid}/estado-civil", client_id=office.paulo, marital_status="Solteiro")
    office.post(f"/sisgeo/cessoes/{cid}/emitir")  # emitido com a versão 1
    editor = office.app.get(f"{BASE}/comodato/editar")
    assert "Contrato padrão" in editor.text and "Comodato · versão 2" in editor.text and "Pedro Souza" in editor.text
    out = _draft(office, [{"key": "objeto"}, CERCAS, {"key": "resp"}, {"key": "vig"}])
    assert [c["title"] for c in out["data"]["clauses"]][1] == "Cercas e porteiras"
    prev = office.app.post(f"{BASE}/comodato/previa", data={"csrf_token": office.csrf, "clauses": json.dumps([CERCAS, {"key": "objeto"}])})
    assert prev.headers["content-type"] == "application/pdf" and "O COMODATÁRIO cuida das cercas da Fazenda Água Limpa." in _flat(prev.content)
    page = office.post(f"{BASE}/comodato/aprovar", note="Cláusula de cercas.").json()["page"]
    kind = _kind(page)
    assert kind["active"]["number"] == 2 and kind["active"]["note"] == "Cláusula de cercas." and kind["active"]["diff"]["added"] == 1
    assert [v["status"] for v in kind["versions"]] == ["ativo", "anterior"]
    assert kind["active"]["clauses"][1] == {"title": "Cercas e porteiras", "origin": "Incluída na versão 2"}
    # contrato novo usa a versão 2; o emitido continua com o texto da versão 1
    p2 = office.prop(office.paulo, name="Sítio Recanto", registration="10.002")
    new = office.cede(p2, office.carlos, [office.paulo]).json()["cession_id"]
    db = _db(office)
    data = area_cessions.contract_data(db, Scope(1, ADMIN), area_cessions.get_cession(db, Scope(1, ADMIN), new))
    assert data["template_label"] == "Contrato padrão · versão 2"
    html = office.app.get(f"/sisgeo/cessoes/{new}/clausulas").text
    payload = json.loads(html.split("data-ccl-data>", 1)[1].split("</script>", 1)[0])
    assert payload["base_label"] == "Contrato padrão · versão 2" and payload["model"][1]["title"] == "Cercas e porteiras"
    assert "Cláusula segunda · Cercas e porteiras" in _emitted(office, new)
    assert "Cercas e porteiras" not in _flat(office.app.get(f"/sisgeo/cessoes/{cid}/contrato").content)


def test_rascunho_sem_mudancas_acompanha_o_padrao_novo(office):  # noqa: F811
    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    _draft(office, [CERCAS, {"key": "objeto"}, {"key": "resp"}, {"key": "vig"}])
    office.post(f"{BASE}/comodato/aprovar")
    db = _db(office)
    assert area_cessions.get_cession(db, Scope(1, ADMIN), cid).template_id == _kind(tpl.overview(db, Scope(1, ADMIN)))["active"]["id"]
    assert "Cláusula primeira · Cercas e porteiras" in _emitted(office, cid)


def test_voltar_a_usar_descartar_e_comecar_de_uma_versao(office):  # noqa: F811
    _draft(office, [CERCAS, {"key": "objeto"}])
    page = office.post(f"{BASE}/comodato/aprovar").json()["page"]
    v1 = next(v for v in _kind(page)["versions"] if v["number"] == 1)
    page = office.post(f"{BASE}/versoes/{v1['id']}/usar").json()["page"]
    assert _kind(page)["active"]["number"] == 1 and len(_kind(page)["versions"]) == 2
    office.post(f"{BASE}/versoes/{v1['id']}/rascunho")
    page = tpl.overview(_db(office), Scope(1, ADMIN))
    assert _kind(page)["draft"]["number"] == 3
    page = office.post(f"{BASE}/comodato/descartar").json()["page"]
    assert _kind(page)["draft"] is None and [v["number"] for v in _kind(page)["versions"]] == [2, 1]
    pdf = office.app.get(f"{BASE}/versoes/{v1['id']}/pdf")
    assert pdf.headers["content-type"] == "application/pdf" and "João da Silva" in _flat(pdf.content)


def test_excluir_a_versao_em_uso_pede_outra_e_a_unica_nao_sai(office):  # noqa: F811
    page = tpl.overview(_db(office), Scope(1, ADMIN))
    only = _kind(page, "parceria")["active"]["id"]
    refused = office.app.post(f"{BASE}/versoes/{only}/excluir", data={"csrf_token": office.csrf})
    assert refused.status_code == 422 and "único contrato padrão de parceria" in refused.json()["message"]
    # contrato emitido com a versão 2 guarda o texto quando a versão 2 sai
    _draft(office, [CERCAS, {"key": "objeto"}, {"key": "resp"}, {"key": "vig"}])
    page = office.post(f"{BASE}/comodato/aprovar").json()["page"]
    v2, v1 = _kind(page)["versions"]
    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    office.post(f"/sisgeo/cessoes/{cid}/estado-civil", client_id=office.paulo, marital_status="Solteiro")
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    page = office.post(f"{BASE}/versoes/{v2['id']}/excluir", replacement=str(v1["id"])).json()["page"]
    assert [v["number"] for v in _kind(page)["versions"]] == [1] and _kind(page)["active"]["number"] == 1
    db = _db(office)
    c = area_cessions.get_cession(db, Scope(1, ADMIN), cid)
    assert c.template_id is None and c.clauses[0]["title"] == "Cercas e porteiras"
    assert "Cláusula primeira · Cercas e porteiras" in _flat(office.app.get(f"/sisgeo/cessoes/{cid}/contrato").content)


def test_outro_usuario_nao_ve_o_padrao_da_empresa_alheia(office):  # noqa: F811
    _draft(office, [CERCAS, {"key": "objeto"}])
    db = _db(office)
    mine = tpl.draft(db, Scope(1, ADMIN), "comodato")
    assert mine is not None and tpl.draft(db, Scope(1, OTHER), "comodato") is None
    with pytest.raises(AreaRecordError):
        tpl.get(db, Scope(1, OTHER), mine.id)


def test_paginas_tem_estilos_e_menu():
    js = open("app/static/js/sisgeo_configuracoes_contratos.js", encoding="utf-8").read()
    assert "Começar rascunho a partir desta" in js and "não pode ser excluído" in js
    layout = open("app/templates/area_analysis_layout.html", encoding="utf-8").read()
    assert "ax_item('configuracoes', 'Configurações', '/sisgeo/configuracoes'" in layout
