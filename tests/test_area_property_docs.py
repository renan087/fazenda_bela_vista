"""Documentos do imóvel no SiSGeo: versões ao trocar, histórico ao tirar, apagar de vez só administrador e linha do tempo."""

import json
from datetime import date, timedelta

import pytest

from app.db.session import get_db
from app.services import area_property_docs
from app.services.area_records import AreaRecordError, Scope
from app.models.area_record import AreaPropertyDocEvent
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401
from test_area_cessions import Office
from test_document_reader import MATRICULA, RECIBO, make_pdf


def _send(o, prop, pdf, tipo="", **extra):
    files = {"arquivo": ("doc.pdf", pdf, "application/pdf")}
    return o.app.post(f"/sisgeo/imoveis/{prop}/documentos/{'guardar' if tipo else 'ler'}", data={"csrf_token": o.csrf, "tipo": tipo, **extra}, files=files)


def _items(o, prop):
    return {i["kind"]: i for i in o.app.get(f"/sisgeo/imoveis/{prop}/documentos").json()["data"]["items"]}


def test_reads_without_saving_then_saves_versions_and_keeps_the_old_one(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    items = _items(o, prop)
    assert items["matricula:10001"]["status"] == "falta" and items["car_demonstrativo"]["status"] == "falta" and items["geo"]["status"] == "opcional"

    seen = _send(o, prop, make_pdf(MATRICULA)).json()["data"]
    assert seen["kind"] == "matricula:10001" and seen["read"] and "replaces" not in seen
    assert {f["key"]: f["value"] for f in seen["fields"]}["registro"] == "R-32"
    assert _items(o, prop)["matricula:10001"]["status"] == "falta"  # ler não guarda

    fields = {f["key"]: f["value"] for f in seen["fields"]}
    assert _send(o, prop, make_pdf(MATRICULA), "matricula:10001", campos=json.dumps(fields), lido="1").json()["data"]["version"] == 1
    newer = MATRICULA.replace("R-32-10.001 Compra e venda.", "R-32-10.001 Compra e venda.\nR-33-10.001 Hipoteca.")
    again = _send(o, prop, make_pdf(newer)).json()["data"]
    assert again["replaces"] == 1 and any(c["label"] == "Último registro" and c["after"] == "R-33" for c in again["changes"])
    fields = {f["key"]: f["value"] for f in again["fields"]}
    assert _send(o, prop, make_pdf(newer), "matricula:10001", campos=json.dumps(fields), lido="1").json()["data"]["version"] == 2

    item = _items(o, prop)["matricula:10001"]
    assert (item["version"], item["versions"]) == (2, 2)
    hist = o.app.get(f"/sisgeo/imoveis/{prop}/documentos/historico", params={"tipo": "matricula:10001"}).json()["data"]
    kinds = [e["kind"] for e in hist["events"]]
    assert kinds[0] == "lido" and kinds.count("trocado") == 1 and kinds.count("enviado") == 1 and hist["can_purge"]
    card = next(e["card"] for e in hist["events"] if e.get("card") and e["card"]["version"] == 1)
    assert card["status"] == "trocada" and card["can_restore"]
    assert o.app.get(f"/sisgeo/imoveis/{prop}/documentos/pdf", params={"tipo": "matricula:10001", "versao": "1"}).status_code == 200


def test_retire_restore_and_only_admin_purges_keeping_the_record(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    for _ in range(2):
        _send(o, prop, make_pdf(RECIBO), "car_recibo", campos=json.dumps({"number": "BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80"}))
    act = lambda **d: o.app.post(f"/sisgeo/imoveis/{prop}/documentos/acao", data={"csrf_token": o.csrf, "tipo": "car_recibo", **d})  # noqa: E731
    assert act(acao="tirar", motivo="Imóvel errado").json()["ok"]
    assert _items(o, prop)["car_recibo"]["status"] == "falta"
    assert act(acao="voltar", versao="1").json()["ok"]
    assert _items(o, prop)["car_recibo"]["version"] == 1

    db = next(o.app.app.dependency_overrides[get_db]())
    with pytest.raises(AreaRecordError):
        area_property_docs.purge(db, Scope(1, ADMIN), prop, "car_recibo", 2, by=OTHER, reason="", is_admin=False)

    assert act(acao="apagar", versao="2", motivo="outra_pessoa").json()["ok"]
    assert o.app.get(f"/sisgeo/imoveis/{prop}/documentos/pdf", params={"tipo": "car_recibo", "versao": "2"}).status_code == 404
    hist = o.app.get(f"/sisgeo/imoveis/{prop}/documentos/historico", params={"tipo": "car_recibo"}).json()["data"]
    kinds = [e["kind"] for e in hist["events"]]
    assert kinds[:3] == ["apagado", "voltou", "retirado"] and "Documento de outra pessoa" in hist["events"][0]["text"]
    assert act(acao="voltar", versao="2").status_code == 422


def test_old_ccir_upload_becomes_a_version_and_old_certificate_warns(area_app):  # noqa: F811
    from test_document_reader import CCIR

    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    up = lambda: o.app.post(f"/sisgeo/imoveis/{prop}/ccir/upload", data={"csrf_token": o.csrf}, files={"arquivo": ("c.pdf", make_pdf(CCIR), "application/pdf")})  # noqa: E731
    assert up().json()["ok"] and up().json()["ok"]
    assert _items(o, prop)["ccir"]["versions"] == 2

    old = (date.today() - timedelta(days=75)).strftime("%d/%m/%Y")
    _send(o, prop, make_pdf(MATRICULA), "matricula:10001", campos=json.dumps({"number": "10.001", "issued_on": old}))
    item = _items(o, prop)["matricula:10001"]
    assert item["status"] == "velho" and "75 dias" in item["sub"]
    hist = o.app.get(f"/sisgeo/imoveis/{prop}/documentos/historico", params={"tipo": "matricula:10001"}).json()["data"]
    assert hist["events"][0]["kind"] == "prazo"
    db = next(o.app.app.dependency_overrides[get_db]())
    assert db.query(AreaPropertyDocEvent).filter_by(kind="prazo").count() == 1


def _acao(o, prop, tipo, acao, **extra):
    return o.app.post(f"/sisgeo/imoveis/{prop}/documentos/acao", data={"csrf_token": o.csrf, "tipo": tipo, "acao": acao, **extra}).json()


def test_nao_se_aplica_e_voltar_a_pedir(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    antes = o.app.get(f"/sisgeo/imoveis/{prop}/documentos").json()["data"]
    assert _acao(o, prop, "car_demonstrativo", "dispensar", motivo="Usamos só o recibo")["ok"]
    depois = o.app.get(f"/sisgeo/imoveis/{prop}/documentos").json()["data"]
    it = {i["kind"]: i for i in depois["items"]}["car_demonstrativo"]
    assert it["status"] == "dispensado" and "Usamos só o recibo" in it["sub"] and depois["total"] == antes["total"] - 1
    assert not _acao(o, prop, "matricula:10001", "dispensar")["ok"]  # matrícula não "não se aplica": ou é do imóvel, ou não é
    assert _acao(o, prop, "car_demonstrativo", "pedir")["ok"]
    assert _items(o, prop)["car_demonstrativo"]["status"] == "falta"


def test_matricula_que_nao_e_do_imovel_sai_do_cadastro(area_app):  # noqa: F811
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    from app.models.area_record import AreaProperty

    db = next(o.app.app.dependency_overrides[get_db]())
    if True:
        p = db.get(AreaProperty, prop)
        p.registration = "10.001"
        p.parcels = [{"registration": "10.001", "book": "2"}, {"registration": "2.508", "book": ""}]
        db.commit()
    assert "matricula:2508" in _items(o, prop)
    out = _acao(o, prop, "matricula:2508", "nao_e")
    assert out["ok"] and out["data"]["matriculas"] == ["10.001"]
    assert "matricula:2508" not in _items(o, prop)
    db.expire_all()
    if True:
        p = db.get(AreaProperty, prop)
        assert [x["registration"] for x in p.parcels] == ["10.001"] and p.registration == "10.001"
    # com certidão guardada, primeiro tira da ficha
    _send(o, prop, make_pdf(MATRICULA), "matricula:10001", campos=json.dumps({"number": "10.001"}))
    assert not _acao(o, prop, "matricula:10001", "nao_e")["ok"]


def test_adicionar_outro_documento_e_outra_matricula(area_app):  # noqa: F811
    from test_certidao_escaneada import _png

    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    url = f"/sisgeo/imoveis/{prop}/documentos/adicionar"
    r = o.app.post(url, data={"csrf_token": o.csrf, "tipo": "contrato", "nome": "Contrato de arrendamento", "anexo": "0"},
                   files={"arquivo": ("c.png", _png(), "image/png")}).json()
    assert r["ok"] and r["data"]["kind"] == "outro:1" and r["data"]["label"] == "Contrato de arrendamento"
    it = _items(o, prop)["outro:1"]
    assert it["grupo"] == "outros" and it["status"] == "ok" and it["anexo"] is False
    assert o.app.get(f"/sisgeo/imoveis/{prop}/documentos/pdf", params={"tipo": "outro:1"}).content[:5] == b"%PDF-"  # foto vira PDF
    r2 = o.app.post(url, data={"csrf_token": o.csrf, "tipo": "outro", "nome": "Outorga INEMA"}, files={"arquivo": ("o.pdf", make_pdf(RECIBO), "application/pdf")}).json()
    assert r2["data"]["kind"] == "outro:2" and _items(o, prop)["outro:2"]["anexo"] is True
    m = o.app.post(url, data={"csrf_token": o.csrf, "tipo": "matricula", "matricula": "3.333"}, files={"arquivo": ("m.pdf", make_pdf(MATRICULA), "application/pdf")}).json()
    assert m["ok"] and m["data"]["kind"] == "matricula:3333" and "matricula:3333" in _items(o, prop)
    assert not o.app.post(url, data={"csrf_token": o.csrf, "tipo": "x"}, files={"arquivo": ("o.pdf", make_pdf(RECIBO), "application/pdf")}).json()["ok"]
    # tirar da ficha: some da lista
    assert _acao(o, prop, "outro:1", "tirar")["ok"] and "outro:1" not in _items(o, prop)
