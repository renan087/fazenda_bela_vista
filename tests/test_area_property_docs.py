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
