"""Cessão do imóvel no SiSGeo: proprietários em condomínio, comodato/arrendamento/parceria e o contrato emitido."""

import json
from datetime import date, timedelta

import pytest

from app.db.session import get_db
from app.services import area_cession_pdf, area_cessions
from app.services.area_records import Scope
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401
from test_area_livestock import _pdf_text

ADDRESS = {"street": "Rua das Flores", "number": "31", "district": "Centro", "city": "Guanambi", "state": "BA", "postal_code": "46430-000"}


class Office:
    def __init__(self, app, email=ADMIN):
        self.app = app
        self.csrf = app.post("/test-session", params={"email": email}).json()["csrf_token"]

    def client(self, name, doc, **extra):
        data = {"csrf_token": self.csrf, "name": name, "document": doc, "id_doc_type": "rg", "id_doc_number": "1234567", "id_doc_issuer": "SSP", "id_doc_issuer_state": "BA", **ADDRESS, **extra}
        reply = self.app.post("/sisgeo/clientes/salvar", data=data)
        assert reply.status_code == 200, reply.text
        return reply.json()["id"]

    def prop(self, client_id, **extra):
        data = {"csrf_token": self.csrf, "dados": "{}", "name": "Fazenda Lagoa Serena", "client_id": client_id, "location": "Carinhanha, BA",
                "declared_area_ha": "229,39", "registration": "10.001", "registry_office": "Registro de Imóveis de Carinhanha", **extra}
        self.app.post("/sisgeo/imoveis/salvar", data=data)
        return next(p for p in self.records()["properties"] if p["name"] == data["name"])["id"]

    def records(self):
        db = next(self.app.app.dependency_overrides[get_db]())
        from app.services import area_records

        return area_records.reports_overview(db, Scope(1, ADMIN))

    def post(self, path, **data):
        return self.app.post(path, data={"csrf_token": self.csrf, **{k: json.dumps(v) if isinstance(v, (list, dict)) else v for k, v in data.items()}})

    def cede(self, prop, lessee, grantors, **extra):
        today = date.today()
        data = {"kind": "comodato", "lessee_id": lessee, "grantors": grantors, "whole": "1", "start": (today - timedelta(days=10)).strftime("%d/%m/%Y"),
                "end": today.replace(year=today.year + 10).strftime("%d/%m/%Y"), "uses": ["Agricultura", "Pecuária"], "improvements": ["Casas", "Curral"], **extra}
        return self.post(f"/sisgeo/imoveis/{prop}/cessoes/salvar", **data)


@pytest.fixture
def office(area_app):  # noqa: F811
    o = Office(area_app)
    o.paulo = o.client("Paulo Exemplo", "111.444.777-35", marital_status="Solteiro")
    o.lucia = o.client("Lúcia Exemplo", "529.982.247-25", marital_status="Solteira")
    o.rafa = o.client("Rafael Exemplo", "390.533.447-05")
    o.carlos = o.client("Carlos Exemplo", "123.456.789-09", marital_status="Casado")
    o.p = o.prop(o.paulo)
    return o


def test_owners_must_sum_100_and_first_stays_as_client(office):
    bad = office.post(f"/sisgeo/imoveis/{office.p}/proprietarios", owners=[{"client_id": office.paulo, "share": "50"}, {"client_id": office.lucia, "share": "40"}])
    assert bad.status_code == 422 and "somam 90%" in bad.json()["message"]
    ok = office.post(f"/sisgeo/imoveis/{office.p}/proprietarios", owners=[{"client_id": office.lucia, "share": "33,34"}, {"client_id": office.paulo, "share": "33,33"},
                                                                         {"client_id": office.rafa, "share": "33,33"}]).json()
    assert [o["name"] for o in ok["data"]["owners"]] == ["Lúcia Exemplo", "Paulo Exemplo", "Rafael Exemplo"]
    prop = next(p for p in ok["records"]["properties"] if p["id"] == office.p)
    assert prop["client_id"] == office.lucia and prop["owner_ids"] == [office.lucia, office.paulo, office.rafa]


def test_cession_validations(office):
    assert "pelo menos um" in office.cede(office.p, office.carlos, []).json()["message"]
    assert "si mesmo" in office.cede(office.p, office.paulo, [office.paulo]).json()["message"]
    assert "passa da área" in office.cede(office.p, office.carlos, [office.paulo], whole="0", area_ha="300").json()["message"]
    assert "depois do início" in office.cede(office.p, office.carlos, [office.paulo], start="01/01/2030", end="01/01/2029").json()["message"]
    assert "valor do arrendamento" in office.cede(office.p, office.carlos, [office.paulo], kind="arrendamento").json()["message"]
    first = office.cede(office.p, office.carlos, [office.paulo], whole="0", area_ha="200").json()
    assert first["ok"] and first["data"]["cessions"][0]["area_label"].startswith("200,00")
    over = office.cede(office.p, office.lucia, [office.paulo], whole="0", area_ha="40")
    assert over.status_code == 422 and "Sobram 29,39" in over.json()["message"]


def test_checks_ask_marital_status_and_emit_after_fixing(office):
    office.post(f"/sisgeo/imoveis/{office.p}/proprietarios", owners=[{"client_id": office.paulo, "share": "50"}, {"client_id": office.rafa, "share": "50"}])
    out = office.cede(office.p, office.carlos, [office.paulo, office.rafa]).json()
    cid = out["cession_id"]
    block = [c for c in out["checks"] if c["block"]]
    assert len(block) == 1 and block[0]["fix"] == {"kind": "marital", "client_id": office.rafa, "name": "Rafael Exemplo"}
    assert any("2 comodantes somam 100%" in c["title"] for c in out["checks"])
    refused = office.post(f"/sisgeo/cessoes/{cid}/emitir")
    assert refused.status_code == 422 and "estado civil" in refused.json()["message"]
    assert office.app.get(f"/sisgeo/cessoes/{cid}/contrato").status_code == 409
    fixed = office.post(f"/sisgeo/cessoes/{cid}/estado-civil", client_id=office.rafa, marital_status="Solteiro").json()
    assert not any(c["block"] for c in fixed["checks"])
    assert next(c for c in fixed["records"]["clients"] if c["id"] == office.rafa)["marital_status"] == "Solteiro"
    emitted = office.post(f"/sisgeo/cessoes/{cid}/emitir").json()
    assert emitted["data"]["cessions"][0]["status"] == "emitido"
    pdf = office.app.get(f"/sisgeo/cessoes/{cid}/contrato")
    assert pdf.status_code == 200 and pdf.headers["content-type"] == "application/pdf"
    pages, text = _pdf_text(pdf.content)
    assert pages >= 2
    for piece in ("Contrato de comodato rural", "Paulo Exemplo", "Rafael Exemplo", "Carlos Exemplo", "Comodatário", "Comarca de Carinhanha (BA)", "1.439", "3 vias", "Testemunha"):
        assert piece in text, piece


def test_signed_pdf_end_and_renew(office):
    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    bad = office.app.post(f"/sisgeo/cessoes/{cid}/assinado", data={"csrf_token": office.csrf}, files={"arquivo": ("a.png", b"png", "image/png")})
    assert bad.status_code == 422
    ok = office.app.post(f"/sisgeo/cessoes/{cid}/assinado", data={"csrf_token": office.csrf}, files={"arquivo": ("assinado.pdf", b"%PDF-1.4 x", "application/pdf")}).json()
    assert ok["data"]["cessions"][0]["status"] == "assinado"
    assert office.app.get(f"/sisgeo/cessoes/{cid}/assinado").content == b"%PDF-1.4 x"
    assert "já está assinado" in office.cede(office.p, office.carlos, [office.paulo], id=cid).json()["message"]
    renewed = office.post(f"/sisgeo/cessoes/{cid}/renovar").json()
    assert renewed["data"]["cessions"][0]["status"] == "rascunho" and len(renewed["data"]["cessions"]) == 2
    office.post(f"/sisgeo/cessoes/{renewed['cession_id']}/excluir")
    ended = office.post(f"/sisgeo/cessoes/{cid}/encerrar", on=date.today().strftime("%d/%m/%Y")).json()
    assert ended["data"]["cessions"][0]["state"] == "encerrada"


def test_client_sees_ceded_property_and_glebas_and_livestock_accept_it(office):
    office.cede(office.p, office.carlos, [office.paulo])
    db = next(office.app.app.dependency_overrides[get_db]())
    from app.services import area_records

    mine = area_records.client_overview(db, Scope(1, ADMIN), office.carlos)
    assert [p["id"] for p in mine["properties"]] == [office.p]
    assert office.carlos in mine["properties"][0]["lessee_ids"]
    assert area_cessions.usable_property_ids(db, Scope(1, ADMIN), office.carlos) == {office.p}


def test_signed_contract_is_deleted_only_without_livestock_or_glebas(office):
    from app.models.area_livestock import AreaLivestockGroup

    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    office.post(f"/sisgeo/cessoes/{cid}/emitir")
    db = next(office.app.app.dependency_overrides[get_db]())
    db.add(AreaLivestockGroup(organization_id=1, client_id=office.carlos, property_id=office.p, place="Fazenda", species="Bovino", category="Vaca", quantity=12, unit_value=3000, created_by=ADMIN))
    db.commit()
    card = office.records()["properties"][0]["cessions"][0]
    assert card["links"] == ["12 semoventes"]
    blocked = office.post(f"/sisgeo/cessoes/{cid}/excluir").json()
    assert blocked["ok"] is False and "12 semoventes" in blocked["message"]
    db.query(AreaLivestockGroup).delete()
    db.commit()
    gone = office.post(f"/sisgeo/cessoes/{cid}/excluir").json()
    assert gone["ok"] and gone["message"] == "Contrato de cessão excluído." and gone["data"]["cessions"] == []


def test_areas_keep_four_decimals_like_the_registry():
    from app.services.area_records import fmt_ha, parse_ha

    assert parse_ha("150,4322", "área") == 150.4322
    assert fmt_ha(150.4322, 4) == "150,4322 ha" and fmt_ha(150.4322) == "150,43 ha"
    assert area_cession_pdf.ha_label(150.4322) == "150,4322 hectares"


def test_other_user_does_not_reach_the_cession(office):
    cid = office.cede(office.p, office.carlos, [office.paulo]).json()["cession_id"]
    db = next(office.app.app.dependency_overrides[get_db]())
    from app.services.area_records import AreaRecordError

    with pytest.raises(AreaRecordError):
        area_cessions.get_cession(db, Scope(1, OTHER), cid)


@pytest.mark.parametrize("kind,extra,piece", [
    ("arrendamento", {"price": {"value": "R$ 12.000,00 por ano", "payment": "Em dinheiro", "readjust": "Pelo IPCA", "due": "todo dia 30 de junho", "place": "Guanambi"}}, "Preço e pagamento"),
    ("parceria", {"price": {"share": "20", "delivery": "na colheita"}}, "Partilha da produção"),
])
def test_contract_texts_follow_the_kind(kind, extra, piece):
    labels = area_cessions.KINDS[kind]
    person = {"name": "Fulano de Tal", "document_label": "123.456.789-09", "marital_status": "Casado", "identity": "1234567 SSP/BA", "address": "Rua A, 1 · Guanambi, BA"}
    data = {"kind": kind, "labels": labels, "grantors": [person], "lessee": {**person, "name": "Beltrano"},
            "property": {"name": "Fazenda X", "location": "Guanambi, BA", "access": "", "total": 100.0, "parcels": [{"registration": "1", "office": "Cartório"}]},
            "area_ha": 50.0, "uses": ["Agricultura"], "improvements": [], "start": date(2026, 1, 1), "end": date(2031, 1, 1), "harvests": area_cessions.harvests(date(2026, 1, 1), date(2031, 1, 1)),
            "witnesses": [], "sign_place": "Guanambi, BA", "sign_date": date(2026, 1, 1), "company": {"name": "Exemplo Rural", "document": "", "city": "", "technician": None}, "logo": None, **extra}
    _, text = _pdf_text(area_cession_pdf.build(data))
    assert f"Contrato de {labels[0].lower()} rural" in text and piece in text and labels[2] in text


def test_glebas_beneficiary_is_who_uses_the_property(office):
    from app.models import AreaProperty
    from app.services import area_glebas

    db = next(office.app.app.dependency_overrides[get_db]())
    prop = db.get(AreaProperty, office.p)
    assert area_glebas.overview(db, Scope(1, ADMIN), prop)["client"]["name"] == "Paulo Exemplo"
    office.cede(office.p, office.carlos, [office.paulo])
    db.expire_all()
    assert area_glebas.overview(db, Scope(1, ADMIN), prop)["client"]["name"] == "Carlos Exemplo"


def test_property_page_loads_the_cession_screen(office):
    html = office.app.get("/sisgeo/imoveis").text
    assert "sisgeo_cessao.js" in html and "sisgeo_cessao.css" in html


def test_comodato_tem_as_clausulas_do_modelo_do_banco():
    """Modelo de comodato usado nos bancos: preâmbulo, proteção social (art. 13, VII), devolução imediata e herdeiros em caso de falecimento."""
    labels = area_cessions.KINDS["comodato"]
    person = {"name": "João da Silva", "document_label": "123.456.789-09", "marital_status": "Casado", "identity": "1234567 SSP/BA", "address": "Rua A, 1 · Piatã, BA"}
    data = {"kind": "comodato", "labels": labels, "grantors": [person, {**person, "name": "Ana da Silva"}], "lessee": {**person, "name": "Pedro da Silva"},
            "property": {"name": "Fazenda Água Limpa", "location": "Piatã, BA", "access": "", "total": 100.0, "parcels": [{"registration": "1.234", "office": "Cartório"}]},
            "area_ha": 100.0, "uses": ["Agricultura", "Pecuária"], "improvements": ["Casas"], "start": date(2026, 1, 1), "end": date(2031, 1, 1),
            "harvests": area_cessions.harvests(date(2026, 1, 1), date(2031, 1, 1)), "witnesses": [], "sign_place": "Piatã, BA", "sign_date": date(2026, 1, 1),
            "company": {"name": "", "document": "", "city": "", "technician": None}, "logo": None, "price": {}}
    textos = dict(area_cession_pdf._clauses(data))
    assert any("totalidade da produção" in t for t in textos["Objeto"])
    resp = " ".join(textos["Responsabilidades do comodatário"])
    assert "incisos II, III, IV, V e VI" in resp and "inciso VII" in resp
    vig = textos["Vigência"]
    assert len(vig) == 5 and any("devolvidos de imediato" in t for t in vig) and any("falecimento" in t for t in vig)
    _, text = _pdf_text(area_cession_pdf.build(data))
    assert "certo e ajustado" in " ".join(text.split())
