"""Certidão do ITR pelo SiSGeo (receita-federal/nirf pelo CIB): PDF nos documentos do imóvel, créditos e estorno."""

import httpx
import pytest

from app.core.config import get_settings
from app.db.session import get_db
from app.services import itr_lookup, sisgeo_credits
from test_area_analysis import ADMIN, area_app  # noqa: F401

PDF = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"


@pytest.fixture
def itr(area_app, monkeypatch):  # noqa: F811
    s = get_settings()
    monkeypatch.setattr(s, "infosimples_itr_enabled", True)
    monkeypatch.setattr(s, "infosimples_api_token", "tok_teste")
    st = {"posts": [], "code": 200, "billable": True}

    class Fake:
        def post(self, url, data=None):
            st["posts"].append(dict(data))
            body = {"code": st["code"], "code_message": "falha", "header": {"billable": st["billable"], "price": "0.2"},
                    "data": [{"negativa": True, "validade_data": "16/06/2027"}], "site_receipts": ["https://storage.googleapis.com/infosimples-output/itr.pdf"]}
            return httpx.Response(200, json=body, request=httpx.Request("POST", url))

        def get(self, url, **_):
            return httpx.Response(200, content=PDF, request=httpx.Request("GET", url))

        def close(self):
            pass

    monkeypatch.setattr(itr_lookup.httpx, "Client", lambda *a, **k: Fake())
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "João da Silva", "document": "529.982.247-25"}).json()["id"]
    area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "dados": "{}", "name": "Fazenda Angico", "client_id": cid,
                                                  "location": "Carinhanha, BA", "itr_number": "AB.12C.345-6"})
    db = next(area_app.app.dependency_overrides[get_db]())
    sisgeo_credits.add_credits(db, 1, 3, kind="compra", actor_email=ADMIN)
    st.update(csrf=csrf, db=db)
    return st


def test_itr_goes_to_property_documents(area_app, itr):  # noqa: F811
    r = area_app.post("/sisgeo/imoveis/1/cnd-itr/emitir", data={"csrf_token": itr["csrf"], "consent": "1"})
    assert r.status_code == 200, r.text
    d = r.json()["data"]
    assert d["cnd_itr_doc"] and d["credits_balance"] == 2 and itr["posts"][0]["cib"] == "AB12C3456"
    assert area_app.get("/sisgeo/imoveis/1/cnd-itr/pdf").content == PDF


def test_itr_needs_consent_and_refunds_when_not_billed(area_app, itr):  # noqa: F811
    assert area_app.post("/sisgeo/imoveis/1/cnd-itr/emitir", data={"csrf_token": itr["csrf"]}).status_code == 422
    itr.update(code=605, billable=False)
    r = area_app.post("/sisgeo/imoveis/1/cnd-itr/emitir", data={"csrf_token": itr["csrf"], "consent": "1"})
    assert r.status_code == 504 and "Receita" in r.json()["message"]
    assert sisgeo_credits.get_balance(itr["db"], 1) == 3


def test_itr_line_in_the_test_window(area_app, itr):  # noqa: F811
    d = area_app.get("/sisgeo/clientes/1/teste-emissao").json()["data"]
    linha = next(i for i in d["itens"] if i["key"] == "cnd_itr:1")
    assert linha["ligada"] and not linha["falta"] and linha["alvo"] == "CIB AB12C3456"
