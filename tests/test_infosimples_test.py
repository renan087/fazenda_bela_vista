"""Teste da emissão automática (janela da página Documentos): emite pela InfoSimples, guarda o PDF à parte e não mexe no dossiê."""

import httpx
import pytest

from app.core.config import get_settings
from app.db.session import get_db
from app.services import infosimples_test, sisgeo_credits
from test_area_analysis import ADMIN, area_app  # noqa: F401

PDF = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"


@pytest.fixture
def te(area_app, monkeypatch):  # noqa: F811
    s = get_settings()
    for k in ("infosimples_caf_enabled", "infosimples_ibama_cne_enabled", "infosimples_cnd_federal_enabled", "infosimples_ccir_enabled"):
        monkeypatch.setattr(s, k, True)
    monkeypatch.setattr(s, "infosimples_api_token", "tok_teste")
    st = {"posts": [], "code": 200, "billable": True}

    class Fake:
        def post(self, url, data=None):
            st["posts"].append((url, dict(data)))
            body = {"code": st["code"], "code_message": "falha", "header": {"billable": st["billable"], "price": "0.2"},
                    "data": [{}], "site_receipts": ["https://storage.googleapis.com/infosimples-output/x.pdf"]}
            return httpx.Response(200, json=body, request=httpx.Request("POST", url))

        def get(self, url, **_):
            return httpx.Response(200, content=PDF, request=httpx.Request("GET", url))

        def close(self):
            pass

    monkeypatch.setattr(infosimples_test.httpx, "Client", lambda *a, **k: Fake())
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "João da Silva", "document": "529.982.247-25",
                                                         "birth_date": "10/05/1970"}).json()["id"]
    area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "dados": "{}", "name": "Fazenda Angico", "client_id": cid,
                                                  "location": "Carinhanha, BA", "ccir_number": "9501234567890"})
    db = next(area_app.app.dependency_overrides[get_db]())
    sisgeo_credits.add_credits(db, 1, 10, kind="compra", actor_email=ADMIN)
    st.update(csrf=csrf, cid=cid, db=db)
    return st


def test_lists_every_enabled_certificate_with_what_is_missing(area_app, te):  # noqa: F811
    d = area_app.get(f"/sisgeo/clientes/{te['cid']}/teste-emissao").json()["data"]
    keys = [i["key"] for i in d["itens"]]
    assert keys == ["caf", "cne", "cnd_cpf", "ccir:1", "cnd_itr:1"]
    assert all(i["ligada"] and not i["falta"] for i in d["itens"][:4]) and d["credits_balance"] == 10
    assert "CIB" in d["itens"][4]["falta"]  # sem CIB no cadastro e com a chave do ITR desligada
    assert "52998224725" not in str(d)  # o CPF só aparece mascarado


def test_emits_keeps_pdf_apart_and_does_not_touch_the_dossier(area_app, te):  # noqa: F811
    for key in ("caf", "cne", "cnd_cpf", "ccir:1"):
        r = area_app.post(f"/sisgeo/clientes/{te['cid']}/teste-emissao/emitir", data={"csrf_token": te["csrf"], "key": key, "consent": "1"})
        assert r.status_code == 200, r.text
        res = r.json()["data"]["resultado"]
        assert res["ok"] and res["has_pdf"]
        assert area_app.get(f"/sisgeo/teste-emissao/{res['id']}/pdf").content == PDF
    assert sisgeo_credits.get_balance(te["db"], 1) == 6
    sent = dict(te["posts"])
    assert any(v.get("birthdate") == "1970-05-10" for v in sent.values())
    # nada foi para o dossiê
    assert area_app.get("/sisgeo/imoveis/1/ccir/pdf").status_code == 404
    page = area_app.get(f"/sisgeo/clientes/{te['cid']}/teste-emissao").json()["data"]
    assert all(i["resultado"]["has_pdf"] for i in page["itens"][:4])


def test_needs_consent_and_refunds_when_not_billed(area_app, te):  # noqa: F811
    url = f"/sisgeo/clientes/{te['cid']}/teste-emissao/emitir"
    assert area_app.post(url, data={"csrf_token": te["csrf"], "key": "caf"}).status_code == 422
    te.update(code=605, billable=False)
    r = area_app.post(url, data={"csrf_token": te["csrf"], "key": "cne", "consent": "1"}).json()["data"]
    assert not r["resultado"]["ok"] and r["resultado"]["credits_charged"] == 0
    assert sisgeo_credits.get_balance(te["db"], 1) == 10
