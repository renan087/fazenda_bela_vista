"""Emissão do CCIR pelo SiSGeo (SNCR via Infosimples): taxa paga guarda o PDF no imóvel; em aberto, guarda o boleto; erro devolve o crédito."""

import httpx
import pytest

from app.core.config import get_settings
from app.db.session import get_db
from app.services import ccir_lookup, sisgeo_credits
from test_area_analysis import ADMIN, area_app  # noqa: F401

PDF = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"
BOLETO = b"%PDF-1.4\n% boleto\n%%EOF"


def _payload(pago: bool, code: int = 200, billable: bool = True):
    if code != 200:
        return {"code": code, "code_message": "falha", "errors": ["x"], "header": {"billable": billable, "price": "0"}, "data": []}
    return {
        "code": 200, "header": {"billable": True, "price": "0.2", "service": "sncr/ccir"}, "data_count": 1,
        "site_receipts": ["https://storage.googleapis.com/infosimples-output/ccir.pdf"],
        "data": [{
            "boleto_pdf": "https://storage.googleapis.com/infosimples-output/boleto.pdf",
            "dados_controle": {"numero_ccir": "12345678901", "data_vencimento": "31/01/2027", "data_geracao_ccir": "18/12/2026"},
            "situacao_ccir": "Emitido", "siuacao_pagamento": "Emissão Via Web", "numero_autenticidade": "ABC123",
            "taxa_servicos_cadastrais": {"valor_total": "*** QUITADO ***" if pago else "R$ 45,30", "normalizado_valor_total": 0.0 if pago else 45.3},
        }],
    }


@pytest.fixture
def ccir(area_app, monkeypatch):  # noqa: F811
    s = get_settings()
    monkeypatch.setattr(s, "infosimples_ccir_enabled", True)
    monkeypatch.setattr(s, "infosimples_api_token", "tok_teste")
    monkeypatch.setattr(s, "infosimples_ccir_credit_cost", 1)
    state = {"payload": _payload(True), "posts": []}

    class Fake:
        def post(self, url, data=None):
            state["posts"].append(dict(data))
            return httpx.Response(200, json=state["payload"], request=httpx.Request("POST", url))

        def get(self, url, **_):
            return httpx.Response(200, content=BOLETO if "boleto" in url else PDF, request=httpx.Request("GET", url))

        def close(self):
            pass

    monkeypatch.setattr(ccir_lookup.httpx, "Client", lambda *a, **k: Fake())
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "João da Silva", "document": "529.982.247-25"}).json()["id"]
    area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "dados": "{}", "name": "Fazenda Angico", "client_id": cid,
                                                  "location": "Carinhanha, BA", "ccir_number": "9501234567890"})
    db = next(area_app.app.dependency_overrides[get_db]())
    sisgeo_credits.add_credits(db, 1, 3, kind="compra", actor_email=ADMIN)
    state.update(csrf=csrf, db=db)
    return state


def _emit(app, st, consent="1"):
    return app.post("/sisgeo/imoveis/1/ccir/emitir", data={"csrf_token": st["csrf"], "consent": consent})


def test_ccir_paid_goes_to_property_documents(area_app, ccir):  # noqa: F811
    r = _emit(area_app, ccir)
    assert r.status_code == 200, r.text
    d = r.json()["data"]
    assert d["pago"] is True and d["credits_balance"] == 2 and d["ccir_doc"]
    sent = ccir["posts"][0]
    assert sent["codigo_imovel"] == "950.123.456.789-0" and sent["uf_sede"] == "BA" and sent["municipio_sede"] == "CARINHANHA"
    assert sent["cpf_titular"] == "52998224725"
    assert area_app.get("/sisgeo/imoveis/1/ccir/pdf").content == PDF
    assert area_app.get("/sisgeo/imoveis/1/ccir/boleto").status_code == 404


def test_ccir_unpaid_keeps_the_boleto(area_app, ccir):  # noqa: F811
    ccir["payload"] = _payload(False)
    d = _emit(area_app, ccir).json()["data"]
    assert d["pago"] is False and d["has_boleto"] and d["valor_total"] == "R$ 45,30" and d["vencimento"] == "31/01/2027"
    assert not d.get("ccir_doc")
    b = area_app.get("/sisgeo/imoveis/1/ccir/boleto")
    assert b.status_code == 200 and b.content == BOLETO and "boleto_ccir_9501234567890.pdf" in b.headers["content-disposition"]
    assert area_app.get("/sisgeo/imoveis/1/ccir/pdf").status_code == 404


def test_ccir_needs_consent_and_refunds_when_not_billed(area_app, ccir):  # noqa: F811
    assert _emit(area_app, ccir, consent="").status_code == 422
    ccir["payload"] = _payload(True, code=612, billable=False)
    r = _emit(area_app, ccir)
    assert r.status_code == 422 and "INCRA" in r.json()["message"]
    assert sisgeo_credits.get_balance(ccir["db"], 1) == 3


def test_ccir_code_format_and_paid_rule():
    assert ccir_lookup.format_codigo("950.123.456.789-0") == "950.123.456.789-0"
    assert ccir_lookup.format_codigo("123") == ""
    assert ccir_lookup.is_paid({"valor_total": "*** QUITADO ***"})
    assert not ccir_lookup.is_paid({"valor_total": "R$ 10,00", "normalizado_valor_total": 10})


def test_ccir_paid_by_the_pdf_itself_and_wrong_property_is_not_saved(area_app, ccir, monkeypatch):  # noqa: F811
    from types import SimpleNamespace

    # o JSON veio sem "QUITADO", mas o certificado diz que a taxa foi paga
    ccir["payload"] = _payload(False)
    monkeypatch.setattr(ccir_lookup, "_pdf_text", lambda pdf: "CERTIFICADO DE CADASTRO DE IMÓVEL RURAL ... VALOR TOTAL *** QUITADO ***")
    monkeypatch.setattr(ccir_lookup, "read_document", lambda pdf, kind: SimpleNamespace(number="950.123.456.789-0"))
    d = _emit(area_app, ccir).json()["data"]
    assert d["pago"] is True and d["ccir_doc"]

    # o INCRA devolveu o certificado de outro imóvel: não troca o PDF guardado
    monkeypatch.setattr(ccir_lookup, "read_document", lambda pdf, kind: SimpleNamespace(number="111.222.333.444-5"))
    d2 = _emit(area_app, ccir).json()["data"]
    assert d2["pago"] is False and not d2.get("ccir_doc")
    assert d2["has_ccir"] and d2["codigo_lido"] == "111.222.333.444-5"
    got = area_app.get("/sisgeo/imoveis/1/ccir/recebido")  # a consulta foi cobrada: o PDF recebido fica para baixar
    assert got.status_code == 200 and got.content == PDF and "ccir_recebido_9501234567890.pdf" in got.headers["content-disposition"]
