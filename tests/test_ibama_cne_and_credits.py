"""Testes unitários da Carteira de Créditos ASTEC e das 2 modalidades IBAMA (triagem gratuita + CNE PDF)."""
from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import Settings
from app.db.base import Base
from app.models.ibama_cne import IbamaCneConsultation
from app.services import ibama_cne_lookup as ib
from app.services import sisgeo_credits as sc

VALID_CPF = "52998224725"
VALID_CNPJ = "11222333000181"


def _make_db():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    return sessionmaker(bind=engine)()


def _settings(**overrides):
    defaults = {
        "secret_key": "chave_secreta_padrao_teste",
        "infosimples_cpf_hash_key": "chave_hmac_ibama_teste",
        "infosimples_api_token": "tok_secreto_teste_nao_vazar",
        "infosimples_ibama_cne_enabled": True,
        "infosimples_ibama_cne_cache_days": 15,
        "infosimples_ibama_cne_credit_cost": 1,
        "infosimples_caf_timeout_s": 45,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _cne_ok_payload(*, negativa: bool = True, with_receipt: bool = True):
    payload = {
        "code": 200,
        "code_message": "A requisição foi processada com sucesso.",
        "errors": [],
        "header": {"billable": True, "price": "0.08", "service": "ibama/certidao-embargos"},
        "data_count": 1,
        "data": [
            {
                "conseguiu_emitir_certidao_negativa": negativa,
                "numero": "CNE-2026-000987654" if negativa else "",
                "emissao_data": "13/12/2026",
                "validade_data": "12/01/2027" if negativa else "",
                "interessado": "PRODUTOR RURAL TESTE",
                "mensagem": "Nada consta em áreas embargadas." if negativa else "Foram encontrados embargos ativos.",
            }
        ],
    }
    if with_receipt:
        payload["site_receipts"] = ["https://storage.googleapis.com/infosimples-output/cne_teste.pdf"]
    return payload


class _FakeResp:
    def __init__(self, *, payload=None, content: bytes = b"", status_code: int = 200, content_type: str = "application/json"):
        self._payload = payload
        self.content = content
        self.status_code = status_code
        self.headers = {"content-type": content_type}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError("err", request=httpx.Request("GET", "https://example.test"), response=self)

    def json(self):
        return self._payload


class _FakeHttp:
    def __init__(self, *, post_resp=None, get_resp=None, post_exc=None, get_exc=None):
        self.post_resp = post_resp
        self.get_resp = get_resp
        self.post_exc = post_exc
        self.get_exc = get_exc
        self.post_calls = []
        self.get_calls = []

    def post(self, url, data=None, **kwargs):
        self.post_calls.append((url, data))
        if self.post_exc:
            raise self.post_exc
        return self.post_resp

    def get(self, url, params=None, **kwargs):
        self.get_calls.append((url, params))
        if self.get_exc:
            raise self.get_exc
        return self.get_resp


# --------------------------------------------------------------------------- Carteira de Créditos ASTEC

def test_wallet_add_consume_refund_and_isolation():
    db = _make_db()
    assert sc.get_balance(db, 10) == 0

    # Saldo insuficiente bloqueia com 402
    with pytest.raises(sc.InsufficientCreditsError) as exc:
        sc.consume_credits(db, 10, 1, service="ibama_cne", actor_email="tec@astec.com")
    assert exc.value.status_code == 402

    # Recarga para org 10 não afeta org 20
    assert sc.add_credits(db, 10, 5, kind="compra", description="Pacote 5 créditos", actor_email="admin@sisfarm.com") == 5
    assert sc.get_balance(db, 10) == 5
    assert sc.get_balance(db, 20) == 0

    # Consumo e estorno
    assert sc.consume_credits(db, 10, 2, service="ibama_cne", actor_email="tec@astec.com") == 3
    assert sc.refund_credits(db, 10, 2, service="ibama_cne", actor_email="tec@astec.com") == 5

    summary = sc.wallet_summary(db, 10)
    assert summary["balance"] == 5
    assert summary["total_purchased"] == 5
    assert summary["total_consumed"] == 0
    kinds = [e["kind"] for e in summary["entries"]]
    assert kinds == ["estorno", "consumo", "compra"]
    assert sc.list_all_balances(db) == {"10": 5}


# --------------------------------------------------------------------------- Forma 1: Triagem gratuita PAMGIA

def test_ibama_free_screening_nada_consta_and_embargos():
    # Nada consta (CPF)
    http_ok = _FakeHttp(get_resp=_FakeResp(payload={"features": []}))
    res = ib.query_ibama_embargos_free(VALID_CPF, client=http_ok)
    assert res["status"] == "nada_consta"
    assert res["total"] == 0
    assert res["credits_used"] == 0
    assert res["doc_type"] == "cpf"
    assert http_ok.get_calls[0][1]["where"] == f"cpf_cnpj_embargado='{VALID_CPF}'"

    # Com embargos (CNPJ)
    http_hit = _FakeHttp(
        get_resp=_FakeResp(
            payload={
                "features": [
                    {
                        "attributes": {
                            "num_tad": "123456-E",
                            "serie_tad": "A",
                            "dat_embargo": 1735689600000,
                            "nome_imovel": "Fazenda Teste",
                            "municipio": "Planalto",
                            "uf": "BA",
                            "qtd_area_embargada": 12.5,
                            "des_tad": "Desmatamento sem autorização",
                        }
                    }
                ]
            }
        )
    )
    res2 = ib.query_ibama_embargos_free(VALID_CNPJ, client=http_hit)
    assert res2["status"] == "embargos_encontrados"
    assert res2["total"] == 1
    assert res2["credits_used"] == 0
    assert res2["embargos"][0]["num_tad"] == "123456-E"
    assert res2["embargos"][0]["municipio"] == "Planalto"
    assert res2["embargos"][0]["area_embargada_ha"] == 12.5


def test_ibama_doc_validation():
    with pytest.raises(ib.IbamaCneError) as exc:
        ib.validate_cpf_or_cnpj("12345678900")
    assert exc.value.status_code == 422


# --------------------------------------------------------------------------- Forma 2: CNE Oficial PDF por créditos

def test_cne_disabled_by_default_in_settings():
    s = Settings(infosimples_api_token="tok_qualquer", _env_file=None)
    assert s.infosimples_ibama_cne_enabled is False
    assert ib.is_cne_configured(s) is False


def test_cne_requires_lgpd_and_credits_before_calling_api():
    db = _make_db()
    s = _settings()
    http = _FakeHttp(post_resp=_FakeResp(payload=_cne_ok_payload()))

    # Sem LGPD -> 422, nenhuma chamada externa
    with pytest.raises(ib.IbamaCneError) as exc_lgpd:
        ib.emit_ibama_cne(db, organization_id=1, document=VALID_CPF, consent_confirmed=False, requested_by="a@b.com", client=http, settings=s, check_service_status=False)
    assert exc_lgpd.value.status_code == 422
    assert len(http.post_calls) == 0

    # Saldo 0 -> 402, nenhuma chamada externa
    with pytest.raises(ib.IbamaCneError) as exc_bal:
        ib.emit_ibama_cne(db, organization_id=1, document=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=http, settings=s, check_service_status=False)
    assert exc_bal.value.status_code == 402
    assert len(http.post_calls) == 0


def test_cne_emit_downloads_pdf_debits_credit_and_caches_at_zero_cost():
    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 5, kind="compra", actor_email="admin@sisfarm.com")

    pdf_bytes = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"
    http = _FakeHttp(
        post_resp=_FakeResp(payload=_cne_ok_payload(negativa=True, with_receipt=True)),
        get_resp=_FakeResp(content=pdf_bytes, content_type="application/pdf"),
    )

    # 1ª emissão -> debita 1 crédito e baixa o PDF
    res1 = ib.emit_ibama_cne(
        db,
        organization_id=1,
        document=VALID_CPF,
        consent_confirmed=True,
        requested_by="tec@astec.com",
        client=http,
        settings=s,
        check_service_status=False,
    )
    assert res1["status"] == "negativa"
    assert res1["numero_certidao"] == "CNE-2026-000987654"
    assert res1["has_pdf"] is True
    assert res1["from_cache"] is False
    assert res1["credits_charged"] == 1
    assert res1["credits_balance"] == 4
    assert sc.get_balance(db, 1) == 4
    assert len(http.post_calls) == 1
    assert len(http.get_calls) == 1

    # PDF em cache servível sem gastar crédito
    cached_pdf = ib.get_cached_cne_pdf(db, 1, VALID_CPF, settings=s)
    assert cached_pdf is not None
    assert cached_pdf[0] == pdf_bytes
    assert cached_pdf[1] == "application/pdf"
    assert cached_pdf[2].endswith(".pdf")

    # CPF nunca armazenado em texto plano no banco
    row = db.query(IbamaCneConsultation).first()
    assert row is not None
    assert VALID_CPF not in row.doc_hash
    assert VALID_CPF not in str(row.payload)
    assert row.doc_masked == "***.982.247-**"

    # 2ª consulta dentro do prazo de cache -> 0 chamadas externas, 0 créditos gastos!
    res2 = ib.emit_ibama_cne(
        db,
        organization_id=1,
        document=VALID_CPF,
        consent_confirmed=True,
        requested_by="tec@astec.com",
        client=http,
        settings=s,
        check_service_status=False,
    )
    assert res2["from_cache"] is True
    assert res2["credits_charged"] == 0
    assert res2["credits_balance"] == 4
    assert sc.get_balance(db, 1) == 4
    assert len(http.post_calls) == 1


def test_cne_auto_refunds_credit_when_provider_error_not_billable():
    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 3, kind="compra", actor_email="admin@sisfarm.com")

    # Erro 605 (timeout na origem, billable=False) -> estorna automaticamente
    http_timeout = _FakeHttp(
        post_resp=_FakeResp(
            payload={
                "code": 605,
                "code_message": "Tempo limite excedido.",
                "header": {"billable": False, "price": "0.00"},
                "data": [],
            }
        )
    )
    with pytest.raises(ib.IbamaCneError) as exc:
        ib.emit_ibama_cne(
            db,
            organization_id=1,
            document=VALID_CPF,
            consent_confirmed=True,
            requested_by="tec@astec.com",
            client=http_timeout,
            settings=s,
            check_service_status=False,
        )
    assert exc.value.code == 605
    assert sc.get_balance(db, 1) == 3

    # Erro de rede (ReadTimeout) -> estorna automaticamente
    http_net = _FakeHttp(post_exc=httpx.ReadTimeout("timeout"))
    with pytest.raises(ib.IbamaCneError) as exc2:
        ib.emit_ibama_cne(
            db,
            organization_id=1,
            document=VALID_CPF,
            consent_confirmed=True,
            requested_by="tec@astec.com",
            client=http_net,
            settings=s,
            check_service_status=False,
        )
    assert exc2.value.status_code == 502
    assert sc.get_balance(db, 1) == 3


def test_cne_fail_fast_when_service_down_does_not_debit_credits():
    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 2, kind="compra", actor_email="admin@sisfarm.com")
    ib.clear_cne_status_cache()

    http_down = _FakeHttp(
        post_resp=_FakeResp(payload={"code": 200, "data": {"success_rate": 0.0, "paused": False}})
    )
    with pytest.raises(ib.IbamaCneError) as exc:
        ib.emit_ibama_cne(
            db,
            organization_id=1,
            document=VALID_CPF,
            consent_confirmed=True,
            requested_by="tec@astec.com",
            client=http_down,
            settings=s,
            check_service_status=True,
        )
    assert exc.value.status_code == 503
    assert sc.get_balance(db, 1) == 2
    # Somente a chamada gratuita de status foi feita (nenhuma chamada paga ao endpoint CNE)
    assert len(http_down.post_calls) == 1
    assert "api/admin/service" in http_down.post_calls[0][0]


# --------------------------------------------------------------------------- Upload manual gratuito de PDF da CNE

def test_save_manual_cne_pdf_extracts_metadata_and_charges_zero_credits():
    import zlib

    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 2, kind="compra", actor_email="admin@sisfarm.com")

    # PDF sintético contendo stream comprimido igual ao do IBAMA
    text_stream = (
        "Certidao de Embargo\n"
        "Numero da Certidao: ABCDEF1234567890\n"
        "Emitido em: 13/12/2026\n"
        "Validade ate: 12/01/2027\n"
        "NADA CONSTA NA LISTA DE EMBARGOS DO IBAMA\n"
    ).encode("latin-1")
    fake_pdf = b"%PDF-1.4\n1 0 obj\n<<>>\nstream\n" + zlib.compress(text_stream) + b"\nendstream\nendobj\n%%EOF"

    res = ib.save_manual_cne_pdf(
        db,
        organization_id=1,
        document=VALID_CPF,
        pdf_bytes=fake_pdf,
        filename="certidao_ibama.pdf",
        requested_by="tec@astec.com",
        settings=s,
    )
    assert res["status"] == "negativa"
    assert res["manual_upload"] is True
    assert res["has_pdf"] is True
    assert res["credits_charged"] == 0
    assert res["credits_balance"] == 2
    assert sc.get_balance(db, 1) == 2  # nenhum crédito consumido
    assert res["numero_certidao"] == "ABCDEF1234567890"
    assert res["emissao_data"] == "13/12/2026"
    assert res["validade_data"] == "12/01/2027"

    pdf_out = ib.get_cached_cne_pdf(db, 1, VALID_CPF, settings=s)
    assert pdf_out is not None
    assert pdf_out[0] == fake_pdf
    assert pdf_out[1] == "application/pdf"
    assert pdf_out[2] == "cne_ibama_ABCDEF1234567890.pdf"


def test_save_manual_cne_pdf_rejects_non_pdf_and_oversized():
    db = _make_db()
    s = _settings()

    with pytest.raises(ib.IbamaCneError) as exc1:
        ib.save_manual_cne_pdf(db, organization_id=1, document=VALID_CPF, pdf_bytes=b"<html>nao e pdf</html>", settings=s)
    assert exc1.value.status_code == 422

    with pytest.raises(ib.IbamaCneError) as exc2:
        ib.save_manual_cne_pdf(
            db,
            organization_id=1,
            document=VALID_CPF,
            pdf_bytes=b"%PDF-1.4\n" + b"0" * (ib.MAX_MANUAL_CNE_PDF_BYTES + 10),
            settings=s,
        )
    assert exc2.value.status_code == 422


# --------------------------------------------------------------------------- Anexo gratuito de PDF do CCIR por imóvel

def test_save_and_get_property_ccir_pdf():
    from test_document_reader import CCIR, make_pdf
    from app.models.area_record import AreaProperty
    from app.services import area_records as ar

    db = _make_db()
    prop = AreaProperty(organization_id=1, name="Fazenda Teste", location="Planalto/BA", ccir_number="1234567890123")
    db.add(prop)
    db.commit()
    db.refresh(prop)

    fake_pdf = make_pdf(CCIR.replace("EXERCÍCIO 2026", "EXERCÍCIO 2025/2026"))

    doc = ar.save_property_ccir_pdf(db, 1, prop.id, pdf_bytes=fake_pdf, filename="ccir.pdf", user_email="tec@astec.com")
    assert doc["doc_kind"] == "ccir"
    assert doc["year_ref"] == "2025/2026"
    assert doc["doc_number"] == "1234567890123"  # o código do próprio certificado, só com os números
    assert ar.fmt_ccir(doc["doc_number"]) == "123.456.789.012-3"  # a pontuação é só da tela
    saved = ar.save_property(db, 1, {"ccir_number": "987.654.321.098-7"}, prop_id=prop.id)
    assert saved.ccir_number == "9876543210987"  # o cadastro também grava só os números
    assert doc["file_name"] == "ccir_1234567890123.pdf"

    got = ar.get_property_ccir_pdf(db, 1, prop.id)
    assert got is not None
    assert got[0] == fake_pdf
    assert got[1] == "application/pdf"

    # Rejeita arquivo que não é PDF
    with pytest.raises(ar.AreaRecordError):
        ar.save_property_ccir_pdf(db, 1, prop.id, pdf_bytes=b"texto comum", filename="x.txt", user_email="tec@astec.com")


def test_save_and_get_property_cnd_itr_pdf():
    from test_document_reader import CND_ITR, make_pdf
    from app.models.area_record import AreaProperty
    from app.services import area_records as ar

    db = _make_db()
    prop = AreaProperty(organization_id=1, name="Fazenda Teste", location="Planalto/BA", itr_number="1.234.567-8")
    db.add(prop)
    db.commit()
    db.refresh(prop)

    fake_pdf = make_pdf(CND_ITR)

    doc = ar.save_property_cnd_itr_pdf(db, 1, prop.id, pdf_bytes=fake_pdf, filename="cnd.pdf", user_email="tec@astec.com")
    assert doc["doc_kind"] == "cnd_itr"
    assert doc["year_ref"] == "03/05/2027"
    assert doc["doc_number"] == "A1B2.3C4D.5E6F.7081"
    assert doc["file_name"] == "cnd_itr_12345678.pdf"

    got = ar.get_property_cnd_itr_pdf(db, 1, prop.id)
    assert got is not None
    assert got[0] == fake_pdf
    assert got[1] == "application/pdf"

    with pytest.raises(ar.AreaRecordError):
        ar.save_property_cnd_itr_pdf(db, 1, prop.id, pdf_bytes=b"nao e pdf", filename="x.txt", user_email="tec@astec.com")


def test_document_reader_reads_ibama_cne_negative_and_positive(monkeypatch):
    from datetime import date
    from app.services import document_reader

    neg_txt = (
        "INSTITUTO BRASILEIRO DO MEIO AMBIENTE - IBAMA\n"
        "Certidão de Embargo\n"
        "Número da Certidão: URYCSY6ZWMXFK8E3\n"
        "Emitido em: 13/12/2026\n"
        "Validade até: 12/01/2027\n"
        "NADA CONSTA NA LISTA DE EMBARGOS DO IBAMA\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: neg_txt)
    r_neg = document_reader.read_document(b"%PDF-1.4\n%%EOF", "ibama_cne")
    assert r_neg.kind == "ibama_cne"
    assert r_neg.number == "URYCSY6ZWMXFK8E3"
    assert r_neg.issued_on == date(2026, 12, 13)
    assert r_neg.valid_until == date(2027, 1, 12)
    assert r_neg.extra["status"] == "negativa"

    pos_txt = (
        "Certidão de Embargo\n"
        "Número da Certidão: POS1234567890\n"
        "Emitido em: 13/12/2026\n"
        "CONSTAM EMBARGOS ativos — TERMO DE EMBARGO nº 998877\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: pos_txt)
    r_pos = document_reader.read_document(b"%PDF-1.4\n%%EOF", "ibama_cne")
    assert r_pos.extra["status"] == "positiva"
