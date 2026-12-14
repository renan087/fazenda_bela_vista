"""Testes unitários da CND Federal Pessoa Física (CPF) — Infosimples por créditos + upload gratuito."""
from __future__ import annotations

import zlib
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import Settings
from app.db.base import Base
from app.models.cnd_federal import CndFederalConsultation
from app.services import cnd_federal_lookup as cf
from app.services import sisgeo_credits as sc

VALID_CPF = "52998224725"


def _make_db():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    return sessionmaker(bind=engine)()


def _settings(**overrides):
    defaults = {
        "secret_key": "chave_secreta_teste",
        "infosimples_cpf_hash_key": "chave_hmac_cnd_teste",
        "infosimples_api_token": "tok_secreto_teste_nao_vazar",
        "infosimples_cnd_federal_enabled": True,
        "infosimples_cnd_federal_cache_days": 30,
        "infosimples_cnd_federal_credit_cost": 1,
        "infosimples_caf_timeout_s": 45,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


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
    def __init__(self, *, post_resp=None, get_resp=None, post_exc=None):
        self.post_resp = post_resp
        self.get_resp = get_resp
        self.post_exc = post_exc
        self.post_calls = []
        self.get_calls = []

    def post(self, url, data=None, **kwargs):
        self.post_calls.append((url, data))
        if self.post_exc:
            raise self.post_exc
        return self.post_resp

    def get(self, url, **kwargs):
        self.get_calls.append(url)
        return self.get_resp


def test_cnd_federal_disabled_by_default():
    s = Settings(infosimples_api_token="tok_qualquer", _env_file=None)
    assert s.infosimples_cnd_federal_enabled is False
    assert cf.is_cnd_configured(s) is False


def test_birthdate_normalization_and_validation():
    assert cf.normalize_birthdate("20/04/1985") == "1985-04-20"
    assert cf.normalize_birthdate("1985-04-20") == "1985-04-20"
    with pytest.raises(cf.CndFederalError):
        cf.normalize_birthdate("")
    with pytest.raises(cf.CndFederalError):
        cf.normalize_birthdate("31/02/1990")


def test_emit_cnd_cpf_debits_credit_downloads_pdf_and_caches_at_zero_cost():
    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 4, kind="compra", actor_email="admin@sisfarm.com")

    pdf_bytes = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"
    payload = {
        "code": 200,
        "code_message": "OK",
        "header": {"billable": True, "price": "0.32"},
        "data": [
            {
                "conseguiu_emitir_certidao_negativa": True,
                "certidao_codigo": "1A2B.3C4D.5E6F.7890",
                "emissao_data": "13/12/2026",
                "validade_data": "11/06/2027",
                "situacao": "Negativa",
                "mensagem": "Consta regularidade fiscal.",
            }
        ],
        "site_receipts": ["https://storage.googleapis.com/infosimples-output/cnd_cpf.pdf"],
    }
    http = _FakeHttp(
        post_resp=_FakeResp(payload=payload),
        get_resp=_FakeResp(content=pdf_bytes, content_type="application/pdf"),
    )

    res1 = cf.emit_cnd_cpf(
        db,
        organization_id=1,
        cpf=VALID_CPF,
        birthdate="20/04/1985",
        consent_confirmed=True,
        requested_by="tec@astec.com",
        client=http,
        settings=s,
        check_service_status=False,
    )
    assert res1["status"] == "negativa"
    assert res1["certidao_codigo"] == "1A2B.3C4D.5E6F.7890"
    assert res1["validade_data"] == "11/06/2027"
    assert res1["has_pdf"] is True
    assert res1["credits_charged"] == 1
    assert res1["credits_balance"] == 3
    assert http.post_calls[0][1]["birthdate"] == "1985-04-20"
    assert sc.get_balance(db, 1) == 3

    # CPF não fica em texto plano no banco
    row = db.query(CndFederalConsultation).first()
    assert row is not None
    assert VALID_CPF not in row.doc_hash
    assert VALID_CPF not in str(row.payload)

    # Reconsulta em cache -> 0 créditos
    res2 = cf.emit_cnd_cpf(
        db,
        organization_id=1,
        cpf=VALID_CPF,
        birthdate="20/04/1985",
        consent_confirmed=True,
        requested_by="tec@astec.com",
        client=http,
        settings=s,
        check_service_status=False,
    )
    assert res2["from_cache"] is True
    assert res2["credits_charged"] == 0
    assert sc.get_balance(db, 1) == 3
    assert len(http.post_calls) == 1

    got_pdf = cf.get_cached_cnd_pdf(db, 1, VALID_CPF, settings=s)
    assert got_pdf is not None and got_pdf[0] == pdf_bytes


def test_emit_cnd_cpf_refunds_on_non_billable_error_and_blocks_zero_balance():
    db = _make_db()
    s = _settings()

    # Saldo 0 -> 402 sem chamar Infosimples
    http_idle = _FakeHttp()
    with pytest.raises(cf.CndFederalError) as exc0:
        cf.emit_cnd_cpf(db, organization_id=1, cpf=VALID_CPF, birthdate="1985-04-20", consent_confirmed=True, requested_by="a@b.com", client=http_idle, settings=s, check_service_status=False)
    assert exc0.value.status_code == 402
    assert len(http_idle.post_calls) == 0

    # Erro 605 não cobrável -> estorno automático
    sc.add_credits(db, 1, 2, kind="compra", actor_email="admin@sisfarm.com")
    http_err = _FakeHttp(post_resp=_FakeResp(payload={"code": 605, "header": {"billable": False}, "data": []}))
    with pytest.raises(cf.CndFederalError):
        cf.emit_cnd_cpf(db, organization_id=1, cpf=VALID_CPF, birthdate="1985-04-20", consent_confirmed=True, requested_by="a@b.com", client=http_err, settings=s, check_service_status=False)
    assert sc.get_balance(db, 1) == 2


def test_save_manual_cnd_cpf_pdf_extracts_meta_and_charges_zero():
    db = _make_db()
    s = _settings()
    sc.add_credits(db, 1, 2, kind="compra", actor_email="admin@sisfarm.com")

    txt = b"CERTIDAO NEGATIVA DE DEBITOS RELATIVOS AOS TRIBUTOS FEDERAIS\nEmitida as 10:00 do dia 13/12/2026\nValida ate: 11/06/2027\nCodigo de controle: 99AA.88BB.77CC.66DD\n"
    fake_pdf = b"%PDF-1.4\n1 0 obj\n<<>>\nstream\n" + zlib.compress(txt) + b"\nendstream\nendobj\n%%EOF"

    res = cf.save_manual_cnd_cpf_pdf(db, organization_id=1, cpf=VALID_CPF, pdf_bytes=fake_pdf, filename="cnd.pdf", requested_by="tec@astec.com", settings=s)
    assert res["manual_upload"] is True
    assert res["status"] == "negativa"
    assert res["validade_data"] == "11/06/2027"
    assert res["certidao_codigo"] == "99AA.88BB.77CC.66DD"
    assert res["credits_charged"] == 0
    assert sc.get_balance(db, 1) == 2


def test_save_client_birth_date_roundtrip():
    from app.services import area_records as ar

    db = _make_db()
    cli = ar.save_client(db, 1, {"name": "Produtor Teste", "document": VALID_CPF, "birth_date": "20/04/1985"}, "tec@astec.com")
    db.commit()
    d = ar.client_dict(cli)
    assert d["birth_date"] == "1985-04-20"
    assert d["birth_date_label"] == "20/04/1985"

    # Atualizar outro campo sem enviar birth_date preserva o valor existente
    cli2 = ar.save_client(db, 1, {"name": "Produtor Atualizado", "document": VALID_CPF}, "tec@astec.com", client_id=cli.id)
    db.commit()
    assert cli2.birth_date == "1985-04-20"

    # Data inválida é rejeitada
    with pytest.raises(ar.AreaRecordError):
        ar.save_client(db, 1, {"name": "Produtor", "birth_date": "31/02/1990"}, "tec@astec.com")


def test_document_reader_reads_cnd_cpf_control_issued_and_valid(monkeypatch):
    from datetime import date
    from app.services import document_reader

    sample_text = (
        "MINISTÉRIO DA FAZENDA\n"
        "Secretaria Especial da Receita Federal do Brasil\n"
        "CERTIDÃO NEGATIVA DE DÉBITOS RELATIVOS AOS TRIBUTOS FEDERAIS E À DÍVIDA ATIVA DA UNIÃO\n"
        "CPF: 529.982.247-25\n"
        "Emitida às 14:32:10 do dia 13/12/2026 <hora e data de Brasília>.\n"
        "Válida até 11/06/2027.\n"
        "Código de controle da certidão: 4A1F.9B02.C3D4.E5F6\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: sample_text)

    reading = document_reader.read_document(b"%PDF-1.4\n%%EOF", "cnd_cpf")
    assert reading.kind == "cnd_cpf"
    assert reading.number == "4A1F.9B02.C3D4.E5F6"
    assert reading.issued_on == date(2026, 12, 13)
    assert reading.valid_until == date(2027, 6, 11)
    assert reading.extra["status"] == "negativa"

    db = _make_db()
    res = cf.save_manual_cnd_cpf_pdf(db, organization_id=1, cpf=VALID_CPF, pdf_bytes=b"%PDF-1.4\n%%EOF", settings=_settings())
    assert res["certidao_codigo"] == "4A1F.9B02.C3D4.E5F6"
    assert res["emissao_data"] == "13/12/2026"
    assert res["validade_data"] == "11/06/2027"
