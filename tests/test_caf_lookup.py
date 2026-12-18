"""Testes unitários da consulta CAF/UFPA via API Infosimples (100% simulados, zero chamadas pagas)."""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.db.base import Base
from app.models.caf_consultation import CafConsultation, CafConsultationLog
from app.services import caf_lookup as cl
from app.services import sisgeo_credits as sc

VALID_CPF = "52998224725"
VALID_CPF_2 = "11144477735"


def _make_db():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    SessionLocal = sessionmaker(bind=engine)
    db = SessionLocal()
    for org in (1, 10, 30, 40, 50, 60, 70, 71):  # carteira com créditos; a org 20 testa a falta de créditos
        sc.add_credits(db, org, 5, kind="compra", actor_email="admin@sisfarm.com")
    return db


def _settings(**overrides):
    defaults = {
        "secret_key": "chave_secreta_padrao_teste",
        "infosimples_cpf_hash_key": "chave_hmac_caf_teste",
        "infosimples_api_token": "tok_secreto_teste_nao_vazar",
        "infosimples_caf_enabled": True,
        "infosimples_caf_timeout_s": 45,
        "infosimples_caf_cache_days": 30,
        "infosimples_caf_credit_cost": 1,
        "infosimples_caf_refresh_cooldown_min": 10,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _ok_payload():
    return {
        "code": 200,
        "code_message": "A requisição foi processada com sucesso.",
        "errors": [],
        "header": {"billable": True, "price": "0.06", "service": "mda/caf/ufpa"},
        "data_count": 1,
        "data": [
            {
                "numero_ufpa": "BA012026.01.000123456CAF",
                "situacao": "ATIVA",
                "data_inscricao": "16/07/2025",
                "ultima_atualizacao": "01/11/2026",
                "enquadramento_pronaf": "Grupo V",
                "data_validade": "16/07/2027",
                "especificacao_ufpa": {
                    "atividade_principal": "Cafeicultura",
                    "caracterizacao_ufpa": "Agricultor familiar",
                },
                "composicao_familiar": [
                    {"nome": "Produtor Teste", "cpf": VALID_CPF, "relacao_parentesco_declarante": "Declarante", "mao_de_obra_familiar": "Sim"},
                    {"nome": "Cônjuge Teste", "cpf": VALID_CPF_2, "relacao_parentesco_declarante": "Cônjuge", "mao_de_obra_familiar": "Sim"},
                ],
                "informacoes_ufpa": {
                    "numero_imoveis_explorados": "1",
                    "condicao_posse_uso_terra_imovel_principal": "Proprietário(a)",
                    "tamanho_imovel_principal": "5,0400 ha",
                    "total_estabelecimento_ha": "5,0400",
                    "municipio_uf": "Planalto/BA",
                },
                "entidade_responsavel_inscricao": {
                    "entidade": "ATER Bahia",
                    "cnpj": "12.345.678/0001-99",
                    "cadastrador": "Técnico ATER",
                },
                "formas_associativas": [],
                "data_emissao_documento": "13/12/2026",
            }
        ],
    }


class _FakeResponse:
    def __init__(self, payload: dict, status_code: int = 200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            req = httpx.Request("POST", cl.INFOSIMPLES_CAF_URL)
            raise httpx.HTTPStatusError("err", request=req, response=httpx.Response(self.status_code, request=req))

    def json(self):
        return self._payload


def test_validate_cpf_blocks_invalid_and_cnpj_before_api():
    assert cl.validate_cpf("529.982.247-25") == VALID_CPF
    with pytest.raises(cl.CafLookupError) as exc_cnpj:
        cl.validate_cpf("15.554.500/0001-42")
    assert exc_cnpj.value.status_code == 422
    assert "CNPJ" in exc_cnpj.value.message

    with pytest.raises(cl.CafLookupError):
        cl.validate_cpf("111.111.111-11")
    with pytest.raises(cl.CafLookupError):
        cl.validate_cpf("529.982.247-26")  # dígito verificador incorreto


def test_consult_caf_requires_lgpd_consent():
    db = _make_db()
    with pytest.raises(cl.CafLookupError) as exc:
        cl.consult_caf(
            db,
            organization_id=1,
            cpf=VALID_CPF,
            consent_confirmed=False,
            requested_by="tec@fazenda.com",
            settings=_settings(),
        )
    assert exc.value.status_code == 422
    assert "LGPD" in exc.value.message


def test_consult_caf_caches_result_masks_cpfs_and_prevents_duplicate_billing():
    db = _make_db()
    calls: list[dict] = []

    class FakeClient:
        def post(self, url, data=None):
            assert url == cl.INFOSIMPLES_CAF_URL
            assert "ignore_site_receipt" not in data
            calls.append(data)
            return _FakeResponse(_ok_payload())

    s = _settings()
    r1 = cl.consult_caf(
        db,
        organization_id=10,
        cpf=VALID_CPF,
        consent_confirmed=True,
        requested_by="tec@fazenda.com",
        client=FakeClient(),
        settings=s,
    )
    assert len(calls) == 1
    assert r1["status"] == "encontrado"
    assert r1["from_cache"] is False
    assert r1["numero_ufpa"] == "BA012026.01.000123456CAF"
    assert r1["enquadramento_pronaf"] == "Grupo V"
    # CPFs dos membros devem estar mascarados
    assert r1["ufpa"]["composicao_familiar"][0]["cpf_masked"] == "***.982.247-**"
    assert VALID_CPF not in str(r1)

    # Segunda consulta normal vem do cache sem chamar a Infosimples
    r2 = cl.consult_caf(
        db,
        organization_id=10,
        cpf=VALID_CPF,
        consent_confirmed=True,
        requested_by="tec@fazenda.com",
        client=FakeClient(),
        settings=s,
    )
    assert len(calls) == 1
    assert r2["from_cache"] is True

    # force_refresh dentro do cooldown de 10 min também não cobra de novo
    r3 = cl.consult_caf(
        db,
        organization_id=10,
        cpf=VALID_CPF,
        consent_confirmed=True,
        requested_by="tec@fazenda.com",
        force_refresh=True,
        client=FakeClient(),
        settings=s,
    )
    assert len(calls) == 1
    assert r3["from_cache"] is True
    assert "cooldown_notice" in r3

    # Trilha de auditoria: 1 paga + 2 cache hits; só a paga gasta crédito
    assert r1["credits_charged"] == 1 and r1["credits_balance"] == 4
    assert sc.get_balance(db, 10) == 4
    assert cl.monthly_billable_count(db, 10) == 1
    assert db.query(CafConsultationLog).count() == 3


def test_consult_caf_caches_code_612_not_found_and_charges_credits():
    db = _make_db()
    calls = 0

    class FakeClient:
        def post(self, _url, data=None):
            nonlocal calls
            calls += 1
            return _FakeResponse({
                "code": 612,
                "code_message": "Não encontrado.",
                "header": {"billable": True, "price": "0.06"},
                "data": [],
            })

    s = _settings()
    sc.add_credits(db, 20, 1, kind="compra", actor_email="admin@sisfarm.com")
    r1 = cl.consult_caf(db, organization_id=20, cpf=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=FakeClient(), settings=s)
    assert r1["status"] == "nao_encontrado"
    assert calls == 1

    # Repetição do mesmo CPF não cobra novamente (vem do cache!)
    r2 = cl.consult_caf(db, organization_id=20, cpf=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=FakeClient(), settings=s)
    assert r2["from_cache"] is True
    assert calls == 1

    # Segundo CPF distinto: sem créditos, não chama a Infosimples
    with pytest.raises(cl.CafLookupError) as exc:
        cl.consult_caf(db, organization_id=20, cpf=VALID_CPF_2, consent_confirmed=True, requested_by="a@b.com", client=FakeClient(), settings=s)
    assert exc.value.status_code == 402
    assert calls == 1


def test_consult_caf_handles_infosimples_errors_without_leaking_token():
    db = _make_db()
    s = _settings()

    class TimeoutApiClient:
        def post(self, _url, data=None):
            return _FakeResponse({"code": 605, "code_message": "Timeout", "header": {"billable": False, "price": "0"}})

    with pytest.raises(cl.CafLookupError) as exc605:
        cl.consult_caf(db, organization_id=30, cpf=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=TimeoutApiClient(), settings=s)
    assert exc605.value.status_code == 504
    assert exc605.value.retryable is True
    assert "tok_secreto" not in exc605.value.message

    class NoBalanceClient:
        def post(self, _url, data=None):
            return _FakeResponse({}, status_code=402)

    with pytest.raises(cl.CafLookupError) as exc402:
        cl.consult_caf(db, organization_id=30, cpf=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=NoBalanceClient(), settings=s)
    assert exc402.value.status_code == 503
    assert "saldo" in exc402.value.message.lower()
    assert sc.get_balance(db, 30) == 5  # o que a origem não cobrou volta para a carteira


def test_consult_caf_concurrent_requests_call_api_only_once():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    # Compartilha a mesma conexão in-memory entre threads via StaticPool
    from sqlalchemy.pool import StaticPool

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bind=engine)
    SessionLocal = sessionmaker(bind=engine)
    with SessionLocal() as seed:
        sc.add_credits(seed, 40, 5, kind="compra", actor_email="admin@sisfarm.com")

    calls = 0
    call_lock = threading.Lock()

    class SlowFakeClient:
        def post(self, _url, data=None):
            nonlocal calls
            with call_lock:
                calls += 1
            time.sleep(0.15)
            return _FakeResponse(_ok_payload())

    results = []
    errors = []

    def worker():
        s_db = SessionLocal()
        try:
            res = cl.consult_caf(
                s_db,
                organization_id=40,
                cpf=VALID_CPF,
                consent_confirmed=True,
                requested_by="u@test.com",
                client=SlowFakeClient(),
                settings=_settings(),
            )
            results.append(res)
        except Exception as e:
            errors.append(e)
        finally:
            s_db.close()

    t1 = threading.Thread(target=worker)
    t2 = threading.Thread(target=worker)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert errors == []
    assert len(results) == 2
    assert calls == 1  # lock in-flight garantiu apenas 1 chamada paga!
    assert sum(1 for r in results if r["from_cache"]) == 1


def test_hmac_sha256_hash_defaults_and_pg_advisory_locks():
    import hashlib
    from app.core.config import Settings

    # Defaults seguros: desativada por padrão e 1 crédito por consulta
    s_default = Settings(_env_file=None)
    assert s_default.infosimples_caf_enabled is False
    assert s_default.infosimples_caf_credit_cost == 1
    assert cl.is_configured(s_default) is False

    # HMAC-SHA256 com chave secreta (não é SHA-256 puro sem chave)
    h1 = cl.hash_cpf(VALID_CPF, settings=_settings(infosimples_cpf_hash_key="segredo_A"))
    h2 = cl.hash_cpf(VALID_CPF, settings=_settings(infosimples_cpf_hash_key="segredo_B"))
    plain_sha = hashlib.sha256(VALID_CPF.encode("ascii")).hexdigest()
    assert len(h1) == 64
    assert h1 != h2
    assert h1 != plain_sha

    # Em PostgreSQL, adquire pg_advisory_xact_lock na ordem organização -> CPF
    executed = []

    class FakePgDb:
        def get_bind(self):
            return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

        def execute(self, stmt, params=None):
            executed.append((str(stmt), params))

    assert cl._acquire_pg_advisory_locks(FakePgDb(), 7, h1) is True
    assert len(executed) == 2
    assert all("pg_advisory_xact_lock" in sql for sql, _ in executed)
    assert executed[0][1]["k"] != executed[1][1]["k"]


def test_service_status_and_fail_fast_when_unavailable():
    cl.clear_status_cache()
    s = _settings()

    class StatusClient:
        def __init__(self, data_payload: dict):
            self.data_payload = data_payload
            self.urls: list[str] = []

        def post(self, url, data=None):
            self.urls.append(url)
            return _FakeResponse({"code": 200, "data": self.data_payload})

    # 1) Indisponível (success_rate == 0.0)
    down_client = StatusClient({"paused": False, "success_rate": 0.0, "duration_ms": 0})
    st_down = cl.get_caf_service_status(client=down_client, settings=s)
    assert st_down["status"] == "indisponivel"
    assert st_down["available"] is False
    assert down_client.urls == [cl.INFOSIMPLES_SERVICE_STATUS_URL]

    # 2) Fail-fast em consult_caf: não chama o endpoint pago mda/caf/ufpa!
    db = _make_db()
    down_client2 = StatusClient({"paused": True, "success_rate": 0.9, "duration_ms": 1200})
    with pytest.raises(cl.CafLookupError) as exc:
        cl.consult_caf(
            db,
            organization_id=50,
            cpf=VALID_CPF,
            consent_confirmed=True,
            requested_by="u@test.com",
            client=down_client2,
            settings=s,
            check_service_status=True,
        )
    assert exc.value.status_code == 503
    assert exc.value.retryable is True
    assert down_client2.urls == [cl.INFOSIMPLES_SERVICE_STATUS_URL]

    # 3) Instável (0 < success_rate < 0.5) e Disponível (>= 0.5)
    st_warn = cl.get_caf_service_status(client=StatusClient({"paused": False, "success_rate": 0.35, "duration_ms": 18000}), settings=s)
    assert st_warn["status"] == "instavel" and st_warn["available"] is True

    st_ok = cl.get_caf_service_status(client=StatusClient({"paused": False, "success_rate": 0.98, "duration_ms": 4200}), settings=s)
    assert st_ok["status"] == "disponivel" and st_ok["available"] is True


def test_consult_caf_downloads_and_caches_official_pdf_receipt():
    db = _make_db()
    s = _settings()
    pdf_sample = b"%PDF-1.4\n%fake caf receipt\n%%EOF"

    class ReceiptFakeResp:
        status_code = 200
        headers = {"content-type": "application/pdf"}
        content = pdf_sample

        def raise_for_status(self):
            return None

    class ClientWithReceipt:
        def post(self, _url, data=None):
            payload = _ok_payload()
            payload["site_receipts"] = ["https://storage.infosimples.com/receipts/caf_123.pdf"]
            return _FakeResponse(payload)

        def get(self, url, **_kwargs):
            assert url == "https://storage.infosimples.com/receipts/caf_123.pdf"
            return ReceiptFakeResp()

    res = cl.consult_caf(
        db,
        organization_id=60,
        cpf=VALID_CPF,
        consent_confirmed=True,
        requested_by="u@test.com",
        client=ClientWithReceipt(),
        settings=s,
    )
    assert res["has_receipt"] is True
    assert res["receipt_content_type"] == "application/pdf"

    saved = cl.get_cached_receipt(db, 60, VALID_CPF, settings=s)
    assert saved is not None
    content, ct, fname = saved
    assert content == pdf_sample
    assert ct == "application/pdf"
    assert fname.endswith(".pdf") and "BA012026" in fname


def test_save_manual_caf_pdf_uses_document_reader_and_mark_nao_pronaf(monkeypatch):
    from app.services import document_reader

    db = _make_db()
    s = _settings()
    sample_txt = (
        "CADASTRO NACIONAL DA AGRICULTURA FAMILIAR - CAF\n"
        "EXTRATO DO CAF - UNIDADE FAMILIAR DE PRODUÇÃO AGRÁRIA\n"
        "Número do CAF: BA012026.01.000777888CAF\n"
        "Situação: ATIVA\n"
        "Enquadramento PRONAF: Grupo V\n"
        "Data de Validade: 15/08/2027\n"
        "Atividade Principal: Cafeicultura\n"
        "Município/UF: Planalto/BA\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: sample_txt)

    pdf_bytes = b"%PDF-1.4\n%%EOF"
    res = cl.save_manual_caf_pdf(db, organization_id=70, cpf=VALID_CPF, pdf_bytes=pdf_bytes, requested_by="tec@astec.com", settings=s)
    assert res["status"] == "encontrado"
    assert res["numero_ufpa"] == "BA012026.01.000777888CAF"
    assert res["situacao"] == "ATIVA"
    assert res["enquadramento_pronaf"] == "Grupo V"
    assert res["data_validade"] == "15/08/2027"
    assert res["has_receipt"] is True

    # Marcar como não é público do Pronaf
    res_np = cl.mark_caf_nao_pronaf(db, organization_id=70, cpf=VALID_CPF, requested_by="tec@astec.com", settings=s)
    assert res_np["status"] == "nao_pronaf"
    assert res_np["situacao"] == "Não é público do Pronaf"
    assert res_np["has_receipt"] is False

    # Aparece no mapa em cache da ficha do cliente
    cmap = cl.get_cached_caf_map(db, 70, [VALID_CPF], settings=s)
    assert cmap[VALID_CPF]["status"] == "nao_pronaf"

    # Voltar a ser público do Pronaf: some só a marcação, nunca um CAF guardado
    cl.clear_caf_nao_pronaf(db, organization_id=70, cpf=VALID_CPF, settings=s)
    assert VALID_CPF not in cl.get_cached_caf_map(db, 70, [VALID_CPF], settings=s)
    cl.save_manual_caf_pdf(db, organization_id=70, cpf=VALID_CPF, pdf_bytes=pdf_bytes, requested_by="tec@astec.com", settings=s)
    cl.clear_caf_nao_pronaf(db, organization_id=70, cpf=VALID_CPF, settings=s)
    assert cl.get_cached_caf_map(db, 70, [VALID_CPF], settings=s)[VALID_CPF]["status"] == "encontrado"


def test_delete_caf_erases_record_and_pdf_only_for_that_farm(monkeypatch):
    from app.services import document_reader

    db, s = _make_db(), _settings()
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: "CADASTRO NACIONAL DA AGRICULTURA FAMILIAR - CAF\nSituação: ATIVA\n")
    for org in (70, 71):
        cl.save_manual_caf_pdf(db, organization_id=org, cpf=VALID_CPF, pdf_bytes=b"%PDF-1.4\n%%EOF", settings=s)

    assert cl.delete_caf(db, organization_id=70, cpf=VALID_CPF, requested_by="tec@astec.com", settings=s) is True
    assert [row.organization_id for row in db.query(CafConsultation).all()] == [71]  # registro e PDF são a mesma linha
    assert cl.get_cached_receipt(db, 70, VALID_CPF, settings=s) is None
    log = db.query(CafConsultationLog).filter_by(status="excluido").one()
    assert log.requested_by == "tec@astec.com" and VALID_CPF not in log.cpf_masked and log.billable is False
    assert cl.delete_caf(db, organization_id=70, cpf=VALID_CPF, settings=s) is False  # excluir de novo não dá erro

    cl.mark_caf_nao_pronaf(db, organization_id=70, cpf=VALID_CPF, settings=s)
    assert cl.delete_caf(db, organization_id=70, cpf=VALID_CPF, settings=s) is False  # a marcação "não é Pronaf" fica
    assert cl.get_cached_caf(db, 70, VALID_CPF, settings=s)["status"] == "nao_pronaf"


def test_save_manual_caf_pdf_blocks_wrong_client_cpf_and_accepts_masked(monkeypatch):
    from app.services import document_reader

    db = _make_db()
    s = _settings()

    # PDF pertence a outro CPF (VALID_CPF_2) -> bloqueia com 409 client_mismatch sem salvar
    other_txt = (
        "CADASTRO NACIONAL DA AGRICULTURA FAMILIAR - CAF\n"
        "EXTRATO DO CAF\n"
        "Número do CAF: BA012026.01.000999111CAF\n"
        "Declarante: Maria de Souza\n"
        f"CPF: {VALID_CPF_2[:3]}.{VALID_CPF_2[3:6]}.{VALID_CPF_2[6:9]}-{VALID_CPF_2[9:]}\n"
        "Situação: ATIVA\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: other_txt)
    with pytest.raises(cl.CafLookupError) as exc:
        cl.save_manual_caf_pdf(
            db,
            organization_id=71,
            cpf=VALID_CPF,
            pdf_bytes=b"%PDF-1.4\n%%EOF",
            client_name="João Produtor",
            requested_by="tec@astec.com",
            settings=s,
        )
    assert exc.value.status_code == 409
    assert exc.value.code == "client_mismatch"
    assert exc.value.details["expected_name"] == "João Produtor"
    assert exc.value.details["found_name"] == "Maria de Souza"
    assert db.query(CafConsultation).count() == 0

    # PDF com CPF mascarado batendo com os 6 dígitos centrais de VALID_CPF (982.247) -> aceita!
    masked_ok_txt = (
        "CADASTRO NACIONAL DA AGRICULTURA FAMILIAR - CAF\n"
        "Número do CAF: BA012026.01.000555444CAF\n"
        "CPF: ***.982.247-**\n"
        "Situação: ATIVA\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: masked_ok_txt)
    res = cl.save_manual_caf_pdf(db, organization_id=71, cpf=VALID_CPF, pdf_bytes=b"%PDF-1.4\n%%EOF", settings=s)
    assert res["status"] == "encontrado"
    assert res["numero_ufpa"] == "BA012026.01.000555444CAF"


def test_last_result_stays_on_screen_after_cache_expires():
    from datetime import timedelta

    db, s = _make_db(), _settings()

    class FakeClient:
        def post(self, _url, data=None):
            return _FakeResponse(_ok_payload())

    cl.consult_caf(db, organization_id=10, cpf=VALID_CPF, consent_confirmed=True, requested_by="a@b.com", client=FakeClient(), settings=s)
    row = db.query(CafConsultation).one()
    row.expires_at = cl._now_utc() - timedelta(days=1)  # passou o prazo do cache
    db.commit()
    assert cl.get_cached_caf_map(db, 10, [VALID_CPF], settings=s)[VALID_CPF]["data_validade"] == "16/07/2027"
    assert cl.get_cached_caf(db, 10, VALID_CPF, settings=s)["status"] == "encontrado"
