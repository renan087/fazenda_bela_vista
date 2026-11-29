"""Testes da integração MeuDanfe, repositório centralizado de NF-e e painel admin."""

from datetime import datetime, timedelta, timezone
from io import BytesIO
import threading
import time

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from reportlab.pdfgen import canvas
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

import app.models  # noqa: F401
from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import CentralNfeDocument, CentralNfeLookupLog, Farm, InputCatalog, Organization, User
from app.services import meudanfe_service as md
from app.web import routes


class LocalTestClient(TestClient):
    send = httpx.Client.send


def _make_valid_nfe_key(seed: str = "3126111234567800019555001000018322112345678") -> str:
    assert len(seed) == 43
    return seed + md._compute_mod11_dv(seed)


SAMPLE_NFE_XML = """<?xml version="1.0" encoding="UTF-8"?>
<nfeProc versao="4.00" xmlns="http://www.portalfiscal.inf.br/nfe">
  <NFe>
    <infNFe Id="NFe31261112345678000195550010000183221123456782" versao="4.00">
      <ide>
        <mod>55</mod>
        <serie>1</serie>
        <nNF>18322</nNF>
        <dhEmi>2026-11-20T09:15:00-03:00</dhEmi>
      </ide>
      <emit>
        <CNPJ>12345678000195</CNPJ>
        <xNome>AGROPECUARIA SERRA LTDA</xNome>
        <xFant>Agropecuária Serra</xFant>
      </emit>
      <det nItem="1">
        <prod>
          <xProd>UREIA AGRICOLA SC 50KG</xProd>
          <NCM>31021010</NCM>
          <uCom>SC</uCom>
          <qCom>20.0000</qCom>
          <vUnCom>180.0000</vUnCom>
          <vProd>3600.00</vProd>
          <rastro>
            <nLote>LT-2026-A</nLote>
            <dFab>2026-09-01</dFab>
            <dVal>2028-09-01</dVal>
          </rastro>
        </prod>
      </det>
      <det nItem="2">
        <prod>
          <xProd>OLEO DIESEL S10</xProd>
          <NCM>27101921</NCM>
          <uCom>L</uCom>
          <qCom>500.0000</qCom>
          <vUnCom>6.1000</vUnCom>
          <vProd>3050.00</vProd>
        </prod>
      </det>
      <total>
        <ICMSTot>
          <vNF>6650.00</vNF>
        </ICMSTot>
      </total>
      <cobr>
        <dup>
          <nDup>001</nDup>
          <dVenc>2026-12-20</dVenc>
          <vDup>3325.00</vDup>
        </dup>
        <dup>
          <nDup>002</nDup>
          <dVenc>2027-01-20</dVenc>
          <vDup>3325.00</vDup>
        </dup>
      </cobr>
    </infNFe>
  </NFe>
</nfeProc>"""


def _reset_memory_guards():
    md._user_rate_hits.clear()
    md._key_locks.clear()


def test_access_key_validation_accepts_valid_and_rejects_invalid():
    valid = _make_valid_nfe_key()
    assert md.normalize_and_validate_access_key(f" {valid[:10]} {valid[10:]} ") == valid

    with pytest.raises(md.MeuDanfeError, match="44 dígitos"):
        md.normalize_and_validate_access_key("12345")

    # Dígito verificador incorreto
    wrong_dv = valid[:43] + ("0" if valid[43] != "0" else "1")
    with pytest.raises(md.MeuDanfeError, match="dígito verificador"):
        md.normalize_and_validate_access_key(wrong_dv)

    # Modelo 65 (NFC-e) rejeitado antes de chamar a API
    nfce_seed = "3126111234567800019565001000018322112345678"
    nfce_key = nfce_seed + md._compute_mod11_dv(nfce_seed)
    with pytest.raises(md.MeuDanfeError, match="NFC-e"):
        md.normalize_and_validate_access_key(nfce_key)


def test_parse_nfe_xml_extracts_supplier_items_rastro_and_duplicatas():
    meta, extracted = md.parse_nfe_xml(SAMPLE_NFE_XML)
    assert meta["invoice_number"] == "18322"
    assert meta["issuer_name"] == "Agropecuária Serra"
    assert meta["total_amount"] == 6650.0
    assert extracted.supplier == "Agropecuária Serra"
    assert extracted.purchase_date == "2026-11-20"
    assert len(extracted.items) == 2

    ureia = extracted.items[0]
    assert ureia.item_type_hint == "insumo_agricola"
    assert ureia.packs == 20.0
    assert ureia.size_per_pack == 50.0
    assert ureia.unit == "KG"
    assert ureia.price_per_pack == 180.0
    assert ureia.batch == "LT-2026-A"
    assert ureia.expiration_date == "2028-09-01"

    diesel = extracted.items[1]
    assert diesel.item_type_hint == "combustivel"
    assert diesel.packs == 500.0
    assert diesel.unit == "L"
    assert diesel.price_per_pack == 6.1

    assert extracted.payment is not None
    assert extracted.payment.mode == "prazo"
    assert extracted.payment.installments_count == 2
    assert extracted.payment.first_due_date == "2026-12-20"


def test_provider_pending_reuses_poll_flow_and_cooldown(monkeypatch):
    _reset_memory_guards()
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    calls = []
    responses = iter([(200, "WAITING"), (200, "SEARCHING"), (503, None)])
    def reply(request):
        calls.append(request.method)
        code, reply_status = next(responses)
        return httpx.Response(code, json={"status": reply_status})

    class SimulatedClient(httpx.Client):
        send = LocalTestClient.send

        def __init__(self, **options):
            super().__init__(transport=httpx.MockTransport(reply), **options)

    monkeypatch.setattr(md.httpx, "Client", SimulatedClient)
    monkeypatch.setattr(md.time, "sleep", lambda *_: None)
    settings = get_settings().model_copy(update={
        "meudanfe_enabled": True, "meudanfe_api_key": "test-key", "meudanfe_max_poll_attempts": 2,
    })
    key = _make_valid_nfe_key()

    with sessionmaker(bind=engine)() as db:
        for _ in range(2):
            with pytest.raises(md.MeuDanfeError) as error:
                md.lookup_nfe_by_access_key(db, key, settings=settings)
            assert error.value.status_code == 202
        assert calls == ["PUT", "PUT"]
        db.query(CentralNfeLookupLog).one().created_at = datetime.now(timezone.utc) - timedelta(seconds=20)
        db.commit()
        with pytest.raises(md.MeuDanfeError) as error:
            md.lookup_nfe_by_access_key(db, key, settings=settings)
        assert error.value.provider_status == "SEARCHING"
        assert error.value.status_code == 202
        assert calls == ["PUT", "PUT", "PUT"]
    engine.dispose()


def test_local_first_repository_caches_globally_and_prevents_concurrent_external_calls(monkeypatch, tmp_path):
    _reset_memory_guards()
    engine = create_engine(
        f"sqlite:///{tmp_path / 'nfe.sqlite'}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    key = _make_valid_nfe_key()
    api_calls = {"count": 0}

    def fake_fetch(access_key, *, settings=None, sleep_fn=None):
        api_calls["count"] += 1
        time.sleep(0.08)
        return {
            "raw_xml": SAMPLE_NFE_XML,
            "xml_payload": {"name": f"NFE-{access_key}.xml", "type": "NFE", "format": "XML", "data": SAMPLE_NFE_XML},
            "add_payload": {"value": access_key, "type": "NFE", "status": "OK", "statusMessage": "Ok"},
            "document_type": "NFE",
            "response_format": "XML",
        }

    monkeypatch.setattr(md, "fetch_nfe_from_meudanfe", fake_fetch)

    # Dispara 2 consultas simultâneas de organizações diferentes para a MESMA chave
    results = []
    errors = []

    def worker(org_id: int, user_id: int):
        try:
            with sessions() as db:
                out = md.lookup_nfe_by_access_key(db, key, organization_id=org_id, farm_id=org_id, user_id=user_id)
                results.append(out.source)
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=worker, args=(1, 10))
    t2 = threading.Thread(target=worker, args=(2, 20))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert not errors
    assert api_calls["count"] == 1
    assert sorted(results) == ["local_cache", "meudanfe_api"]

    # 3ª consulta (organização 3) também deve vir 100% do cache local
    with sessions() as db:
        third = md.lookup_nfe_by_access_key(db, key, organization_id=3, farm_id=3, user_id=30)
        assert third.source == "local_cache"
        assert third.cost_brl == 0.0
        assert third.saved_brl == 0.03
        assert api_calls["count"] == 1

        doc = db.query(CentralNfeDocument).one()
        assert doc.access_key == key
        assert doc.hit_count == 2
        assert doc.raw_xml == SAMPLE_NFE_XML

        metrics = md.build_nfe_repository_admin_metrics(db, period="30d")
        assert metrics["documents_total"] == 1
        assert metrics["external_lookups"] == 1
        assert metrics["local_lookups"] == 2
        assert metrics["total_cost_brl"] == 0.03
        assert metrics["total_saved_brl"] == 0.06
        assert metrics["hit_rate_pct"] == 66.7

    engine.dispose()


def test_http_purchase_lookup_and_admin_dashboard_authorization(monkeypatch):
    _reset_memory_guards()
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    settings = get_settings()
    monkeypatch.setattr(settings, "super_admin_email", "super@sisfarm.test")
    monkeypatch.setattr(settings, "meudanfe_enabled", True)
    monkeypatch.setattr(settings, "meudanfe_api_key", "test-key")

    with sessions() as db:
        org = Organization(id=1, name="Fazenda Teste", slug="fazenda-teste")
        db.add(org)
        db.flush()
        farm = Farm(id=1, name="Fazenda Bela Vista", location="MG", total_area=40, organization_id=org.id)
        db.add(farm)
        db.flush()
        regular = User(
            id=1, organization_id=org.id, active_farm_id=farm.id,
            email="produtor@fazenda.test", name="Produtor", hashed_password="x", is_admin=True, is_active=True,
        )
        super_admin = User(
            id=2, organization_id=org.id, active_farm_id=farm.id,
            email="super@sisfarm.test", name="Super Admin", hashed_password="x", is_admin=True, is_active=True,
        )
        cat = InputCatalog(
            organization_id=org.id, name="Ureia", normalized_name="ureia",
            item_type="insumo_agricola", category="Fertilizantes", default_unit="kg",
        )
        db.add_all([regular, super_admin, cat])
        db.commit()

    def db_dep():
        with sessions() as db:
            yield db

    monkeypatch.setattr(
        md,
        "fetch_nfe_from_meudanfe",
        lambda access_key, **kwargs: {
            "raw_xml": SAMPLE_NFE_XML,
            "xml_payload": {"name": f"NFE-{access_key}.xml", "type": "NFE", "format": "XML", "data": SAMPLE_NFE_XML},
            "add_payload": {"value": access_key, "type": "NFE", "status": "OK", "statusMessage": "Ok"},
            "document_type": "NFE",
            "response_format": "XML",
        },
    )

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-meudanfe")
    app.dependency_overrides[get_db] = db_dep
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")

    @app.post("/test-session")
    def set_session(request: Request, email: str = "produtor@fazenda.test"):
        request.session["user_email"] = email
        return {"csrf_token": ensure_csrf_token(request)}

    key = _make_valid_nfe_key()
    with LocalTestClient(app, follow_redirects=False) as client:
        csrf = client.post("/test-session", params={"email": "produtor@fazenda.test"}).json()["csrf_token"]

        # Usuário comum não acessa o painel admin do repositório NF-e
        denied = client.get("/admin/repositorio-nfe")
        assert denied.status_code == 303

        # Consulta pela chave de acesso na tela de Nova Compra (1ª chamada: API)
        r1 = client.post("/insumos/comprados/consultar-chave", data={"csrf_token": csrf, "access_key": key})
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["ok"] is True
        assert b1["origem"] == "oficial"
        assert not {"source", "duration_ms", "provider"}.intersection(b1)
        assert b1["note"]["supplier"] == "Agropecuária Serra"
        assert b1["note"]["invoice"] == "18322"
        assert len(b1["items"]) == 2
        assert b1["items"][0]["name"] == "Ureia"  # casou com o catálogo existente!

        # 2ª consulta: repositório local, sem contar no limite por hora de buscas externas
        monkeypatch.setattr(md, "_check_user_rate_limit", lambda *a, **k: pytest.fail("limite contado em acerto local"))
        r2 = client.post("/insumos/comprados/consultar-chave", data={"csrf_token": csrf, "access_key": key})
        assert r2.status_code == 200
        assert r2.json()["origem"] == "oficial"
        with sessions() as db:
            assert db.query(CentralNfeLookupLog).filter_by(source="local_cache").count() == 1

        # Chave com dígito errado responde 400 sem consultar nada.
        wrong = key[:43] + ("0" if key[43] != "0" else "1")
        bad = client.post("/insumos/comprados/consultar-chave", data={"csrf_token": csrf, "access_key": wrong})
        assert bad.status_code == 400
        assert "inválida" in bad.json()["message"]

        # Anexar um PDF com a chave usa o mesmo motor, sem expor a origem ou chamar a IA.
        with BytesIO() as raw:
            pdf = canvas.Canvas(raw)
            pdf.drawString(40, 780, f"CHAVE DE ACESSO: {key}")
            pdf.save()
            file_data = raw.getvalue()
        upload = {"file": ("nota.pdf", file_data, "application/pdf")}
        forbidden = client.post("/insumos/comprados/ler-nota", data={"csrf_token": "inválido"}, files=upload)
        assert forbidden.status_code == 403
        attached = client.post("/insumos/comprados/ler-nota", data={"csrf_token": csrf}, files=upload)
        assert attached.status_code == 200
        assert attached.json()["note"] == b1["note"]
        assert attached.json()["origem"] == "oficial"
        assert len(attached.json()["upload_token"]) >= 40  # arquivo guardado: o envio final usa só o código

        # XML da NF-e: leitura local, sem consulta externa nem IA.
        monkeypatch.setattr(md, "fetch_nfe_from_meudanfe", lambda *a, **k: pytest.fail("consulta indevida"))
        xml = client.post("/insumos/comprados/ler-nota", data={"csrf_token": csrf},
                          files={"file": ("nota.xml", SAMPLE_NFE_XML.encode(), "text/xml")})
        assert xml.status_code == 200, xml.text
        assert xml.json()["origem"] == "oficial" and xml.json()["note"] == b1["note"]
        assert xml.json()["access_key"] == key
        assert not {"source", "provider", "model"}.intersection(attached.json())

        invalid = client.post("/insumos/comprados/consultar-chave", data={"csrf_token": csrf, "access_key": "123"})
        assert invalid.status_code == 400
        assert invalid.json() == {"ok": False, "message": "A chave de acesso é inválida. Confira os 44 dígitos da nota."}

        def unavailable(*args, **kwargs):
            raise md.MeuDanfeError("Credencial da API MeuDanfe inválida.", status_code=502, provider_status="HTTP_401")

        with monkeypatch.context() as patch:
            patch.setattr(md, "lookup_nfe_by_access_key", unavailable)
            failed = client.post("/insumos/comprados/consultar-chave", data={"csrf_token": csrf, "access_key": key})
        assert failed.status_code == 502
        assert failed.json() == {
            "ok": False,
            "message": "A consulta está indisponível no momento. Tente novamente mais tarde ou anexe uma foto ou PDF.",
        }

        # Super Admin acessa o painel administrativo com os indicadores
        client.post("/test-session", params={"email": "super@sisfarm.test"})
        admin_resp = client.get("/admin/repositorio-nfe")
        assert admin_resp.status_code == 200
        html = admin_resp.text
        assert "Repositório central de NF-e" in html
        assert "Documentos armazenados" in html
        assert "Consultas locais (cache)" in html
        assert "Consultas externas (MeuDanfe)" in html
        assert "Economia gerada" in html
        assert "Leitura de anexos em Nova Compra" in html
        assert "1 leitura por IA evitada" in html
        assert "Agropecuária Serra" in html

    engine.dispose()
