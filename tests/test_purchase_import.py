"""Testes da leitura automática de PDF e imagem na tela de Nova Compra."""

import io

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

import app.models  # noqa: F401
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import Farm, Organization, User
from app.services import purchase_import as pi
from app.web import routes


class LocalTestClient(TestClient):
    send = httpx.Client.send


def _sample_png_bytes() -> bytes:
    buf = io.BytesIO()
    img = Image.new("RGB", (640, 480), (255, 255, 255))
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_normalize_purchase_matches_catalog_and_fixes_fractional_packs():
    extracted = pi.ExtractedPurchaseNote(
        is_purchase_document=True,
        overall_confidence="high",
        supplier="Agropecuária Serra Ltda",
        invoice_number="18322",
        purchase_date="2026-11-20",
        payment=pi.ExtractedPurchasePayment(
            mode="prazo",
            method="Boleto",
            installments_count=3,
            first_due_date="2026-12-20",
        ),
        items=[
            pi.ExtractedPurchaseItem(
                name="Ureia Agrícola",
                item_type_hint="insumo_agricola",
                packs=20,
                size_per_pack=50,
                unit="KG",
                price_per_pack=None,
                total_price=3600.0,
                batch="LT-09",
            ),
            pi.ExtractedPurchaseItem(
                name="Diesel S10",
                item_type_hint="combustivel",
                packs=12.5,
                size_per_pack=1,
                unit="LITROS",
                price_per_pack=6.20,
                total_price=77.50,
            ),
        ],
    )
    wizard_data = {
        "catalog": [
            {"name": "Ureia", "item_type": "insumo_agricola", "category": "Fertilizantes", "unit": "kg"},
        ],
        "references": [],
        "types": [
            {
                "key": "combustivel",
                "item_type": "combustivel",
                "categories": ["Combustíveis"],
                "units": {"Combustíveis": ["L", "mL"]},
            },
        ],
        "methods": ["PIX", "Boleto", "Dinheiro"],
    }

    out = pi.normalize_purchase_for_wizard(extracted, wizard_data=wizard_data)
    assert out["note"]["supplier"] == "Agropecuária Serra Ltda"
    assert out["note"]["invoice"] == "18322"
    assert out["note"]["date"] == "2026-11-20"
    assert out["payment"] == {"mode": "prazo", "method": "Boleto", "count": 3, "first_due": "2026-12-20"}

    assert len(out["items"]) == 2
    ureia = out["items"][0]
    assert ureia["name"] == "Ureia"
    assert ureia["item_type"] == "insumo_agricola"
    assert ureia["packs"] == 20
    assert ureia["size"] == 50.0
    assert ureia["price"] == 180.0
    assert ureia["batch"] == "LT-09"

    diesel = out["items"][1]
    assert diesel["item_type"] == "combustivel"
    assert diesel["unit"] == "L"
    assert diesel["packs"] == 1
    assert diesel["size"] == 12.5
    assert diesel["price"] == 77.50


def test_normalize_purchase_rejects_non_purchase_document():
    extracted = pi.ExtractedPurchaseNote(is_purchase_document=False, items=[])
    with pytest.raises(ValueError, match="não parece ser uma nota fiscal"):
        pi.normalize_purchase_for_wizard(extracted, wizard_data={})


def test_purchase_read_endpoint_and_wizard_badge(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)

    with sessions() as db:
        org = Organization(id=1, name="Fazenda Teste", slug="fazenda-teste")
        db.add(org)
        db.flush()
        farm = Farm(id=1, name="Fazenda Bela Vista", location="MG", total_area=40, organization_id=org.id)
        db.add(farm)
        db.flush()
        user = User(
            id=1,
            organization_id=org.id,
            active_farm_id=farm.id,
            email="produtor@fazenda.test",
            name="Produtor",
            hashed_password="x",
            is_admin=True,
            is_active=True,
        )
        db.add(user)
        db.commit()

    def db_dep():
        with sessions() as db:
            yield db

    fake_result = pi.PurchaseExtractionResult(
        extracted=pi.ExtractedPurchaseNote(
            is_purchase_document=True,
            overall_confidence="high",
            supplier="Cooperativa Guaxupé",
            invoice_number="9941",
            purchase_date="2026-11-25",
            items=[
                pi.ExtractedPurchaseItem(
                    name="NPK 20-05-20",
                    item_type_hint="insumo_agricola",
                    packs=10,
                    size_per_pack=50,
                    unit="kg",
                    price_per_pack=195.0,
                    total_price=1950.0,
                )
            ],
        ),
        provider="openai",
        model="gpt-4o-mini",
        extraction_mode="multimodal_vision",
    )
    monkeypatch.setattr(pi, "interpret_purchase_document", lambda **kwargs: fake_result)

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-purchase-import")
    app.dependency_overrides[get_db] = db_dep
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")

    @app.post("/test-session")
    def set_session(request: Request):
        request.session["user_email"] = "produtor@fazenda.test"
        return {"csrf_token": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        csrf = client.post("/test-session").json()["csrf_token"]

        page = client.get("/insumos/comprados/nova")
        assert page.status_code == 200
        assert "Importar nota fiscal" in page.text
        assert "data-nfi-key" in page.text and 'name="attachments"' in page.text
        assert "data-nfi-swap-yes" in page.text and 'name="upload_token"' in page.text
        assert "Leitura automática em breve" not in page.text

        resp = client.post(
            "/insumos/comprados/ler-nota",
            data={"csrf_token": csrf},
            files={"file": ("nota.png", _sample_png_bytes(), "image/png")},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["note"]["supplier"] == "Cooperativa Guaxupé"
        assert body["note"]["invoice"] == "9941"
        assert body["origem"] == "ia"
        assert len(body["items"]) == 1
        assert body["items"][0]["packs"] == 10
        assert body["items"][0]["price"] == 195.0

    engine.dispose()


@pytest.mark.parametrize("raw, expected", [
    ("00.00.001231", "1231"), ("000012345", "12345"), (" 18.322 ", "18322"), ("12-345/1", "123451"),
    ("REC-08/A", "REC-08/A"), ("Pedido 0042", "Pedido 0042"), ("", ""), (None, ""),
])
def test_read_invoice_number_drops_leading_zeros_only_when_numeric(raw, expected):
    assert pi.clean_read_invoice_number(raw) == expected
