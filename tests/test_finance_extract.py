"""Testes da página Extrato financeiro (novo padrão SiSFarm e parcelas a vencer)."""

from datetime import date, datetime, timezone

import httpx
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

import app.models  # noqa: F401
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import (
    Farm,
    FinanceAccount,
    FinanceTransaction,
    FinanceTransactionInstallment,
    Organization,
    User,
)
from app.repositories.farm import FarmRepository
from app.services.finance_overview import summarize_open_installments_for_extract
from app.web import routes


class LocalTestClient(TestClient):
    send = httpx.Client.send


def _db() -> Session:
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return Session(engine)


def test_summarize_open_installments_counts_only_unpaid_in_period():
    db = _db()
    now = datetime.now(timezone.utc)
    org = Organization(name="Org Teste", slug="org-teste")
    db.add(org)
    db.flush()
    farm = Farm(name="Fazenda Bela Vista", location="MG", total_area=50, organization_id=org.id)
    db.add(farm)
    db.flush()
    account = FinanceAccount(
        farm_id=farm.id,
        account_name="Sicoob Rural",
        bank_code="756",
        bank_name="Sicoob",
        initial_balance=0,
        initial_balance_date=date(2026, 1, 1),
        created_at=now,
    )
    db.add(account)
    db.flush()

    tx_payable = FinanceTransaction(
        farm_id=farm.id,
        finance_account_id=account.id,
        operation_type="despesa",
        payment_condition="a_prazo",
        launch_date=date(2026, 11, 1),
        amount=3000,
        category="Insumos",
        product_service="Adubo NPK",
        description="Adubo parcelado",
        installment_count=3,
        created_at=now,
    )
    tx_receivable = FinanceTransaction(
        farm_id=farm.id,
        finance_account_id=account.id,
        operation_type="receita",
        payment_condition="a_prazo",
        launch_date=date(2026, 11, 2),
        amount=5000,
        category="Venda de café",
        product_service="Lote 14",
        description="Venda café a prazo",
        installment_count=1,
        created_at=now,
    )
    db.add_all([tx_payable, tx_receivable])
    db.flush()

    db.add_all(
        [
            # Paga — deve ser ignorada
            FinanceTransactionInstallment(
                finance_transaction_id=tx_payable.id,
                installment_number=1,
                due_date=date(2026, 11, 5),
                amount=1000,
                status="pago",
                paid_at=date(2026, 11, 5),
                created_at=now,
            ),
            # Pendente no período — entra
            FinanceTransactionInstallment(
                finance_transaction_id=tx_payable.id,
                installment_number=2,
                due_date=date(2026, 11, 20),
                amount=1000,
                status="pendente",
                created_at=now,
            ),
            # Pendente fora do período — ignorada
            FinanceTransactionInstallment(
                finance_transaction_id=tx_payable.id,
                installment_number=3,
                due_date=date(2026, 12, 20),
                amount=1000,
                status="pendente",
                created_at=now,
            ),
            # Receita pendente no período — entra
            FinanceTransactionInstallment(
                finance_transaction_id=tx_receivable.id,
                installment_number=1,
                due_date=date(2026, 11, 28),
                amount=5000,
                status="pendente",
                created_at=now,
            ),
        ]
    )
    db.commit()

    repo = FarmRepository(db)
    summary = summarize_open_installments_for_extract(
        repo,
        farm_id=farm.id,
        period_start=date(2026, 11, 1),
        period_end=date(2026, 11, 30),
    )

    assert summary["total"] == 6000.0
    assert summary["count"] == 2
    assert summary["payable_total"] == 1000.0
    assert summary["payable_count"] == 1
    assert summary["receivable_total"] == 5000.0
    assert summary["receivable_count"] == 1
    db.close()


def test_finance_extract_page_renders_new_sisfarm_standard():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    now = datetime.now(timezone.utc)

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
        account = FinanceAccount(
            farm_id=farm.id,
            account_name="Sicoob Rural",
            bank_code="756",
            bank_name="Sicoob",
            initial_balance=10000,
            initial_balance_date=date.today(),
            created_at=now,
        )
        db.add_all([user, account])
        db.commit()

    def db_dep():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-extract")
    app.dependency_overrides[get_db] = db_dep
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")

    @app.post("/test-session")
    def set_session(request: Request):
        request.session["user_email"] = "produtor@fazenda.test"
        ensure_csrf_token(request)
        return {"ok": True}

    with LocalTestClient(app, follow_redirects=False) as client:
        client.post("/test-session")
        resp = client.get("/gestao-financeira")
        assert resp.status_code == 200
        html = resp.text
        assert "Extrato financeiro" in html
        assert "Novo lançamento" in html
        assert "A vencer no período" in html
        assert "Ver contas →" in html
        assert 'data-ex-page-size' in html
        assert '<option value="10" selected>10</option>' in html
        assert '<option value="30">30</option>' in html
        assert '<option value="50">50</option>' in html
        assert '<option value="100">100</option>' in html
        assert "finance_extract.js" in html

        resp_30 = client.get("/gestao-financeira?schedule_range=last_30_days")
        assert resp_30.status_code == 200
        assert "Últimos 30 dias" in resp_30.text
    engine.dispose()
