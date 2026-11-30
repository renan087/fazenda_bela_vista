"""PDFs do Financeiro no padrão pdf_kit: as 4 exportações continuam com os mesmos dados."""

from datetime import date, datetime, timedelta, timezone

import pypdfium2
from fastapi import FastAPI, Request
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

import app.models  # noqa: F401
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import Farm, FinanceAccount, FinanceTransaction, FinanceTransactionInstallment, Organization, User
from app.services.finance_report_pdf import demo
from app.web import routes
from tests.test_finance_extract import LocalTestClient


def _text(pdf: bytes) -> str:
    doc = pypdfium2.PdfDocument(pdf)
    return "\n".join(doc[i].get_textpage().get_text_range() for i in range(len(doc)))


def test_modelos_financeiros_de_exemplo_sao_leves_e_paginados():
    for name, pdf in demo().items():
        assert pdf.startswith(b"%PDF-") and len(pdf) < 60_000, name
        assert "Página 1 de" in _text(pdf)


def test_rotas_de_pdf_do_financeiro_usam_o_novo_padrao():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    now = datetime.now(timezone.utc)
    today = date.today()
    with sessions() as db:
        org = Organization(id=1, name="Fazenda Teste", slug="fazenda-teste")
        db.add(org)
        db.flush()
        farm = Farm(id=1, name="Fazenda Bela Vista", location="MG", total_area=40, organization_id=org.id)
        db.add(farm)
        db.flush()
        user = User(id=1, organization_id=org.id, active_farm_id=farm.id, email="produtor@fazenda.test", name="Produtor",
                    hashed_password="x", is_admin=True, is_active=True)
        account = FinanceAccount(farm_id=farm.id, account_name="Sicoob Rural", bank_code="756", bank_name="Sicoob",
                                 initial_balance=10000, initial_balance_date=today - timedelta(days=30), created_at=now)
        db.add_all([user, account])
        db.flush()
        despesa = FinanceTransaction(farm_id=farm.id, finance_account_id=account.id, operation_type="despesa",
                                     payment_condition="a_prazo", launch_date=today - timedelta(days=10), amount=3000,
                                     category="Insumos", product_service="Adubo NPK", description="Adubo parcelado",
                                     installment_count=2, created_at=now)
        receita = FinanceTransaction(farm_id=farm.id, finance_account_id=account.id, operation_type="receita",
                                     payment_condition="a_prazo", launch_date=today - timedelta(days=5), amount=5000,
                                     category="Venda de café", product_service="Lote 14", description="Venda de café",
                                     installment_count=1, created_at=now)
        db.add_all([despesa, receita])
        db.flush()
        db.add_all([
            FinanceTransactionInstallment(finance_transaction_id=despesa.id, installment_number=1, amount=1500,
                                          due_date=today - timedelta(days=3), status="pendente", created_at=now),
            FinanceTransactionInstallment(finance_transaction_id=despesa.id, installment_number=2, amount=1500,
                                          due_date=today + timedelta(days=20), status="pendente", created_at=now),
            FinanceTransactionInstallment(finance_transaction_id=receita.id, installment_number=1, amount=5000,
                                          due_date=today + timedelta(days=12), status="pendente", created_at=now),
        ])
        db.commit()

    def db_dep():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-finance-pdf")
    app.dependency_overrides[get_db] = db_dep
    app.include_router(routes.router)

    @app.post("/test-session")
    def set_session(request: Request):
        request.session["user_email"] = "produtor@fazenda.test"
        ensure_csrf_token(request)
        return {"ok": True}

    with LocalTestClient(app, follow_redirects=False) as client:
        client.post("/test-session")
        extrato = client.get("/gestao-financeira/exportar.pdf")
        assert extrato.status_code == 200 and extrato.headers["content-type"] == "application/pdf"
        assert "Extrato financeiro" in _text(extrato.content)
        lanc = _text(client.get("/gestao-financeira/contas/exportar/lancamentos.pdf").content)
        assert "Receitas e despesas" in lanc and "Adubo NPK" in lanc and "Lote 14" in lanc
        pagar = _text(client.get("/gestao-financeira/contas/exportar/a-pagar.pdf?payables_status=all").content)
        assert "Contas a pagar" in pagar and "Atrasadas" in pagar and "1/2" in pagar
        receber = _text(client.get("/gestao-financeira/contas/exportar/a-receber.pdf?receivables_status=all").content)
        assert "Contas a receber" in receber and "Lote 14" in receber
