"""Testes completos do módulo Financiamentos Rurais (motor MCR, BD local, integração Financeiro e rotas web)."""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timezone
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import ChoiceLoader, DictLoader
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from starlette.datastructures import FormData, UploadFile

from app.db.base import Base
import app.models  # noqa: F401
from app.models import (
    CropSeason,
    Farm,
    FinanceAccount,
    FinanceTransaction,
    FinanceTransactionInstallment,
    Organization,
    RuralCreditProgramRate,
    EconomicIndexRate,
    RuralFinancing,
    RuralFinancingDocument,
    User,
)
from app.routers import rural_financings_web as rf_web
from app.services.entitlements import UNRESTRICTED
from app.services.finance_overview import compute_finance_account_card_balances
from app.services.rural_financing_calc import (
    compute_financing_terms,
    detect_grace_dates,
    effective_annual_rate,
    generate_financing_schedule,
    mcr_pro_rata_factor,
)
from app.services.rural_financing_rates import (
    get_reference_rates_bundle,
    seed_rural_financing_reference_tables,
)
from app.services.rural_financing_service import (
    FINANCING_SOURCE_LABEL,
    confirm_disbursement_release,
    create_rural_financing,
    delete_rural_financing,
    register_extra_amortization,
    revert_financing_installment,
    settle_financing_installment,
    sync_financing_installment_from_payable,
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def rf_db():
    engine = create_engine("sqlite:///:memory:", future=True)
    Base.metadata.create_all(bind=engine)
    Session = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    db = Session()
    try:
        seed_rural_financing_reference_tables(db)
        org = Organization(name="Fazenda Teste", slug="fazenda-teste", is_active=True)
        db.add(org)
        db.flush()
        farm = Farm(organization_id=org.id, name="Fazenda Bela Vista", location="MG", total_area=100.0)
        db.add(farm)
        db.flush()
        season = CropSeason(
            farm_id=farm.id,
            name="Safra 2026/27",
            start_date=date(2026, 7, 1),
            end_date=date(2027, 6, 30),
            cultivated_area=100.0,
            status="ativa",
        )
        db.add(season)
        db.flush()
        user = User(
            name="Produtor Teste",
            email="produtor@teste.local",
            hashed_password="x",
            is_active=True,
            is_admin=True,
            organization_id=org.id,
            active_farm_id=farm.id,
            active_season_id=season.id,
        )
        db.add(user)
        db.flush()
        acc = FinanceAccount(
            farm_id=farm.id,
            account_name="Conta Rural BB",
            bank_code="001",
            bank_name="Banco do Brasil",
            initial_balance=100000.0,
            initial_balance_date=date(2026, 1, 1),
            is_default=True,
            display_order=0,
            created_at=datetime.now(timezone.utc),
        )
        db.add(acc)
        db.commit()
        yield SimpleNamespace(db=db, org=org, farm=farm, season=season, user=user, account=acc)
    finally:
        db.close()
        engine.dispose()


# =========================================================================
# 1. MOTOR DE CÁLCULO MCR (365/366), CARÊNCIA E INDEXADORES
# =========================================================================
def test_mcr_pro_rata_days_and_leap_year_factor():
    # Exemplo real BB: 05/11/2026 -> 15/10/2027 (344 dias corridos em anos não bissextos)
    days1, factor1 = mcr_pro_rata_factor(date(2026, 11, 5), date(2027, 10, 15), 8.0)
    assert days1 == 344
    assert factor1 == pytest.approx((1.08 ** (344 / 365)) - 1.0, rel=1e-6)

    # 15/10/2027 -> 15/10/2028 atravessa ano bissexto 2028 (366 dias corridos)
    days2, factor2 = mcr_pro_rata_factor(date(2027, 10, 15), date(2028, 10, 15), 8.0)
    assert days2 == 366
    expected_frac = (78 / 365) + (288 / 366)
    assert factor2 == pytest.approx((1.08 ** expected_frac) - 1.0, rel=1e-6)


def test_detect_grace_dates_and_terms_bb_case():
    grace_dates = detect_grace_dates(date(2026, 11, 5), date(2029, 10, 15), "anual")
    assert grace_dates == [date(2027, 10, 15), date(2028, 10, 15)]

    terms = compute_financing_terms(date(2026, 11, 5), date(2029, 10, 15), "anual", 6)
    assert terms["capital_parcels"] == 6
    assert terms["grace_months"] == 24
    assert terms["total_months"] == 96
    assert terms["grace_label"] == "2 anos"
    assert terms["total_label"] == "8 anos"

    # Contrato anual feito em 12/2026 com 1º pagamento em 12/2029: 2 anos de carência (2027 e 2028), nunca 3!
    assert detect_grace_dates(date(2026, 12, 1), date(2029, 12, 30), "anual") == [
        date(2027, 12, 30),
        date(2028, 12, 30),
    ]
    terms_dec = compute_financing_terms(date(2026, 12, 1), date(2029, 12, 30), "anual", 6)
    assert terms_dec["grace_months"] == 24 and terms_dec["grace_label"] == "2 anos"

    # Contrato anual feito em 12/2026 com 1º pagamento em 12/2027 (mesmo com 29 dias a mais): Sem carência!
    assert detect_grace_dates(date(2026, 12, 1), date(2027, 12, 30), "anual") == []
    terms_no_grace = compute_financing_terms(date(2026, 12, 1), date(2027, 12, 30), "anual", 1)
    assert terms_no_grace["grace_months"] == 0 and terms_no_grace["grace_label"] == "Sem carência"


def test_schedule_grace_paid_vs_capitalized_and_proportional():
    # Com juros na carência: 2 linhas de carência com valor > 0 + 6 parcelas de capital
    rows_paid = generate_financing_schedule(
        principal=300000.0,
        rate_annual=8.0,
        frequency="anual",
        count=6,
        first_due_date=date(2029, 10, 15),
        amortization="sac",
        base_date=date(2026, 11, 5),
        interest_during_grace=True,
        interest_calc_mode="integral",
    )
    assert len(rows_paid) == 8
    assert rows_paid[0]["is_grace"] is True and rows_paid[0]["total_amount"] > 0 and rows_paid[0]["days_count"] == 344
    assert rows_paid[1]["is_grace"] is True and rows_paid[1]["total_amount"] > 0 and rows_paid[1]["days_count"] == 366
    assert sum(r["principal_amount"] for r in rows_paid) == pytest.approx(300000.0, abs=0.05)

    # Sem juros na carência: mantém as 2 linhas visíveis com R$ 0,00 e capitaliza juros no saldo
    rows_cap = generate_financing_schedule(
        principal=300000.0,
        rate_annual=8.0,
        frequency="anual",
        count=6,
        first_due_date=date(2029, 10, 15),
        amortization="sac",
        base_date=date(2026, 11, 5),
        interest_during_grace=False,
        interest_calc_mode="integral",
    )
    assert len(rows_cap) == 8
    assert rows_cap[0]["is_grace"] is True and rows_cap[0]["total_amount"] == 0.0
    assert rows_cap[1]["is_grace"] is True and rows_cap[1]["total_amount"] == 0.0
    assert sum(r["principal_amount"] for r in rows_cap) > 300000.0

    # Proporcional à parcela (modalidade BB)
    rows_prop = generate_financing_schedule(
        principal=300000.0,
        rate_annual=8.0,
        frequency="anual",
        count=6,
        first_due_date=date(2029, 10, 15),
        amortization="sac",
        base_date=date(2026, 11, 5),
        interest_during_grace=True,
        interest_calc_mode="proporcional",
    )
    assert len(rows_prop) == 8
    # Na modalidade proporcional, o juros cresce com o prazo de cada parcela individual
    assert rows_prop[7]["interest_amount"] > rows_prop[2]["interest_amount"]


def test_effective_annual_rate_composition():
    assert effective_annual_rate(8.0, 0.0) == 8.0
    # (1 + 0.0792) * (1 + 0.05) - 1 = 13.316% (precisão 4 casas para cálculo MCR)
    assert effective_annual_rate(5.0, 7.92) == pytest.approx(13.316, abs=1e-4)


# =========================================================================
# 2. TABELAS LOCAIS (PLANO SAFRA + ÍNDICES BCB/SGS)
# =========================================================================
def test_reference_tables_seed_idempotent_and_date_lookup(rf_db):
    db = rf_db.db
    count_prog_before = db.query(RuralCreditProgramRate).count()
    count_idx_before = db.query(EconomicIndexRate).count()
    assert count_prog_before >= 48
    assert count_idx_before >= 60

    # Segunda chamada deve ser idempotente (zero duplicatas)
    res = seed_rural_financing_reference_tables(db)
    assert res["programs"] == 0 and res["indexes"] == 0

    # Consulta histórica 2020-08-10 (sem rede!)
    b2020 = get_reference_rates_bundle(db, date(2020, 8, 10), allow_remote=False)
    assert b2020["plano_safra"]["cycle"] == "2020/21"
    pronamp_2020 = next(p for p in b2020["plano_safra"]["presets"] if p["key"] == "pronamp_custeio")
    assert pronamp_2020["rate_annual"] == 5.0
    irp_2020 = next(i for i in b2020["indexes"] if i["id"] == "IRP")
    assert irp_2020["rate_annual"] == 2.11
    assert "IRP (2,11% a.a.) + taxa" == irp_2020["label"]

    # Consulta atual 2026-11-05
    b2026 = get_reference_rates_bundle(db, date(2026, 11, 5), allow_remote=False)
    assert b2026["plano_safra"]["cycle"] == "2026/27"
    pronamp_2026 = next(p for p in b2026["plano_safra"]["presets"] if p["key"] == "pronamp_custeio")
    assert pronamp_2026["rate_annual"] == 10.0
    irp_2026 = next(i for i in b2026["indexes"] if i["id"] == "IRP")
    assert irp_2026["rate_annual"] == 7.92


# =========================================================================
# 3. INTEGRAÇÃO COMPLETA: EXTRATO, CONTAS A PAGAR, RECÁLCULO E ANEXOS
# =========================================================================
def test_create_financing_extract_payables_bidirectional_sync_and_amortization(rf_db):
    db = rf_db.db
    farm = rf_db.farm
    season = rf_db.season
    acc = rf_db.account

    # Rejeita data de crédito anterior à data do contrato
    with pytest.raises(ValueError, match="anterior à data do contrato"):
        create_rural_financing(
            db,
            farm_id=farm.id,
            season_id=season.id,
            payload={
                "title": "Erro Data",
                "contract_date": date(2026, 11, 5),
                "release_date": date(2026, 11, 1),
                "release_status": "liberado",
                "principal": 100000.0,
                "finance_account_id": acc.id,
                "first_due_date": date(2027, 11, 5),
            },
        )

    # Cria financiamento completo com carência (sem cobrar juros na carência), encargos separados e PDF anexado
    rf = create_rural_financing(
        db,
        farm_id=farm.id,
        season_id=season.id,
        payload={
            "title": "Moderfrota Trator Teste",
            "line_key": "moderfrota",
            "line_name": "Moderfrota (BNDES)",
            "purpose": "Investimento",
            "instrument": "CCB Rural / Repasse BNDES",
            "resource_origin": "Repasse BNDES",
            "contract_number": "CCB-999",
            "contract_bank_code": "001",
            "finance_account_id": acc.id,
            "season_label": season.name,
            "contract_date": date(2026, 11, 5),
            "principal": 300000.0,
            "rate_annual": 8.0,
            "indexer": "Prefixada",
            "amortization": "sac",
            "frequency": "anual",
            "installments_count": 3,
            "first_due_date": date(2028, 10, 15),  # gera 1 data de carência (15/10/2027)
            "interest_during_grace": False,
            "interest_calc_mode": "integral",
            "release_status": "liberado",
            "release_date": date(2026, 11, 6),
            "fee_proagro": 3000.0,
            "fee_iof": 500.0,
            "fee_tac": 0.0,
            "fee_mode": "separate",
            "doc_category": "Cédula / Contrato Assinado (CCR/CCB/CPR)",
        },
        uploaded_files=[("cedula_assinada.pdf", "application/pdf", b"%PDF-1.4 demo")],
    )
    db.commit()

    # 1 linha de carência (R$ 0,00) + 3 parcelas de capital = 4 linhas na ficha
    assert len(rf.installments) == 4
    assert rf.installments[0].is_grace is True and float(rf.installments[0].total_amount) == 0.0
    assert len(rf.documents) == 1 and rf.documents[0].filename == "cedula_assinada.pdf"

    # No Contas a Pagar devem existir apenas as 3 parcelas cobráveis (carência R$ 0,00 NÃO gera payable)
    pay_tx = db.query(FinanceTransaction).filter_by(id=rf.payables_transaction_id).one()
    assert pay_tx.source == FINANCING_SOURCE_LABEL
    assert pay_tx.operation_type == "despesa" and pay_tx.payment_condition == "a_prazo"
    assert len(pay_tx.installments) == 3

    # Saldo da conta deve refletir saldo inicial (100k) + crédito bruto (300k) - encargos (3,5k) = 396.500,00
    all_txs = db.query(FinanceTransaction).filter_by(farm_id=farm.id).all()
    balances, _ = compute_finance_account_card_balances([acc], all_txs)
    assert balances[acc.id] == pytest.approx(396500.0, abs=0.01)

    # Quitar 1ª parcela de capital antecipadamente (em 15/07/2028 em vez de 15/10/2028) -> sincroniza payable e recalcula próxima
    cap1 = rf.installments[1]
    cap2_interest_before = float(rf.installments[2].interest_amount)
    settle_financing_installment(
        db,
        rf,
        cap1,
        paid_at=date(2028, 7, 15),
        paid_amount=float(cap1.total_amount),
        paid_account_id=acc.id,
        payment_notes="Antecipado",
    )
    db.commit()
    db.refresh(rf)

    linked_pay1 = db.query(FinanceTransactionInstallment).filter_by(id=cap1.finance_installment_id).one()
    assert linked_pay1.status == "pago"
    assert linked_pay1.paid_at == date(2028, 7, 15)
    # Como pagou antes, o intervalo até a parcela 2 aumentou -> juros da parcela 2 foi recalculado
    assert rf.installments[2].recalculated is True
    assert float(rf.installments[2].interest_amount) != cap2_interest_before

    # Sincronização bidirecional: marcar parcela 2 paga direto em Contas a Pagar e sincronizar
    cap2 = rf.installments[2]
    linked_pay2 = db.query(FinanceTransactionInstallment).filter_by(id=cap2.finance_installment_id).one()
    linked_pay2.status = "pago"
    linked_pay2.paid_at = date(2029, 10, 15)
    sync_financing_installment_from_payable(db, linked_pay2)
    db.commit()
    db.refresh(cap2)
    assert cap2.status == "pago" and cap2.paid_at == date(2029, 10, 15)

    # Estornar parcela 2 via Financiamentos
    revert_financing_installment(db, rf, cap2)
    db.commit()
    db.refresh(linked_pay2)
    assert cap2.status == "pendente" and linked_pay2.status == "pendente"

    # Amortização extraordinária abate principal das últimas parcelas e debita no Extrato
    bal_before_extra = compute_finance_account_card_balances(
        [acc], db.query(FinanceTransaction).filter_by(farm_id=farm.id).all()
    )[0][acc.id]
    register_extra_amortization(
        db,
        rf,
        amount=50000.0,
        payment_date=date(2028, 9, 1),
        account_id=acc.id,
        notes="Receita venda café",
    )
    db.commit()
    bal_after_extra = compute_finance_account_card_balances(
        [acc], db.query(FinanceTransaction).filter_by(farm_id=farm.id).all()
    )[0][acc.id]
    assert bal_after_extra == pytest.approx(bal_before_extra - 50000.0, abs=0.01)

    # Excluir financiamento remove contrato, anexos e transações financeiras vinculadas
    rf_id = rf.id
    delete_rural_financing(db, rf)
    db.commit()
    assert db.query(RuralFinancing).filter_by(id=rf_id).first() is None
    assert db.query(RuralFinancingDocument).filter_by(financing_id=rf_id).count() == 0
    assert db.query(FinanceTransaction).filter_by(farm_id=farm.id).count() == 0


def test_tranches_and_net_fee_mode(rf_db):
    db = rf_db.db
    rf = create_rural_financing(
        db,
        farm_id=rf_db.farm.id,
        season_id=rf_db.season.id,
        payload={
            "title": "Tranches Net Fee",
            "contract_bank_code": "756",
            "finance_account_id": rf_db.account.id,
            "contract_date": date(2026, 8, 1),
            "principal": 200000.0,
            "rate_annual": 10.0,
            "indexer": "Prefixada",
            "amortization": "sac",
            "frequency": "anual",
            "installments_count": 2,
            "first_due_date": date(2027, 8, 1),
            "release_status": "tranches",
            "release_date": date(2026, 8, 2),
            "tranche1_pct": 60.0,
            "tranche2_date": date(2026, 10, 1),
            "fee_proagro": 2000.0,
            "fee_mode": "net",
        },
    )
    db.commit()
    assert len(rf.disbursements) == 2
    d1, d2 = rf.disbursements
    assert d1.status == "liberado" and d2.status == "aguardando"
    assert d1.credit_transaction_id is not None and d1.fee_transaction_id is None
    credit_tx = db.query(FinanceTransaction).filter_by(id=d1.credit_transaction_id).one()
    # 60% de 200k = 120k menos 2k de encargos = 118k líquido
    assert float(credit_tx.amount) == pytest.approx(118000.0, abs=0.01)

    # Confirmar 2ª tranche rejeita data anterior ao contrato
    with pytest.raises(ValueError, match="anterior à data do contrato"):
        confirm_disbursement_release(
            db, financing=rf, disbursement=d2, released_date=date(2026, 7, 15), account_id=rf_db.account.id
        )

    confirm_disbursement_release(
        db, financing=rf, disbursement=d2, released_date=date(2026, 10, 5), account_id=rf_db.account.id
    )
    db.commit()
    assert d2.status == "liberado" and d2.credit_transaction_id is not None


def _simple_contract(rf_db, **overrides):
    payload = {
        "title": "Contrato simples",
        "contract_bank_code": "001",
        "finance_account_id": rf_db.account.id,
        "contract_date": date(2026, 7, 1),
        "release_date": date(2026, 7, 1),
        "release_status": "liberado",
        "principal": 100000.0,
        "rate_annual": 8.0,
        "indexer": "Prefixada",
        "amortization": "sac",
        "frequency": "anual",
        "installments_count": 2,
        "first_due_date": date(2027, 7, 1),
    }
    payload.update(overrides)
    return create_rural_financing(rf_db.db, farm_id=rf_db.farm.id, season_id=rf_db.season.id, payload=payload)


def _balances(rf_db):
    accounts = rf_db.db.query(FinanceAccount).all()
    return compute_finance_account_card_balances(accounts, rf_db.db.query(FinanceTransaction).all())[0]


def test_payment_debits_the_chosen_account_everywhere(rf_db):
    from app.repositories.farm import FarmRepository
    from app.services.dashboard import _build_dashboard_finance_flow
    from app.services.finance_overview import _collect_finance_transaction_rows

    db = rf_db.db
    other = FinanceAccount(
        farm_id=rf_db.farm.id,
        account_name="Sicoob",
        bank_code="756",
        bank_name="Sicoob",
        initial_balance=80000.0,
        initial_balance_date=date(2026, 1, 1),
        is_default=False,
        display_order=1,
        created_at=datetime.now(timezone.utc),
    )
    db.add(other)
    db.commit()
    rf = _simple_contract(rf_db)
    settle_financing_installment(db, rf, rf.installments[0], paid_at=date(2027, 7, 1), paid_account_id=other.id)

    assert _balances(rf_db) == {rf_db.account.id: 200000.0, other.id: 22000.0}
    repo = FarmRepository(db)
    assert repo.count_finance_transactions_for_account(other.id) == 1

    def extract(account_id):
        return _collect_finance_transaction_rows(
            repo, farm_id=rf_db.farm.id, period_start=None, period_end=None, finance_account_id=account_id
        )

    assert [r["debit"] for r in extract(other.id)] == [58000.0]
    assert "Sicoob" in extract(other.id)[0]["detail"]
    assert [r["credit"] for r in extract(rf_db.account.id)] == [100000.0]
    flow = _build_dashboard_finance_flow(repo, rf_db.farm.id, date(2027, 7, 2))
    assert flow["balance"] == pytest.approx(222000.0)

    revert_financing_installment(db, rf, rf.installments[0])
    assert _balances(rf_db)[other.id] == 80000.0


def test_waiting_contract_only_reaches_payables_after_release(rf_db):
    db = rf_db.db
    rf = _simple_contract(rf_db, release_status="aguardando")
    assert rf.payables_transaction_id is None
    assert db.query(FinanceTransactionInstallment).count() == 0
    with pytest.raises(ValueError, match="ainda não foi liberado"):
        settle_financing_installment(db, rf, rf.installments[0], paid_at=date(2027, 7, 1))
    with pytest.raises(ValueError, match="antes do 1º vencimento"):
        confirm_disbursement_release(
            db, rf, rf.disbursements[0], released_date=date(2027, 7, 1), account_id=rf_db.account.id
        )

    disb = rf.disbursements[0]
    confirm_disbursement_release(db, rf, disb, released_date=date(2026, 12, 1), account_id=rf_db.account.id)
    # 212 dias em vez de 365: juros contam só a partir do dia em que o dinheiro caiu
    assert float(rf.installments[0].interest_amount) == pytest.approx(100000 * (1.08 ** (212 / 365) - 1), abs=1)
    payables = db.query(FinanceTransactionInstallment).order_by(FinanceTransactionInstallment.installment_number).all()
    assert [float(p.amount) for p in payables] == [float(i.total_amount) for i in rf.installments]

    with pytest.raises(ValueError, match="já foi confirmada"):
        confirm_disbursement_release(db, rf, disb, released_date=date(2026, 12, 1), account_id=rf_db.account.id)
    assert _balances(rf_db)[rf_db.account.id] == 200000.0
    delete_rural_financing(db, rf)
    assert _balances(rf_db)[rf_db.account.id] == 100000.0


def test_late_release_drops_grace_periods_before_the_money(rf_db):
    db = rf_db.db
    rf = _simple_contract(rf_db, release_status="aguardando", first_due_date=date(2028, 7, 1))
    assert [i.is_grace for i in rf.installments] == [True, False, False]
    confirm_disbursement_release(
        db, rf, rf.disbursements[0], released_date=date(2027, 8, 1), account_id=rf_db.account.id
    )
    assert rf.installments[0].status == "sem_cobranca" and float(rf.installments[0].total_amount) == 0.0
    assert db.query(FinanceTransactionInstallment).count() == 2


def test_partial_payment_and_excess_amortization_are_refused(rf_db):
    db = rf_db.db
    rf = _simple_contract(rf_db)
    first = rf.installments[0]
    for value in (10000.0, 0.0):
        with pytest.raises(ValueError):
            settle_financing_installment(db, rf, first, paid_at=date(2027, 7, 1), paid_amount=value)
    assert first.status == "pendente"
    with pytest.raises(ValueError, match="O máximo é R\\$ 100.000,00"):
        register_extra_amortization(
            db, rf, payment_date=date(2026, 8, 1), amount=150000.0, account_id=rf_db.account.id
        )
    assert _balances(rf_db)[rf_db.account.id] == 200000.0

    settle_financing_installment(
        db, rf, first, paid_at=date(2027, 7, 1), paid_amount=57000.0, accept_discount=True
    )
    assert first.status == "pago" and _balances(rf_db)[rf_db.account.id] == 143000.0
    with pytest.raises(ValueError, match="já está paga"):
        settle_financing_installment(db, rf, first, paid_at=date(2027, 7, 1))


# =========================================================================
# 4. ROTAS WEB, RENDERIZAÇÃO HTML E PARIDADE COM O PROTÓTIPO APROVADO
# =========================================================================
def test_web_routes_and_ui_fidelity_against_prototype(rf_db, monkeypatch):
    from app.web import routes as web_routes

    db = rf_db.db
    farm = rf_db.farm
    season = rf_db.season
    user = rf_db.user
    acc = rf_db.account

    scope = {
        "active_farm": farm,
        "active_farm_id": farm.id,
        "active_season": season,
        "active_season_id": season.id,
        "farms": [farm],
        "seasons": [season],
    }

    monkeypatch.setattr(web_routes, "_global_scope_context", lambda request, repo: scope)
    monkeypatch.setattr(rf_web, "validate_csrf", lambda request, token: None)

    def _base_ctx(request, usr, csrf_token, page, **kwargs):
        kwargs.pop("_repo", None)
        return {
            "request": request,
            "user": usr,
            "csrf_token": csrf_token,
            "can_write_page": True,
            "plan_entitlements": UNRESTRICTED,
            "flash": request.session.pop("flash", None),
            **scope,
            **kwargs,
        }

    monkeypatch.setattr(web_routes, "_base_context", _base_ctx)
    env_tpl = web_routes.templates.env.overlay(
        loader=ChoiceLoader([
            DictLoader({"base.html": "{% block content %}{% endblock %}"}),
            web_routes.templates.env.loader,
        ])
    )

    class _FakeTemplates:
        def TemplateResponse(self, name, context, status_code=200):
            html = env_tpl.get_template(name).render(**context)
            return SimpleNamespace(status_code=status_code, body=html.encode("utf-8"))

    monkeypatch.setattr(web_routes, "templates", _FakeTemplates())

    def make_req(path="/gestao-financeira/financiamentos", form_items=None):
        req = SimpleNamespace(
            url=SimpleNamespace(path=path),
            session={"csrf_token": "tok"},
            url_for=lambda name, **kw: f"/static/{kw.get('path', '')}",
        )
        if form_items is not None:
            async def _get_form():
                return FormData([("csrf_token", "tok"), *form_items])
            req.form = _get_form
        return req

    # 1. GET Visão Geral + Simulador (verifica estrutura fiel ao protótipo)
    resp_list = rf_web.rural_financings_list_page(make_req(), db=db, user=user, csrf_token="tok")
    html_list = resp_list.body.decode("utf-8")
    assert "Financiamentos rurais" in html_list
    assert "Simular parcelas" in html_list
    assert 'class="rf-modal is-wide"' in html_list
    assert 'id="rf-sim-sched-backdrop"' in html_list
    # Sem subtítulo explicativo no modal do simulador (pedido explícito do usuário)
    assert "Cálculo real padrão MCR" not in html_list

    # 2. GET API Referências pela data de contratação
    resp_ref = rf_web.rural_financing_references_api(make_req(), data="2020-08-10", db=db, user=user)
    ref_data = json.loads(resp_ref.body.decode("utf-8"))
    assert ref_data["plano_safra"]["cycle"] == "2020/21"
    assert any(ix["id"] == "IRP" and ix["rate_annual"] == 2.11 for ix in ref_data["indexes"])

    # 3. GET Wizard Novo Financiamento — valida ordem Taxa antes de Indexador, min/max datas, switches e gaveta
    resp_new = rf_web.rural_financing_new_page(make_req("/gestao-financeira/financiamentos/novo"), db=db, user=user, csrf_token="tok")
    html_new = resp_new.body.decode("utf-8")
    assert html_new.index('name="rate_annual"') < html_new.index('name="indexer"')
    assert 'min="1990-01-01" max="2099-12-31"' in html_new
    assert 'data-rf-fee-switch="separate"' in html_new and 'data-rf-fee-switch="net"' in html_new
    assert 'id="rf-step3-rate-ro"' in html_new
    assert 'id="rf-account-drawer"' in html_new
    assert "Gera vencimento só de juros nos períodos anteriores" not in html_new

    # 4. POST Conta rápida via gaveta lateral
    resp_acc = asyncio.run(
        rf_web.rural_financing_quick_account_action(
            make_req(
                "/gestao-financeira/financiamentos/conta-rapida",
                [("nome", "Sicoob Fazenda"), ("bank_code", "756"), ("saldo", "15.000,00"), ("saldo_em", "2026-11-01")],
            ),
            db=db,
            user=user,
        )
    )
    new_acc = json.loads(resp_acc.body.decode("utf-8"))
    assert new_acc["name"] == "Sicoob Fazenda" and new_acc["code"] == "756" and new_acc["balance"] == 15000.0

    # 5. POST Criar financiamento com anexo multipart real
    pdf_upload = UploadFile(file=BytesIO(b"%PDF-1.4 contrato"), filename="contrato_sicoob.pdf")
    resp_create = asyncio.run(
        rf_web.create_rural_financing_action(
            make_req(
                "/gestao-financeira/financiamentos",
                [
                    ("title", "PRONAMP Teste Rota"),
                    ("line_key", "pronamp_custeio"),
                    ("line_name", "PRONAMP Custeio"),
                    ("purpose", "Custeio"),
                    ("contract_bank_code", "756"),
                    ("finance_account_id", str(new_acc["id"])),
                    ("contract_date", "2026-11-05"),
                    ("principal", "250.000,00"),
                    ("rate_annual", "8,00"),
                    ("indexer", "IRP"),
                    ("release_status", "liberado"),
                    ("release_date", "2026-11-05"),
                    ("frequency", "anual"),
                    ("installments_count", "3"),
                    ("first_due_date", "2028-10-15"),
                    ("amortization", "sac"),
                    ("interest_during_grace", "1"),
                    ("interest_calc_mode", "integral"),
                    ("doc_category", "Cédula / Contrato Assinado (CCR/CCB/CPR)"),
                    ("attachments", pdf_upload),
                ],
            ),
            db=db,
            user=user,
        )
    )
    created = db.query(RuralFinancing).order_by(RuralFinancing.id.desc()).first()
    assert created is not None
    assert resp_create.headers["location"] == f"/gestao-financeira/financiamentos/{created.id}"
    assert created.indexer == "IRP"
    assert float(created.effective_rate_annual) == pytest.approx(16.55, abs=0.02)
    assert len(created.documents) == 1

    # 6. GET Ficha do contrato em todas as 4 abas
    for tab in ("parcelas", "liberacoes", "documentos", "cadastro"):
        resp_det = rf_web.rural_financing_detail_page(
            make_req(f"/gestao-financeira/financiamentos/{created.id}"),
            created.id,
            tab=tab,
            db=db,
            user=user,
            csrf_token="tok",
        )
        html_det = resp_det.body.decode("utf-8")
        assert "PRONAMP Teste Rota" in html_det
        if tab == "documentos":
            assert "contrato_sicoob.pdf" in html_det

    # 7. Download do documento anexado
    doc_id = created.documents[0].id
    resp_dl = rf_web.download_rural_financing_document(make_req(), doc_id, db=db, user=user)
    assert resp_dl.status_code == 200 and resp_dl.body == b"%PDF-1.4 contrato"

    # 8. Verifica correções de CSS obrigatórias no styles.css (sem linha vertical verde e sem spinners)
    css_text = (ROOT / "app" / "static" / "css" / "styles.css").read_text(encoding="utf-8")
    assert ".rf-affix input:focus-visible" in css_text
    assert "outline: none !important;" in css_text
    assert ".rf-modal.is-wide { max-width: 1030px; }" in css_text
    assert ".rf-sched-body::-webkit-scrollbar" in css_text

    # 9. Verifica que Financiamentos rurais é página separada no menu Financeiro da sidebar (e não aba no Extrato)
    sidebar_html = (ROOT / "app" / "templates" / "partials" / "sidebar.html").read_text(encoding="utf-8")
    assert "'/gestao-financeira/financiamentos'" in sidebar_html
    assert "'page': 'finance_financings'" in sidebar_html
    assert "finance_tabs" not in (ROOT / "app" / "templates" / "finance_management.html").read_text(encoding="utf-8")
    assert "finance_tabs" not in (ROOT / "app" / "templates" / "finance_accounts.html").read_text(encoding="utf-8")
    assert "finance_tabs" not in html_list
