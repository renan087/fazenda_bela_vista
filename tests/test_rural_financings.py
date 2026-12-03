"""Testes completos do módulo Financiamentos Rurais (motor MCR, BD local, integração Financeiro e rotas web)."""

from __future__ import annotations

import asyncio
import json
import re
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
    update_rural_financing,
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
def _edit_payload(rf, **overrides):
    payload = {
        "title": rf.title,
        "line_key": rf.line_key,
        "line_name": rf.line_name,
        "contract_bank_code": rf.contract_bank_code,
        "finance_account_id": rf.finance_account_id,
        "contract_date": rf.contract_date,
        "principal": float(rf.principal),
        "rate_annual": float(rf.rate_annual),
        "indexer": rf.indexer,
        "release_status": "liberado",
        "release_date": date(2026, 7, 1),
        "frequency": rf.frequency,
        "installments_count": rf.capital_installments_count,
        "first_due_date": rf.first_due_date,
        "amortization": rf.amortization,
        "interest_during_grace": rf.interest_during_grace,
        "interest_calc_mode": rf.interest_calc_mode,
    }
    payload.update(overrides)
    return payload


def _second_account(rf_db):
    other = FinanceAccount(
        farm_id=rf_db.farm.id,
        account_name="Sicoob",
        bank_code="756",
        bank_name="Sicoob",
        initial_balance=0.0,
        initial_balance_date=date(2026, 1, 1),
        display_order=1,
        created_at=datetime.now(timezone.utc),
    )
    rf_db.db.add(other)
    rf_db.db.commit()
    return other


def test_edit_without_payment_rebuilds_schedule_extract_and_payables(rf_db):
    db = rf_db.db
    rf = _simple_contract(rf_db)
    assert update_rural_financing(db, rf, _edit_payload(rf, principal=150000.0, installments_count=3)) is True
    db.refresh(rf)
    paying = [i for i in rf.installments if float(i.principal_amount) > 0]
    assert len(paying) == 3
    assert sum(float(i.principal_amount) for i in rf.installments) == pytest.approx(150000.0, abs=0.01)
    assert _balances(rf_db)[rf_db.account.id] == 250000.0
    payables = db.query(FinanceTransactionInstallment).order_by(FinanceTransactionInstallment.installment_number).all()
    assert [float(p.amount) for p in payables] == [float(i.total_amount) for i in rf.installments]


def test_edit_after_payment_locks_money_but_allows_account_change(rf_db):
    db = rf_db.db
    other = _second_account(rf_db)
    rf = _simple_contract(rf_db)
    first = rf.installments[0]
    settle_financing_installment(db, rf, first, paid_at=date(2027, 7, 1))
    db.commit()
    before = _balances(rf_db)

    for change in (
        {"principal": 90000.0},
        {"rate_annual": 9.0},
        {"indexer": "IPCA"},
        {"contract_date": date(2026, 6, 30)},
        {"first_due_date": date(2027, 8, 1)},
        {"installments_count": 4},
        {"interest_during_grace": not rf.interest_during_grace},
    ):
        with pytest.raises(ValueError, match="pagamento registrado"):
            update_rural_financing(db, rf, _edit_payload(rf, **change))
        db.rollback()

    assert update_rural_financing(db, rf, _edit_payload(rf, title="Novo nome", finance_account_id=other.id)) is False
    db.commit()
    db.refresh(rf)
    assert rf.title == "Novo nome" and rf.finance_account_id == other.id
    # O que já foi pago e recebido continua na conta de origem
    assert _balances(rf_db) == before
    settle_financing_installment(db, rf, rf.installments[1], paid_at=date(2028, 7, 1))
    db.commit()
    after = _balances(rf_db)
    assert after[rf_db.account.id] == before[rf_db.account.id]
    assert after[other.id] == pytest.approx(before[other.id] - float(rf.installments[1].total_amount), abs=0.01)


def test_create_rejects_inconsistent_contracts(rf_db):
    for change in (
        {"first_due_date": date(2026, 7, 1)},
        {"fee_tac": 100000.0, "fee_mode": "net"},
        {"release_status": "tranches", "tranche1_amount": 100000.0, "tranche2_date": date(2026, 10, 1)},
    ):
        with pytest.raises(ValueError):
            _simple_contract(rf_db, **change)
        rf_db.db.rollback()
    assert rf_db.db.query(RuralFinancing).count() == 0


def _web_env(rf_db, monkeypatch):
    from app.web import routes as web_routes

    scope = {
        "active_farm": rf_db.farm,
        "active_farm_id": rf_db.farm.id,
        "active_season": rf_db.season,
        "active_season_id": rf_db.season.id,
        "farms": [rf_db.farm],
        "seasons": [rf_db.season],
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

    def make_req(path="/gestao-financeira/financiamentos", form_items=None, query=None, fetch=False):
        req = SimpleNamespace(
            url=SimpleNamespace(path=path),
            session={"csrf_token": "tok"},
            headers={"x-requested-with": "fetch"} if fetch else {},
            query_params=query or {},
            url_for=lambda name, **kw: f"/static/{kw.get('path', '')}",
        )
        if form_items is not None:
            async def _get_form():
                return FormData([("csrf_token", "tok"), *form_items])
            req.form = _get_form
        return req

    return make_req


def _page_state(resp):
    html = resp.body.decode("utf-8")
    raw = re.search(r'<script[^>]*id="fr-data"[^>]*>(.*?)</script>', html, re.S).group(1)
    return html, json.loads(raw)


def test_web_pages_create_documents_and_delete(rf_db, monkeypatch):
    db, user = rf_db.db, rf_db.user
    make_req = _web_env(rf_db, monkeypatch)

    html, data = _page_state(rf_web.rural_financings_list_page(make_req(), db=db, user=user, csrf_token="tok"))
    assert 'id="fr-page"' in html and 'id="fr-layer"' in html
    assert "Simular parcelas" in html and "Novo financiamento" in html
    assert "CET (Custo Efetivo Total)" in json.dumps(data, ensure_ascii=False)

    ref = json.loads(rf_web.rural_financing_references_api(make_req(), data="2020-08-10", db=db, user=user).body)
    assert ref["plano_safra"]["cycle"] == "2020/21"
    assert any(ix["id"] == "IRP" and ix["rate_annual"] == 2.11 for ix in ref["indexes"])

    resp_acc = asyncio.run(
        rf_web.rural_financing_quick_account_action(
            make_req(
                form_items=[("nome", "Sicoob Fazenda"), ("bank_code", "756"), ("saldo", "15.000,00"), ("saldo_em", "2026-11-01")]
            ),
            db=db,
            user=user,
        )
    )
    new_acc = json.loads(resp_acc.body.decode("utf-8"))
    assert new_acc["name"] == "Sicoob Fazenda" and new_acc["code"] == "756" and new_acc["balance"] == 15000.0

    form = [
        ("title", "PRONAMP Teste Rota"),
        ("line_key", "pronamp_custeio"),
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
    ]
    files = [
        ("doc_categories_json", json.dumps(["CET (Custo Efetivo Total)", "Carta do gerente"])),
        ("attachments", UploadFile(file=BytesIO(b"%PDF-1.4 contrato"), filename="cet.pdf")),
        ("attachments", UploadFile(file=BytesIO(b"%PDF-1.4 carta"), filename="carta.pdf")),
    ]
    resp = asyncio.run(
        rf_web.create_rural_financing_action(make_req(form_items=form + files, fetch=True), db=db, user=user)
    )
    body = json.loads(resp.body)
    assert body["ok"] is True
    created = db.query(RuralFinancing).one()
    assert float(created.effective_rate_annual) == pytest.approx(16.55, abs=0.02)
    assert {d.filename: d.category for d in created.documents} == {
        "cet.pdf": "CET (Custo Efetivo Total)",
        "carta.pdf": "Carta do gerente",
    }

    for page in (rf_web.rural_financing_detail_page, rf_web.rural_financing_edit_page):
        kwargs = {"tab": "documentos"} if page is rf_web.rural_financing_detail_page else {}
        html, _ = _page_state(page(make_req(), created.id, db=db, user=user, csrf_token="tok", **kwargs))
        assert "PRONAMP Teste Rota" in html and "cet.pdf" in html
    _page_state(rf_web.rural_financing_new_page(make_req(), db=db, user=user, csrf_token="tok"))

    doc = next(d for d in created.documents if d.filename == "cet.pdf")
    dl = rf_web.download_rural_financing_document(make_req(), doc.id, db=db, user=user)
    assert dl.status_code == 200 and dl.body == b"%PDF-1.4 contrato"

    edited = [("title", "Nome novo") if k == "title" else (k, v) for k, v in form]
    resp = asyncio.run(
        rf_web.update_rural_financing_action(make_req(form_items=edited, fetch=True), created.id, db=db, user=user)
    )
    assert json.loads(resp.body)["ok"] is True
    db.refresh(created)
    assert created.title == "Nome novo"

    # Contrato com lançamentos no Extrato só sai com a ciência marcada
    args = {"csrf_token": "tok", "db": db, "user": user}
    cid = created.id
    refused = rf_web.delete_rural_financing_action(make_req(fetch=True), cid, ciente=None, **args)
    assert refused.status_code == 422 and db.get(RuralFinancing, cid) is not None
    accepted = rf_web.delete_rural_financing_action(make_req(fetch=True), cid, ciente="1", **args)
    assert json.loads(accepted.body)["ok"] is True
    assert db.query(RuralFinancing).count() == 0
    assert db.query(FinanceTransaction).count() == 0
    missing = rf_web.delete_rural_financing_action(make_req(fetch=True), cid, ciente="1", **args)
    assert missing.status_code == 404


def test_reports_pdf_xlsx_and_preview(rf_db, monkeypatch):
    from openpyxl import load_workbook

    db, user = rf_db.db, rf_db.user
    make_req = _web_env(rf_db, monkeypatch)
    empty = rf_web.rural_financings_report_preview(make_req(query={"modelo": "div"}), db=db, user=user)
    assert "error" in json.loads(empty.body)

    rf = _simple_contract(rf_db, title="=1+1")
    _simple_contract(rf_db, title="Outro contrato")
    settle_financing_installment(db, rf, rf.installments[0], paid_at=date(2027, 7, 1))
    db.commit()
    for model in ("div", "par", "pag", "con", "all"):
        query = {"modelo": model, "contratos": "tudo", "periodo": "tudo", "separar": "1"}
        preview = json.loads(rf_web.rural_financings_report_preview(make_req(query=query), db=db, user=user).body)
        assert "error" not in preview, model
        pdf = rf_web.rural_financings_report_pdf(make_req(query=query), db=db, user=user)
        assert pdf.body.startswith(b"%PDF"), model
        xlsx = rf_web.rural_financings_report_xlsx(make_req(query=query), db=db, user=user)
        book = load_workbook(BytesIO(xlsx.body))
        assert all(c.data_type != "f" for ws in book for row in ws.iter_rows() for c in row), model

    single = {"modelo": "con", "contrato": str(rf.id), "unico": "1"}
    xlsx = rf_web.rural_financings_report_xlsx(make_req(query=single), db=db, user=user)
    cells = [str(c.value) for ws in load_workbook(BytesIO(xlsx.body)) for row in ws.iter_rows() for c in row]
    assert any("1+1" in c for c in cells) and not any("Outro contrato" in c for c in cells)


def test_old_screens_are_gone_and_menu_entry_remains():
    templates = ROOT / "app" / "templates"
    assert not (templates / "rural_financing_detail.html").exists()
    assert not (templates / "rural_financing_form.html").exists()
    sidebar = (templates / "partials" / "sidebar.html").read_text(encoding="utf-8")
    assert "'/gestao-financeira/financiamentos'" in sidebar and "'page': 'finance_financings'" in sidebar
