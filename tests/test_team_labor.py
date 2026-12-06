"""Equipe e diárias: permissões no servidor, vigência, custo do fixo, rateio, vales e acertos."""

from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core import permissions_catalog as perms
from app.core.path_access import required_permissions_for_web_path
from app.core.timezone import app_now
from app.db.base import Base
from app.models import CropSeason, Farm, FinanceAccount, FinanceTransaction, Organization, Plot
from app.models.team import LaborEntry
from app.services.team import FINANCE_SOURCE, advances, allocation, entries, fixed_cost, rates, settlements, workers
from app.services.team.access import TeamAccess, TeamPermissionError
from app.services.team.allocation import Target
from app.services.team.ledger import balance

OWNER = TeamAccess.full()
FOREMAN = TeamAccess.from_codes({perms.PAGE_TEAM, perms.WRITE_TEAM})
T = date(2026, 12, 5)


@pytest.fixture
def db():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    event.listen(engine, "connect", lambda c, _: c.execute("PRAGMA foreign_keys=ON"))
    Base.metadata.create_all(engine)
    make = sessionmaker(bind=engine, autoflush=False)
    with make() as s:
        org = Organization(name="Org", slug="org", is_active=True)
        s.add(org)
        s.flush()
        farm = Farm(organization_id=org.id, name="Boa Vista", location="Patrocínio, MG", total_area=30)
        s.add(farm)
        s.flush()
        s.add_all([
            FinanceAccount(farm_id=farm.id, account_name="Banco", bank_code="001", bank_name="BB", initial_balance=0,
                           initial_balance_date=date(2026, 1, 1), is_default=True, created_at=app_now()),
            Plot(farm_id=farm.id, name="T3", area_hectares=8.1, plant_count=100),
            Plot(farm_id=farm.id, name="T4", area_hectares=15.2, plant_count=100),
            CropSeason(farm_id=farm.id, name="26/27", start_date=date(2026, 7, 1), end_date=date(2027, 6, 30), cultivated_area=1, status="ativa"),
        ])
        s.commit()
        yield s
    engine.dispose()


def _setup(db, *, rate=140.0):
    svc = workers.save_service(db, OWNER, 1, "Roçagem", "diaria")
    a = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Adriano", farm_ids=(1,)))
    b = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Bruno", nickname="Bru", farm_ids=(1,)))
    rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=rate, valid_from=date(2026, 1, 1), service_id=svc.id)
    return svc, a, b


def _day(svc, people, day=T, targets=None, method=None, manual=None):
    return entries.DayDraft(
        farm_id=1, day=day, service_id=svc.id, targets=targets or [Target(1, area=8.1)],
        people=[entries.Person(w.id) for w in people], method=method, manual=manual,
    )


def test_permissions_are_separate_and_wired():
    assert required_permissions_for_web_path("/equipe") == (perms.PAGE_TEAM,)
    assert required_permissions_for_web_path("/equipe/apontar", "POST") == (perms.PAGE_TEAM, perms.WRITE_TEAM)
    assert not FOREMAN.values and not FOREMAN.settle and not FOREMAN.pay and not FOREMAN.personal
    # vale, acerto e pagamento exigem também a permissão de valores
    only_settle = TeamAccess.from_codes({perms.PAGE_TEAM, perms.TEAM_SETTLE})
    assert not only_settle.settle


def test_foreman_points_the_day_without_seeing_values(db):
    svc, a, b = _setup(db)
    pv = entries.preview_day(db, FOREMAN, 1, _day(svc, [a, b]))
    data = pv.as_dict(FOREMAN)
    assert data["total"] is None and all(ln["amount"] is None and ln["unit_value"] is None for ln in data["lines"])
    saved = entries.confirm_day(db, FOREMAN, 1, _day(svc, [a, b]))
    assert [float(e.amount) for e in saved] == [140.0, 140.0]  # o custo é apurado, só não é mostrado
    draft = _day(svc, [a], day=date(2026, 12, 4))
    draft.people[0].unit_value = 999
    with pytest.raises(TeamPermissionError):
        entries.preview_day(db, FOREMAN, 1, draft)
    with pytest.raises(TeamPermissionError):
        rates.set_rate(db, FOREMAN, organization_id=1, unit="diaria", amount=150, valid_from=T, service_id=svc.id)
    with pytest.raises(TeamPermissionError):
        advances.create_advance(db, FOREMAN, organization_id=1, farm_id=1, worker_id=a.id, amount=10, day=T, today=T)
    assert "cpf" not in workers.worker_dict(a, FOREMAN) and workers.worker_dict(a, FOREMAN)["monthly_salary"] is None


def test_same_person_cannot_be_pointed_twice_the_same_day(db):
    svc, a, _ = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a]))
    with pytest.raises(ValueError, match="já está apontado"):
        entries.preview_day(db, OWNER, 1, _day(svc, [a]))


def test_new_rate_does_not_change_the_past(db):
    svc, a, _ = _setup(db)
    old = entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))[0]
    rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=160, valid_from=date(2026, 12, 3), service_id=svc.id)
    new = entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 3)))[0]
    assert (float(old.amount), float(new.amount)) == (140.0, 160.0)
    history = rates.rate_history(db, organization_id=1, service_id=svc.id, worker_id=None)
    assert history[1].valid_until == date(2026, 12, 2)
    with pytest.raises(ValueError, match="Use uma data depois"):
        rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=170, valid_from=date(2026, 12, 3), service_id=svc.id)
    # valor da pessoa vale mais que o do serviço
    rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=180, valid_from=date(2026, 12, 1), service_id=svc.id, worker_id=a.id)
    assert float(rates.resolve_rate(db, organization_id=1, unit="diaria", day=T, service_id=svc.id, worker_id=a.id).amount) == 180


def test_split_always_closes_on_the_total():
    parts = allocation.split(1340, [Target(3, area=8.1), Target(4, area=15.2)], "area")
    assert round(sum(v for _, v in parts), 2) == 1340
    assert allocation.split(100, [Target(1), Target(2), Target(3)], "igual") == [(1, 33.33), (2, 33.33), (3, 33.34)]
    with pytest.raises(ValueError, match="Faltam R\\$ 40,00"):
        allocation.split(100, [Target(1), Target(2)], "manual", {1: 30, 2: 30})
    with pytest.raises(ValueError, match="horas"):
        allocation.split(100, [Target(1), Target(2)], "horas")


def test_first_split_is_equal_then_last_method_is_remembered(db):
    svc, a, b = _setup(db)
    two = [Target(1, area=8.1), Target(2, area=15.2)]
    assert entries.default_method(db, 1) == "igual"
    pv = entries.preview_day(db, OWNER, 1, _day(svc, [a, b], targets=two))
    assert pv.method == "igual" and pv.per_plot == {1: 140.0, 2: 140.0}
    entries.confirm_day(db, OWNER, 1, _day(svc, [a, b], targets=two, method="area"))
    assert entries.default_method(db, 1) == "area"
    cost = entries.labor_cost_by_plot(db, 1)
    assert round(sum(cost.values()), 2) == 280.0
    # manual: confere a soma e respeita os valores de cada setor
    pv = entries.preview_day(db, OWNER, 1, _day(svc, [a, b], day=date(2026, 12, 4), targets=two, method="manual", manual={1: 100, 2: 180}))
    assert pv.per_plot == {1: 100.0, 2: 180.0}
    with pytest.raises(ValueError, match="Faltam"):
        entries.preview_day(db, OWNER, 1, _day(svc, [a, b], day=date(2026, 12, 4), targets=two, method="manual", manual={1: 100, 2: 100}))
    with pytest.raises(TeamPermissionError):
        entries.preview_day(db, FOREMAN, 1, _day(svc, [a, b], day=date(2026, 12, 4), targets=two, method="manual", manual={1: 140, 2: 140}))


def test_fixed_day_cost_uses_business_days_and_criterion_has_validity(db):
    assert fixed_cost.business_days(2026, 12) == 22  # 23 dias de semana menos o Natal
    assert fixed_cost.business_days(2026, 4) == 20  # Paixão (03/04) e Tiradentes (21/04)
    toninho = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Toninho", kind="fixo", monthly_salary=3800, farm_ids=(1,)))
    dec = entries.DayDraft(farm_id=1, day=date(2026, 12, 1), service_id=None, targets=[Target(1)], people=[entries.Person(toninho.id, "fixo")])
    e1 = entries.confirm_day(db, OWNER, 1, dec)[0]
    assert float(e1.amount) == round(3800 / 22, 2)
    fixed_cost.set_rule(db, OWNER, organization_id=1, criterion="d30", valid_from=date(2026, 12, 2))
    dec2 = entries.DayDraft(farm_id=1, day=date(2026, 12, 2), service_id=None, targets=[Target(1)], people=[entries.Person(toninho.id, "fixo")])
    e2 = entries.confirm_day(db, OWNER, 1, dec2)[0]
    db.refresh(e1)
    assert float(e2.amount) == round(3800 / 30, 2) and float(e1.amount) == round(3800 / 22, 2)
    with pytest.raises(ValueError, match="Use uma data depois"):
        fixed_cost.set_rule(db, OWNER, organization_id=1, criterion="uteis", valid_from=date(2026, 12, 1))
    horas = fixed_cost.Rule("horas", 220)
    assert round(fixed_cost.day_cost(2200, horas, T, hours=4), 2) == 40.0


def test_full_month_settlement_of_fixed_worker_costs_exactly_the_salary(db):
    toninho = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Toninho", kind="fixo", monthly_salary=3800, farm_ids=(1,)))
    for d in (1, 2, 3):  # três dias apontados; o resto do mês (faltas, feriado) vira ajuste
        entries.confirm_day(db, OWNER, 1, entries.DayDraft(
            farm_id=1, day=date(2026, 11, d + 1), service_id=None, targets=[Target(1)], people=[entries.Person(toninho.id, "fixo")]))
    pv = settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 11, 1), end=date(2026, 11, 30))
    item = pv.items[0]
    assert item.gross == 3800.0 and item.fixed_adjustment == round(3800 - item.worked, 2)
    s = settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 11, 1), end=date(2026, 11, 30), today=T,
                            expected_total=3800, payment_when="due", due_date=date(2026, 12, 5))
    cost = entries.labor_cost_by_plot(db, 1, start=date(2026, 11, 1), end=date(2026, 11, 30))
    assert round(sum(cost.values()), 2) == 3800.0 and None in cost  # ajuste vai para Geral
    tx = db.get(FinanceTransaction, s.items[0].finance_transaction_id)
    assert tx.source == FINANCE_SOURCE and float(tx.amount) == 3800 and tx.installments[0].status == "pendente"


def test_advance_over_balance_needs_confirmation_and_debt_carries_over(db):
    svc, a, _ = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))  # 140 a receber
    with pytest.raises(advances.OverBalance) as exc:
        advances.create_advance(db, OWNER, organization_id=1, farm_id=1, worker_id=a.id, amount=300, day=T, today=T)
    assert (exc.value.balance_now, exc.value.amount, exc.value.debt) == (140.0, 300.0, 160.0)
    adv = advances.create_advance(db, OWNER, organization_id=1, farm_id=1, worker_id=a.id, amount=300, day=T, today=T, confirm_over_balance=True)
    assert adv.over_balance and float(adv.balance_before) == 140
    tx = db.get(FinanceTransaction, adv.finance_transaction_id)
    assert tx.source == FINANCE_SOURCE and tx.category == "Adiantamento a trabalhadores"
    assert balance(db, 1, a.id).debt == 160.0
    # acerto: abate só o que ele tinha a receber; a dívida passa para o próximo
    s = settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=0, payment_when="due", due_date=T)
    assert float(s.items[0].advances_deducted) == 140 and s.items[0].finance_transaction_id is None
    assert balance(db, 1, a.id).advances_open == 160.0
    # próximo acerto: abatimento parcial escolhido pelo produtor
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 8)))
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 9)))
    with pytest.raises(ValueError, match="abata de R\\$ 0,00"):
        settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 8), end=date(2026, 12, 9), deductions={a.id: 500})
    pv = settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 8), end=date(2026, 12, 9), deductions={a.id: 60})
    assert (pv.items[0].net, pv.items[0].debt_after) == (220.0, 100.0)


def test_settlement_locks_days_and_cancel_returns_them(db):
    svc, a, b = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a, b], day=date(2026, 12, 1)))
    with pytest.raises(TeamPermissionError):
        settlements.preview(db, FOREMAN, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T)
    with pytest.raises(ValueError, match="mudaram"):
        settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=100, payment_when="due", due_date=T)
    s = settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=280, payment_when="due", due_date=T)
    assert settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T).items == []
    e = db.query(LaborEntry).filter(LaborEntry.worker_id == a.id).first()
    with pytest.raises(ValueError, match="Cancele o acerto"):
        entries.cancel_entry(db, OWNER, 1, e.id)
    # o lançamento do acerto não entra nos custos por setor (o custo já veio do apontamento)
    txs = db.query(FinanceTransaction).filter(FinanceTransaction.source == FINANCE_SOURCE).all()
    assert len(txs) == 2 and all(tx.plot_id is None for tx in txs)
    paid = settlements.pay(db, OWNER, organization_id=1, settlement_id=s.id, paid_on=T, today=T, worker_ids=[a.id])
    assert paid == 1
    with pytest.raises(ValueError, match="Desfaça o pagamento"):
        settlements.cancel(db, OWNER, 1, s.id)


def test_cancel_settlement_before_payment(db):
    svc, a, _ = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))
    s = settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=140, payment_when="due", due_date=T)
    settlements.cancel(db, OWNER, 1, s.id)
    assert db.get(FinanceTransaction, s.items[0].finance_transaction_id).is_reversed
    assert len(settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T).items) == 1


def test_paying_now_requires_pay_permission(db):
    svc, a, _ = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))
    settle_only = TeamAccess.from_codes({perms.PAGE_TEAM, perms.TEAM_VALUES, perms.TEAM_SETTLE})
    with pytest.raises(TeamPermissionError):
        settlements.confirm(db, settle_only, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=140, payment_when="paid")
