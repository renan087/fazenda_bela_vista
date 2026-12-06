"""Equipe e diárias: permissões no servidor, vigência, custo do fixo, rateio, vales e acertos."""

from __future__ import annotations

from datetime import date, timedelta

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
    with pytest.raises(ValueError, match="já tem trabalho registrado"):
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
    with pytest.raises(ValueError, match="Use essa data ou uma depois"):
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


# ---------------------------------------------------------------- tela /equipe (HTTP)

import re  # noqa: E402

import httpx  # noqa: E402
from fastapi import FastAPI, Request  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from starlette.middleware.sessions import SessionMiddleware  # noqa: E402

from app.core.deps import get_current_user_web  # noqa: E402
from app.db.session import get_db  # noqa: E402
from app.models import User  # noqa: E402
from app.web import team as team_web  # noqa: E402


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def web(db, monkeypatch):
    db.add(User(email="p@fazenda.test", name="Produtor", hashed_password="x", is_active=True, is_admin=True, organization_id=1, active_farm_id=1))
    db.commit()
    codes = {"now": perms.all_permission_codes()}
    monkeypatch.setattr(team_web, "permission_codes_for_user", lambda _db, _u: codes["now"])
    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="team-tests")
    app.include_router(team_web.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")
    app.dependency_overrides[get_db] = lambda: db

    def user(request: Request):
        request.session["active_farm_id"] = 1
        return db.get(User, 1)

    app.dependency_overrides[get_current_user_web] = user
    with LocalTestClient(app) as client:
        page = client.get("/equipe")
        token = re.search(r'data-csrf="([^"]+)"', page.text).group(1)
        client.headers["X-CSRF-Token"] = token
        yield client, codes, page


def test_team_page_and_full_day_flow_over_http(web):
    client, codes, page = web
    assert page.status_code == 200 and "Equipe e diárias" in page.text and "/static/js/team.js" in page.text
    assert client.post("/equipe/servicos", json={"name": "Roçagem", "unit": "diaria"}).json()["ok"]
    w = client.post("/equipe/pessoas", json={"name": "Adriano", "cpf": "123.456.789-09"}).json()
    assert w["ok"]
    state = client.get("/equipe/dados").json()
    svc = state["services"][0]["id"]
    r = client.post("/equipe/valores", json={"service_id": svc, "unit": "diaria", "amount": 140, "valid_from": "2026-01-01"}).json()
    assert r["ok"], r
    draft = {"day": "2026-12-04", "service_id": svc, "plots": {"1": {"id": 1, "area": 8.1}, "2": {"id": 2, "area": 15.2}},
             "method": "area", "people": [{"worker_id": w["worker_id"], "kind": "diaria"}]}
    pv = client.post("/equipe/apontar/previa", json=draft).json()
    assert pv["ok"] and pv["preview"]["total"] == 140 and sum(p["amount"] for p in pv["preview"]["per_plot"]) == 140
    assert sorted(p["plot_id"] for p in pv["preview"]["per_plot"]) == [1, 2]
    assert client.post("/equipe/apontar", json={**draft, "expected_total": 140}).json()["saved"] == 1
    again = client.post("/equipe/apontar", json=draft)
    assert again.status_code == 400 and "já tem trabalho registrado" in again.json()["error"]
    over = client.post("/equipe/vales", json={"worker_id": w["worker_id"], "amount": 200, "day": "2026-12-04"})
    assert over.status_code == 409 and over.json()["debt"] == 60
    assert client.post("/equipe/vales", json={"worker_id": w["worker_id"], "amount": 200, "day": "2026-12-04", "confirm_over_balance": True}).json()["ok"]
    state = client.get("/equipe/dados?dia=2026-12-04").json()
    assert state["workers"][0]["debt"] == 60 and state["workers"][0]["cpf"] == "123.456.789-09"
    assert state["day_entries"][0]["amount"] == 140
    # encarregado: vê o dia, sem R$, sem dados pessoais e sem poder acertar
    codes["now"] = frozenset({perms.PAGE_TEAM, perms.WRITE_TEAM})
    state = client.get("/equipe/dados?dia=2026-12-04").json()
    assert state["day_entries"][0]["amount"] is None and "cpf" not in state["workers"][0]
    assert "rates" not in state and "advances" not in state and state["summary"]["week_cost"] is None
    denied = client.post("/equipe/acertos/previa", json={"start": "2026-12-01", "end": "2026-12-05"})
    assert denied.status_code == 403
    assert client.post("/equipe/valores", json={"service_id": svc, "unit": "diaria", "amount": 1, "valid_from": "2026-12-05"}).status_code == 403
    html = client.get("/equipe").text
    assert "Fazer acerto" not in html and "Lançar vale" not in html and "Registrar trabalho" in html
    assert 'data-tab="acertos"' not in html and 'data-tab="servicos"' in html


def test_team_actions_require_csrf(web):
    client, _, _ = web
    client.headers.pop("X-CSRF-Token")
    assert client.post("/equipe/servicos", json={"name": "X"}).status_code in (400, 403)


def test_labor_cost_enters_sector_costs_once(db):
    from app.services.sector_costs import build_sector_cost_context

    svc, a, b = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a, b], day=date(2026, 12, 1), targets=[Target(1, area=8.1), Target(2, area=15.2)], method="igual"))
    settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                        expected_total=280, payment_when="due", due_date=T)
    plots = db.query(Plot).all()
    txs = db.query(FinanceTransaction).all()
    ctx = build_sector_cost_context(plots=plots, stock_outputs=[], fertilizations=[], finance_transactions=txs,
                                    labor_rows=entries.labor_cost_rows(db, 1))
    assert ctx["labor_total"] == 280 and ctx["manual_expenses_total"] == 0  # o acerto não soma de novo
    assert {r["plot"].id: r["labor_cost"] for r in ctx["rows"]} == {1: 140.0, 2: 140.0}


def test_labor_cost_enters_season_cost_tree_as_labor(db):
    from app.repositories.farm import FarmRepository
    from app.services.season_costs import classify_entries, collect_entries

    svc, a, _ = _setup(db)
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))
    season = db.query(CropSeason).first()
    found = collect_entries(FarmRepository(db), farm_id=1, season=season, plots=db.query(Plot).all())
    labor = [e for e in found if e["kind"] == "labor"]
    classify_entries(labor, [])
    assert len(labor) == 1 and labor[0]["amount"] == 140 and labor[0]["sub"] == "diarias" and labor[0]["group"] == "mao_obra"


def test_receipt_pdf_and_external_signature_link(web, db, monkeypatch):
    from app.models.signed_document import SigningDocument
    from app.services.document_signing import electronic

    client, _, _ = web
    svc, a, _ = _setup(db)
    a.phone = "(34) 99999-1234"
    entries.confirm_day(db, OWNER, 1, _day(svc, [a], day=date(2026, 12, 1)))
    s = settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=date(2026, 12, 1), end=T, today=T,
                            expected_total=140, payment_when="due", due_date=T)
    db.commit()
    pdf = client.get(f"/equipe/acertos/{s.id}/recibo/{a.id}")
    assert pdf.status_code == 200 and pdf.content.startswith(b"%PDF")
    sent = {}

    def fake_signer(_db, **kw):
        sent.update(kw)
        return None, "https://x/assinar/tok", False, None, "https://wa.me/5534999991234?text=x"

    monkeypatch.setattr(electronic, "create_external_signer", fake_signer)
    import base64
    from types import SimpleNamespace

    from app.services import digital_certificates as certificates
    from app.services.document_signing import policy

    keys = SimpleNamespace(digital_certificate_key=base64.b64encode(b"A" * 32).decode(), digital_document_key=base64.b64encode(b"B" * 32).decode(),
                           digital_signing_iti_receipts=None, digital_signing_pilot_farm_ids="1", is_production=False)
    monkeypatch.setattr(certificates, "get_settings", lambda: keys)
    monkeypatch.setattr(policy, "get_settings", lambda: keys)
    r = client.post("/equipe/acertos/assinatura", json={"id": s.id, "worker_id": a.id, "channel": "whatsapp"}).json()
    assert r["ok"], r
    assert r["whatsapp_share_url"].startswith("https://wa.me/")
    doc = db.get(SigningDocument, r["document_id"])
    assert doc.category == "Recibos" and doc.signing_policy == "electronic" and not doc.owner_signs
    assert sent["channel"] == "whatsapp" and sent["name"] == "Adriano" and sent["role_label"] == "Recebedor"
    # carimbo completo já posicionado logo acima da linha de assinatura (aplicado só quando a pessoa assina)
    from app.services.team import receipts

    ap = sent["appearance"]
    assert ap["visible"] and ap["style"] == "full" and ap["page"] == 0
    item = s.items[0]
    line_y = receipts._layout(item, a)["line_y"]
    assert ap["box"][0] == receipts.SIGN_X and line_y < ap["box"][1] <= line_y + 6
    assert receipts.stamp_size("Joaquim Barbosa de Albuquerque Figueiredo Neto")[0] > receipts.stamp_size("Zé")[0] == 230.0
    # documento sem ninguém para assinar não aparece como "enviado" no acerto
    item_state = client.get("/equipe/dados").json()["settlements"][0]["items"][0]
    assert item_state["signing_document_id"] is None
    # sem telefone/e-mail: mensagem clara
    r = client.post("/equipe/acertos/assinatura", json={"id": s.id, "worker_id": a.id, "channel": "email"})
    assert r.status_code == 400 and "e-mail" in r.json()["error"]
    # CPF inválido: avisa antes e não cria documento nenhum
    from app.models.team import LaborSettlementItem

    item = db.query(LaborSettlementItem).filter_by(settlement_id=s.id, worker_id=a.id).one()
    item.signing_document_id = None
    a.cpf = "111.111.111-11"
    db.commit()
    before = db.query(SigningDocument).count()
    r = client.post("/equipe/acertos/assinatura", json={"id": s.id, "worker_id": a.id, "channel": "whatsapp"})
    assert r.status_code == 400 and "CPF de Adriano está inválido" in r.json()["error"]
    assert db.query(SigningDocument).count() == before
    # se o envio falhar depois de criar o documento, ele é apagado
    a.cpf = None
    db.commit()

    def broken_signer(_db, **kw):
        raise ValueError("Falha no envio.")

    monkeypatch.setattr(electronic, "create_external_signer", broken_signer)
    r = client.post("/equipe/acertos/assinatura", json={"id": s.id, "worker_id": a.id, "channel": "whatsapp"})
    assert r.status_code == 400 and "Falha no envio" in r.json()["error"]
    db.expire_all()
    assert db.query(SigningDocument).count() == before
    assert db.query(LaborSettlementItem).filter_by(settlement_id=s.id, worker_id=a.id).one().signing_document_id is None


def test_worker_cpf_phone_and_email_are_checked(web):
    client, _, _ = web
    bad = client.post("/equipe/pessoas", json={"name": "Zé", "cpf": "111.111.111-11"})
    assert bad.status_code == 400 and "CPF inválido" in bad.json()["error"]
    assert client.post("/equipe/pessoas", json={"name": "Zé", "cpf": "123.456.789-00"}).status_code == 400
    assert client.post("/equipe/pessoas", json={"name": "Zé", "phone": "9999"}).status_code == 400
    assert client.post("/equipe/pessoas", json={"name": "Zé", "email": "ze@"}).status_code == 400
    ok = client.post("/equipe/pessoas", json={"name": "Zé", "cpf": "529.982.247-25", "phone": "(34) 99999-0000", "email": "ze@fazenda.com"})
    assert ok.json()["ok"]


def test_team_export_pdf_and_excel_respect_permissions(web):
    from io import BytesIO

    from openpyxl import load_workbook

    client, codes, page = web
    assert 'data-format="xlsx"' in page.text and "Nova pessoa" in page.text and "Novo serviço" in page.text
    svc = client.post("/equipe/servicos", json={"name": "Capina", "unit": "diaria"}).json()
    state = client.get("/equipe/dados").json()
    svc_id = state["services"][0]["id"]
    w = client.post("/equipe/pessoas", json={"name": "Beto", "cpf": "529.982.247-25"}).json()
    assert svc["ok"] and w["ok"]
    client.post("/equipe/valores", json={"service_id": svc_id, "unit": "diaria", "amount": 150, "valid_from": "2026-01-01"})
    draft = {"day": "2026-12-03", "service_id": svc_id, "plots": {"1": {"id": 1, "area": 8.1}}, "method": "igual",
             "people": [{"worker_id": w["worker_id"], "kind": "diaria"}]}
    assert client.post("/equipe/apontar", json={**draft, "expected_total": 150}).json()["ok"]
    q = "?de=2026-12-01&ate=2026-12-05"
    pdf = client.get("/equipe/exportar.pdf" + q)
    assert pdf.status_code == 200 and pdf.content.startswith(b"%PDF") and "attachment" in pdf.headers["content-disposition"]
    xlsx = client.get("/equipe/exportar.xlsx" + q)
    wb = load_workbook(BytesIO(xlsx.content))
    assert {"Dias de trabalho", "Pessoas", "Vales", "Acertos", "Custo por setor"} <= set(wb.sheetnames)
    assert wb["Dias de trabalho"]["G2"].value == 150 and wb["Pessoas"]["H1"].value == "CPF"
    # encarregado: exporta dias e quantidades, sem R$ e sem dados pessoais
    codes["now"] = frozenset({perms.PAGE_TEAM, perms.WRITE_TEAM})
    wb = load_workbook(BytesIO(client.get("/equipe/exportar.xlsx" + q).content))
    assert wb.sheetnames == ["Dias de trabalho", "Resumo por pessoa", "Pessoas"]
    cells = [c.value for row in wb["Dias de trabalho"].iter_rows() for c in row] + [c.value for row in wb["Pessoas"].iter_rows() for c in row]
    assert 150 not in cells and "529.982.247-25" not in cells and "Valor" not in cells
    assert client.get("/equipe/exportar.pdf" + q).status_code == 200
    assert client.get("/equipe/exportar.xlsx?de=2026-12-05&ate=2026-12-01").status_code == 400
    assert client.get("/equipe/exportar.csv").status_code == 404


def test_delete_worker_only_without_records(web):
    client, codes, _ = web
    free = client.post("/equipe/pessoas", json={"name": "Sem Lançamento"}).json()["worker_id"]
    busy = client.post("/equipe/pessoas", json={"name": "Com Vale"}).json()["worker_id"]
    assert client.post("/equipe/vales", json={"worker_id": busy, "amount": 50, "day": "2026-12-04", "confirm_over_balance": True}).json()["ok"]
    rows = {w["id"]: w for w in client.get("/equipe/dados").json()["workers"]}
    assert rows[free]["delete_block"] is None
    assert "vales" in rows[busy]["delete_block"] and "Inativar" in rows[busy]["delete_block"]
    blocked = client.post("/equipe/pessoas/excluir", json={"id": busy})
    assert blocked.status_code == 400 and "Não dá para excluir" in blocked.json()["error"]
    assert client.post("/equipe/pessoas/excluir", json={"id": free}).json()["ok"]
    ids = {w["id"] for w in client.get("/equipe/dados").json()["workers"]}
    assert free not in ids and busy in ids
    # sem permissão de cadastro não exclui
    other = client.post("/equipe/pessoas", json={"name": "Outro"}).json()["worker_id"]
    codes["now"] = frozenset({perms.PAGE_TEAM})
    assert client.post("/equipe/pessoas/excluir", json={"id": other}).status_code == 403


def test_extras_by_table_and_combined_value_stay_out_of_the_day(db):
    svc, a, b = _setup(db)
    cerca = workers.save_service(db, OWNER, 1, "Conserto de cerca", "diaria")
    rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=60.0, valid_from=date(2026, 1, 1), service_id=cerca.id)
    sem_preco = workers.save_service(db, OWNER, 1, "Frete", "diaria")
    draft = _day(svc, [a, b])
    draft.people[0].extras = [entries.Extra("Conserto de cerca", cerca.id, None), entries.Extra("Arrumar porteira", None, 80.0)]
    draft.people[1].unit_value = 130.0  # diária combinada só para este dia
    pv = entries.preview_day(db, OWNER, 1, draft).as_dict(OWNER)
    rows = sorted((l["key"], l["kind"], l["amount"], l["what"], l["custom"]) for l in pv["lines"])
    assert rows == [(f"{a.id}:0", "diaria", 140, None, False), (f"{a.id}:1", "extra", 60, "Conserto de cerca", False),
                    (f"{a.id}:2", "combinado", 80, "Arrumar porteira", True), (f"{b.id}:0", "diaria", 130, None, True)]
    assert pv["total"] == 410
    saved = entries.confirm_day(db, OWNER, 1, draft, expected_total=410)
    by = {(e.worker_id, e.kind): e for e in saved}
    assert by[(a.id, "extra")].service_id == cerca.id and by[(a.id, "combinado")].notes == "Arrumar porteira"
    assert entries.entry_title(by[(a.id, "combinado")]) == "Arrumar porteira"
    assert balance(db, 1, a.id).worked_open == 280
    assert entries.labor_cost_by_plot(db, 1)[1] == 410
    # serviços a mais não ocupam o dia
    assert entries._already(db, a.id, T) == 1
    # o preço da tabela não muda
    assert float(rates.resolve_rate(db, organization_id=1, unit="diaria", day=T, service_id=svc.id, worker_id=b.id, plot_id=1).amount) == 140
    bad = _day(svc, [a], day=date(2026, 12, 2))
    for extra, msg in ((entries.Extra("Frete", sem_preco.id, None), "não tem preço na tabela"),
                       (entries.Extra("Algo novo", None, None), "valor combinado"),
                       (entries.Extra("Cerca", None, -5.0), "")):
        bad.people[0].extras = [extra]
        with pytest.raises(ValueError, match=msg):
            entries.preview_day(db, OWNER, 1, bad)
    bad.people[0].extras = [entries.Extra("Cerca", None, 10.0)] * (entries.MAX_EXTRAS + 1)
    with pytest.raises(ValueError):
        entries.preview_day(db, OWNER, 1, bad)


def test_single_form_over_http_with_extras_and_last_plots(web):
    client, codes, page = web
    assert "Trabalho com valor combinado" not in page.text  # a gaveta separada saiu
    client.post("/equipe/servicos", json={"name": "Roçagem", "unit": "diaria"})
    w = client.post("/equipe/pessoas", json={"name": "Jão"}).json()["worker_id"]
    state = client.get("/equipe/dados").json()
    assert state["last_plots"] is None
    sid = state["services"][0]["id"]
    client.post("/equipe/valores", json={"service_id": sid, "unit": "diaria", "amount": 110, "valid_from": "2026-01-01"})
    draft = {"day": "2026-12-04", "service_id": sid, "plots": {"1": {"id": 1}},
             "people": [{"worker_id": w, "kind": "diaria", "unit_value": "130,00",
                         "extras": [{"what": "Conserto de cerca", "value": "80,00"}]}]}
    pv = client.post("/equipe/apontar/previa", json=draft).json()
    assert pv["ok"] and pv["preview"]["total"] == 210
    assert client.post("/equipe/apontar", json={**draft, "expected_total": 210}).json()["saved"] == 2
    st = client.get("/equipe/dados?dia=2026-12-04").json()
    day = st["day_entries"]
    assert sorted((e["kind"], e["service"], e["amount"]) for e in day) == [("combinado", "Conserto de cerca", 80), ("diaria", "Roçagem", 130)]
    assert sorted(e["plots"] for e in day) == [["T3"], ["T3"]]  # o setor escolhido na tela é respeitado
    assert st["last_plots"] == {"date": "2026-12-04", "plot_ids": [1]}
    for old in ("/equipe/combinado", "/equipe/combinado/previa"):
        assert client.post(old, json={}).status_code in (404, 405)


def test_kind_must_match_the_service_unit(db):
    svc, a, _ = _setup(db)  # Roçagem paga por diária
    for kind in ("hora", "producao", "empreita"):
        draft = _day(svc, [a])
        draft.people[0].kind = kind
        with pytest.raises(ValueError, match="Roçagem é pago por diária"):
            entries.preview_day(db, OWNER, 1, draft)
    draft = _day(svc, [a])
    draft.people[0].kind, draft.people[0].quantity = "meia", 0.5
    assert entries.preview_day(db, OWNER, 1, draft).as_dict(OWNER)["total"] == 70
    hora = workers.save_service(db, OWNER, 1, "Trator", "hora")
    draft = entries.DayDraft(farm_id=1, day=T, service_id=hora.id, targets=[Target(1)], people=[entries.Person(a.id, "diaria")])
    with pytest.raises(ValueError, match="Trator é pago por hora"):
        entries.preview_day(db, OWNER, 1, draft)


def test_scheduled_fixed_rule_shows_on_state(web):
    client, _, _ = web
    st = client.get("/equipe/dados").json()["fixed_rule"]
    assert st["criterion"] == "uteis" and "next" not in st
    today = date.fromisoformat(client.get("/equipe/dados").json()["today"])
    nxt = date(today.year + 1, 1, 1)
    assert client.post("/equipe/custo-fixo", json={"criterion": "custom", "divisor": 25, "valid_from": nxt.isoformat()}).json()["ok"]
    st = client.get("/equipe/dados").json()["fixed_rule"]
    assert st["criterion"] == "uteis"  # hoje ainda vale a forma antiga
    assert st["next"] == {"criterion": "custom", "divisor": 25.0, "valid_from": nxt.isoformat()}


def test_scheduled_fixed_rule_can_be_changed_and_undone(web):
    client, _, _ = web
    today = date.fromisoformat(client.get("/equipe/dados").json()["today"])
    jan, mar = date(today.year + 1, 1, 1), date(today.year + 1, 3, 1)
    post = lambda body: client.post("/equipe/custo-fixo", json=body).json()
    assert post({"criterion": "d30", "valid_from": jan.isoformat()})["ok"]
    # alterar a agendada: a nova substitui a antiga, mesmo com data antes dela
    assert post({"criterion": "custom", "divisor": 25, "valid_from": mar.isoformat()})["ok"]
    assert client.get("/equipe/dados").json()["fixed_rule"]["next"] == {"criterion": "custom", "divisor": 25.0, "valid_from": mar.isoformat()}
    # desfazer a agendada: hoje continua igual e o aviso some
    assert client.post("/equipe/custo-fixo/desfazer", json={}).json()["ok"]
    st = client.get("/equipe/dados").json()["fixed_rule"]
    assert st["criterion"] == "uteis" and "next" not in st
    assert not client.post("/equipe/custo-fixo/desfazer", json={}).json()["ok"]
    # a partir de hoje vale na hora; trocar de novo no mesmo dia corrige a forma em vez de dar erro
    assert post({"criterion": "d22", "valid_from": today.isoformat()})["ok"]
    assert post({"criterion": "d30", "valid_from": today.isoformat()})["ok"]
    st = client.get("/equipe/dados").json()["fixed_rule"]
    assert st["criterion"] == "d30" and st["valid_from"] == today.isoformat() and "next" not in st
    # antes da forma atual não pode
    r = post({"criterion": "d22", "valid_from": (today - timedelta(days=1)).isoformat()})
    assert not r["ok"] and "Use essa data ou uma depois" in r["error"]
