"""Equipe no Pezinho: consultas, rascunhos em cartão e confirmação com as regras da tela."""

from __future__ import annotations

from datetime import date

import pytest

from app.core import permissions_catalog as perms
from app.models import CropSeason, Farm, User
from app.models.assistant_action_draft import AssistantActionDraft
from app.models.team import LaborAdvance, LaborEntry
from app.services.team import contracts, workers
from app.services.team.assistant import TeamPezinho, card_state
from tests.test_team_labor import OWNER, T, _setup, db  # noqa: F401

ALL = perms.all_permission_codes()
FOREMAN = {perms.PAGE_TEAM, perms.WRITE_TEAM}
THREAD = "a" * 32


def _px(db, codes=ALL, **kw):
    if not db.get(User, 1):
        db.add(User(email="p@fazenda.test", name="Produtor", hashed_password="x", is_active=True, organization_id=1, active_farm_id=1))
        db.flush()
    return TeamPezinho(db, user=db.get(User, 1), farm=db.get(Farm, 1), season=db.get(CropSeason, 1), thread_id=THREAD,
                       codes=codes, today=T, **kw)


def _names(px):
    return {schema["function"]["name"] for schema, _ in px.tools()}


def test_tools_follow_permissions_and_channel(db):
    full, foreman = _names(_px(db)), _names(_px(db, FOREMAN))
    assert {"equipe_saldo", "equipe_preparar_dia", "equipe_preparar_medicao", "equipe_preparar_vale"} <= full
    assert "equipe_saldo" not in foreman and "equipe_preparar_vale" not in foreman and "equipe_preparar_dia" in foreman
    assert not any(n.startswith("equipe_preparar") for n in _names(_px(db, can_prepare=False)))
    assert _px(db, set()).tools() == []


def test_day_by_chat_needs_confirmation_and_hides_money_from_foreman(db):
    svc, a, b = _setup(db)
    px = _px(db, FOREMAN)
    r = px.preparar_dia("2026-12-05", "roçagem", [{"nome": "adriano", "tipo": None, "quantidade": None},
                                                 {"nome": "Bru", "tipo": "meia", "quantidade": None}], ["T3"], None)
    assert r["aguardando_confirmacao"] and db.query(LaborEntry).count() == 0
    card = px.card
    assert "R$" not in str(card) and ["Bruno (Bru)", "Meia diária"] in card["lines"] or ["Bru", "Meia diária"] in card["lines"]
    row = db.get(AssistantActionDraft, card["id"])
    assert px.resolve(row, "confirmar").startswith("Dia registrado: 2 lançamentos")
    assert db.query(LaborEntry).count() == 2 and card_state(db, card) == "confirmed"
    with pytest.raises(ValueError, match="já foi processado"):
        px.resolve(row, "confirmar")
    # o mesmo dia de novo cai na regra da tela
    with pytest.raises(ValueError, match="já tem trabalho registrado"):
        px.preparar_dia("2026-12-05", "Roçagem", [{"nome": "Adriano", "tipo": None, "quantidade": None}], [], None)


def test_names_are_asked_when_ambiguous_or_missing(db):
    _setup(db)
    workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Adriana Souza", farm_ids=(1,)))
    px = _px(db)
    with pytest.raises(ValueError, match="mais de um"):
        px.preparar_dia("2026-12-05", "Roçagem", [{"nome": "Adri", "tipo": None, "quantidade": None}], [], None)
    with pytest.raises(ValueError, match="Não achei"):
        px.preparar_dia("2026-12-05", "Roçagem", [{"nome": "Zezinho", "tipo": None, "quantidade": None}], [], None)
    owner_card = px.preparar_dia("2026-12-04", "Roçagem", [{"nome": "Adriano", "tipo": None, "quantidade": None}], ["geral"], None)
    assert ["Onde", "Geral da fazenda"] in owner_card["linhas"] and "R$ 140,00" in str(px.card)


def test_measurement_and_advance_cards(db):
    tiao = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Sebastião", nickname="Tião", kind="empreiteiro", farm_ids=(1,)))
    svc = workers.save_service(db, OWNER, 1, "Arruação", "empreita")
    c = contracts.save_contract(db, OWNER, 1, 1, contracts.ContractData(
        name="Arruação T3", service_id=svc.id, receiver="empreiteiro", contractor_worker_id=tiao.id, plot_ids=[1],
        pay_mode="medida", unit="ha", unit_price=600, planned_quantity=2, start_date=T))
    px = _px(db)
    px.preparar_medicao("arruação", "2026-12-05", 3, None, "Zé")
    assert "Passa 1,0 ha do previsto" in px.card["warn"] and "R$ 1.800,00" in str(px.card["impact"])
    px.resolve(db.get(AssistantActionDraft, px.card["id"]), "confirmar")
    assert float(c.planned_quantity) == 3 and contracts.done_quantity(db, c.id) == 3
    # vale acima do saldo: o cartão avisa e o vale sai do caixa
    px2 = _px(db)
    px2.preparar_vale("Tião", 2000, "2026-12-05", "PIX")
    assert "fica devendo R$ 200,00" in px2.card["warn"]
    assert px2.resolve(db.get(AssistantActionDraft, px2.card["id"]), "descartar").startswith("Tudo bem")
    assert db.query(LaborAdvance).count() == 0
    px3 = _px(db)
    px3.preparar_vale("Tião", 500, "2026-12-05", "Dinheiro")
    px3.resolve(db.get(AssistantActionDraft, px3.card["id"]), "confirmar")
    assert db.query(LaborAdvance).one().amount == 500
    assert px3.saldo("tiao")["a_receber"] == 1300


def test_queries(db):
    svc, a, b = _setup(db)
    px = _px(db)
    px.resolve(db.get(AssistantActionDraft, px.preparar_dia("2026-12-05", "Roçagem", [
        {"nome": "Adriano", "tipo": None, "quantidade": None}], ["T3", "T4"], None) and px.card["id"]), "confirmar")
    day = px.consultar_dia("2026-12-05")
    assert day["lancamentos"][0]["pessoa"] == "Adriano" and day["custo_do_dia"] == 140
    per = px.consultar_periodo("2026-12-01", "2026-12-06", None, "T4")
    assert per["pessoas"][0]["dias_trabalhados"] == 1 and set(per["custo_por_talhao"]) == {"T4"}
    foreman = _px(db, FOREMAN).consultar_periodo("2026-12-01", "2026-12-06", "adriano", None)
    assert "custo_por_talhao" not in foreman and foreman["pessoas"][0]["valor"] is None


def test_assistant_turn_returns_team_card_and_route_confirms(monkeypatch):
    from types import SimpleNamespace

    from app.services.team import rates
    from tests.test_stock_assistant import _route_env
    routes, db, user, scope, *_ = _route_env(monkeypatch, [])
    org = user.organization_id
    svc = workers.save_service(db, OWNER, org, "Roçagem", "diaria")
    workers.save_worker(db, OWNER, org, workers.WorkerData(name="Adriano", farm_ids=(scope["active_farm_id"],)))
    rates.set_rate(db, OWNER, organization_id=org, unit="diaria", amount=150, valid_from=date(2026, 1, 1), service_id=svc.id)
    db.commit()
    monkeypatch.setattr(routes, "permission_codes_for_user", lambda *a: ALL)
    monkeypatch.setattr(routes, "_entitlements_for", lambda *a: SimpleNamespace(read_only=False, module_allowed=lambda p: True, max_assistant_messages=None))
    monkeypatch.setattr(routes, "today_in_app_timezone", lambda: date(2026, 12, 5))

    def prepare(history, assistant):
        args = {"data": "2026-12-05", "servico": "Roçagem", "pessoas": [{"nome": "Adriano", "tipo": None, "quantidade": None}],
                "talhoes": [], "observacao": None}
        assert assistant.call_tool("equipe_preparar_dia", __import__("json").dumps(args))["aguardando_confirmacao"]
        assert assistant.team_draft_ready
        return {"resposta": "Registrei!", "draft_id": None}
    monkeypatch.setattr(routes, "run_farm_assistant", prepare)
    thread, reply = routes._assistant_turn(db, user, routes._repository(db), scope, None, "O Adriano roçou hoje")
    card = reply["team_draft"]
    assert reply["content"].startswith("Preparei") and card["state"] == "pending" and db.query(LaborEntry).count() == 0
    assert routes._pezinho_thread_payload(db, thread)["messages"][-1]["team_draft"]["id"] == card["id"]
    monkeypatch.setattr(routes, "_pezinho_scope", lambda *a: (None, scope))
    routes._team_resolve(db, user, None, thread.id, card["id"], "confirmar")
    assert db.query(LaborEntry).count() == 1
    msgs = routes._pezinho_thread_payload(db, thread)["messages"]
    assert msgs[-1]["content"].startswith("Dia registrado") and msgs[-2]["team_draft"]["state"] == "confirmed"
