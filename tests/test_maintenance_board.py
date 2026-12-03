"""Página Manutenções: menu com bloqueio por plano, estoque das peças, Financeiro sem duplicar e planos."""
import asyncio
import json
from datetime import date, timedelta

import pytest

from app.models.equipment_maintenance import EquipmentMaintenance
from app.models.equipment_maintenance_plan import EquipmentMaintenancePlan
from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.purchased_input import PurchasedInput
from app.models.stock_output import StockOutput
from app.services import maintenance_board as mbs
from app.services.entitlements import Entitlements
from tests.test_inputs_hub import hub, env  # noqa: F401


@pytest.fixture
def mt(hub, monkeypatch):
    env, x = hub
    from app.models.farm import Farm

    farm = env.db.get(Farm, env.scope["active_farm_id"])
    monkeypatch.setattr(env.routes, "_launch_scope_or_redirect", lambda *a, **k: ({**env.scope, "active_farm": farm}, None))
    monkeypatch.setattr(env.routes, "user_has_permission", lambda *a, **k: True)
    account = env.db.query(FinanceAccount).filter(FinanceAccount.farm_id == farm.id).first()
    return env, x, farm, account


def _run(coro):
    return asyncio.run(coro)


def _luva_lot(env, x):
    return env.db.query(PurchasedInput).filter(PurchasedInput.input_id == x["luva"].id).first()


def _save(env, form, maintenance_id=None):
    req = env.request("/insumos/patrimonio/manutencoes", form=form)
    if maintenance_id:
        return _run(env.routes.update_equipment_maintenance_action(maintenance_id, req, db=env.db, user=env.user))
    return _run(env.routes.create_equipment_maintenance_action(req, db=env.db, user=env.user))


def _form(x, account, **over):
    today = date.today().isoformat()
    base = {
        "asset_id": str(x["trator"].id), "maintenance_type": "corretiva", "status": "concluida", "description": "Troca da bomba",
        "maintenance_date": today, "meter_reading_hours": "1.010,00", "who": "oficina", "supplier_name": "Oficina Central",
        "service_cost": "900,00",
        "parts_json": json.dumps([
            {"source": "estoque", "input_id": x["luva"].id, "unit": "par", "quantity": 4},
            {"source": "fora", "description": "Retentor", "unit": "un", "quantity": 2, "unit_cost": 90},
        ]),
        "create_finance_expense": "1", "finance_account_id": str(account.id), "finance_payment_method": "PIX",
        "finance_payment_condition": "a_vista",
    }
    base.update(over)
    return list(base.items())


def test_sidebar_shows_maintenance_with_lock_when_plan_lacks_feature(env):
    from app.web import routes

    locked = Entitlements(organization_id=1, features=frozenset())
    ctx = {"plan_entitlements": locked}
    href = routes._module_href.__wrapped__(ctx, "/insumos/patrimonio/manutencoes") if hasattr(routes._module_href, "__wrapped__") else routes._module_href(ctx, "/insumos/patrimonio/manutencoes")
    assert href == "/planos-disponiveis?recurso=preventive_maintenance"
    assert "Disponível em outro plano" in str(routes._module_lock(ctx, "/insumos/patrimonio/manutencoes"))
    allowed = {"plan_entitlements": Entitlements(organization_id=1, features=frozenset({"preventive_maintenance"}))}
    assert routes._module_href(allowed, "/insumos/patrimonio/manutencoes") == "/insumos/patrimonio/manutencoes"
    assert routes._module_lock(allowed, "/insumos/patrimonio/manutencoes") == ""
    assert routes._module_href(ctx, "/insumos/patrimonio") == "/insumos/patrimonio"


def test_done_maintenance_takes_parts_from_stock_and_bills_only_what_was_paid(mt):
    env, x, farm, account = mt
    lot = _luva_lot(env, x)
    before = float(lot.available_quantity)
    _save(env, _form(x, account))
    m = env.db.query(EquipmentMaintenance).filter_by(description="Troca da bomba").one()
    env.db.refresh(lot)
    assert float(lot.available_quantity) == before - 4
    stock_parts = [p for p in m.parts if p.source == "estoque"]
    assert stock_parts and stock_parts[0].stock_output_id
    out = env.db.get(StockOutput, stock_parts[0].stock_output_id)
    assert out.origin == "manutencao" and float(out.quantity) == 4
    # custo total inclui o estoque; o Financeiro só recebe serviço + peça comprada fora
    assert float(m.parts_cost) == 4 * 14 + 180  # luva a R$ 14 o par
    tx = env.db.get(FinanceTransaction, m.finance_transaction_id)
    assert float(tx.amount) == 1080
    assert m.supplier_name == "Oficina Central" and float(m.meter_reading_hours) == 1010


def test_editing_without_changes_does_not_touch_stock_and_cancel_returns_parts(mt):
    env, x, farm, account = mt
    lot = _luva_lot(env, x)
    before = float(lot.available_quantity)
    _save(env, _form(x, account, create_finance_expense=""))
    m = env.db.query(EquipmentMaintenance).filter_by(description="Troca da bomba").one()
    out_id = next(p.stock_output_id for p in m.parts if p.source == "estoque")
    _save(env, _form(x, account, create_finance_expense=""), maintenance_id=m.id)
    env.db.refresh(m)
    assert next(p.stock_output_id for p in m.parts if p.source == "estoque") == out_id
    env.db.refresh(lot)
    assert float(lot.available_quantity) == before - 4
    _save(env, _form(x, account, create_finance_expense="", status="cancelada"), maintenance_id=m.id)
    env.db.refresh(lot)
    assert float(lot.available_quantity) == before
    assert env.db.get(StockOutput, out_id) is None


def test_not_enough_stock_keeps_nothing(mt):
    env, x, farm, account = mt
    form = _form(x, account, parts_json=json.dumps([{"source": "estoque", "input_id": x["luva"].id, "unit": "par", "quantity": 999}]))
    _save(env, form)
    assert env.db.query(EquipmentMaintenance).filter_by(description="Troca da bomba").count() == 0
    assert "Estoque insuficiente" in str(env.session.get("flash"))


def test_delete_returns_parts_and_removes_linked_bill(mt):
    env, x, farm, account = mt
    lot = _luva_lot(env, x)
    before = float(lot.available_quantity)
    _save(env, _form(x, account))
    m = env.db.query(EquipmentMaintenance).filter_by(description="Troca da bomba").one()
    tx_id = m.finance_transaction_id
    req = env.request(f"/insumos/patrimonio/manutencoes/{m.id}/excluir")
    env.routes.delete_equipment_maintenance_action(m.id, req, csrf_token="x", db=env.db, user=env.user)
    env.db.refresh(lot)
    assert float(lot.available_quantity) == before
    assert env.db.get(FinanceTransaction, tx_id) is None


def test_plan_maintenance_done_schedules_next_and_board_shows_situation(mt):
    env, x, farm, account = mt
    plan = env.db.query(EquipmentMaintenancePlan).filter_by(asset_id=x["trator"].id).one()
    plan.next_due_date = date.today() + timedelta(days=90)
    plan.interval_days = 180
    env.db.add(EquipmentMaintenance(asset_id=x["trator"].id, plan_id=plan.id, maintenance_date=date.today() - timedelta(days=3),
                                    maintenance_type="preventiva", status="agendada", description="Revisão de 250 h"))
    env.db.commit()
    repo = env.routes._repository(env.db)
    board = mbs.build_board(env.db, assets=[x["trator"], x["galpao"]], maintenances=repo.list_equipment_maintenances(farm_id=farm.id),
                            plans=repo.list_equipment_maintenance_plans(farm_id=farm.id), today=date.today(), since=None)
    late = [r for r in board["rows"] if r["bucket"] == "late"]
    assert late and late[0]["when"] == "Venceu há 3 dias" and board["summary"]["late"] == 1
    m = env.db.query(EquipmentMaintenance).filter_by(plan_id=plan.id, status="agendada").one()
    _save(env, _form(x, account, plan_id=str(plan.id), maintenance_type="preventiva", description="Revisão de 250 h",
                     parts_json="[]", create_finance_expense="", service_cost=""), maintenance_id=m.id)
    nxt = env.db.query(EquipmentMaintenance).filter(EquipmentMaintenance.plan_id == plan.id, EquipmentMaintenance.status == "agendada").one()
    assert nxt.id != m.id and nxt.maintenance_date == date.today() + timedelta(days=180)
    assert float(nxt.next_due_hours) == 1010 + 250


def test_pages_render_list_form_and_plans(mt):
    env, x, farm, account = mt
    _save(env, _form(x, account, create_finance_expense=""))
    html = env.routes.equipment_maintenance_page(env.request("/insumos/patrimonio/manutencoes"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "data-mt-root" in html and "maintenance_board.js" in html and "data-mt-pg-size" in html
    rows = json.loads(html.split("data-mt-data>")[1].split("</script>")[0])
    assert rows[0]["parts"] and rows[0]["history"] == []
    form_html = env.routes.maintenance_form_new_page(env.request(f"/insumos/patrimonio/manutencoes/nova?bem={x['trator'].id}"), db=env.db, user=env.user, csrf_token="x").body.decode()
    data = json.loads(form_html.split("data-mf-data>")[1].split("</script>")[0])
    assert data["preset_asset"] == x["trator"].id and any(o["name"] == "Luva nitrílica" for o in data["stock"])
    assert [g[0] for g in data["groups"]][:2] == ["all", "maq"]
    plans_html = env.routes.maintenance_plans_page(env.request("/insumos/patrimonio/manutencoes/planos"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "data-pl-root" in plans_html and "Revisão de 250 h" in plans_html and "data-pl-pg-size" in plans_html
    old = env.routes.equipment_maintenance_page(env.request("/insumos/patrimonio/manutencoes?edit_id=5"), edit_id=5, db=env.db, user=env.user, csrf_token="x")
    assert old.headers["location"] == "/insumos/patrimonio/manutencoes/5/editar"


def test_plan_create_and_edit_keep_one_scheduled_revision(mt):
    env, x, farm, account = mt
    due = (date.today() + timedelta(days=30)).isoformat()
    form = [("asset_id", str(x["trator"].id)), ("description", "Lubrificação"), ("maintenance_type", "preventiva"),
            ("interval_hours", "50"), ("next_due_date", due), ("warn_hours", "10"), ("warn_days", "7"),
            ("parts_json", json.dumps([{"source": "estoque", "input_id": x["luva"].id, "unit": "par", "quantity": 1}]))]
    _run(env.routes.create_equipment_maintenance_plan_action(env.request("/p", form=form), db=env.db, user=env.user))
    plan = env.db.query(EquipmentMaintenancePlan).filter_by(description="Lubrificação").one()
    assert plan.warn_days == 7 and json.loads(plan.default_parts)[0]["input_id"] == x["luva"].id
    new_due = (date.today() + timedelta(days=40)).isoformat()
    form = [f if f[0] != "next_due_date" else ("next_due_date", new_due) for f in form]
    _run(env.routes.update_equipment_maintenance_plan_action(plan.id, env.request("/p", form=form), db=env.db, user=env.user))
    scheduled = env.db.query(EquipmentMaintenance).filter_by(plan_id=plan.id, status="agendada").all()
    assert len(scheduled) == 1 and scheduled[0].maintenance_date.isoformat() == new_due


def test_calendar_does_not_repeat_plan_that_already_has_scheduled_revision(mt):
    env, x, farm, account = mt
    from app.services import dashboard

    plan = env.db.query(EquipmentMaintenancePlan).filter_by(asset_id=x["trator"].id).one()
    day = date.today() + timedelta(days=5)
    plan.next_due_date = day
    env.db.add(EquipmentMaintenance(asset_id=x["trator"].id, plan_id=plan.id, maintenance_date=day,
                                    maintenance_type="preventiva", status="agendada", description="Revisão de 250 h"))
    env.db.commit()
    events = dashboard._dashboard_agenda(env.routes._repository(env.db), farm.id, set(), date.today())
    maint = [e for e in events if e["type"] == "maint"]
    assert len(maint) == 1 and maint[0]["id"].startswith("mnt-")


def test_maintenance_from_sheet_returns_to_sheet(mt):
    env, x, farm, account = mt
    resp = _save(env, _form(x, account, create_finance_expense="", voltar="ficha"))
    assert resp.headers["location"] == f"/insumos/patrimonio/{x['trator'].id}/ficha"
    resp = _save(env, _form(x, account, create_finance_expense=""))
    assert resp.headers["location"].startswith("/insumos/patrimonio/manutencoes?id=")
    page = env.routes.maintenance_form_new_page(env.request(f"/insumos/patrimonio/manutencoes/nova?bem={x['trator'].id}&voltar=ficha"), db=env.db, user=env.user, csrf_token="x")
    html = page.body.decode()
    assert 'name="voltar" value="ficha"' in html and f"/insumos/patrimonio/{x['trator'].id}/ficha" in html


def _notifications(env, farm):
    from app.core.permissions_catalog import PAGE_ASSETS

    data = env.routes._build_global_notifications(env.request("/"), env.routes._repository(env.db), {"active_farm": farm}, frozenset({PAGE_ASSETS}))
    return " | ".join(n["message"] for n in data["important"] + data["operational"])


def _hours_only(env, x):
    plan = env.db.query(EquipmentMaintenancePlan).filter_by(asset_id=x["trator"].id).one()
    x["trator"].initial_meter = 800
    plan.interval_days, plan.interval_hours, plan.next_due_hours, plan.next_due_date = None, 250, 1000, date.today()
    m = EquipmentMaintenance(asset_id=x["trator"].id, plan_id=plan.id, maintenance_date=date.today(), maintenance_type="preventiva",
                             status="agendada", description="Revisão de 250 h", next_due_date=date.today(), next_due_hours=1000)
    env.db.add(m)
    env.db.commit()
    return plan, m


def _finish(env, x, account, plan, m, **over):
    _save(env, _form(x, account, plan_id=str(plan.id), maintenance_type="preventiva", description="Revisão de 250 h",
                     parts_json="[]", create_finance_expense="", service_cost="", **over), maintenance_id=m.id)
    return env.db.query(EquipmentMaintenance).filter_by(plan_id=plan.id, status="agendada").one()


def test_hours_only_plan_is_due_by_meter_and_never_by_calendar(mt):
    from app.services import dashboard

    env, x, farm, account = mt
    plan, m = _hours_only(env, x)
    nxt = _finish(env, x, account, plan, m)
    assert nxt.next_due_date is None and plan.next_due_date is None and float(nxt.next_due_hours) == 1260
    later = date.today() + timedelta(days=40)
    assert mbs.situation(nxt, 1010, "h", later) == {"bucket": "todo", "when": "Em 250 h", "tone": "gray"}
    assert mbs.situation(nxt, 1250, "h", later)["bucket"] == "soon"
    assert mbs.situation(nxt, 1270, "h", later)["bucket"] == "late"
    events = dashboard._dashboard_agenda(env.routes._repository(env.db), farm.id, set(), date.today())
    assert not [e for e in events if e["id"] in {f"mnt-{nxt.id}", f"plan-{plan.id}"}]
    # Salvar a revisão sem mudar a data não cria prazo; marcar outra data cria.
    base = dict(plan_id=str(plan.id), maintenance_type="preventiva", description="Revisão de 250 h", parts_json="[]", status="agendada",
                create_finance_expense="", service_cost="", meter_reading_hours="", next_due_hours="1.260,00")
    same = nxt.maintenance_date.isoformat()
    _save(env, _form(x, account, maintenance_date=same, next_due_date=same, **base), maintenance_id=nxt.id)
    env.db.refresh(nxt)
    assert nxt.next_due_date is None and mbs.due_by_meter_only(nxt)
    other = (date.today() + timedelta(days=9)).isoformat()
    _save(env, _form(x, account, maintenance_date=other, next_due_date=other, **base), maintenance_id=nxt.id)
    env.db.refresh(nxt)
    assert nxt.next_due_date.isoformat() == other and not mbs.due_by_meter_only(nxt)


def test_hours_plan_done_without_reading_counts_from_last_known(mt):
    env, x, farm, account = mt
    plan, m = _hours_only(env, x)
    from app.services import inputs_hub as ih

    known = ih.current_meters(env.db, [x["trator"]])[x["trator"].id]
    assert known > 0
    nxt = _finish(env, x, account, plan, m, meter_reading_hours="")
    assert float(nxt.next_due_hours) == known + 250


def test_plan_by_hours_can_be_saved_without_date(mt):
    env, x, farm, account = mt
    form = [("asset_id", str(x["trator"].id)), ("description", "Graxa"), ("maintenance_type", "preventiva"), ("interval_hours", "50"),
            ("next_due_date", ""), ("next_due_hours", "5000"), ("parts_json", "[]")]
    _run(env.routes.create_equipment_maintenance_plan_action(env.request("/p", form=form), db=env.db, user=env.user))
    plan = env.db.query(EquipmentMaintenancePlan).filter_by(description="Graxa").one()
    m = env.db.query(EquipmentMaintenance).filter_by(plan_id=plan.id).one()
    assert plan.next_due_date is None and mbs.due_by_meter_only(m)
    for extra in ([("interval_days", "30")], [("next_due_hours", "")]):
        bad = [f for f in form if f[0] not in {k for k, _ in extra}] + extra
        bad = [("description", "Recusado") if f[0] == "description" else f for f in bad]
        _run(env.routes.create_equipment_maintenance_plan_action(env.request("/p", form=bad), db=env.db, user=env.user))
    assert env.db.query(EquipmentMaintenancePlan).filter_by(description="Recusado").count() == 0


def test_bell_warns_plan_due_by_meter(mt):
    env, x, farm, account = mt
    plan, m = _hours_only(env, x)
    from app.services import inputs_hub as ih

    plan.next_due_date, m.next_due_date = None, None
    known = ih.current_meters(env.db, [x["trator"]])[x["trator"].id]
    plan.next_due_hours = known - 5
    env.db.commit()
    _bell = _notifications(env, farm)
    assert "passou 5 h" in _bell, _bell
    plan.next_due_hours = known + 900
    env.db.commit()
    assert "Revisão de 250 h" not in _notifications(env, farm)


def test_deleting_stopping_maintenance_frees_machine_and_menu_marks_operational(mt, monkeypatch):
    env, x, farm, account = mt
    monkeypatch.setattr(env.routes, "append_audit_event", lambda **kw: None)
    from app.services import maintenance_board
    trator = x["trator"]
    m = EquipmentMaintenance(asset_id=trator.id, maintenance_type="corretiva", description="Pneu furado", status="em_andamento",
                             machine_stopped=True, maintenance_date=date(2026, 12, 3))
    env.db.add(m)
    env.db.flush()
    maintenance_board.sync_asset_status(env.db, m, trator)
    env.db.commit()
    assert trator.status == "em_manutencao"
    env.routes.delete_equipment_maintenance_action(m.id, env.request("/x"), csrf_token="x", db=env.db, user=env.user)
    env.db.refresh(trator)
    assert trator.status == "ativo"
    # parada sem manutenção ligada: o menu "…" volta para em uso
    trator.status = "em_manutencao"
    env.db.commit()
    html = env.routes.equipment_assets_page(env.request("/insumos/patrimonio"), edit_id=None, farm_id=None, status=None, db=env.db, user=env.user, csrf_token="x").body.decode()
    assert 'data-mb-drawer="ok"' in html and '"stopped": true' in html
    resp = env.routes.mark_equipment_operational_action(trator.id, env.request("/x"), csrf_token="x", db=env.db, user=env.user)
    env.db.refresh(trator)
    assert trator.status == "ativo" and resp.headers["location"] == f"/insumos/patrimonio?bem={trator.id}"
    env.routes.mark_equipment_operational_action(trator.id, env.request("/x"), csrf_token="x", db=env.db, user=env.user)
    assert env.session["flash"]["kind"] == "error"
