"""Empreitas com medição: abrir, medir (inclusive passando do previsto), desfazer, acerto e permissões."""

from __future__ import annotations

from datetime import date

import pytest

from app.core import permissions_catalog as perms
from app.models.team import LaborEntry, LaborMeasurement
from app.services.team import contracts, settlements, workers
from app.services.team.access import TeamAccess, TeamPermissionError
from tests.test_team_labor import OWNER, db, web  # noqa: F401

FOREMAN = TeamAccess.from_codes({perms.PAGE_TEAM, perms.WRITE_TEAM})
D = date(2026, 12, 3)


def _people(db):
    tiao = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Sebastião", nickname="Tião", kind="empreiteiro", farm_ids=(1,)))
    ant = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Antônio", farm_ids=(1,)))
    mar = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Maria", farm_ids=(1,)))
    svc = workers.save_service(db, OWNER, 1, "Arruação", "empreita")
    return svc, tiao, ant, mar


def _by_ha(svc, tiao, **kw):
    base = dict(name="Arruação · T3 e T4", service_id=svc.id, receiver="empreiteiro", contractor_worker_id=tiao.id,
                plot_ids=[1, 2], pay_mode="medida", unit="ha", unit_price=600, planned_quantity=6, start_date=D)
    base.update(kw)
    return contracts.ContractData(**base)


def test_open_measure_by_area_and_settle(db):
    svc, tiao, _, _ = _people(db)
    pv = contracts.preview_contract(db, OWNER, 1, 1, _by_ha(svc, tiao))
    assert pv["total"] == 3600 and pv["plots"] == "T3, T4"
    c = contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao))
    # o encarregado mede sem ver valores
    r = contracts.measure(db, FOREMAN, 1, 1, c.id, day=D, quantity=1.5, measured_by="Zé")
    assert r["amount"] is None and r["before"] == 0 and r["after"] == 1.5
    entry = db.query(LaborEntry).one()
    assert entry.kind == "empreita" and entry.worker_id == tiao.id and float(entry.amount) == 900
    assert entry.contract_id == c.id and entry.measurement_id == r["id"]
    assert sorted(float(a.amount) for a in entry.allocations) == [312.87, 587.13]  # proporcional à área dos talhões
    state = contracts.contracts_state(db, OWNER, 1)[0]
    assert state["done_txt"] == "1,5 ha" and state["pct"] == 25 and state["due"] == 900 and state["paid"] == 0
    assert contracts.contracts_state(db, FOREMAN, 1)[0]["total"] is None
    # a medição entra no acerto como qualquer dia
    pv = settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=D, end=D)
    assert [round(i.worked, 2) for i in pv.items] == [900.0]


def test_over_plan_needs_confirmation_and_grows_the_plan(db):
    svc, tiao, _, _ = _people(db)
    c = contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao))
    contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=5.5)
    with pytest.raises(contracts.OverPlan) as exc:
        contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=1)
    assert "0,5 ha" in str(exc.value) and exc.value.after == 6.5
    r = contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=1, confirm_over=True)
    assert r["complete"] and float(c.planned_quantity) == 6.5 and float(c.total_amount) == 3900


def test_fixed_value_in_percent_and_per_person(db):
    svc, tiao, ant, mar = _people(db)
    fixed = contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao, pay_mode="fechado", total_amount=4800, plot_ids=[]))
    contracts.measure(db, OWNER, 1, 1, fixed.id, day=D, quantity=40)
    assert float(db.query(LaborEntry).one().amount) == 1920
    with pytest.raises(ValueError, match="até 100%"):
        contracts.measure(db, OWNER, 1, 1, fixed.id, day=D, quantity=70)
    each = contracts.save_contract(db, OWNER, 1, 1, _by_ha(
        svc, tiao, name="Desbrota", receiver="pessoas", contractor_worker_id=None, worker_ids=[ant.id, mar.id],
        unit="pe", unit_price=0.35, planned_quantity=9000, plot_ids=[1]))
    r = contracts.measure(db, FOREMAN, 1, 1, each.id, day=D, per_person={ant.id: 1600, mar.id: 1500})
    assert r["quantity"] == 3100
    rows = {e.worker_id: float(e.amount) for e in db.query(LaborEntry).filter_by(contract_id=each.id)}
    assert rows == {ant.id: 560.0, mar.id: 525.0}
    with pytest.raises(ValueError, match="não faz parte"):
        contracts.measure(db, OWNER, 1, 1, each.id, day=D, per_person={tiao.id: 10})
    st = next(x for x in contracts.contracts_state(db, OWNER, 1) if x["id"] == each.id)
    assert st["done_txt"] == "3.100 pés" and [p["qty_txt"] for p in st["measurements"][0]["people"]] == ["1.600 pés", "1.500 pés"]


def test_undo_edit_and_status_rules(db):
    svc, tiao, _, _ = _people(db)
    c = contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao))
    with pytest.raises(TeamPermissionError):
        contracts.save_contract(db, FOREMAN, 1, 1, _by_ha(svc, tiao))
    r = contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=2)
    with pytest.raises(ValueError, match="já tem medição"):
        contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao, unit_price=700), contract_id=c.id)
    contracts.save_contract(db, OWNER, 1, 1, _by_ha(svc, tiao, name="Arruação nova", planned_quantity=8), contract_id=c.id)
    assert c.name == "Arruação nova" and float(c.total_amount) == 4800
    with pytest.raises(ValueError, match="Desfaça as medições"):
        contracts.set_status(db, OWNER, 1, c.id, "cancelada")
    # medição acertada não se desfaz
    pv = settlements.preview(db, OWNER, organization_id=1, farm_id=1, start=D, end=D)
    settlements.confirm(db, OWNER, organization_id=1, farm_id=1, start=D, end=D, today=D,
                        expected_total=pv.total_net, payment_when="due", due_date=D)
    with pytest.raises(ValueError, match="cancele o acerto"):
        contracts.cancel_measurement(db, OWNER, 1, r["id"])
    r2 = contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=1)
    contracts.cancel_measurement(db, FOREMAN, 1, r2["id"])
    assert db.get(LaborMeasurement, r2["id"]).status == "cancelada"
    assert contracts.done_quantity(db, c.id) == 2
    contracts.set_status(db, FOREMAN, 1, c.id, "concluida")
    with pytest.raises(ValueError, match="empreita aberta"):
        contracts.measure(db, OWNER, 1, 1, c.id, day=D, quantity=1)
    assert contracts.contracts_state(db, OWNER, 1)[0]["measurements"][1]["state"] == "acertada"


def test_contract_routes_over_http(web):
    client, codes, page = web
    assert 'data-tab="empreitas"' in page.text and 'data-eq-open="empreita"' in page.text
    tiao = client.post("/equipe/pessoas", json={"name": "Tião", "kind": "empreiteiro"}).json()["worker_id"]
    svc = client.post("/equipe/servicos", json={"name": "Arruação", "unit": "empreita"}).json()["service_id"]
    body = {"name": "Arruação", "service_id": svc, "receiver": "empreiteiro", "contractor_worker_id": tiao, "plot_ids": [1],
            "pay_mode": "medida", "unit": "ha", "unit_price": 600, "planned_quantity": 2, "start_date": "2026-12-01"}
    assert client.post("/equipe/empreitas/previa", json=body).json()["preview"]["total"] == 1200
    cid = client.post("/equipe/empreitas", json=body).json()["id"]
    r = client.post("/equipe/empreitas/medicao", json={"id": cid, "day": "2026-12-03", "quantity": 3})
    assert r.status_code == 409 and r.json()["over_plan"]
    assert client.post("/equipe/empreitas/medicao", json={"id": cid, "day": "2026-12-03", "quantity": 3, "confirm_over": True}).json()["ok"]
    codes["now"] = {perms.PAGE_TEAM, perms.WRITE_TEAM}
    state = client.get("/equipe/dados").json()
    assert state["contracts"][0]["total"] is None and state["contracts"][0]["done_txt"] == "3,0 ha"
    assert not client.post("/equipe/empreitas", json=body).json()["ok"]
