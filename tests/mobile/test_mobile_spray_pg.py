"""Pulverização no app, em PostgreSQL real: o programado e a carência na referência, confirmar a planejada
(baixa do estoque, foco em tratamento, carência), aplicação sem agenda em vários setores (rateio pela área),
estoque insuficiente retido, isolamento e permissões."""

from __future__ import annotations

import uuid
from datetime import timedelta

from app.core import permissions_catalog as perms
from app.core.timezone import today_in_app_timezone
from app.models import AgriculturalOperation, PestIncident, Plot, StockOutput
from tests.mobile.conftest import auth, login
from tests.mobile.test_mobile_fertilization_pg import _available, _input, _lot, _op, _push

TODAY = today_in_app_timezone()


def _setup(world):
    """Talhão 1 (10 ha) + Talhão 2 (30 ha), Inseticida 20 L em estoque, foco de bicho-mineiro e uma pulverização planejada."""
    with world.session() as db:
        p2 = Plot(farm_id=world.ids["f1"], name="Talhão 2", area_hectares=30, plant_count=3000)
        db.add(p2)
        inseticida = _input(db, world.ids["org1"], "Clorantraniliprole", unit="L")
        herbicida = _input(db, world.ids["org1"], "Glifosato", unit="L")
        _lot(db, inseticida, world.ids["f1"], 20)
        _lot(db, herbicida, world.ids["f1"], 40)
        foco = PestIncident(plot_id=world.ids["p1"], farm_id=world.ids["f1"], occurrence_date=TODAY - timedelta(days=5),
                            category="Praga", name="Bicho-mineiro", severity=3, status="ativa", control_threshold_pct=30)
        db.add(foco)
        db.flush()
        planned = AgriculturalOperation(plot_id=world.ids["p1"], pest_incident_id=foco.id, operation_date=TODAY,
                                        operation_type="Pulverização fitossanitária", status="planejada", responsible_name="Renan",
                                        spray_volume_liters=4000, withdrawal_days=14, target_pest="Bicho-mineiro",
                                        planned_input_id=inseticida.id, planned_input_qty=6, inputs_cost=0)
        db.add(planned)
        db.commit()
        return {"p2": p2.id, "ins": inseticida.id, "herb": herbicida.id, "foco": foco.id, "foco_uuid": str(foco.uuid), "op": planned.id}


def test_reference_has_planned_sprays_and_withholding(client, world):
    ids = _setup(world)
    with world.session() as db:
        db.add(AgriculturalOperation(plot_id=ids["p2"], operation_date=TODAY - timedelta(days=3), operation_type="Controle de mato / Herbicida",
                                     status="realizada", responsible_name="Ana", withdrawal_days=10, target_pest="Mato", inputs_cost=0))
        db.commit()
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    [planned] = ref["spray_schedule"]
    assert planned["id"] == ids["op"] and planned["kind"] == "praga" and planned["pest_incident_uuid"] == ids["foco_uuid"]
    assert planned["items"] == [{"input_id": ids["ins"], "name": "Clorantraniliprole", "unit": "L", "quantity": "6.00"}]
    assert planned["withdrawal_days"] == 14
    [hold] = ref["spray_withholding"]
    assert hold["plot_id"] == ids["p2"] and hold["until"] == (TODAY + timedelta(days=7)).isoformat()
    assert [r["kind"] for r in ref["spray_recent"]] == ["mato"]
    assert any(r["input_id"] == ids["ins"] for r in ref["input_stock"])

    s2 = login(client, email="bia@dois.test", installation_id="aparelho-teste-0002")
    other = client.get("/api/m1/reference", headers=auth(s2)).json()
    assert other["spray_schedule"] == [] and other["spray_withholding"] == []


def test_confirm_planned_spray_with_field_quantity(client, world):
    ids = _setup(world)
    s = login(client)
    op = _op("spray_execution", {"operation_id": ids["op"], "farm_id": world.ids["f1"], "application_date": TODAY.isoformat(),
                                 "items": [{"input_id": ids["ins"], "quantity": "5.5"}], "notes": "Vento fraco"})
    [res] = _push(client, s, [op])
    assert res["status"] == "applied", res
    assert res["release_date"] == (TODAY + timedelta(days=14)).isoformat()
    assert _available(world, ids["ins"]) == 14.5
    with world.session() as db:
        done = db.get(AgriculturalOperation, ids["op"])
        assert done.status == "realizada" and "Vento fraco" in done.notes and float(done.inputs_cost) > 0
        assert db.get(PestIncident, ids["foco"]).status == "em_tratamento"
    assert _push(client, s, [op])[0]["replayed"] is True
    again = _push(client, s, [_op("spray_execution", {"operation_id": ids["op"], "farm_id": world.ids["f1"],
                                                      "application_date": TODAY.isoformat()})])[0]
    assert again["status"] == "rejected" and again["code"] == "done"
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    assert ref["spray_schedule"] == [] and ref["spray_withholding"][0]["plot_id"] == world.ids["p1"]


def test_unscheduled_spray_splits_by_area(client, world):
    ids = _setup(world)
    s = login(client)
    payload = {"farm_id": world.ids["f1"], "plot_ids": [world.ids["p1"], ids["p2"]], "kind": "mato",
               "items": [{"input_id": ids["herb"], "quantity": "20"}], "spray_volume_liters": "8000", "withdrawal_days": 15,
               "application_date": TODAY.isoformat()}
    [res] = _push(client, s, [_op("spray", payload)])
    assert res["status"] == "applied", res
    assert _available(world, ids["herb"]) == 20.0
    with world.session() as db:
        ops = db.query(AgriculturalOperation).filter(AgriculturalOperation.id.in_(res["operation_ids"])).order_by(AgriculturalOperation.plot_id).all()
        assert [float(o.spray_volume_liters) for o in ops] == [2000.0, 6000.0]
        assert {o.operation_type for o in ops} == {"Controle de mato / Herbicida"} and all(o.withdrawal_days == 15 for o in ops)
        outs = db.query(StockOutput).filter(StockOutput.reference_type == "agricultural_operation").all()
        assert sorted(float(o.quantity) for o in outs) == [5.0, 15.0]


def test_spray_needs_target_withdrawal_and_stock(client, world):
    ids = _setup(world)
    s = login(client)
    base = {"farm_id": world.ids["f1"], "plot_ids": [world.ids["p1"]], "kind": "praga", "application_date": TODAY.isoformat(),
            "items": [{"input_id": ids["ins"], "quantity": "2"}], "withdrawal_days": 14, "target_pest": "Bicho-mineiro",
            "pest_incident_uuid": ids["foco_uuid"]}
    no_target = _push(client, s, [_op("spray", {**base, "target_pest": ""})])[0]
    assert no_target["status"] == "rejected" and no_target["field"] == "target_pest"
    no_days = _push(client, s, [_op("spray", {**base, "withdrawal_days": None})])[0]
    assert no_days["status"] == "rejected" and no_days["field"] == "withdrawal_days"
    short = _push(client, s, [_op("spray", {**base, "items": [{"input_id": ids["ins"], "quantity": "50"}]})])[0]
    assert short["status"] == "held" and short["code"] == "stock" and "Faltam 30 L" in short["message"]
    assert _available(world, ids["ins"]) == 20.0
    ok = _push(client, s, [_op("spray", base)])[0]
    assert ok["status"] == "applied"
    with world.session() as db:
        assert db.get(PestIncident, ids["foco"]).status == "em_tratamento"


def test_spray_isolation_and_permissions(client, world):
    ids = _setup(world)
    with world.session() as db:
        foreign = _input(db, world.ids["org2"], "Defensivo de outra org", unit="L")
        db.commit()
        foreign_id = foreign.id
    s = login(client)
    base = {"farm_id": world.ids["f1"], "plot_ids": [world.ids["p1"]], "kind": "mato", "application_date": TODAY.isoformat(),
            "withdrawal_days": 7}
    cross = _push(client, s, [_op("spray", {**base, "items": [{"input_id": foreign_id, "quantity": 1}]})])[0]
    assert cross["status"] == "rejected"
    plot_x = _push(client, s, [_op("spray", {**base, "plot_ids": [world.ids["p2"]], "items": [{"input_id": ids["herb"], "quantity": 1}]})])[0]
    assert plot_x["status"] == "rejected" and plot_x["field"] == "plot_ids"

    world.permissions[world.ids["u1"]] = {perms.PAGE_PESTS}  # só consulta
    s = login(client)
    denied = _push(client, s, [_op("spray_execution", {"operation_id": ids["op"], "farm_id": world.ids["f1"],
                                                       "application_date": TODAY.isoformat()})])[0]
    assert denied["status"] == "rejected" and denied["code"] == "forbidden"
    assert _available(world, ids["ins"]) == 20.0
    assert uuid.UUID(ids["foco_uuid"])
