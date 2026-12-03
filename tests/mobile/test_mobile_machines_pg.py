"""Máquinas no app, em PostgreSQL real: abastecimento com baixa do diesel, leitura fora de ordem, defeito,
manutenção feita com peças do estoque e próxima do plano, adiamento, idempotência, isolamento e permissões."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select

from app.core import permissions_catalog as perms
from app.models import (
    EquipmentAsset,
    EquipmentFueling,
    EquipmentMaintenance,
    EquipmentMaintenancePart,
    EquipmentMaintenancePlan,
    StockOutput,
)
from app.models.equipment_meter_reading import EquipmentMeterReading
from tests.mobile.conftest import auth, login
from tests.mobile.test_mobile_fertilization_pg import TODAY, _available, _input, _lot, _op, _push


def ago(days):
    return (TODAY - timedelta(days=days)).isoformat()


@pytest.fixture
def m(world):
    """Trator (100 h no cadastro) com plano de troca de óleo a cada 250 h / 180 dias, caminhonete (km), diesel e filtro."""
    with world.session() as db:
        f1 = world.ids["f1"]
        diesel = _input(db, world.ids["org1"], "Diesel S10", unit="L")
        diesel.item_type = "combustivel"
        filtro = _input(db, world.ids["org1"], "Filtro de óleo", unit="un")
        filtro.item_type = "suprimento"
        _lot(db, diesel, f1, 500)
        _lot(db, filtro, f1, 3)
        trator = EquipmentAsset(farm_id=f1, name="Trator", category="Máquina", subtype="trator", status="ativo", initial_meter=100)
        carro = EquipmentAsset(farm_id=f1, name="Caminhonete", category="Veículo", status="ativo")
        alheio = EquipmentAsset(farm_id=world.ids["f2"], name="Alheio", category="Máquina", status="ativo")
        db.add_all([trator, carro, alheio])
        db.flush()
        plan = EquipmentMaintenancePlan(asset_id=trator.id, maintenance_type="preventiva", description="Troca de óleo", interval_days=180,
                                        interval_hours=250, next_due_date=TODAY, next_due_hours=350, is_active=True,
                                        default_parts=json.dumps([{"input_id": filtro.id, "description": "Filtro de óleo", "quantity": 1, "unit": "un"}]))
        db.add(plan)
        db.flush()
        sched = EquipmentMaintenance(asset_id=trator.id, plan_id=plan.id, maintenance_date=TODAY, maintenance_type="preventiva",
                                     status="agendada", description="Troca de óleo", next_due_date=TODAY, next_due_hours=350)
        db.add(sched)
        db.commit()
        return {"diesel": diesel.id, "filtro": filtro.id, "trator": trator.id, "carro": carro.id, "alheio": alheio.id,
                "plan": plan.id, "sched": str(sched.uuid)}


def _fuel(world, asset, liters, **extra):
    return _op("machine_fueling", {"farm_id": world.ids["f1"], "asset_id": asset, "date": TODAY.isoformat(), "liters": liters,
                                   "source": "estoque", **extra})


def _reading(world, asset, meter, day=None):
    return _op("machine_reading", {"farm_id": world.ids["f1"], "asset_id": asset, "date": day or TODAY.isoformat(), "meter": meter})


def _maint(world, kind, record=None, **payload):
    op = _op("maintenance", {"farm_id": world.ids["f1"], "kind": kind, "date": TODAY.isoformat(), **payload})
    return {**op, "record_uuid": record or op["record_uuid"]}


def _ref(client, s):
    return client.get("/api/m1/reference", headers=auth(s)).json()


def _count(world, model):
    with world.session() as db:
        return db.execute(select(func.count()).select_from(model)).scalar()


def test_reference(client, world, m):
    ref = _ref(client, login(client))
    machines = {x["name"]: x for x in ref["machines"]}
    assert set(machines) == {"Trator", "Caminhonete"}
    assert machines["Trator"]["meter"] == 100 and machines["Trator"]["unit"] == "h" and machines["Caminhonete"]["unit"] == "km"
    [item] = ref["maintenances"]
    assert item["uuid"] == m["sched"] and item["by_meter"] and item["parts"] == [
        {"input_id": m["filtro"], "name": "Filtro de óleo", "quantity": 1.0, "unit": "un", "deducted": False}]
    assert [(x["name"], x["fuel"]) for x in ref["machine_stock"]] == [("Diesel S10", True), ("Filtro de óleo", False)]
    assert "cost" not in json.dumps([ref["machines"], ref["maintenances"], ref["machine_history"], ref["machine_stock"]])


def test_fueling_takes_stock_updates_meter_and_is_idempotent(client, world, m):
    s = login(client)
    op = _fuel(world, m["trator"], "1.50", input_id=m["diesel"], meter="1250.50")
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _available(world, m["diesel"]) == 498.5 and _count(world, EquipmentFueling) == 1
    ref = _ref(client, s)
    assert {x["name"]: x["meter"] for x in ref["machines"]}["Trator"] == 1250.5
    assert ref["machine_history"][0]["kind"] == "fueling" and ref["machine_history"][0]["liters"] == 1.5
    with world.session() as db:
        out = db.execute(select(StockOutput).where(StockOutput.reference_type == "equipment_fueling")).scalar_one()
        assert out.reference_id == db.execute(select(EquipmentFueling.id)).scalar_one()


def test_fueling_from_station_and_without_stock(client, world, m):
    s = login(client)
    station = _fuel(world, m["carro"], "40.00", source="posto", price="6.10", meter="52000")
    short = _fuel(world, m["trator"], "600.00", input_id=m["diesel"])
    ok, held = _push(client, s, [station, short])
    assert ok["status"] == "applied" and held["status"] == "held" and "Faltam 100 L" in held["message"]
    assert _available(world, m["diesel"]) == 500
    with world.session() as db:
        assert float(db.execute(select(EquipmentFueling.total_cost)).scalar_one()) == 244


def test_fueling_rejects_bad_data(client, world, m):
    s = login(client)
    bad = [_fuel(world, m["alheio"], "10", input_id=m["diesel"]), _fuel(world, m["trator"], "0", input_id=m["diesel"]),
           _fuel(world, m["trator"], "nan", input_id=m["diesel"]), _fuel(world, m["trator"], "10", input_id=m["filtro"]),
           _fuel(world, m["trator"], "10"), _fuel(world, m["trator"], "10", input_id=m["diesel"], meter="50")]
    assert [r["status"] for r in _push(client, s, bad)] == ["rejected"] * 6
    assert _available(world, m["diesel"]) == 500


def test_readings_may_arrive_out_of_order_but_must_fit(client, world, m):
    s = login(client)
    assert _push(client, s, [_reading(world, m["trator"], "130")])[0]["status"] == "applied"
    late = _push(client, s, [_reading(world, m["trator"], "120", ago(2))])[0]  # outro aparelho ficou sem sinal
    assert late["status"] == "applied"
    high = _push(client, s, [_reading(world, m["trator"], "140", ago(1))])[0]
    low = _push(client, s, [_reading(world, m["trator"], "110", ago(1))])[0]
    assert high["status"] == low["status"] == "rejected" and "depois" in high["message"] and "anterior" in low["message"]
    assert _count(world, EquipmentMeterReading) == 2


def test_defect_offline_then_done_in_same_batch_order(client, world, m):
    s = login(client)
    record = str(uuid.uuid4())
    defect = _maint(world, "defect", record, asset_id=m["trator"], description="Vazando óleo", stopped=True, meter="105")
    assert _push(client, s, [defect])[0]["status"] == "applied"
    ref = _ref(client, s)
    assert {x["name"]: x["stopped"] for x in ref["machines"]}["Trator"] is True
    assert {x["uuid"]: x["status"] for x in ref["maintenances"]}[record] == "em_andamento"
    done = _maint(world, "done", record, notes="Trocado o retentor", parts=[])
    assert _push(client, s, [done])[0]["status"] == "applied"
    again = _maint(world, "done", record, parts=[])
    assert _push(client, s, [again])[0]["code"] == "already_done"
    with world.session() as db:
        row = db.execute(select(EquipmentMaintenance).where(EquipmentMaintenance.uuid == uuid.UUID(record))).scalar_one()
        assert row.status == "concluida" and row.maintenance_type == "corretiva" and row.notes == "Trocado o retentor"
        assert db.get(EquipmentAsset, m["trator"]).status == "ativo"


def test_defect_working_machine_stays_active(client, world, m):
    s = login(client)
    assert _push(client, s, [_maint(world, "defect", asset_id=m["carro"], description="Farol queimado")])[0]["status"] == "applied"
    assert _push(client, s, [_maint(world, "defect", asset_id=m["alheio"], description="x")])[0]["status"] == "rejected"
    with world.session() as db:
        assert db.get(EquipmentAsset, m["carro"]).status == "ativo"


def test_planned_maintenance_done_takes_parts_and_schedules_next(client, world, m):
    s = login(client)
    part = {"input_id": m["filtro"], "unit": "un", "quantity": "1"}
    op = _maint(world, "done", m["sched"], meter="340", parts=[part])
    result = _push(client, s, [op])[0]
    assert result["status"] == "applied" and result["next_date"] == (TODAY + timedelta(days=180)).isoformat()
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _available(world, m["filtro"]) == 2 and _count(world, EquipmentMaintenance) == 2
    with world.session() as db:
        plan = db.get(EquipmentMaintenancePlan, m["plan"])
        assert float(plan.next_due_hours) == 590 and plan.next_due_date == TODAY + timedelta(days=180)
        assert db.execute(select(func.count()).select_from(EquipmentMaintenancePart)).scalar() == 1


def test_done_without_stock_is_held_and_rolls_back(client, world, m):
    s = login(client)
    op = _maint(world, "done", m["sched"], parts=[{"input_id": m["filtro"], "unit": "un", "quantity": "5"}])
    result = _push(client, s, [op])[0]
    assert result["status"] == "held" and "Faltam 2 un" in result["message"]
    with world.session() as db:
        row = db.execute(select(EquipmentMaintenance)).scalar_one()
        assert row.status == "agendada" and not row.parts
        _lot(db, _catalog(db, m["filtro"]), world.ids["f1"], 5)
        db.commit()
    assert _push(client, s, [op])[0]["status"] == "applied"


def _catalog(db, input_id):
    from app.models import InputCatalog

    return db.get(InputCatalog, input_id)


def test_outside_parts_with_price_are_kept(client, world, m):
    s = login(client)
    with world.session() as db:
        row = db.execute(select(EquipmentMaintenance)).scalar_one()
        row.parts.append(EquipmentMaintenancePart(source="fora", description="Correia", quantity=1, unit="un", unit_cost=90, total_cost=90))
        db.commit()
    assert _ref(client, s)["maintenances"][0]["outside_parts"] == ["Correia"]
    assert _push(client, s, [_maint(world, "done", m["sched"], parts=[{"input_id": m["filtro"], "unit": "un", "quantity": "1"}])])[0]["status"] == "applied"
    with world.session() as db:
        row = db.execute(select(EquipmentMaintenance).where(EquipmentMaintenance.status == "concluida")).scalar_one()
        assert {p.description for p in row.parts} == {"Correia", "Filtro de óleo"} and float(row.parts_cost) == 100


def test_postpone(client, world, m):
    s = login(client)
    day = (TODAY + timedelta(days=7)).isoformat()
    ok, past = _push(client, s, [_maint(world, "postpone", m["sched"], date=day, notes="Choveu"),
                                 _maint(world, "postpone", m["sched"], date=ago(5))])
    assert ok["status"] == "applied" and past["status"] == "rejected"
    with world.session() as db:
        assert db.execute(select(EquipmentMaintenance.maintenance_date)).scalar_one().isoformat() == day
        assert db.get(EquipmentMaintenancePlan, m["plan"]).next_due_date.isoformat() == day


def test_unknown_or_foreign_maintenance(client, world, m):
    s = login(client)
    with world.session() as db:
        other = EquipmentMaintenance(asset_id=m["alheio"], maintenance_date=TODAY, description="Segredo", status="agendada", maintenance_type="preventiva")
        db.add(other)
        db.commit()
        foreign = str(other.uuid)
    gone, hidden = _push(client, s, [_maint(world, "done", parts=[]), _maint(world, "done", foreign, parts=[])])
    assert gone["status"] == hidden["status"] == "rejected" and gone["message"] == hidden["message"]


def test_permission(client, world, m):
    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL, perms.WRITE_RAINFALL}
    s = login(client)
    assert _ref(client, s)["machines"] == []
    assert _push(client, s, [_reading(world, m["trator"], "130")])[0]["status"] == "rejected"


def test_photo_belongs_to_maintenance_farm(world, m):
    from app.services.mobile.entities import HANDLERS

    with world.session() as db:
        assert HANDLERS["maintenance"].media_farm(db, uuid.UUID(m["sched"])) == world.ids["f1"]
        assert HANDLERS["maintenance"].media_farm(db, uuid.uuid4()) is None


def test_hours_only_plan_next_revision_has_no_date(client, world, m):
    s = login(client)
    with world.session() as db:
        plan = db.get(EquipmentMaintenancePlan, m["plan"])
        plan.interval_days = None
        db.commit()
    result = _push(client, s, [_maint(world, "done", m["sched"], meter="340", parts=[])])[0]
    assert result["status"] == "applied" and result["next_date"] is None
    with world.session() as db:
        nxt = db.execute(select(EquipmentMaintenance).where(EquipmentMaintenance.status == "agendada")).scalar_one()
        assert nxt.next_due_date is None and float(nxt.next_due_hours) == 590
