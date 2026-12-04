"""Agenda, Fertilização/Fertirrigação e Estoque no app, em PostgreSQL real: confirmar agendamento com o
que foi feito em campo (baixa por lote, irrigação, restante na agenda), estoque insuficiente retido,
aplicação sem agendamento, adiar, isolamento e permissões."""

from __future__ import annotations

import uuid
from datetime import date, timedelta

from sqlalchemy import func, select

from app.core import permissions_catalog as perms
from app.core.timezone import today_in_app_timezone
from app.models import (
    FertilizationRecord,
    FertilizationSchedule,
    FertilizationScheduleItem,
    InputCatalog,
    IrrigationRecord,
    Plot,
    PurchasedInput,
)
from app.models.mobile import SyncOperation
from tests.mobile.conftest import auth, login

TODAY = today_in_app_timezone()


def _push(client, s, ops):
    r = client.post("/api/m1/sync/push", json={"ops": ops}, headers=auth(s))
    assert r.status_code == 200, r.text
    return r.json()["results"]


def _op(entity, payload, op_id=None):
    return {"op_id": str(op_id or uuid.uuid4()), "entity": entity, "action": "create", "record_uuid": str(uuid.uuid4()),
            "base_version": None, "payload": payload}


def _input(db, org_id, name, unit="kg"):
    item = InputCatalog(organization_id=org_id, name=name, normalized_name=name.lower(), item_type="insumo_agricola",
                        category="Solúvel", default_unit=unit, is_active=True)
    db.add(item)
    db.flush()
    return item


def _lot(db, item, farm_id, qty, *, expires=None):
    lot = PurchasedInput(input_id=item.id, farm_id=farm_id, name=item.name, normalized_name=item.normalized_name, quantity_purchased=1,
                         package_size=qty, package_unit=item.default_unit, unit_price=10, purchase_date=date(2026, 10, 1),
                         total_quantity=qty, available_quantity=qty, total_cost=qty * 10, entry_origin="purchase",
                         expiration_date=expires)
    db.add(lot)
    db.flush()
    return lot


def _setup(world):
    """Talhão com gotejo (8.000 L/h), Ureia 250 kg + Nitrato 40 kg e um agendamento de fertirrigação."""
    with world.session() as db:
        plot = db.get(Plot, world.ids["p1"])
        plot.irrigation_type, plot.irrigation_line_count, plot.irrigation_line_length_meters = "gotejo", 20, 100
        plot.drip_spacing_meters, plot.drip_liters_per_hour = 0.5, 2
        ureia = _input(db, world.ids["org1"], "Ureia 45%")
        nitrato = _input(db, world.ids["org1"], "Nitrato de cálcio")
        _lot(db, ureia, world.ids["f1"], 250)
        _lot(db, nitrato, world.ids["f1"], 40)
        _lot(db, ureia, world.ids["f1"], 999, expires=TODAY - timedelta(days=1))  # vencido: não conta
        sched = FertilizationSchedule(plot_id=plot.id, scheduled_date=TODAY, status="scheduled", duration_minutes=60,
                                      application_method="fertirrigacao", recipe_name="Pós-florada")
        sched.items = [FertilizationScheduleItem(input_id=ureia.id, name="Ureia 45%", unit="kg", quantity=100),
                       FertilizationScheduleItem(input_id=nitrato.id, name="Nitrato de cálcio", unit="kg", quantity=30)]
        db.add(sched)
        db.commit()
        return sched.id, ureia.id, nitrato.id


def _available(world, input_id):
    with world.session() as db:
        return float(db.execute(select(func.sum(PurchasedInput.available_quantity)).where(
            PurchasedInput.input_id == input_id, (PurchasedInput.expiration_date.is_(None)) | (PurchasedInput.expiration_date >= TODAY)
        )).scalar() or 0)


def test_reference_has_schedule_stock_catalog_and_recent(client, world):
    sched_id, ureia, _ = _setup(world)
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    [sched] = ref["fertilization_schedule"]
    assert sched["id"] == sched_id and sched["method"] == "fertirrigacao" and len(sched["items"]) == 2
    stock = {(r["farm_id"], r["name"]): r for r in ref["input_stock"]}
    assert stock[(world.ids["f1"], "Ureia 45%")]["available"] == 250.0  # o lote vencido não entra
    assert {c["name"] for c in ref["input_catalog"]} == {"Ureia 45%", "Nitrato de cálcio"}
    assert all(r["farm_id"] in (world.ids["f1"], world.ids["f1b"]) for r in ref["input_stock"])

    s2 = login(client, email="bia@dois.test", installation_id="aparelho-teste-0002")  # outra organização
    other = client.get("/api/m1/reference", headers=auth(s2)).json()
    assert other["fertilization_schedule"] == [] and other["input_stock"] == [] and other["input_catalog"] == []



def test_reference_sends_every_overdue_schedule(client, world):
    """Atrasadas há mais de um mês (como no "Atenção imediata" do web) também vão para as tarefas do app."""
    sched_id, _, _ = _setup(world)
    with world.session() as db:
        old = FertilizationSchedule(plot_id=world.ids["p1"], scheduled_date=TODAY - timedelta(days=54), status="scheduled",
                                    application_method="fertilizacao_foliar", recipe_name="Foliar atrasada")
        far = FertilizationSchedule(plot_id=world.ids["p1"], scheduled_date=TODAY + timedelta(days=60), status="scheduled",
                                    application_method="fertilizacao_foliar")
        db.add_all([old, far])
        db.commit()
        old_id = old.id
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    assert [x["id"] for x in ref["fertilization_schedule"]] == [old_id, sched_id]


def test_execute_schedule_with_field_adjustments(client, world):
    sched_id, ureia, nitrato = _setup(world)
    s = login(client)
    payload = {"schedule_id": sched_id, "farm_id": world.ids["f1"], "application_date": TODAY.isoformat(), "duration_minutes": 90,
               "notes": "Pressão baixa no fim",
               "items": [{"input_id": ureia, "name": "Ureia 45%", "unit": "kg", "quantity": "80"},
                         {"input_id": nitrato, "name": "Nitrato de cálcio", "unit": "kg", "quantity": 0}]}
    op = _op("fertilization_execution", payload)
    [res] = _push(client, s, [op])
    assert res["status"] == "applied", res
    assert res["leftover"] == ["Nitrato de cálcio"] and res["irrigation_liters"] == 12000.0
    assert _available(world, ureia) == 170.0 and _available(world, nitrato) == 40.0
    with world.session() as db:
        sched = db.get(FertilizationSchedule, sched_id)
        assert sched.status == "completed" and sched.fertilization_record_id == res["fertilization_id"]
        rec = db.get(FertilizationRecord, res["fertilization_id"])
        assert rec.responsible_name == "Ana" and rec.duration_minutes == 90
        irr = db.query(IrrigationRecord).filter_by(reference_id=rec.id).one()
        assert irr.origin == "fertilizacao" and irr.farm_id == world.ids["f1"]
        leftover = db.query(FertilizationSchedule).filter(FertilizationSchedule.id != sched_id).one()
        assert [i.name for i in leftover.items] == ["Nitrato de cálcio"] and leftover.status == "scheduled"

    assert _push(client, s, [op])[0]["replayed"] is True  # reenvio do mesmo envio: mesma resposta, nada duplicado
    again = _push(client, s, [_op("fertilization_execution", payload)])[0]
    assert again["status"] == "rejected" and again["code"] == "done"


def test_stock_shortage_is_held_and_nothing_is_written(client, world):
    sched_id, ureia, _ = _setup(world)
    s = login(client)
    op = _op("fertilization_execution", {"schedule_id": sched_id, "farm_id": world.ids["f1"], "application_date": TODAY.isoformat(),
                                         "items": [{"input_id": ureia, "name": "Ureia 45%", "unit": "kg", "quantity": 300}]})
    [res] = _push(client, s, [op])
    assert res["status"] == "held" and res["code"] == "stock" and "Faltam 50 kg." in res["message"]
    with world.session() as db:
        assert db.get(FertilizationSchedule, sched_id).status == "scheduled"
        assert db.query(FertilizationRecord).count() == 0
        assert db.get(SyncOperation, uuid.UUID(op["op_id"])) is None  # nada guardado: o app tenta de novo depois
    assert _available(world, ureia) == 250.0
    with world.session() as db:  # o escritório lança a compra
        _lot(db, db.get(InputCatalog, ureia), world.ids["f1"], 100)
        db.commit()
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _available(world, ureia) == 50.0


def test_unscheduled_application_and_reschedule(client, world):
    sched_id, ureia, _ = _setup(world)
    s = login(client)
    foliar = _op("fertilization", {"farm_id": world.ids["f1"], "plot_id": world.ids["p1"], "application_date": TODAY.isoformat(),
                                   "application_method": "fertilizacao_foliar",
                                   "items": [{"input_id": ureia, "name": "Ureia 45%", "unit": "kg", "quantity": "12,5"}]})
    [res] = _push(client, s, [foliar])
    assert res["status"] == "applied" and res["irrigation_liters"] is None
    assert _available(world, ureia) == 237.5

    later = (TODAY + timedelta(days=3)).isoformat()
    moved = _push(client, s, [_op("fertilization_reschedule", {"schedule_id": sched_id, "farm_id": world.ids["f1"],
                                                               "scheduled_date": later, "reason": "Choveu 40 mm"})])[0]
    assert moved["status"] == "applied" and moved["scheduled_date"] == later
    with world.session() as db:
        sched = db.get(FertilizationSchedule, sched_id)
        assert sched.scheduled_date.isoformat() == later and "Choveu 40 mm" in sched.notes
    past = _push(client, s, [_op("fertilization_reschedule", {"schedule_id": sched_id, "farm_id": world.ids["f1"],
                                                              "scheduled_date": (TODAY - timedelta(days=1)).isoformat()})])[0]
    assert past["status"] == "rejected"


def test_isolation_and_permissions(client, world):
    sched_id, ureia, _ = _setup(world)
    with world.session() as db:
        foreign = _input(db, world.ids["org2"], "Insumo de outra org")
        db.commit()
        foreign_id = foreign.id
    s = login(client)
    base = {"farm_id": world.ids["f1"], "plot_id": world.ids["p1"], "application_date": TODAY.isoformat(),
            "application_method": "adubacao_solida"}
    cross = _push(client, s, [_op("fertilization", {**base, "items": [{"input_id": foreign_id, "name": "X", "unit": "kg", "quantity": 1}]})])[0]
    assert cross["status"] == "rejected"
    other_farm = _push(client, s, [_op("fertilization_execution", {"schedule_id": sched_id, "farm_id": world.ids["f2"],
                                                                     "application_date": TODAY.isoformat()})])[0]
    assert other_farm["status"] == "rejected" and other_farm["code"] == "forbidden"

    world.permissions[world.ids["u1"]] = {perms.PAGE_AGENDA, perms.PAGE_OPERATIONS}  # só consulta
    s = login(client)
    denied = _push(client, s, [_op("fertilization_execution", {"schedule_id": sched_id, "farm_id": world.ids["f1"],
                                                                 "application_date": TODAY.isoformat()})])[0]
    assert denied["status"] == "rejected" and denied["code"] == "forbidden"
    assert _available(world, ureia) == 250.0


def test_refusal_found_while_applying_is_final_and_saves_nothing(client, world, monkeypatch):
    """Erro de regra (que não é falta de estoque) ao aplicar: recusa definitiva, e não "tente de novo" sem fim."""
    sched_id, ureia, _ = _setup(world)
    s = login(client)

    def refuse(repo, schedule, *_args, **_kwargs):
        schedule.notes = "não pode ficar"
        repo.db.flush()
        raise ValueError("Regra recusou.")

    monkeypatch.setattr("app.services.mobile.fertilization_entities.conclude_fertilization_schedule", refuse)
    op = _op("fertilization_execution", {"schedule_id": sched_id, "farm_id": world.ids["f1"], "application_date": TODAY.isoformat()})
    for _ in range(2):
        r = _push(client, s, [op])[0]
        assert r["status"] == "rejected" and r["message"] == "Regra recusou."
    assert _available(world, ureia) == 250.0
    with world.session() as db:
        assert db.get(FertilizationSchedule, sched_id).notes is None
