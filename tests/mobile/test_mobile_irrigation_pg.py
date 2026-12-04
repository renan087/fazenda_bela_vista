"""Irrigação no app em PostgreSQL real: regras do web (tempo × hidrômetro), fertirrigação só leitura,
sincronização com o web e agenda de fertirrigação na referência."""

from __future__ import annotations

import uuid
from datetime import timedelta

from app.core import permissions_catalog as perms
from app.core.timezone import today_in_app_timezone
from app.models import FertilizationSchedule, FertilizationScheduleItem, IrrigationRecord, Plot
from tests.mobile.conftest import auth, login

TODAY = today_in_app_timezone()


def _push(client, s, ops):
    r = client.post("/api/m1/sync/push", json={"ops": ops}, headers=auth(s))
    assert r.status_code == 200, r.text
    return r.json()["results"]


def _op(payload, action="create", record=None, base_version=None):
    return {"op_id": str(uuid.uuid4()), "entity": "irrigation", "action": action, "record_uuid": str(record or uuid.uuid4()),
            "base_version": base_version, "payload": payload}


def _pull(client, s, cursor=0):
    items = []
    while True:
        body = client.get("/api/m1/sync/pull", params={"cursor": cursor, "limit": 50}, headers=auth(s)).json()
        items += [i for i in body["items"] if i["entity"] == "irrigation"]
        cursor = body["cursor"]
        if not body["has_more"]:
            return items, cursor


def _drip_plot(world, **extra):
    """Gotejo: 10 linhas × 100 m, gotejador a cada 0,5 m, 2 L/h → 4.000 L/h."""
    with world.session() as db:
        plot = Plot(farm_id=world.ids["f1"], name="Gotejo", area_hectares=2, plant_count=800, irrigation_type="gotejo", irrigation_line_count=10,
                    irrigation_line_length_meters=100, drip_spacing_meters=0.5, drip_liters_per_hour=2, **extra)
        db.add(plot)
        db.commit()
        return plot.id


def _payload(world, plot, **extra):
    return {"farm_id": world.ids["f1"], "plot_id": plot, "irrigation_date": TODAY.isoformat(), **extra}


def test_by_time_uses_the_plot_flow_and_is_idempotent(client, world):
    s = login(client)
    plot = _drip_plot(world)
    op = _op(_payload(world, plot, mode="time", duration_minutes=90, notes="  turno da manhã "))
    first = _push(client, s, [op])[0]
    assert first["status"] == "applied" and first["version"] == 1
    again = _push(client, s, [op])[0]  # reenvio idêntico (sinal caiu): mesma resposta, nada duplicado
    assert again["status"] == "applied"
    with world.session() as db:
        rows = db.query(IrrigationRecord).all()
        assert len(rows) == 1
        assert float(rows[0].volume_liters) == 6000.0 and rows[0].duration_minutes == 90
        assert rows[0].farm_id == world.ids["f1"] and rows[0].origin == "manual" and rows[0].notes == "turno da manhã"
    items, _ = _pull(client, s)
    assert items[0]["data"]["volume_liters"] == "6000.00" and items[0]["data"]["origin"] == "manual"


def test_without_flow_requires_manual_liters_and_meter_mode_derives_time(client, world):
    s = login(client)
    plain = world.ids["p1"]  # sem sistema cadastrado
    rejected = _push(client, s, [_op(_payload(world, plain, mode="time", duration_minutes=60))])[0]
    assert rejected["status"] == "rejected" and "Sem vazão cadastrada em: Talhão 1" in rejected["message"]
    assert _push(client, s, [_op(_payload(world, plain, mode="time", duration_minutes=60, volume_liters="1500"))])[0]["status"] == "applied"

    drip = _drip_plot(world)
    meter = _push(client, s, [_op(_payload(world, drip, mode="meter", volume_m3="12,5"))])[0]
    assert meter["status"] == "applied"
    with world.session() as db:
        rec = db.query(IrrigationRecord).filter_by(plot_id=drip).one()
        assert float(rec.volume_liters) == 12500.0 and rec.duration_minutes == 188  # 12.500 L ÷ 4.000 L/h
    bad = _push(client, s, [_op(_payload(world, drip, mode="meter", volume_m3="0"))])[0]
    assert bad["status"] == "rejected" and bad["field"] == "volume_m3"


def test_invalid_date_plot_and_permission(client, world):
    s = login(client)
    drip = _drip_plot(world)
    future = _push(client, s, [_op(_payload(world, drip, mode="time", duration_minutes=30,
                                            irrigation_date=(TODAY + timedelta(days=1)).isoformat()))])[0]
    assert future["status"] == "rejected" and future["field"] == "irrigation_date"
    other_org_plot = _push(client, s, [_op(_payload(world, world.ids["p2"], mode="time", duration_minutes=30))])[0]
    assert other_org_plot["status"] == "rejected"
    too_long = _push(client, s, [_op(_payload(world, drip, mode="time", duration_minutes=24 * 60 + 1))])[0]
    assert too_long["status"] == "rejected" and too_long["field"] == "duration_minutes"

    world.permissions[world.ids["u1"]] = {perms.PAGE_IRRIGATION, perms.PAGE_RAINFALL}  # só consulta
    s = login(client)
    denied = _push(client, s, [_op(_payload(world, drip, mode="time", duration_minutes=30))])[0]
    assert denied["status"] == "rejected" and denied["code"] == "forbidden"


def test_web_records_sync_and_fertigation_is_read_only(client, world):
    s = login(client)
    drip = _drip_plot(world)
    manual_uuid, fert_uuid = uuid.uuid4(), uuid.uuid4()
    with world.session() as db:  # lançamentos feitos pelo web (ORM, sem farm_id: o gatilho/modelo preenche)
        db.add_all([
            IrrigationRecord(uuid=manual_uuid, plot_id=drip, irrigation_date=TODAY, volume_liters=4000, duration_minutes=60),
            IrrigationRecord(uuid=fert_uuid, plot_id=drip, irrigation_date=TODAY, volume_liters=2000, duration_minutes=30,
                             origin="fertilizacao", reference_type="fertilization", reference_id=1),
        ])
        db.commit()
    items, cursor = _pull(client, s)
    by_uuid = {i["uuid"]: i for i in items}
    assert by_uuid[str(fert_uuid)]["data"]["origin"] == "fertilizacao"
    version = by_uuid[str(manual_uuid)]["version"]

    locked = _push(client, s, [
        _op(_payload(world, drip, mode="time", duration_minutes=10), action="update", record=fert_uuid, base_version=1),
        _op({}, action="delete", record=fert_uuid, base_version=1),
    ])
    assert [r["status"] for r in locked] == ["rejected", "rejected"]
    assert all(r["code"] == "locked" and "fertirrigação" in r["message"] for r in locked)

    edited = _push(client, s, [_op(_payload(world, drip, mode="time", duration_minutes=30), action="update",
                                   record=manual_uuid, base_version=version)])[0]
    assert edited["status"] == "applied" and edited["version"] == version + 1
    stale = _push(client, s, [_op(_payload(world, drip, mode="time", duration_minutes=45), action="update",
                                  record=manual_uuid, base_version=version)])[0]
    assert stale["status"] == "conflict"
    assert _push(client, s, [_op({}, action="delete", record=manual_uuid, base_version=version + 1)])[0]["status"] == "applied"
    items, _ = _pull(client, s, cursor)
    assert any(i["uuid"] == str(manual_uuid) and i["op"] == "delete" for i in items)
    with world.session() as db:
        assert db.query(IrrigationRecord).filter_by(uuid=fert_uuid).one().volume_liters == 2000


def test_reference_has_flow_data_and_fertigation_schedule(client, world):
    drip = _drip_plot(world)
    with world.session() as db:
        due = FertilizationSchedule(plot_id=drip, scheduled_date=TODAY, status="scheduled", duration_minutes=40,
                                    application_method="fertirrigacao", recipe_name="Pós-florada")
        due.items = [FertilizationScheduleItem(name="Nitrato de cálcio", unit="kg", quantity=25)]
        db.add_all([
            due,
            FertilizationSchedule(plot_id=drip, scheduled_date=TODAY, status="completed", application_method="fertirrigacao"),
            FertilizationSchedule(plot_id=drip, scheduled_date=TODAY, status="scheduled", application_method="adubacao_solida"),
            FertilizationSchedule(plot_id=drip, scheduled_date=TODAY + timedelta(days=30), status="scheduled",
                                  application_method="fertirrigacao"),
            FertilizationSchedule(plot_id=drip, scheduled_date=TODAY - timedelta(days=90), status="scheduled",
                                  application_method="fertirrigacao", recipe_name="Atrasada"),
        ])
        db.commit()
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    plot = next(p for p in ref["plots"] if p["id"] == drip)
    assert plot["irrigation_type"] == "gotejo" and plot["drip_liters_per_hour"] == "2.00"
    assert [x["recipe_name"] for x in ref["fertigation_schedule"]] == ["Atrasada", "Pós-florada"]
    assert ref["fertigation_schedule"][1]["items"] == [{"name": "Nitrato de cálcio", "quantity": "25.00", "unit": "kg"}]

    world.permissions[world.ids["u1"]] = {perms.PAGE_IRRIGATION, perms.WRITE_IRRIGATION}  # sem agenda
    s = login(client)
    assert client.get("/api/m1/reference", headers=auth(s)).json()["fertigation_schedule"] == []


def test_meter_group_is_split_and_sums_exactly(client, world):
    s = login(client)
    drip = _drip_plot(world)  # 4.000 L/h
    with world.session() as db:
        spr = Plot(farm_id=world.ids["f1"], name="Aspersão", area_hectares=3, plant_count=900, irrigation_type="aspersor",
                   sprinkler_count=3, sprinkler_liters_per_hour=1000)  # 3.000 L/h
        db.add(spr)
        db.commit()
        spr_id = spr.id
    group = {"mode": "meter", "volume_m3": "10,00", "group_plot_ids": [drip, spr_id], "distribution": "auto"}
    auto = _push(client, s, [_op(_payload(world, drip, **group)), _op(_payload(world, spr_id, **group))])
    assert [r["status"] for r in auto] == ["applied", "applied"]
    with world.session() as db:
        rows = {r.plot_id: r for r in db.query(IrrigationRecord).all()}
    assert round(float(rows[drip].volume_liters) + float(rows[spr_id].volume_liters), 2) == 10000.0
    assert float(rows[drip].volume_liters) == 5714.29 and rows[drip].duration_minutes == rows[spr_id].duration_minutes == 86

    plain = world.ids["p1"]  # sem vazão: automática recusada, manual exige soma exata
    bad = _push(client, s, [_op(_payload(world, plain, mode="meter", volume_m3="5", group_plot_ids=[plain, drip],
                                         distribution="auto"))])[0]
    assert bad["status"] == "rejected" and bad["field"] == "distribution"
    manual = {"mode": "meter", "volume_m3": "5", "group_plot_ids": [plain, drip], "distribution": "manual",
              "plot_liters": {str(plain): "1500", str(drip): "3500"}}
    ok = _push(client, s, [_op(_payload(world, plain, **manual)), _op(_payload(world, drip, **manual))])
    assert [r["status"] for r in ok] == ["applied", "applied"]
    wrong = dict(manual, plot_liters={str(plain): "1500", str(drip): "3000"})
    assert _push(client, s, [_op(_payload(world, plain, **wrong))])[0]["status"] == "rejected"
