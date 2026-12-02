"""Motor de sincronização em PostgreSQL real: idempotência, concorrência, cursor, isolamento,
conflitos, quarentena, inadimplência e captura por gatilhos."""

from __future__ import annotations

import threading
import uuid
from datetime import date, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select, text

from app.core import permissions_catalog as perms
from app.core.timezone import utc_now
from app.models import MobileDevice, Plot, RainfallRecord, SyncOperation, User
from app.services.entitlements import Entitlements
from app.services.mobile import sync
from app.services.mobile.scope import compute_scope
from tests.mobile.conftest import auth, login


def _op(farm_id, action="create", record=None, base_version=None, mm="12,5", op_id=None, **payload):
    return {
        "op_id": str(op_id or uuid.uuid4()),
        "entity": "rainfall",
        "action": action,
        "record_uuid": str(record or uuid.uuid4()),
        "base_version": base_version,
        "payload": {"farm_id": farm_id, "rainfall_date": "2026-11-30", "millimeters": mm, **payload},
        "client_created_at": utc_now().isoformat(),
    }


def _push(client, session, ops):
    response = client.post("/api/m1/sync/push", json={"ops": ops}, headers=auth(session))
    assert response.status_code == 200, response.text
    return response.json()["results"]


def _pull_all(client, session, cursor):
    items = []
    while True:
        response = client.get("/api/m1/sync/pull", params={"cursor": cursor, "limit": 2}, headers=auth(session))
        assert response.status_code == 200, response.text
        body = response.json()
        items += body["items"]
        cursor = body["cursor"]
        if not body["has_more"]:
            return items, cursor


def _watermark(client, session):
    return client.get("/api/m1/sync/watermark", headers=auth(session)).json()["cursor"]


def test_create_is_idempotent_and_replays_stored_result(client, world):
    s = login(client)
    op = _op(world.ids["f1"])
    first = _push(client, s, [op])[0]
    second = _push(client, s, [op])[0]
    assert first["status"] == "applied" and first["version"] == 1
    assert second["status"] == "applied" and second["replayed"] is True
    with world.session() as db:
        assert db.query(RainfallRecord).count() == 1
        assert db.query(RainfallRecord).one().millimeters == Decimal("12.50")


def test_same_op_id_with_different_payload_is_refused(client, world):
    s = login(client)
    op = _op(world.ids["f1"])
    assert _push(client, s, [op])[0]["status"] == "applied"
    tampered = {**op, "payload": {**op["payload"], "millimeters": "99"}}
    result = _push(client, s, [tampered])[0]
    assert result["status"] == "rejected" and result["code"] == "op_id_reused"
    with world.session() as db:
        assert db.query(RainfallRecord).one().millimeters == Decimal("12.50")


def test_op_id_of_another_organization_is_refused_without_leaking(client, world):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    op = _op(world.ids["f1"])
    _push(client, s1, [op])
    result = _push(client, s2, [{**op, "payload": {**op["payload"], "farm_id": world.ids["f2"]}}])[0]
    assert result["status"] == "rejected" and result["code"] == "op_id_reused"


def test_concurrent_pushes_of_same_op_create_one_record(client, world):
    s = login(client)
    op = _op(world.ids["f1"])
    results, errors = [], []

    def worker():
        try:
            results.append(_push(client, s, [op])[0])
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    assert all(r["status"] == "applied" for r in results)
    assert sum(1 for r in results if not r.get("replayed")) == 1
    with world.session() as db:
        assert db.query(RainfallRecord).count() == 1
        assert db.query(SyncOperation).count() == 1


def test_concurrent_creates_of_same_record_with_different_ops_never_duplicate(client, world):
    s = login(client)
    record = uuid.uuid4()
    results = []

    def worker():
        results.append(_push(client, s, [_op(world.ids["f1"], record=record)])[0])

    threads = [threading.Thread(target=worker) for _ in range(5)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert {r["status"] for r in results} <= {"applied", "retry"}
    with world.session() as db:
        assert db.query(RainfallRecord).count() == 1


def test_validation_errors_are_rejected_with_clear_message(client, world):
    s = login(client)
    results = _push(client, s, [
        _op(world.ids["f1"], mm="0"),
        _op(world.ids["f1"], mm="abc"),
        _op(world.ids["f1"], plot_id=world.ids["p2"]),  # talhão de outra fazenda
        {**_op(world.ids["f1"]), "payload": {"farm_id": world.ids["f1"], "rainfall_date": "30/11", "millimeters": "5"}},
    ])
    assert [r["status"] for r in results] == ["rejected"] * 4
    assert "500 mm" in results[0]["message"]
    assert results[2]["field"] == "plot_id"
    assert results[3]["field"] == "rainfall_date"


def test_update_with_stale_version_returns_conflict_with_server_copy(client, world):
    s = login(client)
    record = uuid.uuid4()
    _push(client, s, [_op(world.ids["f1"], record=record)])
    with world.session() as db:  # alguém edita pelo web
        db.query(RainfallRecord).filter_by(uuid=record).one().millimeters = Decimal("30")
        db.commit()
    result = _push(client, s, [_op(world.ids["f1"], action="update", record=record, base_version=1, mm="15")])[0]
    assert result["status"] == "conflict" and result["code"] == "version"
    assert result["version"] == 2 and result["server"]["millimeters"] == "30.00"
    ok = _push(client, s, [_op(world.ids["f1"], action="update", record=record, base_version=2, mm="15")])[0]
    assert ok["status"] == "applied" and ok["version"] == 3


def test_update_of_deleted_record_is_conflict_and_delete_is_idempotent(client, world):
    s = login(client)
    record = uuid.uuid4()
    _push(client, s, [_op(world.ids["f1"], record=record)])
    assert _push(client, s, [_op(world.ids["f1"], action="delete", record=record, base_version=1)])[0]["status"] == "applied"
    again = _push(client, s, [_op(world.ids["f1"], action="delete", record=record, base_version=1)])[0]
    assert again["status"] == "applied" and again["already_deleted"] is True
    upd = _push(client, s, [_op(world.ids["f1"], action="update", record=record, base_version=1)])[0]
    assert upd["status"] == "conflict" and upd["code"] == "deleted"


def test_records_of_other_organizations_are_invisible_and_untouchable(client, world):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    record = uuid.uuid4()
    cursor2 = _watermark(client, s2)
    _push(client, s1, [_op(world.ids["f1"], record=record)])
    items, _ = _pull_all(client, s2, cursor2)
    assert items == []
    hijack = _push(client, s2, [_op(world.ids["f2"], action="update", record=record, base_version=1)])[0]
    assert hijack["status"] == "rejected" and hijack["code"] == "invalid_id"
    cross = _push(client, s2, [_op(world.ids["f1"])])[0]
    assert cross["status"] == "rejected"
    snap = client.get("/api/m1/sync/snapshot", params={"entity": "rainfall", "farm_ids": [world.ids["f1"]]}, headers=auth(s2))
    assert snap.json()["items"] == []


def test_pull_never_skips_a_transaction_that_commits_late(client, world):
    """T1 abre antes e confirma depois de T2: com sequence, a mudança de T1 seria pulada."""
    s = login(client)
    cursor = _watermark(client, s)
    t1 = world.engine.connect()
    tx1 = t1.begin()
    t1.execute(text("INSERT INTO rainfall_records (farm_id, rainfall_date, millimeters) VALUES (:f, '2026-11-01', 1)"),
               {"f": world.ids["f1"]})
    with world.engine.begin() as t2:  # começa depois, confirma antes
        t2.execute(text("INSERT INTO rainfall_records (farm_id, rainfall_date, millimeters) VALUES (:f, '2026-11-02', 2)"),
                   {"f": world.ids["f1"]})
    first, cursor = _pull_all(client, s, cursor)
    assert first == []  # T1 ainda aberta segura o horizonte: nada de T2 é entregue fora de ordem
    tx1.commit()
    t1.close()
    second, cursor = _pull_all(client, s, cursor)
    assert sorted(i["data"]["millimeters"] for i in second) == ["1.00", "2.00"]
    third, _ = _pull_all(client, s, cursor)
    assert third == []


def test_initial_load_then_incremental_with_pagination_and_deletes(client, world):
    s = login(client)
    with world.session() as db:
        for day in range(1, 6):
            db.add(RainfallRecord(farm_id=world.ids["f1"], rainfall_date=date(2026, 10, day), millimeters=day))
        db.commit()
    cursor = _watermark(client, s)
    snap = client.get("/api/m1/sync/snapshot", params={"entity": "rainfall", "limit": 3}, headers=auth(s)).json()
    snap2 = client.get("/api/m1/sync/snapshot", params={"entity": "rainfall", "limit": 3, "after": snap["next_after"]},
                       headers=auth(s)).json()
    assert len(snap["items"]) + len(snap2["items"]) == 5 and snap2["next_after"] is None
    with world.session() as db:
        db.query(RainfallRecord).filter(RainfallRecord.rainfall_date == date(2026, 10, 1)).delete()
        db.query(RainfallRecord).filter(RainfallRecord.rainfall_date == date(2026, 10, 2)).update({"notes": "web"})
        db.commit()
    items, _ = _pull_all(client, s, cursor)
    ops = sorted((i["op"], i.get("data", {}).get("notes")) for i in items)
    assert ops == [("delete", None), ("upsert", "web")]


def test_triggers_capture_bulk_raw_sql_and_fk_cascades_and_block_truncate(client, world):
    s = login(client)
    record = uuid.uuid4()
    with world.session() as db:
        db.add(RainfallRecord(uuid=record, farm_id=world.ids["f1"], plot_id=world.ids["p1"], rainfall_date=date(2026, 9, 1), millimeters=3))
        db.commit()
    cursor = _watermark(client, s)
    with world.engine.begin() as conn:
        conn.execute(text("UPDATE rainfall_records SET source = 'SQL direto' WHERE uuid = :u"), {"u": record})
    with world.session() as db:  # ON DELETE SET NULL do talhão gera UPDATE capturado
        db.query(Plot).filter(Plot.id == world.ids["p1"]).delete()
        db.commit()
    items, cursor = _pull_all(client, s, cursor)
    assert items and items[-1]["data"]["plot_id"] is None and items[-1]["data"]["source"] == "SQL direto"
    with world.session() as db:
        assert db.query(RainfallRecord).filter_by(uuid=record).one().version == 3
    with pytest.raises(Exception, match="TRUNCATE"):
        with world.engine.begin() as conn:
            conn.execute(text("TRUNCATE rainfall_records"))
    with world.engine.begin() as conn:
        with pytest.raises(Exception, match="uuid"):
            with conn.begin_nested():
                conn.execute(text("UPDATE rainfall_records SET uuid = gen_random_uuid()"))


def test_moving_record_to_another_farm_removes_it_from_old_farm(client, world):
    s = login(client)
    record = uuid.uuid4()
    _push(client, s, [_op(world.ids["f1"], record=record)])
    cursor = _watermark(client, s)
    with world.session() as db:
        db.query(RainfallRecord).filter_by(uuid=record).update({"farm_id": world.ids["f1b"]})
        db.commit()
    items, _ = _pull_all(client, s, cursor)
    assert [(i["op"], i["farm_id"]) for i in items] == [("delete", world.ids["f1"]), ("upsert", world.ids["f1b"])]


def test_billing_read_only_holds_operations_without_losing_them(client, world):
    s = login(client)
    world.entitlements[world.ids["org1"]] = Entitlements(organization_id=world.ids["org1"], billing_state="restrito")
    op = _op(world.ids["f1"])
    held = _push(client, s, [op])[0]
    assert held["status"] == "held" and held["code"] == "billing"
    with world.session() as db:
        assert db.query(SyncOperation).count() == 0 and db.query(RainfallRecord).count() == 0
    world.entitlements.pop(world.ids["org1"])
    assert _push(client, s, [op])[0]["status"] == "applied"


def test_permission_removed_after_offline_record_goes_to_quarantine(client, world):
    s = login(client)
    grant_id = None
    with world.session() as db:
        grant_id = db.execute(text("SELECT id FROM mobile_offline_grants ORDER BY issued_at DESC LIMIT 1")).scalar_one()
    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL}  # perdeu o direito de escrever
    op = {**_op(world.ids["f1"]), "grant_id": str(grant_id)}
    q = _push(client, s, [op])[0]
    assert q["status"] == "quarantined"
    late = {**_op(world.ids["f1"]), "grant_id": str(grant_id), "client_created_at": (utc_now() + timedelta(days=60)).isoformat()}
    assert _push(client, s, [late])[0]["status"] == "rejected"
    no_grant = _op(world.ids["f1"])
    assert _push(client, s, [no_grant])[0]["status"] == "rejected"
    with world.session() as db:
        row = db.get(SyncOperation, uuid.UUID(q["op_id"]))
        assert row.status == "quarantined" and row.payload_json
        assert db.query(RainfallRecord).count() == 0


def test_delete_requires_data_delete_permission(client, world):
    s = login(client)
    record = uuid.uuid4()
    _push(client, s, [_op(world.ids["f1"], record=record)])
    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL, perms.WRITE_RAINFALL}
    result = _push(client, s, [_op(world.ids["f1"], action="delete", record=record, base_version=1)])[0]
    assert result["status"] == "rejected"


def test_plan_without_rainfall_module_blocks_read_and_write(client, world):
    s = login(client)
    world.entitlements[world.ids["org1"]] = Entitlements(organization_id=world.ids["org1"], modules=frozenset({perms.PAGE_PRODUCTION}))
    cursor = _watermark(client, s)
    body = client.get("/api/m1/sync/pull", params={"cursor": cursor}, headers=auth(s)).json()
    assert body["entities"] == [] and body["modules"]["rainfall"] == {"read": False, "write": False}
    assert _push(client, s, [_op(world.ids["f1"])])[0]["status"] == "rejected"


def test_prune_forces_reset_for_old_cursors(client, world, monkeypatch):
    s = login(client)
    cursor = _watermark(client, s)
    _push(client, s, [_op(world.ids["f1"])])
    with world.engine.begin() as conn:
        conn.execute(text("UPDATE sync_changes SET changed_at = now() - interval '400 days'"))
    with world.session() as db:
        assert sync.prune_changes(db) == 1
    body = client.get("/api/m1/sync/pull", params={"cursor": cursor}, headers=auth(s)).json()
    assert body["reset"] is True


def test_invalid_cursor_and_unknown_entity(client, world):
    s = login(client)
    assert client.get("/api/m1/sync/pull", params={"cursor": "abc"}, headers=auth(s)).status_code == 400
    result = _push(client, s, [{**_op(world.ids["f1"]), "entity": "pragas"}])[0]
    assert result["status"] == "rejected" and result["code"] == "unsupported"


def test_cursor_ahead_of_server_forces_full_reload(client, world):
    """Banco restaurado em outra instância: o contador de transações volta e o cursor fica "no futuro"."""
    from app.services.mobile import sync

    s = login(client)
    with world.session() as db:
        now = sync.current_watermark(db)
    ahead = client.get("/api/m1/sync/pull", params={"cursor": sync.encode_cursor({"w": now + 1_000_000})}, headers=auth(s)).json()
    assert ahead["reset"] is True and ahead["cursor"] is None
    valid = client.get("/api/m1/sync/pull", params={"cursor": sync.encode_cursor({"w": now})}, headers=auth(s)).json()
    assert not valid.get("reset") and valid["cursor"]
