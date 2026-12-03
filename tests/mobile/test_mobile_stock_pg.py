"""Estoque no app, em PostgreSQL real: uso com baixa por lote, falta de saldo retida, contagem com ajuste,
saldo que mudou desde a contagem, idempotência, isolamento e permissões."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select

from app.core import permissions_catalog as perms
from app.models import InputCatalog, PurchasedInput, StockInventoryItem, StockInventorySession, StockOutput
from tests.mobile.conftest import auth, login
from tests.mobile.test_mobile_fertilization_pg import TODAY, _available, _input, _lot, _op, _push


@pytest.fixture
def items(world):
    """Ureia 100 kg (2 lotes), Luva 10 un, Veneno com lote vencido e um item da outra organização."""
    with world.session() as db:
        f1 = world.ids["f1"]
        ureia = _input(db, world.ids["org1"], "Ureia 45%")
        luva = _input(db, world.ids["org1"], "Luva", unit="un")
        luva.item_type = "suprimento"
        veneno = _input(db, world.ids["org1"], "Veneno", unit="L")
        alheio = _input(db, world.ids["org2"], "Alheio")
        _lot(db, ureia, f1, 60)
        _lot(db, ureia, f1, 40)
        _lot(db, luva, f1, 10)
        _lot(db, veneno, f1, 5)
        _lot(db, veneno, f1, 8, expires=TODAY - timedelta(days=1))
        _lot(db, alheio, world.ids["f2"], 50)
        db.commit()
        return {"ureia": ureia.id, "luva": luva.id, "veneno": veneno.id, "alheio": alheio.id}


def _use(world, lines, **extra):
    return _op("stock_use", {"farm_id": world.ids["f1"], "plot_id": world.ids["p1"], "movement_date": TODAY.isoformat(),
                             "notes": "cobertura", "items": lines, **extra})


def _count(world, lines, **extra):
    return _op("stock_count", {"farm_id": world.ids["f1"], "count_date": TODAY.isoformat(), "items": lines, **extra})


def _line(input_id, quantity, unit="kg"):
    return {"input_id": input_id, "unit": unit, "quantity": quantity}


def _counted(input_id, counted, expected, unit="kg"):
    return {"input_id": input_id, "unit": unit, "counted": counted, "expected": expected}


def _outputs(world):
    with world.session() as db:
        return db.execute(select(func.count()).select_from(StockOutput)).scalar()


def test_reference_lists_items_and_recent_uses(client, world, items):
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    rows = {r["name"]: r for r in ref["stock_items"]}
    assert set(rows) == {"Ureia 45%", "Luva", "Veneno"}
    assert rows["Ureia 45%"]["available"] == 100 and rows["Ureia 45%"]["countable"] is True
    assert rows["Luva"]["integer"] is True
    assert rows["Veneno"]["available"] == 5 and rows["Veneno"]["system"] == 13  # o vencido existe no galpão, mas não se usa
    assert _push(client, s, [_use(world, [_line(items["ureia"], "10.00")])])[0]["status"] == "applied"
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    [recent] = ref["stock_recent"]
    assert recent["quantity"] == "10.00" and recent["plot_id"] == world.ids["p1"]


def test_use_consumes_lots_and_is_idempotent(client, world, items):
    s = login(client)
    op = _use(world, [_line(items["ureia"], "70.50"), _line(items["luva"], "2.00", "un")])
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _push(client, s, [op])[0]["status"] == "applied"  # reenvio não baixa de novo
    assert _available(world, items["ureia"]) == 29.5 and _available(world, items["luva"]) == 8
    with world.session() as db:
        use = db.execute(select(StockOutput).where(StockOutput.reference_type == "manual_stock_output",
                                                   StockOutput.input_id == items["ureia"])).scalar_one()
        assert float(use.quantity) == 70.5 and use.plot_id == world.ids["p1"] and use.notes == "cobertura"


def test_large_quantity_is_not_read_as_thousands(client, world, items):
    s = login(client)
    with world.session() as db:
        _lot(db, db.get(InputCatalog, items["ureia"]), world.ids["f1"], 2000)
        db.commit()
    assert _push(client, s, [_use(world, [_line(items["ureia"], "1250.00")])])[0]["status"] == "applied"
    assert _available(world, items["ureia"]) == 850


def test_use_without_stock_is_held_and_nothing_is_saved(client, world, items):
    s = login(client)
    op = _use(world, [_line(items["luva"], "1.00", "un"), _line(items["ureia"], "150.00")])
    after = _use(world, [_line(items["luva"], "1.00", "un")], plot_id=None)
    held, ok = _push(client, s, [op, after])
    assert held["status"] == "held" and "Faltam 50 kg" in held["message"] and "Linha" not in held["message"]
    assert ok["status"] == "applied"  # a falha de uma não derruba a outra
    assert _available(world, items["luva"]) == 9 and _available(world, items["ureia"]) == 100
    with world.session() as db:
        _lot(db, db.get(InputCatalog, items["ureia"]), world.ids["f1"], 60)
        db.commit()
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _available(world, items["ureia"]) == 10 and _available(world, items["luva"]) == 8


def test_count_adjusts_only_differences(client, world, items):
    s = login(client)
    op = _count(world, [_counted(items["ureia"], "92.50", "100.00"), _counted(items["luva"], "12.00", "10.00", "un")])
    first = _push(client, s, [op])[0]
    assert first["status"] == "applied", first
    assert _push(client, s, [op])[0]["status"] == "applied"
    assert _available(world, items["ureia"]) == 92.5 and _available(world, items["luva"]) == 12
    with world.session() as db:
        assert db.execute(select(func.count()).select_from(StockInventorySession)).scalar() == 1
        rows = db.execute(select(StockInventoryItem)).scalars().all()
        assert sorted(float(r.difference_quantity) for r in rows) == [-7.5, 2.0]
    same = _push(client, s, [_count(world, [_counted(items["ureia"], "92.50", "92.50")])])[0]
    assert same["status"] == "applied" and _available(world, items["ureia"]) == 92.5


def test_count_refused_when_balance_changed_since(client, world, items):
    """Alguém usou 10 kg depois que o aparelho viu 100: ajustar para 95 apagaria esse uso."""
    s = login(client)
    _push(client, s, [_use(world, [_line(items["ureia"], "10.00")])])
    before = _outputs(world)
    r = _push(client, s, [_count(world, [_counted(items["luva"], "9.00", "10.00", "un"), _counted(items["ureia"], "95.00", "100.00")])])[0]
    assert r["status"] == "rejected" and r["code"] == "stock_changed"
    assert "era 100 kg, agora 90 kg" in r["message"] and "Luva" not in r["message"]
    assert _available(world, items["ureia"]) == 90 and _available(world, items["luva"]) == 10 and _outputs(world) == before
    with world.session() as db:
        assert db.execute(select(func.count()).select_from(StockInventorySession)).scalar() == 0


def test_count_after_own_pending_use_in_the_same_batch(client, world, items):
    """Sem sinal: usou 10, depois contou 88 vendo 90. Sobe na ordem e fecha certo."""
    s = login(client)
    results = _push(client, s, [_use(world, [_line(items["ureia"], "10.00")]), _count(world, [_counted(items["ureia"], "88.00", "90.00")])])
    assert [r["status"] for r in results] == ["applied", "applied"]
    assert _available(world, items["ureia"]) == 88


def test_count_with_expired_lot(client, world, items):
    s = login(client)
    r = _push(client, s, [_count(world, [_counted(items["veneno"], "2.00", "13.00", "L")])])[0]
    assert r["status"] == "rejected" and r["code"] == "expired_lot"
    assert _available(world, items["veneno"]) == 5
    assert _push(client, s, [_count(world, [_counted(items["veneno"], "10.00", "13.00", "L")])])[0]["status"] == "applied"


def test_invalid_data(client, world, items):
    s = login(client)
    bad = [
        _use(world, []),
        _use(world, [_line(items["ureia"], "0")]),
        _use(world, [_line(items["ureia"], "-5")]),
        _use(world, [_line(items["ureia"], "nan")]),
        _use(world, [_line(items["luva"], "1.50", "un")]),
        _use(world, [_line(items["alheio"], "1")]),
        _use(world, [_line(items["ureia"], "1")], plot_id=world.ids["p2"]),
        _use(world, [_line(items["ureia"], "1")], movement_date=(TODAY + timedelta(days=1)).isoformat()),
        _count(world, []),
        _count(world, [_counted(items["ureia"], "1", None)]),
        _count(world, [_counted(items["ureia"], "nan", "100")]),
        _count(world, [_counted(items["ureia"], "1", "nan")]),
        _count(world, [_counted(items["ureia"], "1", "100"), _counted(items["ureia"], "2", "100")]),
        _count(world, [_counted(items["alheio"], "1", "50")]),
        _count(world, [_counted(items["ureia"], "1", "100", "saco")]),
    ]
    results = _push(client, s, bad)
    assert [r["status"] for r in results] == ["rejected"] * len(bad)
    assert _available(world, items["ureia"]) == 100 and _outputs(world) == 0


def test_isolation_and_permissions(client, world, items):
    other = login(client, email="bia@dois.test", installation_id="aparelho-teste-0002")
    ops = [_use(world, [_line(items["ureia"], "1")]), _count(world, [_counted(items["ureia"], "1", "100")])]
    assert {r["code"] for r in _push(client, other, ops)} == {"forbidden"}
    assert [r["name"] for r in client.get("/api/m1/reference", headers=auth(other)).json()["stock_items"]] == ["Alheio"]

    world.permissions[world.ids["u1"]] = {perms.PAGE_INPUTS}
    s = login(client)
    ops = [_use(world, [_line(items["ureia"], "1")]), _count(world, [_counted(items["ureia"], "1", "100")])]
    assert {r["code"] for r in _push(client, s, ops)} == {"forbidden"}
    assert len(client.get("/api/m1/reference", headers=auth(s)).json()["stock_items"]) == 3

    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL}
    assert client.get("/api/m1/reference", headers=auth(s)).json()["stock_items"] == []
    assert _available(world, items["ureia"]) == 100
    assert uuid.UUID(ops[0]["op_id"])
