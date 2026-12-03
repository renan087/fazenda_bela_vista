"""Baixas e devoluções simultâneas do mesmo insumo (adubação, uso e desfazer) em PostgreSQL real: o saldo fecha sempre."""

from __future__ import annotations

import threading

from app.models import StockOutput
from app.repositories.farm import FarmRepository
from app.services import inputs_hub
from tests.mobile.conftest import login
from tests.mobile.test_mobile_fertilization_pg import TODAY, _available, _op, _push, _setup


def _run(jobs):
    errors = []

    def guard(job):
        try:
            job()
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=guard, args=(job,)) for job in jobs]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors, errors


def test_simultaneous_fertilizations_and_uses_keep_the_balance(client, world):
    _, ureia, _ = _setup(world)
    s = login(client)
    base = {"farm_id": world.ids["f1"], "plot_id": world.ids["p1"]}
    ops = [_op("fertilization", {**base, "application_date": TODAY.isoformat(), "application_method": "fertilizacao_foliar",
                                 "items": [{"input_id": ureia, "name": "Ureia 45%", "unit": "kg", "quantity": "10"}]}) for _ in range(5)]
    ops += [_op("stock_use", {**base, "movement_date": TODAY.isoformat(), "items": [{"input_id": ureia, "unit": "kg", "quantity": "10"}]})
            for _ in range(5)]
    results = []
    _run([lambda op=op: results.extend(_push(client, s, [op])) for op in ops])
    assert {r["status"] for r in results} == {"applied"}, results
    assert _available(world, ureia) == 150.0


def test_undo_on_the_web_while_the_app_uses_stock(client, world):
    _, ureia, _ = _setup(world)
    s = login(client)
    use = lambda: _op("stock_use", {"farm_id": world.ids["f1"], "plot_id": None, "movement_date": TODAY.isoformat(),  # noqa: E731
                                    "items": [{"input_id": ureia, "unit": "kg", "quantity": "10"}]})
    ids = [_push(client, s, [use()])[0]["output_ids"][0] for _ in range(5)]
    assert _available(world, ureia) == 200.0

    def undo(output_id):
        with world.session() as db:
            inputs_hub.undo_movement(FarmRepository(db), db, db.get(StockOutput, output_id), world.ids["f1"])

    _run([lambda i=i: undo(i) for i in ids] + [lambda: _push(client, s, [use()]) for _ in range(5)])
    assert _available(world, ureia) == 200.0
