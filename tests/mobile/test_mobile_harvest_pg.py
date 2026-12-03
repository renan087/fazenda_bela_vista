"""Colheita no app, em PostgreSQL real: apontamento com estimativa de sacas e lote, safra certa, retenção quando o
setor está fora da safra, idempotência, isolamento, permissões e consulta (total, rendimento e carência)."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest

from app.core import permissions_catalog as perms
from app.models import AgriculturalOperation, CropSeason, Plot
from app.models.harvest import HarvestRecord
from tests.mobile.conftest import auth, login
from tests.mobile.test_mobile_fertilization_pg import TODAY, _op, _push


@pytest.fixture
def h(world):
    with world.session() as db:
        inside = db.get(Plot, world.ids["p1"])
        outside = Plot(farm_id=world.ids["f1"], name="Talhão 9", area_hectares=4, plant_count=100)
        season = CropSeason(farm_id=world.ids["f1"], name="Safra 26/27", start_date=TODAY - timedelta(days=60),
                            end_date=TODAY + timedelta(days=60), status="ativa", cultivated_area=10)
        season.plots.append(inside)
        db.add_all([outside, season])
        db.commit()
        return {"out": outside.id, "season": season.id}


def _harvest(world, **extra):
    return _op("harvest", {"farm_id": world.ids["f1"], "plot_id": world.ids["p1"], "date": TODAY.isoformat(), "unit": "litros",
                           "quantity": "4800.00", **extra})


def _ref(client, s):
    return client.get("/api/m1/reference", headers=auth(s)).json()


def test_records_lot_with_estimate_and_is_idempotent(client, world, h):
    s = login(client)
    op = _harvest(world, destination="Terreiro", harvest_type="Manual", responsible="Turma do João")
    first, again = _push(client, s, [op])[0], _push(client, s, [op])[0]
    assert first["status"] == "applied", first
    assert again["status"] in ("applied", "duplicate")
    with world.session() as db:
        lot = db.query(HarvestRecord).one()
        assert str(lot.uuid) == op["record_uuid"]
        assert (float(lot.sacks_produced), lot.sacks_estimated, lot.lot_stage, lot.season_id) == (10.0, True, "secagem", h["season"])
        assert float(lot.productivity_per_hectare) == 1.0 and lot.lot_code.endswith("-L001")
    # outra operação para o mesmo registro não cria um segundo lote
    other = {**op, "op_id": str(uuid.uuid4())}
    assert _push(client, s, [other])[0]["status"] == "rejected"
    ref = _ref(client, s)
    plot = next(p for p in ref["harvest_plots"] if p["plot_id"] == world.ids["p1"])
    assert (plot["sacks"], plot["lots"], plot["estimated"], plot["season"]) == (10.0, 1, True, "Safra 26/27")
    assert ref["harvest_recent"][0]["uuid"] == op["record_uuid"] and ref["harvest_recent"][0]["stage"] == "Secando"


def test_units_and_own_lot_code(client, world, h):
    s = login(client)
    ops = [_harvest(world, unit="sc_60", quantity="12.5", lot_code="TERREIRO-7"),
           _harvest(world, unit="sacos_roca", quantity="90", yield_factor="9", destination="Tulha")]
    assert [r["status"] for r in _push(client, s, ops)] == ["applied", "applied"]
    with world.session() as db:
        a, b = db.query(HarvestRecord).order_by(HarvestRecord.id).all()
        assert (float(a.sacks_produced), a.sacks_estimated, a.lot_stage, a.lot_code) == (12.5, False, "beneficiado", "TERREIRO-7")
        assert (float(b.sacks_produced), b.sacks_estimated, b.lot_stage) == (10.0, True, "tulha")
        assert a.lot_code != b.lot_code


def test_plot_outside_season_is_held_until_included(client, world, h):
    s = login(client)
    op = _harvest(world, plot_id=h["out"])
    held = _push(client, s, [op])[0]
    assert held["status"] == "held" and "safra" in held["message"], held
    with world.session() as db:
        assert db.query(HarvestRecord).count() == 0
        season = db.get(CropSeason, h["season"])
        season.plots.append(db.get(Plot, h["out"]))
        db.commit()
    assert _push(client, s, [op])[0]["status"] == "applied"


def test_active_season_decides_even_when_another_season_would_accept(client, world, h):
    """BUG-005: uma safra sem setores cobria a data e recebia a colheita do setor que estava fora da ativa."""
    with world.session() as db:
        loose = CropSeason(farm_id=world.ids["f1"], name="Safra solta", start_date=TODAY - timedelta(days=30),
                           end_date=TODAY + timedelta(days=30), status="ativa", cultivated_area=1)
        db.add(loose)
        db.commit()
        loose_id = loose.id
    s = login(client)
    # o aparelho manda a safra escolhida: o setor não está nela, então fica retido com o nome da safra
    held = _push(client, s, [_harvest(world, plot_id=h["out"], season_id=h["season"])])[0]
    assert held["status"] == "held" and "Safra 26/27" in held["message"], held
    with world.session() as db:
        assert db.query(HarvestRecord).count() == 0
    # escolhendo a safra que aceita o setor, grava nela
    assert _push(client, s, [_harvest(world, plot_id=h["out"], season_id=loose_id)])[0]["status"] == "applied"
    with world.session() as db:
        assert db.query(HarvestRecord).one().season_id == loose_id


@pytest.mark.parametrize("extra", [
    {"quantity": "0"}, {"quantity": "nan"}, {"quantity": "-3"}, {"quantity": "inf"}, {"quantity": "0.5", "yield_factor": "9999"},
    {"unit": "caixas"}, {"destination": "Lua"}, {"yield_factor": "nan"}, {"date": (TODAY + timedelta(days=3)).isoformat()}, {"date": "x"},
])
def test_invalid_is_rejected(client, world, h, extra):
    result = _push(client, login(client), [_harvest(world, **extra)])[0]
    assert result["status"] == "rejected" and result["message"], result
    with world.session() as db:
        assert db.query(HarvestRecord).count() == 0


def test_other_organization_and_permissions(client, world, h):
    s = login(client)
    assert _push(client, s, [_harvest(world, plot_id=world.ids["p2"])])[0]["status"] == "rejected"
    foreign = _push(client, s, [_harvest(world, farm_id=world.ids["f2"], plot_id=world.ids["p2"])])[0]
    assert foreign["status"] == "rejected"
    world.permissions[world.ids["u1"]] = {perms.PAGE_PRODUCTION}
    assert _push(client, s, [_harvest(world)])[0]["status"] in ("held", "rejected")
    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL}
    ref = _ref(client, s)
    assert ref["harvest_plots"] == ref["harvest_recent"] == ref["harvest_yields"] == []
    with world.session() as db:
        assert db.query(HarvestRecord).count() == 0


def test_reference_has_withdrawal_and_learned_yield(client, world, h):
    with world.session() as db:
        db.add(AgriculturalOperation(plot_id=world.ids["p1"], operation_date=TODAY - timedelta(days=5), operation_type="Pulverização",
                                     status="realizada", withdrawal_days=15, responsible_name="Ana"))
        db.add(HarvestRecord(plot_id=world.ids["p1"], season_id=h["season"], harvest_date=TODAY - timedelta(days=20), lot_code="A",
                             sacks_produced=10, measure_unit="litros", measured_quantity=5000, sacks_estimated=False))
        db.commit()
    ref = _ref(client, login(client))
    plot = next(p for p in ref["harvest_plots"] if p["plot_id"] == world.ids["p1"])
    assert plot["withdrawal_until"] == (TODAY + timedelta(days=10)).isoformat()
    assert next(p for p in ref["harvest_plots"] if p["plot_id"] == h["out"])["season"] is None
    yields = {y["unit"]: y for y in ref["harvest_yields"] if y["farm_id"] == world.ids["f1"]}
    assert (yields["litros"]["factor"], yields["litros"]["learned"], yields["sacos_roca"]["learned"]) == (500.0, True, False)
    assert "price" not in str(ref["harvest_recent"])


def test_lot_code_is_per_organization_and_never_repeats(client, world, h):
    import threading

    with world.session() as db:  # outra organização não interfere na numeração
        db.add(HarvestRecord(plot_id=world.ids["p2"], harvest_date=TODAY, lot_code=f"{TODAY.year}-L090", sacks_produced=1, productivity_per_hectare=1))
        db.commit()
    s = login(client)
    results = []
    threads = [threading.Thread(target=lambda: results.extend(_push(client, s, [_harvest(world)]))) for _ in range(5)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sorted(r["lot_code"] for r in results) == [f"{TODAY.year}-L{n:03d}" for n in range(1, 6)], results
    with world.session() as db:
        db.delete(db.query(HarvestRecord).filter_by(lot_code=f"{TODAY.year}-L002").one())
        db.commit()
    assert _push(client, s, [_harvest(world)])[0]["lot_code"] == f"{TODAY.year}-L006"
