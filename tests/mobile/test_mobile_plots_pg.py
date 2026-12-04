"""Setores criados e redesenhados pelo app, em PostgreSQL real: contorno no formato do web, área calculada do
desenho, nome único, permissão de unidade produtiva, reenvio (idempotência), safra e referência."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta

import pytest

from app.core import permissions_catalog as perms
from app.models import CropSeason, Farm, Plot
from app.services.plots import BoundaryError, clean_boundary, ring_self_intersects
from tests.mobile.conftest import auth, login
from tests.mobile.test_mobile_fertilization_pg import TODAY, _op, _push

# Quadrado de ~200 m de lado perto de Patrocínio (MG): cerca de 4 ha.
SQUARE = [[-46.9900, -18.9400], [-46.9881, -18.9400], [-46.9881, -18.9382], [-46.9900, -18.9382]]
OTHER = [[-46.9800, -18.9300], [-46.9790, -18.9300], [-46.9790, -18.9291], [-46.9800, -18.9291]]
BOWTIE = [SQUARE[0], SQUARE[2], SQUARE[1], SQUARE[3]]


def _poly(ring):
    return {"type": "Polygon", "coordinates": [[*ring, ring[0]]]}


def _create(world, **extra):
    return _op("plot", {"kind": "create", "farm_id": world.ids["f1"], "name": "Setor 6 · Baixada", "boundary": _poly(SQUARE), **extra})


def _redraw(plot_uuid, world, ring):
    op = _op("plot", {"kind": "redraw", "farm_id": world.ids["f1"], "boundary": _poly(ring)})
    return {**op, "action": "update", "record_uuid": str(plot_uuid)}


def test_creates_plot_with_boundary_in_web_format(client, world):
    s = login(client)
    op = _create(world, plant_count=14800, planting_year=2019, map_color="#F1B73C")
    result = _push(client, s, [op])[0]
    assert result["status"] == "applied", result
    with world.session() as db:
        plot = db.query(Plot).filter(Plot.name == "Setor 6 · Baixada").one()
        geometry = json.loads(plot.boundary_geojson)
        assert geometry["type"] == "Polygon" and geometry["coordinates"][0][0] == geometry["coordinates"][0][-1]
        assert len(geometry["coordinates"][0]) == 5 and geometry["coordinates"][0][0] == SQUARE[0]
        assert str(plot.uuid) == op["record_uuid"] and result["plot_id"] == plot.id
        assert 3.8 < float(plot.area_hectares) < 4.2 and result["area_hectares"] == float(plot.area_hectares)
        assert abs(float(plot.centroid_lat) + 18.939) < 0.01 and abs(float(plot.centroid_lng) + 46.989) < 0.01
        assert (plot.plant_count, plot.planting_date.year, plot.map_color, plot.irrigation_type) == (14800, 2019, "#f1b73c", "none")
        assert plot.active_planting is not None and plot.active_planting.plant_count == 14800
    row = next(p for p in client.get("/api/m1/reference", headers=auth(s)).json()["plots"] if p["name"] == "Setor 6 · Baixada")
    assert row["uuid"] == op["record_uuid"] and json.loads(row["boundary_geojson"])["type"] == "Polygon"


def test_only_boundary_and_name_are_required(client, world):
    s = login(client)
    assert _push(client, s, [_create(world)])[0]["status"] == "applied"
    with world.session() as db:
        plot = db.query(Plot).filter(Plot.name == "Setor 6 · Baixada").one()
        assert (plot.plant_count, plot.planting_date, plot.variety_id) == (0, None, None) and plot.map_color


def test_resend_is_idempotent(client, world):
    s = login(client)
    op = _create(world)
    first, again = _push(client, s, [op])[0], _push(client, s, [op])[0]
    assert first["status"] == "applied" and again["status"] == "applied" and again["plot_id"] == first["plot_id"]
    # o app refez a fila: outra operação para o mesmo setor não cria um segundo
    other = _push(client, s, [{**op, "op_id": str(uuid.uuid4())}])[0]
    assert other["status"] == "applied" and other["duplicate"] is True and other["plot_id"] == first["plot_id"]
    with world.session() as db:
        assert db.query(Plot).filter(Plot.name == "Setor 6 · Baixada").count() == 1


def test_repeated_name_is_refused_with_clear_message(client, world):
    s = login(client)
    taken = _push(client, s, [_create(world, name="  talhão 1 ")])[0]
    assert (taken["status"], taken["code"], taken["field"]) == ("rejected", "name_taken", "name")
    assert "Já existe um setor chamado" in taken["message"]
    # o mesmo nome em outra fazenda da conta é permitido
    assert _push(client, s, [_create(world, name="Talhão 1", farm_id=world.ids["f1b"])])[0]["status"] == "applied"


def test_without_permission_is_refused(client, world):
    world.permissions[world.ids["u1"]] = {perms.PAGE_PRODUCTIVE_UNIT, perms.PAGE_RAINFALL, perms.WRITE_RAINFALL}
    s = login(client)
    refused = _push(client, s, [_create(world)])[0]
    assert (refused["status"], refused["code"]) == ("rejected", "forbidden")
    with world.session() as db:
        target = db.get(Plot, world.ids["p1"])
        plot_uuid = target.uuid
    assert _push(client, s, [_redraw(plot_uuid, world, SQUARE)])[0]["status"] == "rejected"
    with world.session() as db:
        assert db.query(Plot).filter(Plot.name == "Setor 6 · Baixada").count() == 0
        assert db.get(Plot, world.ids["p1"]).boundary_geojson is None


def test_other_organization_farm_is_refused(client, world):
    s = login(client)
    assert _push(client, s, [_create(world, farm_id=world.ids["f2"])])[0]["status"] == "rejected"
    with world.session() as db:
        foreign = db.get(Plot, world.ids["p2"]).uuid
    assert _push(client, s, [_redraw(foreign, world, SQUARE)])[0]["status"] == "rejected"
    with world.session() as db:
        assert db.get(Plot, world.ids["p2"]).boundary_geojson is None


def test_redraw_changes_only_boundary_and_area(client, world):
    s = login(client)
    with world.session() as db:
        plot = db.get(Plot, world.ids["p1"])
        plot_uuid, before = plot.uuid, (plot.name, plot.plant_count)
    op = _redraw(plot_uuid, world, OTHER)
    first, again = _push(client, s, [op])[0], _push(client, s, [op])[0]
    assert first["status"] == "applied" and again["status"] == "applied", first
    with world.session() as db:
        plot = db.get(Plot, world.ids["p1"])
        assert (plot.name, plot.plant_count) == before
        assert json.loads(plot.boundary_geojson)["coordinates"][0][0] == OTHER[0]
        assert 0.8 < float(plot.area_hectares) < 1.2 and abs(float(plot.centroid_lat) + 18.9296) < 0.01
    missing = _push(client, s, [_redraw(uuid.uuid4(), world, OTHER)])[0]
    assert (missing["status"], missing["code"]) == ("rejected", "invalid_id")


@pytest.mark.parametrize("boundary, code", [
    (_poly(BOWTIE), "invalid_boundary"),
    ({"type": "Polygon", "coordinates": [[SQUARE[0], SQUARE[1], SQUARE[0]]]}, "invalid_boundary"),
    ({"type": "Point", "coordinates": SQUARE[0]}, "invalid_boundary"),
    (_poly([[-46.99, -18.94], [-46.90, -18.94], [-46.90, -18.85], [-46.99, -18.85]]), "area_over_farm"),
])
def test_bad_boundary_is_refused(client, world, boundary, code):
    s = login(client)
    refused = _push(client, s, [_create(world, boundary=boundary)])[0]
    assert (refused["status"], refused["code"], refused["field"]) == ("rejected", code, "boundary"), refused


def test_boundary_outside_farm_perimeter_is_refused(client, world):
    with world.session() as db:
        db.get(Farm, world.ids["f1"]).boundary_geojson = json.dumps(_poly(SQUARE))
        db.commit()
    s = login(client)
    assert _push(client, s, [_create(world, boundary=_poly(OTHER))])[0]["code"] == "outside_farm"
    inner = [[-46.9895, -18.9395], [-46.9885, -18.9395], [-46.9885, -18.9387], [-46.9895, -18.9387]]
    assert _push(client, s, [_create(world, boundary=_poly(inner))])[0]["status"] == "applied"


def test_new_plot_joins_the_season_in_use(client, world):
    with world.session() as db:
        season = CropSeason(farm_id=world.ids["f1"], name="Safra 26/27", start_date=TODAY - timedelta(days=60),
                            end_date=TODAY + timedelta(days=60), status="ativa", cultivated_area=10)
        season.plots.append(db.get(Plot, world.ids["p1"]))
        closed = CropSeason(farm_id=world.ids["f1"], name="Safra 25/26", start_date=TODAY - timedelta(days=400),
                            end_date=TODAY - timedelta(days=61), status="encerrada", cultivated_area=10)
        db.add_all([season, closed])
        db.commit()
        season_id, closed_id = season.id, closed.id
    s = login(client)
    joined = _push(client, s, [_create(world, season_id=season_id)])[0]
    alone = _push(client, s, [_create(world, name="Setor 7", boundary=_poly(OTHER), season_id=closed_id)])[0]
    assert joined["season_id"] == season_id and alone["status"] == "applied" and alone["season_id"] is None
    with world.session() as db:
        season = db.get(CropSeason, season_id)
        assert {p.name for p in season.plots} == {"Talhão 1", "Setor 6 · Baixada"}
        assert 13.8 < float(season.cultivated_area) < 14.2
        assert len(db.get(CropSeason, closed_id).plots) == 0


def test_clean_boundary_rules():
    text = clean_boundary(_poly(SQUARE + [SQUARE[-1]]))  # ponto repetido some
    assert len(json.loads(text)["coordinates"][0]) == 5
    assert ring_self_intersects([tuple(p) for p in BOWTIE]) and not ring_self_intersects([tuple(p) for p in SQUARE])
    for bad in (None, "x", {"type": "Polygon", "coordinates": [[*SQUARE, SQUARE[0]], [*OTHER, OTHER[0]]]},
                _poly([[200, 0], [201, 0], [201, 1]])):
        with pytest.raises(BoundaryError):
            clean_boundary(bad)
