"""Fazendas, safras e setores enviados ao app (consulta offline)."""

from __future__ import annotations

from datetime import date

from app.core import permissions_catalog as perms
from app.models import CoffeeVariety, CropSeason, Plot, PlotPlanting, User
from tests.mobile.conftest import auth, login


def _seed(world):
    with world.session() as db:
        variety = CoffeeVariety(organization_id=world.ids["org1"], name="Catuaí 144", species="Arabica", maturation_cycle="Media")
        db.add(variety)
        db.flush()
        plot = db.get(Plot, world.ids["p1"])
        plot.group_name = "Gleba Norte"
        db.add(PlotPlanting(plot_id=plot.id, culture="Café", variety_id=variety.id, planting_date=date(2019, 11, 10),
                            plant_count=5200, spacing_row_meters=3.5, spacing_plant_meters=0.6, ended_on=None))
        season = CropSeason(farm_id=world.ids["f1"], variety_id=variety.id, name="Safra 2026/2027", start_date=date(2026, 7, 1),
                            end_date=date(2027, 6, 30), culture="Cafe", cultivated_area=10, status="ativa")
        season.plots.append(plot)
        db.add(season)
        other = CropSeason(farm_id=world.ids["f2"], name="Safra alheia", start_date=date(2026, 7, 1), end_date=date(2027, 6, 30),
                           culture="Cafe", cultivated_area=5, status="ativa")
        db.add(other)
        user = db.get(User, world.ids["u1"])
        user.active_farm_id = world.ids["f1"]
        db.flush()
        user.active_season_id = season.id
        db.commit()
        return season.id, variety.id


def test_reference_has_farms_seasons_plots_and_varieties(client, world):
    season_id, variety_id = _seed(world)
    s = login(client)
    data = client.get("/api/m1/reference", headers=auth(s)).json()
    assert data["detail"] is True
    assert {f["id"] for f in data["farms"]} == {world.ids["f1"], world.ids["f1b"]}
    plot = next(p for p in data["plots"] if p["id"] == world.ids["p1"])
    assert plot["group_name"] == "Gleba Norte" and plot["variety_id"] == variety_id
    assert plot["planting_date"] == "2019-11-10" and plot["plant_count"] == 5200 and plot["spacing_row_meters"] == "3.50"
    [season] = data["seasons"]  # a safra da outra organização não aparece
    assert season["id"] == season_id and season["plot_ids"] == [world.ids["p1"]] and season["status"] == "ativa"
    assert data["varieties"] == [{"id": variety_id, "name": "Catuaí 144", "species": "Arabica", "maturation_cycle": "Media"}]
    assert data["active_farm_id"] == world.ids["f1"] and data["active_season_id"] == season_id


def test_without_productive_unit_permission_only_minimum_is_sent(client, world):
    _seed(world)
    s = login(client)
    world.permissions[world.ids["u1"]] = {perms.PAGE_RAINFALL, perms.WRITE_RAINFALL}
    data = client.get("/api/m1/reference", headers=auth(s)).json()
    assert data["detail"] is False and data["varieties"] == []
    # a safra vai sem detalhes, só com os setores: o app oferece só os setores da safra (BUG-001)
    [season] = data["seasons"]
    assert set(season) == {"id", "farm_id", "name", "start_date", "end_date", "status", "variety_id", "plot_ids"}
    assert season["plot_ids"] == [world.ids["p1"]]
    plot = next(p for p in data["plots"] if p["id"] == world.ids["p1"])
    assert set(plot) == {"id", "farm_id", "name", "area_hectares"}
