"""Dados de referência do app: fazendas, safras, setores (talhões) e variedades.

Vão inteiros a cada sincronização (são poucos e mudam pouco) e ficam no aparelho para consulta
offline. Quem não tem acesso a "Fazendas, safras e setores" recebe só o mínimo para registrar
(nome da fazenda e dos setores), como no web.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.core.timezone import today_in_app_timezone
from app.models import CoffeeVariety, CropSeason, FertilizationSchedule, Farm, Plot, User
from app.models.crop_season import crop_season_plots
from app.services.mobile.fertilization_reference import fertilization_payload
from app.services.mobile.harvest_entities import harvest_payload
from app.services.mobile.machine_entities import machines_payload
from app.services.mobile.scope import MobileScope
from app.services.mobile.spray_entities import spray_payload
from app.services.mobile.stock_entities import stock_payload


def _num(value) -> str | None:
    return None if value is None else str(value)


def _day(value: date | None) -> str | None:
    return value.isoformat() if value else None


# Agenda de fertirrigação que o app mostra na irrigação: todas as atrasadas e a próxima semana.
SCHEDULE_NEXT_DAYS = 7
IRRIGATION_FIELDS = ("irrigation_line_count", "irrigation_line_length_meters", "drip_spacing_meters",
                     "drip_liters_per_hour", "sprinkler_count", "sprinkler_liters_per_hour")


def _fertigation_schedule(db: Session, plot_ids: list[int]) -> list[dict[str, Any]]:
    if not plot_ids:
        return []
    today = today_in_app_timezone()
    rows = (db.query(FertilizationSchedule).options(selectinload(FertilizationSchedule.items))
            .filter(FertilizationSchedule.plot_id.in_(plot_ids), FertilizationSchedule.status == "scheduled",
                    FertilizationSchedule.application_method == "fertirrigacao",
                    FertilizationSchedule.scheduled_date <= today + timedelta(days=SCHEDULE_NEXT_DAYS))
            .order_by(FertilizationSchedule.scheduled_date, FertilizationSchedule.id).limit(200).all())
    return [{
        "id": r.id, "plot_id": r.plot_id, "date": _day(r.scheduled_date), "duration_minutes": r.duration_minutes,
        "recipe_name": r.recipe_name, "responsible_name": r.responsible_name, "notes": r.notes,
        "items": [{"name": i.name, "quantity": _num(i.quantity), "unit": i.unit} for i in r.items],
    } for r in rows]


def _current_planting(plot: Plot):
    for planting in plot.plantings or []:
        if planting.ended_on is None:
            return planting
    return None


def build_reference(db: Session, user: User, scope: MobileScope) -> dict[str, Any]:
    farm_ids = sorted(scope.farm_ids)
    full = scope.can_read("productive_unit")
    if not farm_ids:
        return {"farms": [], "plots": [], "seasons": [], "varieties": [], "detail": full, "fertigation_schedule": [],
                "spray_schedule": [], "spray_recent": [], "spray_withholding": [], "spray_withdrawal_hints": [],
                "active_farm_id": None, "active_season_id": None}

    farms = db.query(Farm).filter(Farm.id.in_(farm_ids)).order_by(Farm.name).all()
    plots = (db.query(Plot).options(selectinload(Plot.plantings), selectinload(Plot.variety))
             .filter(Plot.farm_id.in_(farm_ids)).order_by(Plot.name).all())

    farm_rows = []
    for f in farms:
        row: dict[str, Any] = {"id": f.id, "name": f.name, "location": f.location, "total_area": _num(f.total_area),
                               "operations_paused": bool(f.operations_paused)}
        if full:
            row.update({"car_status": f.car_status, "notes": f.notes, "boundary_geojson": f.boundary_geojson})
        farm_rows.append(row)

    plot_rows = []
    for p in plots:
        row = {"id": p.id, "farm_id": p.farm_id, "name": p.name, "area_hectares": _num(p.area_hectares)}
        if full:
            planting = _current_planting(p)
            row.update({
                "uuid": str(p.uuid),
                "group_name": p.group_name,
                "variety_id": (planting.variety_id if planting and planting.variety_id else p.variety_id),
                "planting_date": _day(planting.planting_date if planting and planting.planting_date else p.planting_date),
                "plant_count": (planting.plant_count if planting and planting.plant_count else p.plant_count),
                "spacing_row_meters": _num(planting.spacing_row_meters if planting and planting.spacing_row_meters else p.spacing_row_meters),
                "spacing_plant_meters": _num(planting.spacing_plant_meters if planting and planting.spacing_plant_meters else p.spacing_plant_meters),
                "estimated_yield_sacks": _num(planting.estimated_yield_sacks if planting and planting.estimated_yield_sacks else p.estimated_yield_sacks),
                "culture": planting.culture if planting else "Café",
                "irrigation_type": p.irrigation_type,
                "soil_texture": p.soil_texture,
                "map_color": p.map_color,
                "centroid_lat": _num(p.centroid_lat),
                "centroid_lng": _num(p.centroid_lng),
                "field_reference": p.field_reference,
                "boundary_geojson": p.boundary_geojson,
                "notes": p.notes,
            })
        if scope.can_read("irrigation"):
            row["irrigation_type"] = p.irrigation_type
            row.update({field: _num(getattr(p, field)) for field in IRRIGATION_FIELDS})
        plot_rows.append(row)

    season_rows: list[dict[str, Any]] = []
    variety_rows: list[dict[str, Any]] = []
    # Safras e seus setores vão para todos: cada módulo do app só oferece os setores da safra escolhida
    # (mesma regra do web). Os detalhes da safra só para quem vê a unidade produtiva.
    seasons = db.query(CropSeason).filter(CropSeason.farm_id.in_(farm_ids)).order_by(CropSeason.start_date.desc()).all()
    links: dict[int, list[int]] = {}
    if seasons:
        for season_id, plot_id in db.execute(
            select(crop_season_plots.c.season_id, crop_season_plots.c.plot_id)
            .where(crop_season_plots.c.season_id.in_([s.id for s in seasons]))
        ):
            links.setdefault(season_id, []).append(plot_id)
    for s in seasons:
        row = {"id": s.id, "farm_id": s.farm_id, "name": s.name, "start_date": _day(s.start_date), "end_date": _day(s.end_date),
               "status": s.status, "variety_id": s.variety_id, "plot_ids": sorted(links.get(s.id, []))}
        if full:
            row.update({"culture": s.culture, "cultivated_area": _num(s.cultivated_area), "area_unit": s.area_unit, "notes": s.notes})
        season_rows.append(row)
    if full:
        variety_ids = {p["variety_id"] for p in plot_rows if p.get("variety_id")} | {s["variety_id"] for s in season_rows if s["variety_id"]}
        if variety_ids:
            variety_rows = [{"id": v.id, "name": v.name, "species": v.species, "maturation_cycle": v.maturation_cycle}
                            for v in db.query(CoffeeVariety).filter(CoffeeVariety.id.in_(variety_ids)).order_by(CoffeeVariety.name)]

    pests: dict[str, Any] = {}
    if scope.can_read("pests"):
        from app.services.mobile.pest_entities import catalog_payload

        pests = catalog_payload()
    active_season = user.active_season_id if any(s["id"] == user.active_season_id for s in season_rows) else None
    return {
        "farms": farm_rows,
        "plots": plot_rows,
        "seasons": season_rows,
        "varieties": variety_rows,
        "detail": full,
        **pests,
        "fertigation_schedule": (_fertigation_schedule(db, [p["id"] for p in plot_rows])
                                 if scope.can_read("agenda") and scope.can_read("irrigation") else []),
        **fertilization_payload(db, scope, farm_ids, [p["id"] for p in plot_rows]),
        **stock_payload(db, scope, farm_ids),
        **machines_payload(db, scope, farm_ids),
        **harvest_payload(db, user, scope, farm_ids),
        **spray_payload(db, scope, [p["id"] for p in plot_rows]),
        "active_farm_id": user.active_farm_id if user.active_farm_id in scope.farm_ids else None,
        "active_season_id": active_season,
    }
