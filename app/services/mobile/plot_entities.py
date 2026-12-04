"""Setores no app: criar um setor com o contorno marcado no mapa e redesenhar o contorno de um que já existe.

Grava nos mesmos campos do web (``boundary_geojson``, centro e área calculada do desenho) e reaproveita as regras
dele: nome único na fazenda, área não maior que a da fazenda e desenho dentro do perímetro dela. Irrigação,
espaçamento e análise de solo continuam no web. A imagem de satélite do cartão não é gerada aqui (depende de
serviço externo e demoraria o envio da fila).
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import CoffeeVariety, CropSeason, Farm, Plot
from app.services.forms import build_plot, calculate_geojson_area_hectares, estimate_geojson_centroid
from app.services.mobile.entities import OpRejected, _int
from app.services.mobile.scope import MobileScope
from app.services.plot_wizard import geometry_outside_farm, normalize_color, pick_auto_color
from app.services.plots import BoundaryError, clean_boundary, include_plot_in_season, plot_name_taken

NAME_MAX = 120
MAX_PLANTS = 9_999_999
FIRST_YEAR = 1900


def _farm(db: Session, scope: MobileScope, payload: dict[str, Any]) -> Farm:
    farm_id = _int(payload.get("farm_id"))
    if farm_id is None or farm_id not in scope.farm_ids:
        raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
    return db.get(Farm, farm_id)


def _boundary(farm: Farm, payload: dict[str, Any]) -> dict[str, Any]:
    try:
        geometry = clean_boundary(payload.get("boundary"))
    except BoundaryError as error:
        raise OpRejected("invalid_boundary", str(error), "boundary") from None
    area = calculate_geojson_area_hectares(geometry)
    area = round(float(area), 2) if area else 0
    if area <= 0:
        raise OpRejected("invalid_boundary", "O contorno ficou pequeno demais. Marque os cantos mais afastados.", "boundary")
    total = float(farm.total_area or 0)
    if total > 0 and area > total + 1e-6:
        shown = f"{total:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        raise OpRejected("area_over_farm", f"A área do setor não pode ser maior que a área da fazenda {farm.name} ({shown} ha).", "boundary")
    if farm.boundary_geojson and geometry_outside_farm(geometry, farm.boundary_geojson):
        raise OpRejected("outside_farm", f"O desenho do setor passa do perímetro da fazenda {farm.name}. "
                                         "Ajuste os pontos para ficarem dentro da divisa.", "boundary")
    lat, lng = estimate_geojson_centroid(geometry)
    return {"boundary_geojson": geometry, "area_hectares": area, "centroid_lat": lat, "centroid_lng": lng}


class PlotHandler:
    """``create`` cria o setor; ``update`` troca só o contorno (e a área que sai dele)."""

    entity = "plot"
    module = "productive_unit"
    model = Plot
    pullable = False  # os setores chegam pela referência
    push_actions = ("create", "update")
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm = _farm(db, scope, payload)
        kind = payload.get("kind")
        if kind == "redraw":
            return {"farm_id": farm.id, "farm": farm, "kind": kind, **_boundary(farm, payload)}
        if kind != "create":
            raise OpRejected("invalid", "Operação de setor desconhecida. Atualize o app e tente de novo.", "kind")
        name = " ".join(str(payload.get("name") or "").split())[:NAME_MAX]
        if not name:
            raise OpRejected("invalid", "Dê um nome ao setor.", "name")
        plants = payload.get("plant_count")
        plants = 0 if plants in (None, "") else _int(plants)
        if plants is None or not 0 <= plants <= MAX_PLANTS:
            raise OpRejected("invalid", "Confira o número de plantas.", "plant_count")
        year = payload.get("planting_year")
        planting_date = None
        if year not in (None, ""):
            year = _int(year)
            if year is None or not FIRST_YEAR <= year <= today_in_app_timezone().year:
                raise OpRejected("invalid", "Confira o ano de plantio.", "planting_year")
            planting_date = date(year, 1, 1)
        variety_id = _int(payload.get("variety_id")) if payload.get("variety_id") not in (None, "") else None
        if variety_id is not None:
            variety = db.get(CoffeeVariety, variety_id)
            if not variety or variety.organization_id != scope.organization_id:
                raise OpRejected("invalid", "Variedade não encontrada. Atualize o app e escolha de novo.", "variety_id")
        return {"farm_id": farm.id, "farm": farm, "kind": kind, "name": name, "plant_count": plants,
                "planting_date": planting_date, "variety_id": variety_id, "map_color": normalize_color(payload.get("map_color")),
                "season_id": _int(payload.get("season_id")) if payload.get("season_id") not in (None, "") else None,
                **_boundary(farm, payload)}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        farm: Farm = values["farm"]
        geometry = values["boundary_geojson"]
        plot = db.execute(select(Plot).where(Plot.uuid == record_uuid).with_for_update()).scalar_one_or_none()
        shape = {key: values[key] for key in ("boundary_geojson", "area_hectares", "centroid_lat", "centroid_lng")}

        if values["kind"] == "redraw":
            if plot is None or plot.farm_id != farm.id:
                raise OpRejected("invalid_id", "Setor não encontrado nesta fazenda. Atualize o app e tente de novo.")
            for key, value in shape.items():
                setattr(plot, key, value)
            db.flush()
            return {"plot_id": plot.id, "area_hectares": float(plot.area_hectares)}

        if plot is not None:
            # Mesmo setor reenviado por outra operação (ex.: o app refez a fila): não cria outro.
            same = plot.farm_id == farm.id and plot.name.strip().lower() == values["name"].lower()
            if same and json.loads(plot.boundary_geojson or "null") == json.loads(geometry):
                return {"plot_id": plot.id, "area_hectares": float(plot.area_hectares), "duplicate": True}
            raise OpRejected("already_done", "Este setor já foi criado.")
        if plot_name_taken(db, farm.id, values["name"]):
            raise OpRejected("name_taken", f"Já existe um setor chamado {values['name']} nesta fazenda. Use outro nome.", "name")

        plot = build_plot({
            "name": values["name"], "location": farm.location, "farm_id": farm.id, "plant_count": values["plant_count"],
            "planting_date": values["planting_date"].isoformat() if values["planting_date"] else None,
            "variety_id": values["variety_id"], "irrigation_type": "none", **shape,
        })
        plot.uuid = record_uuid
        others = db.query(Plot).filter(Plot.farm_id == farm.id).all()
        plot.map_color = values["map_color"] or pick_auto_color(others, geometry)
        db.add(plot)
        db.flush()
        season = db.get(CropSeason, values["season_id"]) if values["season_id"] else None
        joined = bool(season and include_plot_in_season(db, season, plot))
        return {"plot_id": plot.id, "area_hectares": float(plot.area_hectares), "season_id": season.id if joined else None}
