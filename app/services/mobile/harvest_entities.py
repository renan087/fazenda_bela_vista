"""Colheita no app: apontamento do dia por setor (a consulta vai na referência).

Só cria: cada apontamento é um lote, como no web. Corrigir, excluir, beneficiar, classificar e vender ficam no
web. A safra é a que cobre a data e inclui o setor; sem ela, o registro fica **retido** no aparelho até alguém
incluir o setor na safra pelo web. Não vão valores de venda nem preços.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.core.timezone import today_in_app_timezone
from app.models import AgriculturalOperation, CropSeason, Plot
from app.models.harvest import HarvestRecord
from app.repositories.farm import FarmRepository
from app.services.forms import create_harvest
from app.services.harvest_lots import (COFFEE_STAGES, DESTINATIONS, HARVEST_TYPES, MEASURE_UNITS, farm_yield_average,
                                       lot_measure, stage_of)
from app.services.harvest_scope import harvest_matches_season
from app.services.mobile.entities import OpHeld, OpRejected, _int
from app.services.mobile.fertilization_entities import _day, _text
from app.services.mobile.scope import MobileScope
from app.services.mobile.stock_entities import _farm
from app.services.operations_pests_views import active_withdrawals_by_plot

NOTES_MAX = 1000
MAX_QUANTITY = 9_999_999
MAX_SACKS = 999_999
RECENT_DAYS = 60
MAX_RECENT = 200
WITHDRAWAL_DAYS = 400


def _decimal(value, label: str, top: float) -> float:
    try:
        number = round(float(str(value).replace(",", ".")), 2)
    except (TypeError, ValueError):
        raise OpRejected("invalid", f"{label} inválida.", "quantity") from None
    if not 0 < number <= top:  # "nan" também cai aqui
        raise OpRejected("invalid", f"Confira: {label.lower()}.", "quantity")
    return number


def _choice(value, options: list[tuple[str, str]], field: str) -> str | None:
    text = _text(value, 60)
    if text is not None and text not in {v for v, _ in options}:
        raise OpRejected("invalid", "Opção inválida. Atualize o app e tente de novo.", field)
    return text


def _accepts(season: CropSeason, plot: Plot) -> bool:
    """Mesma regra do web: o setor está na safra, ou a safra não lista setores e a variedade combina."""
    if season.plots:
        return any(p.id == plot.id for p in season.plots)
    return season.variety_id is None or season.variety_id == plot.variety_id


def _season_for(seasons: list[CropSeason], plot: Plot, day, active_id: int | None) -> CropSeason | None:
    """Safra que recebe a colheita. Se a safra ativa (do aparelho ou do usuário) é desta fazenda e cobre a
    data, só ela vale: setor fora dela fica retido, nunca cai em outra safra que por acaso o aceite."""
    covering = [s for s in seasons if s.farm_id == plot.farm_id and s.start_date <= day <= s.end_date]
    active = next((s for s in covering if s.id == active_id), None)
    if active is not None:
        return active if _accepts(active, plot) else None
    found = [s for s in covering if _accepts(s, plot)]
    # A safra ativa do usuário vence; depois, a que lista o setor; depois, a mais recente.
    found.sort(key=lambda s: (s.id == active_id, bool(s.plots), s.start_date, s.id), reverse=True)
    return found[0] if found else None


def _seasons(db: Session, farm_ids: list[int], day) -> list[CropSeason]:
    return (db.query(CropSeason).options(selectinload(CropSeason.plots))
            .filter(CropSeason.farm_id.in_(farm_ids), CropSeason.start_date <= day, CropSeason.end_date >= day).all())


class HarvestHandler:
    entity = "harvest"
    module = "production"
    pullable = False
    push_actions = ("create",)
    custom = True

    def media_farm(self, db: Session, record_uuid) -> int | None:
        return db.execute(select(Plot.farm_id).join(HarvestRecord, HarvestRecord.plot_id == Plot.id)
                          .where(HarvestRecord.uuid == record_uuid)).scalar_one_or_none()

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        plot = db.get(Plot, _int(payload.get("plot_id")) or 0)
        if not plot or plot.farm_id != farm_id:
            raise OpRejected("invalid", "Setor não encontrado nesta fazenda.", "plot_id")
        day = _day(payload.get("date"), "date")
        unit = payload.get("unit")
        if unit not in MEASURE_UNITS:
            raise OpRejected("invalid", "Escolha a medida da colheita.", "unit")
        quantity = _decimal(payload.get("quantity"), "Quantidade colhida", MAX_QUANTITY)
        factor = None
        if unit != "sc_60" and payload.get("yield_factor") not in (None, ""):
            factor = _decimal(payload.get("yield_factor"), "Rendimento por saca", MAX_QUANTITY)
        destination = _choice(payload.get("destination"), DESTINATIONS, "destination")
        try:
            sacks, extra = lot_measure(unit, quantity, factor, destination)
        except ValueError as error:
            raise OpRejected("invalid", str(error), "quantity") from None
        if sacks > MAX_SACKS:
            raise OpRejected("invalid", "Confira: quantidade colhida.", "quantity")
        return {"farm_id": farm_id, "plot": plot, "day": day, "season_id": _int(payload.get("season_id")), "form": {
            "plot_id": plot.id, "harvest_date": day.isoformat(), "sacks_produced": sacks, **extra,
            "lot_code": _text(payload.get("lot_code"), 40),
            "harvest_type": _choice(payload.get("harvest_type"), HARVEST_TYPES, "harvest_type"),
            "coffee_stage": _choice(payload.get("coffee_stage"), COFFEE_STAGES, "coffee_stage"),
            "initial_destination": destination,
            "responsible_name": _text(payload.get("responsible"), 160),
            "notes": _text(payload.get("notes"), NOTES_MAX),
        }}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        plot, day = values["plot"], values["day"]
        if db.query(HarvestRecord.id).filter(HarvestRecord.uuid == record_uuid).first():
            raise OpRejected("already_done", "Esta colheita já foi registrada.")
        seasons = _seasons(db, [plot.farm_id], day)
        # Safra escolhida no aparelho (app 0.2.1+); apps antigos não mandam e vale a ativa do usuário no web.
        wanted = values.get("season_id") or user.active_season_id
        season = _season_for(seasons, plot, day, wanted)
        if not season:
            active = next((s for s in seasons if s.id == wanted), None)
            where = f"na safra {active.name}" if active else f"em nenhuma safra em {day:%d/%m/%Y}"
            raise OpHeld("season", f"{plot.name} não está {where}. O registro fica guardado: inclua o "
                                   "setor na safra (SiSFarm Web) e toque em Tentar agora.")
        harvest = create_harvest(FarmRepository(db), {**values["form"], "season_id": season.id, "uuid": record_uuid},
                                 float(plot.area_hectares or 0), commit=False)
        return {"harvest_id": harvest.id, "lot_code": harvest.lot_code}


def harvest_payload(db: Session, user, scope: MobileScope, farm_ids: list[int]) -> dict[str, Any]:
    """Safra de hoje por setor (total colhido e carência), rendimentos para estimar sacas e os últimos lotes."""
    if not scope.can_read("production") or not farm_ids:
        return {"harvest_plots": [], "harvest_yields": [], "harvest_recent": []}
    today = today_in_app_timezone()
    plots = db.query(Plot).filter(Plot.farm_id.in_(farm_ids)).order_by(Plot.name).all()
    by_id = {p.id: p for p in plots}
    if not by_id:
        return {"harvest_plots": [], "harvest_yields": [], "harvest_recent": []}
    seasons = _seasons(db, farm_ids, today)
    first_day = min([s.start_date for s in seasons] + [today - timedelta(days=RECENT_DAYS)])
    harvests = (db.query(HarvestRecord)
                .filter(HarvestRecord.plot_id.in_(list(by_id)),
                        (HarvestRecord.harvest_date >= first_day) | HarvestRecord.season_id.in_([s.id for s in seasons]))
                .order_by(HarvestRecord.harvest_date.desc(), HarvestRecord.id.desc()).all())
    operations = (db.query(AgriculturalOperation)
                  .filter(AgriculturalOperation.plot_id.in_(list(by_id)), AgriculturalOperation.withdrawal_days > 0,
                          AgriculturalOperation.operation_date >= today - timedelta(days=WITHDRAWAL_DAYS)).all())
    withdrawals = active_withdrawals_by_plot(operations, today)

    rows = []
    for plot in plots:
        season = _season_for(seasons, plot, today, user.active_season_id)
        own = [h for h in harvests if h.plot_id == plot.id and season and harvest_matches_season(h, season)]
        held = withdrawals.get(plot.id)
        rows.append({
            "plot_id": plot.id, "farm_id": plot.farm_id, "name": plot.name,
            "season": season.name if season else None,
            "sacks": round(sum(float(h.sacks_produced or 0) for h in own), 2),
            "estimated": any(h.sacks_estimated for h in own), "lots": len(own),
            "withdrawal_until": held["safe_date"].isoformat() if held else None,
        })
    yields = []
    for farm_id in farm_ids:
        ids = [p.id for p in plots if p.farm_id == farm_id]
        for unit in ("litros", "sacos_roca"):
            learned = farm_yield_average(db, ids, unit)
            yields.append({"farm_id": farm_id, "unit": unit, "factor": learned or MEASURE_UNITS[unit][2], "learned": learned is not None})
    recent = [h for h in harvests if h.harvest_date >= today - timedelta(days=RECENT_DAYS)][:MAX_RECENT]
    return {
        "harvest_plots": rows,
        "harvest_yields": yields,
        "harvest_recent": [{
            "uuid": str(h.uuid), "farm_id": by_id[h.plot_id].farm_id, "plot_id": h.plot_id, "plot": by_id[h.plot_id].name,
            "date": h.harvest_date.isoformat(), "lot_code": h.lot_code, "sacks": float(h.sacks_produced or 0),
            "estimated": bool(h.sacks_estimated), "unit": h.measure_unit,
            "quantity": float(h.measured_quantity) if h.measured_quantity is not None else None,
            "stage": stage_of(h)[1], "harvest_type": h.harvest_type, "coffee_stage": h.coffee_stage,
            "destination": h.initial_destination, "responsible": h.responsible_name, "notes": h.notes,
        } for h in recent],
    }
