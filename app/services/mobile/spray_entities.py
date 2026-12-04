"""Pulverização no app (módulo Pragas): consultar o programado, confirmar o que foi aplicado e
registrar uma aplicação sem agenda. Tudo passa pela regra única de ``app/services/agricultural_operations.py``
(a mesma do web): rateio pela área, baixa do estoque, horímetro, foco "em tratamento" e carência.

- ``spray_execution``: confirma uma pulverização planejada no web (pode trocar data e quantidades).
- ``spray``: aplicação decidida no campo, em um ou mais setores (praga/doença ou mato).

Estoque insuficiente na hora de sincronizar deixa o registro **retido** no aparelho, como na adubação.
"""

from __future__ import annotations

import uuid as uuid_lib
from datetime import timedelta
from typing import Any

from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import AgriculturalOperation, InputCatalog, PestIncident, Plot, StockOutput
from app.repositories.farm import FarmRepository
from app.services.agricultural_operations import (
    conclude_operation,
    create_operations,
    is_spray_operation,
    is_weed_control,
    release_date,
)
from app.services.mobile.entities import OpRejected, _int
from app.services.mobile.fertilization_entities import NOTES_MAX, _day, _stock_held, _text
from app.services.mobile.harvest_entities import _season_for, _seasons
from app.services.mobile.machine_entities import _asset, _number
from app.services.mobile.scope import MobileScope
from app.services.operations_pests_views import active_withdrawals_by_plot

SCHEDULE_NEXT_DAYS = 14
RECENT_DAYS = 60
HINT_DAYS = 365
MAX_ROWS = 300
MAX_ITEMS = 10
MAX_WITHDRAWAL = 365
KINDS = {"praga": "pulverizacao", "mato": "manejo_mato"}

MSG_DONE = "Esta pulverização já foi confirmada (pelo web ou por outro aparelho)."
MSG_GONE = "Esta pulverização foi excluída no SiSFarm Web."


def _n(value) -> str | None:
    return None if value is None else f"{float(value):.2f}"


def _spray_ops(db: Session, plot_ids: list[int], since):
    rows = (db.query(AgriculturalOperation)
            .filter(AgriculturalOperation.plot_id.in_(plot_ids), AgriculturalOperation.operation_date >= since)
            .order_by(AgriculturalOperation.operation_date.desc(), AgriculturalOperation.id.desc()).all())
    return [op for op in rows if is_spray_operation(op)]


def _used(db: Session, op_ids: list[int]) -> dict[int, list[dict[str, Any]]]:
    if not op_ids:
        return {}
    out: dict[int, list[dict[str, Any]]] = {}
    rows = (db.query(StockOutput, InputCatalog).join(InputCatalog, InputCatalog.id == StockOutput.input_id)
            .filter(StockOutput.reference_type == "agricultural_operation", StockOutput.reference_id.in_(op_ids)).all())
    for out_row, catalog in rows:
        items = out.setdefault(out_row.reference_id, [])
        same = next((i for i in items if i["input_id"] == catalog.id and i["unit"] == out_row.unit), None)
        if same:
            same["quantity"] = _n(float(same["quantity"]) + float(out_row.quantity or 0))
        else:
            items.append({"input_id": catalog.id, "name": catalog.name, "unit": out_row.unit, "quantity": _n(out_row.quantity)})
    return out


def _wire(op: AgriculturalOperation, items: list[dict[str, Any]], incidents: dict[int, PestIncident]) -> dict[str, Any]:
    incident = incidents.get(op.pest_incident_id) if op.pest_incident_id else None
    until = release_date(op)
    return {
        "id": op.id, "plot_id": op.plot_id, "date": op.operation_date.isoformat(), "status": op.status,
        "kind": "mato" if is_weed_control(op) else "praga", "operation_type": op.operation_type,
        "target_pest": op.target_pest, "pest_incident_uuid": str(incident.uuid) if incident else None,
        "items": items, "spray_volume_liters": _n(op.spray_volume_liters), "withdrawal_days": op.withdrawal_days,
        "release_date": until.isoformat() if until else None, "equipment_asset_id": op.equipment_asset_id,
        "equipment_hours": _n(op.equipment_hours), "responsible_name": op.responsible_name, "notes": op.notes,
    }


def spray_payload(db: Session, scope: MobileScope, plot_ids: list[int]) -> dict[str, Any]:
    empty = {"spray_schedule": [], "spray_recent": [], "spray_withholding": [], "spray_withdrawal_hints": []}
    if not scope.can_read("pests") or not plot_ids:
        return empty
    today = today_in_app_timezone()
    ops = _spray_ops(db, plot_ids, today - timedelta(days=HINT_DAYS))
    planned = sorted((o for o in ops if o.status == "planejada" and o.operation_date <= today + timedelta(days=SCHEDULE_NEXT_DAYS)),
                     key=lambda o: (o.operation_date, o.id))[:MAX_ROWS]
    done = [o for o in ops if o.status == "realizada"]
    recent = [o for o in done if o.operation_date >= today - timedelta(days=RECENT_DAYS)][:MAX_ROWS]
    used = _used(db, [o.id for o in done])
    incident_ids = {o.pest_incident_id for o in planned + recent if o.pest_incident_id}
    incidents = {i.id: i for i in db.query(PestIncident).filter(PestIncident.id.in_(incident_ids))} if incident_ids else {}
    catalog_ids = {o.planned_input_id for o in planned if o.planned_input_id}
    catalog = {c.id: c for c in db.query(InputCatalog).filter(InputCatalog.id.in_(catalog_ids))} if catalog_ids else {}

    def planned_items(op: AgriculturalOperation) -> list[dict[str, Any]]:
        item = catalog.get(op.planned_input_id)
        if not item:
            return []
        return [{"input_id": item.id, "name": item.name, "unit": item.default_unit or "L", "quantity": _n(op.planned_input_qty)}]

    # Carência usada da última vez em cada produto (sugestão no formulário; a bula manda).
    hints: dict[int, int] = {}
    for op in sorted(ops, key=lambda o: (o.operation_date, o.id)):
        if op.withdrawal_days is None:
            continue
        ids = [op.planned_input_id] if op.planned_input_id else [i["input_id"] for i in used.get(op.id, [])]
        for input_id in ids:
            hints[int(input_id)] = int(op.withdrawal_days)
    withholding = active_withdrawals_by_plot(done, today)
    return {
        "spray_schedule": [_wire(o, planned_items(o), incidents) for o in planned],
        "spray_recent": [_wire(o, used.get(o.id, []), incidents) for o in recent],
        "spray_withholding": [{"plot_id": pid, "until": w["safe_date"].isoformat(), "operation_id": w["operation_id"],
                               "operation_type": w["operation_type"], "date": w["operation_date"].isoformat(),
                               "target_pest": w["target_pest"] or None} for pid, w in sorted(withholding.items())],
        "spray_withdrawal_hints": [{"input_id": k, "days": v} for k, v in sorted(hints.items())],
    }


def _farm(scope: MobileScope, payload: dict) -> int:
    farm_id = _int(payload.get("farm_id"))
    if farm_id is None or farm_id not in scope.farm_ids:
        raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
    return farm_id


def _items(db: Session, scope: MobileScope, raw, *, required: bool) -> list[tuple[int, float]] | None:
    """Produtos aplicados (quantidade total, do estoque). ``None`` = usar o programado."""
    if raw in (None, []) and not required:
        return None
    if not isinstance(raw, list) or not raw or len(raw) > MAX_ITEMS:
        raise OpRejected("invalid", "Informe os produtos aplicados.", "items")
    out: list[tuple[int, float]] = []
    for entry in raw:
        input_id = _int(entry.get("input_id")) if isinstance(entry, dict) else None
        item = db.get(InputCatalog, input_id or 0)
        if not item or item.organization_id != scope.organization_id or item.item_type != "insumo_agricola":
            raise OpRejected("invalid", "Produto não encontrado no estoque.", "items")
        quantity = _number(entry.get("quantity"), "items", f"Confira a quantidade de {item.name}.", 1_000_000)
        if quantity is None or quantity < 0:
            raise OpRejected("invalid", f"Confira a quantidade de {item.name}.", "items")
        out.append((item.id, quantity))
    if required and not any(q > 0 for _, q in out):
        raise OpRejected("invalid", "Informe ao menos um produto com quantidade.", "items")
    return out


def _season_id(db: Session, user, plot: Plot, day) -> int | None:
    season = _season_for(_seasons(db, [plot.farm_id], day), plot, day, user.active_season_id)
    return season.id if season else None


class SprayExecutionHandler:
    """Confirma uma pulverização planejada com o que foi feito em campo."""

    entity = "spray_execution"
    module = "pests"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        op = db.get(AgriculturalOperation, _int(payload.get("operation_id")) or 0)
        if op is None or not op.plot or op.plot.farm_id != farm_id or not is_spray_operation(op):
            raise OpRejected("gone", MSG_GONE, "operation_id")
        if op.status != "planejada":
            raise OpRejected("done", MSG_DONE, "operation_id")
        return {
            "farm_id": farm_id, "operation": op,
            "date": _day(payload.get("application_date"), "application_date"),
            "items": _items(db, scope, payload.get("items"), required=False),
            "hours": _number(payload.get("equipment_hours"), "equipment_hours", "Confira as horas da máquina.", 1000),
            "volume": _number(payload.get("spray_volume_liters"), "spray_volume_liters", "Confira o volume de calda.", 1_000_000),
            "responsible": _text(payload.get("responsible_name"), 160),
            "notes": _text(payload.get("notes"), NOTES_MAX),
        }

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        op = values["operation"]
        try:
            conclude_operation(
                FarmRepository(db), op, farm_id=values["farm_id"], season_id=op.season_id or _season_id(db, user, op.plot, values["date"]),
                operation_date=values["date"], items_override=values["items"], equipment_hours=values["hours"],
                spray_volume_liters=values["volume"], responsible_name=values["responsible"], notes=values["notes"],
            )
        except ValueError as error:
            _stock_held(error)
        db.flush()
        until = release_date(op)
        return {"operation_id": op.id, "release_date": until.isoformat() if until else None}


class SprayHandler:
    """Pulverização sem agenda, em um ou mais setores (calda e produtos rateados pela área)."""

    entity = "spray"
    module = "pests"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        ids = [pid for pid in dict.fromkeys(_int(v) for v in (payload.get("plot_ids") or [])) if pid]
        plots = db.query(Plot).filter(Plot.id.in_(ids), Plot.farm_id == farm_id).all() if ids else []
        if not ids or len(plots) != len(ids):
            raise OpRejected("invalid", "Escolha os setores pulverizados.", "plot_ids")
        plots.sort(key=lambda p: ids.index(p.id))
        kind = str(payload.get("kind") or "")
        if kind not in KINDS:
            raise OpRejected("invalid", "Diga se foi contra praga/doença ou mato.", "kind")
        target = _text(payload.get("target_pest"), 140)
        if kind == "praga" and not target:
            raise OpRejected("invalid", "Diga qual praga ou doença foi o alvo.", "target_pest")
        withdrawal = _int(payload.get("withdrawal_days"))
        if withdrawal is None or not 0 <= withdrawal <= MAX_WITHDRAWAL:
            raise OpRejected("invalid", "Informe a carência do produto em dias (está na bula).", "withdrawal_days")
        incident_id = None
        raw_incident = payload.get("pest_incident_uuid")
        if raw_incident:
            try:
                incident = db.query(PestIncident).filter(PestIncident.uuid == uuid_lib.UUID(str(raw_incident))).first()
            except ValueError:
                incident = None
            if incident and incident.farm_id == farm_id:
                incident_id = incident.id
        asset = _asset(db, farm_id, payload.get("equipment_asset_id")) if payload.get("equipment_asset_id") not in (None, "") else None
        return {
            "farm_id": farm_id, "plots": plots, "op_key": KINDS[kind], "target": target or ("Mato" if kind == "mato" else None),
            "date": _day(payload.get("application_date"), "application_date"), "withdrawal": withdrawal,
            "items": _items(db, scope, payload.get("items"), required=True), "incident_id": incident_id,
            "asset_id": asset.id if asset else None,
            "hours": _number(payload.get("equipment_hours"), "equipment_hours", "Confira as horas da máquina.", 1000),
            "volume": _number(payload.get("spray_volume_liters"), "spray_volume_liters", "Confira o volume de calda.", 1_000_000),
            "responsible": _text(payload.get("responsible_name"), 160),
            "notes": _text(payload.get("notes"), NOTES_MAX),
        }

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        first = values["plots"][0]
        try:
            ops = create_operations(
                FarmRepository(db), plots=values["plots"], op_key=values["op_key"], operation_date=values["date"],
                status="realizada", responsible_name=(values["responsible"] or user.display_name or user.name or user.email)[:160],
                farm_id=values["farm_id"], season_id=_season_id(db, user, first, values["date"]), items=values["items"],
                notes=values["notes"], equipment_asset_id=values["asset_id"], equipment_hours=values["hours"],
                pest_incident_id=values["incident_id"], spray_volume_liters=values["volume"],
                withdrawal_days=values["withdrawal"], target_pest=values["target"],
            )
        except ValueError as error:
            _stock_held(error)
        until = release_date(ops[0])
        return {"operation_ids": [o.id for o in ops], "release_date": until.isoformat() if until else None}
