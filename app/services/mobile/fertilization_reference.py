"""Consulta offline de Agenda, Fertilização e Estoque de insumos (vai na referência do app).

Só o que serve ao campo: o que está programado, quanto há de cada insumo na fazenda (mesma conta da
baixa do web: lotes não vencidos, por unidade, da fazenda ou sem fazenda) e as últimas aplicações.
Planejamento, receitas, custos e relatórios ficam no web.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from sqlalchemy.orm import Session, selectinload

from app.core.timezone import today_in_app_timezone
from app.models import FertilizationRecord, FertilizationSchedule, InputCatalog, PurchasedInput
from app.services.mobile.scope import MobileScope

SCHEDULE_NEXT_DAYS = 14
RECENT_DAYS = 60
MAX_ROWS = 300


def _n(value) -> str | None:
    return None if value is None else f"{float(value):.2f}"


def _schedules(db: Session, plot_ids: list[int]) -> list[dict[str, Any]]:
    today = today_in_app_timezone()
    rows = (db.query(FertilizationSchedule).options(selectinload(FertilizationSchedule.items))
            .filter(FertilizationSchedule.plot_id.in_(plot_ids), FertilizationSchedule.status == "scheduled",
                    # Atrasadas entram todas, como no "Atenção imediata" do web.
                    FertilizationSchedule.scheduled_date <= today + timedelta(days=SCHEDULE_NEXT_DAYS))
            .order_by(FertilizationSchedule.scheduled_date, FertilizationSchedule.id).limit(MAX_ROWS).all())
    return [{
        "id": r.id, "plot_id": r.plot_id, "date": r.scheduled_date.isoformat(), "method": r.application_method,
        "duration_minutes": r.duration_minutes, "recipe_name": r.recipe_name, "responsible_name": r.responsible_name,
        "notes": r.notes,
        "items": [{"input_id": i.input_id, "name": i.name, "unit": i.unit, "quantity": _n(i.quantity)} for i in r.items],
    } for r in rows]


def _stock(db: Session, organization_id: int, farm_ids: list[int]) -> list[dict[str, Any]]:
    """Saldo por fazenda × insumo × unidade, como a baixa do web enxerga (lotes válidos com saldo)."""
    today = today_in_app_timezone()
    lots = (db.query(PurchasedInput, InputCatalog)
            .join(InputCatalog, InputCatalog.id == PurchasedInput.input_id)
            .filter(InputCatalog.organization_id == organization_id, InputCatalog.item_type == "insumo_agricola",
                    PurchasedInput.available_quantity > 0,
                    (PurchasedInput.expiration_date.is_(None)) | (PurchasedInput.expiration_date >= today))
            .all())
    out: dict[tuple, dict[str, Any]] = {}
    for lot, catalog in lots:
        targets = farm_ids if lot.farm_id is None else ([lot.farm_id] if lot.farm_id in farm_ids else [])
        for farm_id in targets:
            key = (farm_id, catalog.id, lot.package_unit)
            row = out.setdefault(key, {"farm_id": farm_id, "input_id": catalog.id, "name": catalog.name, "unit": lot.package_unit,
                                       "category": catalog.category, "available": 0.0, "next_expiry": None,
                                       "low_stock": float(catalog.low_stock_threshold or 0)})
            row["available"] = round(row["available"] + float(lot.available_quantity or 0), 2)
            if lot.expiration_date and (row["next_expiry"] is None or lot.expiration_date.isoformat() < row["next_expiry"]):
                row["next_expiry"] = lot.expiration_date.isoformat()
    return sorted(out.values(), key=lambda r: (r["farm_id"], r["name"].lower()))


def _catalog(db: Session, organization_id: int) -> list[dict[str, Any]]:
    rows = (db.query(InputCatalog)
            .filter(InputCatalog.organization_id == organization_id, InputCatalog.item_type == "insumo_agricola",
                    InputCatalog.is_active.is_(True))
            .order_by(InputCatalog.name).limit(1000).all())
    return [{"id": c.id, "name": c.name, "unit": c.default_unit, "category": c.category} for c in rows]


def _recent(db: Session, plot_ids: list[int]) -> list[dict[str, Any]]:
    since = today_in_app_timezone() - timedelta(days=RECENT_DAYS)
    rows = (db.query(FertilizationRecord).options(selectinload(FertilizationRecord.items))
            .filter(FertilizationRecord.plot_id.in_(plot_ids), FertilizationRecord.application_date >= since)
            .order_by(FertilizationRecord.application_date.desc(), FertilizationRecord.id.desc()).limit(MAX_ROWS).all())
    return [{
        "id": r.id, "plot_id": r.plot_id, "date": r.application_date.isoformat(), "method": r.application_method,
        "product": r.product, "duration_minutes": r.duration_minutes, "responsible_name": r.responsible_name,
        "recipe_name": r.recipe_name,
        "items": [{"name": i.name, "unit": i.unit, "quantity": _n(i.total_quantity)} for i in r.items],
    } for r in rows]


def fertilization_payload(db: Session, scope: MobileScope, farm_ids: list[int], plot_ids: list[int]) -> dict[str, Any]:
    agenda, operations = scope.can_read("agenda"), scope.can_read("operations")
    # O saldo também serve à pulverização (módulo Pragas).
    sprays = scope.can_read("pests")
    if not (agenda or operations or sprays) or not plot_ids:
        return {"fertilization_schedule": [], "input_stock": [], "input_catalog": [], "fertilization_recent": []}
    return {
        "fertilization_schedule": _schedules(db, plot_ids) if agenda else [],
        "input_stock": _stock(db, scope.organization_id, farm_ids),
        "input_catalog": _catalog(db, scope.organization_id) if scope.can_write("operations") else [],
        "fertilization_recent": _recent(db, plot_ids) if operations else [],
    }
