"""Fertilização, fertirrigação e agendamentos no app (envio; a consulta vai na referência).

Três operações de campo, todas aplicadas com as regras do web (``app/services/forms.py``):
- ``fertilization_execution`` (Agenda): confirma um agendamento com o que foi feito de verdade
  (data, tempo, quantidades). Baixa o estoque por lote, gera a irrigação da fertirrigação e deixa na
  agenda o que não foi aplicado — exatamente como "Concluir" no web.
- ``fertilization`` (Operações): aplicação sem agendamento.
- ``fertilization_reschedule`` (Agenda): adia um agendamento (ex.: choveu).

Estoque insuficiente na hora de sincronizar não perde o registro: a operação fica **retida** no
aparelho com a explicação, até alguém lançar a entrada no estoque e tentar de novo.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any

from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import FertilizationSchedule, InputCatalog, IrrigationRecord, Plot
from app.repositories.farm import FarmRepository
from app.services.forms import (
    FERTILIZATION_METHOD_FERTIRRIGACAO,
    _normalize_fertilization_application_method,
    _save_fertilization,
    conclude_fertilization_schedule,
)
from app.services.mobile.entities import OpHeld, OpRejected, _int
from app.services.mobile.scope import MobileScope

METHODS = ("fertirrigacao", "adubacao_solida", "fertilizacao_foliar")
MAX_ITEMS = 30
NOTES_MAX = 1000
PAST_DAYS = 60  # aplicação registrada no app: até 60 dias para trás
RESCHEDULE_DAYS = 120

MSG_DONE = "Esta aplicação já foi confirmada (pelo web ou por outro aparelho)."
MSG_GONE = "Este agendamento foi excluído no SiSFarm Web."


def _day(value, field: str, *, future_days: int = 0) -> date:
    try:
        day = date.fromisoformat(str(value or "").strip())
    except ValueError:
        raise OpRejected("invalid", "Informe a data.", field) from None
    today = today_in_app_timezone()
    if day > today + timedelta(days=future_days):
        raise OpRejected("invalid", "A data não pode ser no futuro." if not future_days else "Data muito distante.", field)
    if not future_days and day < today - timedelta(days=PAST_DAYS):
        raise OpRejected("invalid", f"Para datas com mais de {PAST_DAYS} dias, registre no SiSFarm Web.", field)
    return day


def _text(value, limit: int) -> str | None:
    text = str(value).strip() if value is not None else ""
    return text[:limit] or None


def _items(db: Session, scope: MobileScope, raw, *, required: bool) -> list[dict] | None:
    """Insumos aplicados (quantidade total). ``None`` = usar os do agendamento."""
    if raw in (None, []) and not required:
        return None
    if not isinstance(raw, list) or not raw or len(raw) > MAX_ITEMS:
        raise OpRejected("invalid", "Informe os insumos aplicados.", "items")
    items = []
    for entry in raw:
        if not isinstance(entry, dict):
            raise OpRejected("invalid", "Insumo inválido.", "items")
        input_id = _int(entry.get("input_id"))
        if input_id is not None:
            catalog = db.get(InputCatalog, input_id)
            if not catalog or catalog.organization_id != scope.organization_id or catalog.item_type != "insumo_agricola":
                raise OpRejected("invalid", "Insumo não encontrado no cadastro.", "items")
        name = _text(entry.get("name"), 160)
        unit = _text(entry.get("unit"), 20)
        try:
            quantity = round(float(str(entry.get("quantity")).replace(",", ".")), 2)
        except (TypeError, ValueError):
            raise OpRejected("invalid", f"Quantidade inválida em {name or 'um insumo'}.", "items") from None
        if not name or not unit or quantity < 0 or quantity > 1_000_000:
            raise OpRejected("invalid", f"Confira a quantidade de {name or 'um insumo'}.", "items")
        # quantidade 0 = não aplicado (no agendamento, continua na agenda)
        items.append({"input_id": input_id, "purchased_input_id": None, "name": name, "unit": unit, "quantity": quantity})
    if required and not any(i["quantity"] > 0 for i in items):
        raise OpRejected("invalid", "Informe ao menos um insumo com quantidade.", "items")
    return items


def _schedule_in_scope(db: Session, scope: MobileScope, payload: dict) -> FertilizationSchedule:
    schedule_id = _int(payload.get("schedule_id"))
    schedule = db.get(FertilizationSchedule, schedule_id) if schedule_id else None
    farm_id = _int(payload.get("farm_id"))
    if farm_id is None or farm_id not in scope.farm_ids:
        raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
    if schedule is None:
        raise OpRejected("gone", MSG_GONE, "schedule_id")
    if not schedule.plot or schedule.plot.farm_id != farm_id:
        raise OpRejected("gone", MSG_GONE, "schedule_id")
    if schedule.status == "completed" or schedule.fertilization_record_id:
        raise OpRejected("done", MSG_DONE, "schedule_id")
    return schedule


def _br_number(match: re.Match) -> str:
    value = float(match.group(0))
    text = f"{value:,.2f}".rstrip("0").rstrip(".") if value % 1 else f"{value:,.0f}"
    return text.replace(",", "X").replace(".", ",").replace("X", ".")


def _stock_held(error: ValueError) -> None:
    message = str(error)
    if message.startswith("Estoque insuficiente"):
        message = re.sub(r"\d+(?:\.\d+)?", _br_number, message.replace("Necessario comprar", "Faltam"))
        raise OpHeld(
            "stock",
            message.rstrip(".") + ". O registro fica guardado: lance a entrada no estoque (SiSFarm Web) e toque em Tentar de novo.",
        ) from None
    raise OpRejected("invalid", message) from None


def _irrigation_extra(db: Session, record) -> dict[str, Any]:
    """Volume da irrigação gerada pela fertirrigação (para o app mostrar sem esperar o recebimento)."""
    irr = (db.query(IrrigationRecord)
           .filter(IrrigationRecord.reference_type == "fertilization_record", IrrigationRecord.reference_id == record.id)
           .first())
    return {"irrigation_liters": float(irr.volume_liters) if irr else None}


class FertilizationExecutionHandler:
    """Confirma um agendamento com o que foi aplicado em campo."""

    entity = "fertilization_execution"
    module = "agenda"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        schedule = _schedule_in_scope(db, scope, payload)
        method = _normalize_fertilization_application_method(schedule.application_method)
        duration = _int(payload.get("duration_minutes"))
        if method == FERTILIZATION_METHOD_FERTIRRIGACAO and not (duration or schedule.duration_minutes):
            raise OpRejected("invalid", "Informe quanto tempo a fertirrigação ficou ligada.", "duration_minutes")
        if duration is not None and not (0 < duration <= 24 * 60):
            raise OpRejected("invalid", "Tempo inválido (até 24 horas).", "duration_minutes")
        return {
            "farm_id": schedule.plot.farm_id,
            "schedule": schedule,
            "application_date": _day(payload.get("application_date"), "application_date"),
            "duration_minutes": duration,
            "responsible_name": _text(payload.get("responsible_name"), 160),
            "notes": _text(payload.get("notes"), NOTES_MAX),
            "items": _items(db, scope, payload.get("items"), required=False),
        }

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        repo = FarmRepository(db)
        try:
            record = conclude_fertilization_schedule(
                repo, values["schedule"], values["application_date"].isoformat(),
                duration_minutes=values["duration_minutes"],
                responsible_name=values["responsible_name"] or (user.display_name or user.name),
                notes=values["notes"], items_override=values["items"], commit=False,
            )
        except ValueError as error:
            _stock_held(error)
        leftover = getattr(record, "leftover_schedule", None)
        return {
            "fertilization_id": record.id,
            "cost": float(record.cost or 0),
            "leftover": [i.name for i in leftover.items] if leftover is not None else [],
            **_irrigation_extra(db, record),
        }


class FertilizationHandler:
    """Aplicação sem agendamento (o que foi decidido no campo)."""

    entity = "fertilization"
    module = "operations"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _int(payload.get("farm_id"))
        if farm_id is None or farm_id not in scope.farm_ids:
            raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
        plot = db.get(Plot, _int(payload.get("plot_id")) or 0)
        if not plot or plot.farm_id != farm_id:
            raise OpRejected("invalid", "Escolha o setor da aplicação.", "plot_id")
        method = str(payload.get("application_method") or "")
        if method not in METHODS:
            raise OpRejected("invalid", "Escolha como foi aplicado.", "application_method")
        duration = _int(payload.get("duration_minutes"))
        if method == FERTILIZATION_METHOD_FERTIRRIGACAO and not (duration and 0 < duration <= 24 * 60):
            raise OpRejected("invalid", "Informe quanto tempo a fertirrigação ficou ligada.", "duration_minutes")
        return {
            "farm_id": farm_id,
            "form": {
                "plot_id": plot.id,
                "application_date": _day(payload.get("application_date"), "application_date").isoformat(),
                "application_method": method,
                "duration_minutes": duration if method == FERTILIZATION_METHOD_FERTIRRIGACAO else None,
                "responsible_name": _text(payload.get("responsible_name"), 160),
                "notes": _text(payload.get("notes"), NOTES_MAX),
                "items": [i for i in _items(db, scope, payload.get("items"), required=True) if i["quantity"] > 0],
            },
        }

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        form = dict(values["form"])
        form["responsible_name"] = form["responsible_name"] or (user.display_name or user.name)
        try:
            record = _save_fertilization(FarmRepository(db), None, form, commit=False)
        except ValueError as error:
            _stock_held(error)
        return {"fertilization_id": record.id, "cost": float(record.cost or 0), **_irrigation_extra(db, record)}


class FertilizationRescheduleHandler:
    """Adia (ou adianta) um agendamento."""

    entity = "fertilization_reschedule"
    module = "agenda"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        schedule = _schedule_in_scope(db, scope, payload)
        new_date = _day(payload.get("scheduled_date"), "scheduled_date", future_days=RESCHEDULE_DAYS)
        if new_date < today_in_app_timezone():
            raise OpRejected("invalid", "Escolha hoje ou uma data futura.", "scheduled_date")
        return {"farm_id": schedule.plot.farm_id, "schedule": schedule, "date": new_date,
                "reason": _text(payload.get("reason"), 300)}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        schedule = values["schedule"]
        old = schedule.scheduled_date
        schedule.scheduled_date = values["date"]
        if values["reason"]:
            line = f"Adiado no app de {old.strftime('%d/%m')} para {values['date'].strftime('%d/%m')}: {values['reason']}"
            schedule.notes = f"{schedule.notes}\n{line}" if schedule.notes else line
        db.flush()
        return {"scheduled_date": values["date"].isoformat()}
