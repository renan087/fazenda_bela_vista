"""Irrigação no app: registro rápido em campo, nos dois sentidos.

O app envia o que o operador informou (tempo ou hidrômetro); o servidor calcula volume e tempo com a
regra do web (``app/services/irrigation.py``) e devolve o registro pronto na sincronização. Lançamentos da
fertirrigação descem só para consulta.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import IrrigationRecord, Plot
from app.services import irrigation as rules
from app.services.mobile.entities import OpRejected, _int
from app.services.mobile.scope import MobileScope


def _num(value) -> str | None:
    return None if value is None else f"{Decimal(str(value)):.2f}"


class IrrigationHandler:
    entity = "irrigation"
    module = "irrigation"
    model = IrrigationRecord
    pullable = True
    push_actions = ("create", "update", "delete")

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        plot_id = _int(payload.get("plot_id"))
        plot = db.get(Plot, plot_id) if plot_id is not None else None
        farm_id = _int(payload.get("farm_id"))
        if farm_id is None or farm_id not in scope.farm_ids:
            raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
        if plot is None or plot.farm_id != farm_id:
            raise OpRejected("invalid", rules.MSG_PLOT, "plot_id")
        try:
            day = rules.validate_date(payload.get("irrigation_date"), today_in_app_timezone())
            if payload.get("mode") == "meter":
                amount = self._meter_share(db, farm_id, plot, payload)
            else:
                amount = rules.by_time(plot, payload.get("duration_minutes"), payload.get("volume_liters"))
        except rules.IrrigationValidationError as error:
            raise OpRejected("invalid", error.message, error.field) from None
        return {
            "farm_id": farm_id,
            "plot_id": plot.id,
            "irrigation_date": day,
            "volume_liters": Decimal(str(amount.liters)).quantize(Decimal("0.01")),
            "duration_minutes": amount.minutes,
            "notes": rules.clean_notes(payload.get("notes")),
        }

    @staticmethod
    def _meter_share(db: Session, farm_id: int, plot: Plot, payload: dict[str, Any]) -> rules.Amount:
        """Hidrômetro com vários setores: cada registro leva o grupo todo e o servidor refaz a divisão
        (mesma regra do web), ficando com a parte deste setor — a soma do grupo é sempre o total."""
        group_ids = [i for i in (_int(v) for v in (payload.get("group_plot_ids") or [])) if i is not None]
        if len(set(group_ids)) <= 1:
            return rules.by_meter(plot, payload.get("volume_m3"), payload.get("duration_minutes"))
        group_ids = list(dict.fromkeys(group_ids))
        if plot.id not in group_ids:
            raise OpRejected("invalid", rules.MSG_PLOT, "plot_id")
        plots = db.query(Plot).filter(Plot.id.in_(group_ids)).all()
        by_id = {p.id: p for p in plots}
        if len(by_id) != len(group_ids) or any(p.farm_id != farm_id for p in plots):
            raise OpRejected("invalid", rules.MSG_PLOT, "group_plot_ids")
        ordered = [by_id[i] for i in group_ids]
        manual = payload.get("plot_liters") if isinstance(payload.get("plot_liters"), dict) else None
        shares = rules.distribute_meter(ordered, payload.get("volume_m3"), str(payload.get("distribution") or rules.DIST_AUTO),
                                        manual, payload.get("duration_minutes"))
        return next(amount for p, amount in shares if p.id == plot.id)

    def locked_reason(self, record: IrrigationRecord) -> str | None:
        return rules.MSG_LOCKED if rules.is_locked(record) else None

    def to_wire(self, record: IrrigationRecord) -> dict[str, Any]:
        return {
            "farm_id": record.farm_id,
            "plot_id": record.plot_id,
            "irrigation_date": record.irrigation_date.isoformat(),
            "volume_liters": _num(record.volume_liters),
            "duration_minutes": record.duration_minutes,
            "origin": record.origin or rules.ORIGIN_MANUAL,
            "notes": record.notes,
            "created_at": record.created_at.isoformat() if record.created_at else None,
            "updated_at": record.updated_at.isoformat() if record.updated_at else None,
        }

    def same_values(self, record: IrrigationRecord, values: dict[str, Any]) -> bool:
        return (
            record.farm_id == values["farm_id"]
            and record.plot_id == values["plot_id"]
            and record.irrigation_date == values["irrigation_date"]
            and Decimal(str(record.volume_liters)).quantize(Decimal("0.01")) == values["volume_liters"]
            and record.duration_minutes == values["duration_minutes"]
            and record.notes == values["notes"]
        )
