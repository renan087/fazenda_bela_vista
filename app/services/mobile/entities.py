"""Entidades sincronizadas com o app. Cada módulo novo só registra um handler aqui.

Contrato de um handler:
- ``module``: chave em ``scope.MOBILE_MODULES`` (permissões de leitura/escrita);
- ``model``: modelo com colunas ``uuid``, ``version``, ``farm_id`` e gatilhos de sincronização;
- ``validate(db, scope, payload)``: devolve os valores para o modelo ou levanta ``OpRejected``;
- ``to_wire(record)``: o formato enviado ao app.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy.orm import Session

from app.models import Plot, RainfallRecord
from app.services import rainfall as rules
from app.services.mobile.scope import MobileScope


class OpRejected(Exception):
    """Operação inválida: guardada como recusada (o mesmo envio sempre terá o mesmo resultado)."""

    def __init__(self, code: str, message: str, field: str | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.field = field


class OpHeld(Exception):
    """Operação válida que ainda não dá para aplicar (ex.: estoque insuficiente): fica retida no
    aparelho, sem gravar nada no servidor, até alguém resolver e tentar de novo."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _int(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


class RainfallHandler:
    """Chuva: registro completo nos dois sentidos."""

    entity = "rainfall"
    module = "rainfall"
    model = RainfallRecord
    fields = ("farm_id", "plot_id", "rainfall_date", "millimeters", "source", "notes")

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _int(payload.get("farm_id"))
        if farm_id is None or farm_id not in scope.farm_ids:
            raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
        plot_id = _int(payload.get("plot_id"))
        if payload.get("plot_id") not in (None, "") and plot_id is None:
            raise OpRejected("invalid", rules.MSG_PLOT, "plot_id")
        if plot_id is not None:
            plot = db.get(Plot, plot_id)
            if not plot or plot.farm_id != farm_id:
                raise OpRejected("invalid", rules.MSG_PLOT, "plot_id")
        try:
            mm = rules.validate_millimeters(payload.get("millimeters"))
            day = rules.validate_date(payload.get("rainfall_date"))
        except rules.RainfallValidationError as error:
            raise OpRejected("invalid", error.message, error.field) from None
        return {
            "farm_id": farm_id,
            "plot_id": plot_id,
            "rainfall_date": day,
            "millimeters": mm,
            "source": rules.clean_text(payload.get("source"), rules.SOURCE_MAX),
            "notes": rules.clean_text(payload.get("notes"), rules.NOTES_MAX),
        }

    def to_wire(self, record: RainfallRecord) -> dict[str, Any]:
        return {
            "farm_id": record.farm_id,
            "plot_id": record.plot_id,
            "rainfall_date": record.rainfall_date.isoformat(),
            "millimeters": f"{record.millimeters:.2f}",
            "source": record.source,
            "notes": record.notes,
            "created_at": record.created_at.isoformat() if record.created_at else None,
            "updated_at": record.updated_at.isoformat() if record.updated_at else None,
        }

    def same_values(self, record: RainfallRecord, values: dict[str, Any]) -> bool:
        current = {
            "farm_id": record.farm_id,
            "plot_id": record.plot_id,
            "rainfall_date": record.rainfall_date,
            "millimeters": rules.parse_millimeters(record.millimeters),
            "source": record.source,
            "notes": record.notes,
        }
        return current == values

    pullable = True
    push_actions = ("create", "update", "delete")


def _build_handlers() -> dict:
    from app.services.mobile.fertilization_entities import (
        FertilizationExecutionHandler,
        FertilizationHandler,
        FertilizationRescheduleHandler,
    )
    from app.services.mobile.irrigation_entities import IrrigationHandler
    from app.services.mobile.harvest_entities import HarvestHandler
    from app.services.mobile.machine_entities import MachineFuelingHandler, MachineReadingHandler, MaintenanceHandler
    from app.services.mobile.plot_entities import PlotHandler
    from app.services.mobile.pest_entities import PestIncidentHandler, PestObservationHandler, PestRoundHandler
    from app.services.mobile.spray_entities import SprayExecutionHandler, SprayHandler
    from app.services.mobile.stock_entities import StockCountHandler, StockUseHandler

    handlers = (RainfallHandler(), PestRoundHandler(), PestIncidentHandler(), PestObservationHandler(), IrrigationHandler(),
                FertilizationExecutionHandler(), FertilizationHandler(), FertilizationRescheduleHandler(),
                StockUseHandler(), StockCountHandler(),
                MachineFuelingHandler(), MachineReadingHandler(), MaintenanceHandler(), HarvestHandler(), PlotHandler(),
                SprayExecutionHandler(), SprayHandler())
    return {h.entity: h for h in handlers}


HANDLERS: dict = _build_handlers()
