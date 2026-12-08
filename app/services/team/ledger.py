"""Saldo de cada pessoa: trabalhado ainda não acertado − vales ainda não abatidos."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.team import LaborAdvance, LaborEntry, LaborSettlement, LaborSettlementItem


@dataclass(frozen=True)
class Balance:
    worked_open: float  # trabalhado e ainda não acertado
    advances_open: float  # vales ainda não abatidos (inclui dívida de acertos anteriores)

    @property
    def to_receive(self) -> float:
        return round(self.worked_open - self.advances_open, 2)

    @property
    def debt(self) -> float:
        return round(max(0.0, self.advances_open - self.worked_open), 2)


def advances_open(db: Session, organization_id: int, worker_id: int) -> float:
    given = (
        db.query(func.coalesce(func.sum(LaborAdvance.amount), 0))
        .filter(LaborAdvance.organization_id == organization_id, LaborAdvance.worker_id == worker_id, LaborAdvance.status == "ativo")
        .scalar()
    )
    deducted = (
        db.query(func.coalesce(func.sum(LaborSettlementItem.advances_deducted), 0))
        .join(LaborSettlement, LaborSettlement.id == LaborSettlementItem.settlement_id)
        .filter(
            LaborSettlement.organization_id == organization_id, LaborSettlement.status == "confirmado",
            LaborSettlementItem.worker_id == worker_id,
        )
        .scalar()
    )
    return round(float(given or 0) - float(deducted or 0), 2)


def worked_open(db: Session, organization_id: int, worker_id: int) -> float:
    value = (
        db.query(func.coalesce(func.sum(LaborEntry.amount), 0))
        .filter(
            LaborEntry.organization_id == organization_id, LaborEntry.worker_id == worker_id,
            LaborEntry.status == "apontado", LaborEntry.settlement_id.is_(None),
        )
        .scalar()
    )
    return round(float(value or 0), 2)


def balance(db: Session, organization_id: int, worker_id: int) -> Balance:
    return Balance(worked_open(db, organization_id, worker_id), advances_open(db, organization_id, worker_id))
