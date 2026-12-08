"""Valores com vigência. Um valor novo encerra o anterior na véspera; nada é editado nem apagado."""

from __future__ import annotations

from datetime import date, timedelta

from sqlalchemy import or_
from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models.team import LaborRate
from app.services.team.access import TeamAccess, require

RATE_UNITS = ("diaria", "hora", "producao")
MAX_RATE = 1_000_000


def _same_key(q, service_id, worker_id, plot_id, unit):
    for col, value in ((LaborRate.service_id, service_id), (LaborRate.worker_id, worker_id), (LaborRate.plot_id, plot_id)):
        q = q.filter(col.is_(None) if value is None else col == value)
    return q.filter(LaborRate.unit == unit)


def set_rate(
    db: Session, access: TeamAccess, *, organization_id: int, unit: str, amount: float, valid_from: date,
    service_id: int | None = None, worker_id: int | None = None, plot_id: int | None = None, user_id: int | None = None,
) -> LaborRate:
    require(access, "values")
    if unit not in RATE_UNITS:
        raise ValueError("Escolha como é pago: diária, hora ou produção.")
    if not 0 < float(amount) <= MAX_RATE:
        raise ValueError("Digite um valor maior que zero.")
    if service_id is None and worker_id is None:
        raise ValueError("Escolha o serviço ou a pessoa.")
    q = _same_key(db.query(LaborRate).filter(LaborRate.organization_id == organization_id), service_id, worker_id, plot_id, unit)
    current = q.filter(LaborRate.valid_until.is_(None)).with_for_update().first()
    if current:
        if current.valid_from >= valid_from:
            raise ValueError(f"Já existe valor desde {current.valid_from:%d/%m/%Y}. Use uma data depois dessa.")
        current.valid_until = valid_from - timedelta(days=1)
    rate = LaborRate(
        organization_id=organization_id, service_id=service_id, worker_id=worker_id, plot_id=plot_id, unit=unit,
        amount=round(float(amount), 4), valid_from=valid_from, created_by_user_id=user_id, created_at=app_now(),
    )
    db.add(rate)
    db.flush()
    return rate


def resolve_rate(
    db: Session, *, organization_id: int, unit: str, day: date, service_id: int | None, worker_id: int | None,
    plot_id: int | None = None,
) -> LaborRate | None:
    """O valor mais específico em vigor no dia: pessoa+serviço+setor > pessoa+serviço > serviço+setor > serviço > pessoa."""
    rows = (
        db.query(LaborRate)
        .filter(
            LaborRate.organization_id == organization_id,
            LaborRate.unit == unit,
            LaborRate.valid_from <= day,
            or_(LaborRate.valid_until.is_(None), LaborRate.valid_until >= day),
            or_(LaborRate.service_id.is_(None), LaborRate.service_id == service_id),
            or_(LaborRate.worker_id.is_(None), LaborRate.worker_id == worker_id),
            or_(LaborRate.plot_id.is_(None), LaborRate.plot_id == plot_id),
        )
        .all()
    )

    def score(r: LaborRate) -> tuple:
        return (r.worker_id is not None and r.service_id is not None, r.service_id is not None, r.plot_id is not None, r.worker_id is not None)

    rows = [r for r in rows if r.service_id is not None or r.worker_id is not None]
    return max(rows, key=score) if rows else None


def rate_history(db: Session, *, organization_id: int, service_id: int | None, worker_id: int | None) -> list[LaborRate]:
    q = db.query(LaborRate).filter(LaborRate.organization_id == organization_id)
    q = q.filter(LaborRate.service_id == service_id) if service_id else q
    q = q.filter(LaborRate.worker_id == worker_id) if worker_id else q
    return q.order_by(LaborRate.valid_from.desc(), LaborRate.id.desc()).all()
