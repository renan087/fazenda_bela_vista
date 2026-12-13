"""Cotas mensais do plano (pagina Planos): mensagens do Pezinho, NF-e emitidas e documentos para assinatura.

O contador e proprio (nao recalcula pelos registros): excluir uma nota ou documento nao devolve a cota.
A contagem recomeca no dia 1o, no fuso do app.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import MonthlyUsage

PEZINHO, NFE, DOCUMENTS = "pezinho", "nfe", "documents"
SISGEO_QUERY = "sisgeo_consulta"  # consultas leves do SiSGeo; as análises são contadas na própria fila
SISGEO_BACKUP = "sisgeo_reserva"  # conferências com o motor reserva, no servidor Web
WARN_SHARE = 0.9  # avisa quando passar de 90% da cota


def current_period() -> str:
    return today_in_app_timezone().strftime("%Y-%m")


def used(db: Session, organization_id: int | None, resource: str, period: str | None = None) -> int:
    if not organization_id:
        return 0
    row = (db.query(MonthlyUsage.count)
           .filter_by(organization_id=organization_id, period=period or current_period(), resource=resource).first())
    return int(row[0]) if row else 0


def register(db: Session, organization_id: int | None, resource: str) -> None:
    """Soma um uso no mes (sem commit; vai junto com a operacao que gastou a cota)."""
    if not organization_id:
        return
    period = current_period()

    def bump():
        return db.execute(update(MonthlyUsage)
                          .where(MonthlyUsage.organization_id == organization_id, MonthlyUsage.period == period,
                                 MonthlyUsage.resource == resource)
                          .values(count=MonthlyUsage.count + 1)).rowcount

    if bump():
        return
    try:
        with db.begin_nested():
            db.add(MonthlyUsage(organization_id=organization_id, period=period, resource=resource, count=1))
    except IntegrityError:
        bump()


@dataclass(frozen=True)
class QuotaStatus:
    limit: int | None
    used: int

    @property
    def remaining(self) -> int | None:
        return None if self.limit is None else max(self.limit - self.used, 0)

    @property
    def exhausted(self) -> bool:
        return self.limit is not None and self.used >= self.limit

    @property
    def near_end(self) -> bool:
        return self.limit is not None and not self.exhausted and self.used + 1 >= self.limit * WARN_SHARE


def status(db: Session, organization_id: int | None, resource: str, limit: int | None) -> QuotaStatus:
    return QuotaStatus(limit=limit, used=used(db, organization_id, resource) if limit is not None else 0)
