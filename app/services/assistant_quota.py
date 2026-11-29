"""Cota mensal de mensagens do Pezinho definida no plano (pagina Planos).

Conta so as mensagens que chegam a IA (web e WhatsApp juntos, por organizacao e mes).
Confirmar ou cancelar um rascunho nao gasta cota, para o produtor nunca ficar preso no meio de um lancamento.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.timezone import today_in_app_timezone
from app.models import AssistantUsage

WARN_SHARE = 0.9  # avisa quando passar de 90% da cota


def current_period() -> str:
    return today_in_app_timezone().strftime("%Y-%m")


def used_messages(db: Session, organization_id: int | None, period: str | None = None) -> int:
    if not organization_id:
        return 0
    row = db.query(AssistantUsage.messages).filter_by(organization_id=organization_id, period=period or current_period()).first()
    return int(row[0]) if row else 0


def register_message(db: Session, organization_id: int | None) -> None:
    """Soma uma mensagem do mes (sem commit; vai junto com o turno do assistente)."""
    if not organization_id:
        return
    period = current_period()
    updated = db.execute(update(AssistantUsage).where(AssistantUsage.organization_id == organization_id,
                                                      AssistantUsage.period == period)
                         .values(messages=AssistantUsage.messages + 1)).rowcount
    if updated:
        return
    try:
        with db.begin_nested():
            db.add(AssistantUsage(organization_id=organization_id, period=period, messages=1))
    except IntegrityError:
        db.execute(update(AssistantUsage).where(AssistantUsage.organization_id == organization_id,
                                                AssistantUsage.period == period)
                   .values(messages=AssistantUsage.messages + 1))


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


def quota_status(db: Session, organization_id: int | None, limit: int | None) -> QuotaStatus:
    return QuotaStatus(limit=limit, used=used_messages(db, organization_id) if limit is not None else 0)


def exhausted_message(limit: int) -> str:
    return (f"As {limit} mensagens do Pezinho deste mês já foram usadas. Elas voltam no dia 1º do próximo mês. "
            "Para continuar agora, veja os planos em Minha assinatura. "
            "Rascunhos que já preparei continuam valendo: é só confirmar ou cancelar.")


def remaining_note(remaining: int) -> str:
    return f"\n\nRestam {remaining} mensage{'m' if remaining == 1 else 'ns'} do Pezinho neste mês."
