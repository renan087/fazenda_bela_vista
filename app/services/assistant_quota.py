"""Cota mensal de mensagens do Pezinho definida no plano (pagina Planos).

Conta so as mensagens que chegam a IA (web e WhatsApp juntos, por organizacao e mes).
Confirmar ou cancelar um rascunho nao gasta cota, para o produtor nunca ficar preso no meio de um lancamento.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from app.services import monthly_quotas
from app.services.monthly_quotas import QuotaStatus, current_period  # noqa: F401  (reexport)


def used_messages(db: Session, organization_id: int | None, period: str | None = None) -> int:
    return monthly_quotas.used(db, organization_id, monthly_quotas.PEZINHO, period)


def register_message(db: Session, organization_id: int | None) -> None:
    monthly_quotas.register(db, organization_id, monthly_quotas.PEZINHO)


def quota_status(db: Session, organization_id: int | None, limit: int | None) -> QuotaStatus:
    return monthly_quotas.status(db, organization_id, monthly_quotas.PEZINHO, limit)


def exhausted_message(limit: int) -> str:
    return (f"As {limit} mensagens do Pezinho deste mês já foram usadas. Elas voltam no dia 1º do próximo mês. "
            "Para continuar agora, veja os planos em Minha assinatura. "
            "Rascunhos que já preparei continuam valendo: é só confirmar ou cancelar.")


def remaining_note(remaining: int) -> str:
    return f"\n\nRestam {remaining} mensage{'m' if remaining == 1 else 'ns'} do Pezinho neste mês."
