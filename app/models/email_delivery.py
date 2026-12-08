"""Registro dos envios de e-mail por provedor (Amazon SES), supressões e eventos recebidos do SNS.

- EmailDelivery: um envio aceito pelo provedor, com o MessageId devolvido. Os eventos do SES (entrega, devolução,
  reclamação…) atualizam a situação sem nunca voltar atrás (ordem de gravidade, ver email_events.RANK).
- EmailSuppression: endereços que não recebem mais Marketing (devolução permanente ou reclamação de spam).
- EmailRateSlot: a vez do próximo envio por "balde" (total e Marketing), no banco — vale para todos os workers e
  sobrevive a reinícios (email_delivery._RateLimiter).
- EmailWebhookEvent: cada notificação do SNS processada (MessageId do SNS único) — torna o webhook idempotente.
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class EmailDelivery(Base):
    __tablename__ = "email_deliveries"

    id: Mapped[int] = mapped_column(primary_key=True)
    provider: Mapped[str] = mapped_column(String(12), nullable=False)
    provider_message_id: Mapped[str] = mapped_column(String(160), nullable=False, unique=True, index=True)
    category: Mapped[str] = mapped_column(String(20), nullable=False, default="transacional")
    context: Mapped[str] = mapped_column(String(60), nullable=False, default="", server_default="")
    recipient: Mapped[str] = mapped_column(String(254), nullable=False, index=True)
    marketing_message_id: Mapped[int | None] = mapped_column(
        ForeignKey("marketing_messages.id", ondelete="SET NULL"), nullable=True, index=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="enviado", server_default="enviado")
    status_rank: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    status_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    bounce_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    detail: Mapped[str | None] = mapped_column(String(300), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class EmailSuppression(Base):
    __tablename__ = "email_suppressions"

    id: Mapped[int] = mapped_column(primary_key=True)
    email: Mapped[str] = mapped_column(String(254), nullable=False, unique=True, index=True)
    reason: Mapped[str] = mapped_column(String(30), nullable=False)  # devolucao_permanente | reclamacao
    detail: Mapped[str | None] = mapped_column(String(300), nullable=True)
    provider_message_id: Mapped[str | None] = mapped_column(String(160), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class EmailWebhookEvent(Base):
    __tablename__ = "email_webhook_events"

    id: Mapped[int] = mapped_column(primary_key=True)
    sns_message_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True, index=True)
    kind: Mapped[str] = mapped_column(String(40), nullable=False)
    provider_message_id: Mapped[str | None] = mapped_column(String(160), nullable=True, index=True)
    outcome: Mapped[str] = mapped_column(String(40), nullable=False, default="", server_default="")
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class EmailRateSlot(Base):
    __tablename__ = "email_rate_slots"

    bucket: Mapped[str] = mapped_column(String(20), primary_key=True)
    next_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
