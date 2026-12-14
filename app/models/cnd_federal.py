"""Modelo ORM para cache e PDF oficial da CND Federal Pessoa Física (RFB/PGFN · CPF)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Integer, LargeBinary, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class CndFederalConsultation(Base):
    """Cache persistente da CND Federal (CPF) emitida via Infosimples ou anexada manualmente (0 créditos)."""

    __tablename__ = "cnd_federal_consultations"
    __table_args__ = (UniqueConstraint("organization_id", "doc_hash", name="uq_cnd_federal_org_doc"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    doc_hash: Mapped[str] = mapped_column(String(64), index=True)  # HMAC-SHA256 do CPF (nunca texto plano)
    doc_masked: Mapped[str] = mapped_column(String(24), default="")
    status: Mapped[str] = mapped_column(String(32), default="negativa")  # negativa | positiva_com_efeitos | positiva
    conseguiu_emitir: Mapped[bool] = mapped_column(Boolean, default=False)
    certidao_codigo: Mapped[str] = mapped_column(String(80), default="")
    emissao_data: Mapped[str] = mapped_column(String(20), default="")
    validade_data: Mapped[str] = mapped_column(String(20), default="")
    situacao: Mapped[str] = mapped_column(String(120), default="")
    mensagem: Mapped[str] = mapped_column(String(400), default="")
    payload: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    receipt_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    receipt_content_type: Mapped[str] = mapped_column(String(80), default="")
    receipt_filename: Mapped[str] = mapped_column(String(160), default="")
    infosimples_code: Mapped[int] = mapped_column(Integer, default=0)
    credits_charged: Mapped[int] = mapped_column(Integer, default=0)
    price_brl: Mapped[str] = mapped_column(String(20), default="0.00")
    consent_confirmed: Mapped[bool] = mapped_column(Boolean, default=True)
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    consulted_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime, index=True)
