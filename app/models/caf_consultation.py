"""Cache persistente e auditoria LGPD das consultas ao CAF (MDA) via API Infosimples."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class CafConsultation(Base):
    """Cache persistente de resultado da consulta CAF/UFPA por organização e hash do CPF."""

    __tablename__ = "caf_consultations"
    __table_args__ = (
        UniqueConstraint("organization_id", "cpf_hash", name="uq_caf_consultations_org_cpf"),
        Index("ix_caf_consultations_org_cpf", "organization_id", "cpf_hash"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True
    )
    cpf_hash: Mapped[str] = mapped_column(String(64), index=True)
    cpf_masked: Mapped[str] = mapped_column(String(20), default="")
    status: Mapped[str] = mapped_column(String(32), default="nao_encontrado")  # encontrado | nao_encontrado
    numero_ufpa: Mapped[str] = mapped_column(String(64), default="")
    situacao: Mapped[str] = mapped_column(String(40), default="")
    enquadramento_pronaf: Mapped[str] = mapped_column(String(80), default="")
    data_validade: Mapped[str] = mapped_column(String(20), default="")
    payload: Mapped[dict] = mapped_column(JSON, default=dict)
    receipt_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    receipt_content_type: Mapped[str] = mapped_column(String(80), default="")
    receipt_filename: Mapped[str] = mapped_column(String(160), default="")
    infosimples_code: Mapped[int] = mapped_column(Integer, default=200)
    billable: Mapped[bool] = mapped_column(Boolean, default=False)
    price_brl: Mapped[float] = mapped_column(Float, default=0.0)
    consent_confirmed: Mapped[bool] = mapped_column(Boolean, default=True)
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    consulted_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CafConsultationLog(Base):
    """Trilha de auditoria LGPD e controle mensal de custos das consultas CAF/Infosimples."""

    __tablename__ = "caf_consultation_logs"
    __table_args__ = (
        Index("ix_caf_logs_org_created", "organization_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True
    )
    cpf_hash: Mapped[str] = mapped_column(String(64), index=True)
    cpf_masked: Mapped[str] = mapped_column(String(20), default="")
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    consent_confirmed: Mapped[bool] = mapped_column(Boolean, default=False)
    cache_hit: Mapped[bool] = mapped_column(Boolean, default=False)
    billable: Mapped[bool] = mapped_column(Boolean, default=False)
    price_brl: Mapped[float] = mapped_column(Float, default=0.0)
    infosimples_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), index=True)
