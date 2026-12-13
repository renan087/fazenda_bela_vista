"""Cache persistente e auditoria LGPD da Certidão Negativa de Embargos (CNE) do IBAMA."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class IbamaCneConsultation(Base):
    """Cache persistente de CNE oficial do IBAMA (PDF + metadados) por organização e HMAC-SHA256 do CPF/CNPJ."""

    __tablename__ = "ibama_cne_consultations"
    __table_args__ = (
        UniqueConstraint("organization_id", "doc_hash", name="uq_ibama_cne_org_doc"),
        Index("ix_ibama_cne_org_doc", "organization_id", "doc_hash"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True
    )
    doc_hash: Mapped[str] = mapped_column(String(64), index=True)
    doc_type: Mapped[str] = mapped_column(String(8), default="cpf")  # cpf | cnpj
    doc_masked: Mapped[str] = mapped_column(String(24), default="")
    status: Mapped[str] = mapped_column(String(32), default="negativa")  # negativa | positiva | nao_emitida
    conseguiu_emitir: Mapped[bool] = mapped_column(Boolean, default=False)
    numero_certidao: Mapped[str] = mapped_column(String(80), default="")
    emissao_data: Mapped[str] = mapped_column(String(20), default="")
    validade_data: Mapped[str] = mapped_column(String(20), default="")
    interessado: Mapped[str] = mapped_column(String(180), default="")
    mensagem: Mapped[str] = mapped_column(String(400), default="")
    payload: Mapped[dict] = mapped_column(JSON, default=dict)
    receipt_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    receipt_content_type: Mapped[str] = mapped_column(String(80), default="")
    receipt_filename: Mapped[str] = mapped_column(String(160), default="")
    infosimples_code: Mapped[int] = mapped_column(Integer, default=200)
    credits_charged: Mapped[int] = mapped_column(Integer, default=0)
    price_brl: Mapped[float] = mapped_column(Float, default=0.0)
    consent_confirmed: Mapped[bool] = mapped_column(Boolean, default=True)
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    consulted_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())
