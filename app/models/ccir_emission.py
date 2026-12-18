"""Emissão do CCIR pelo SiSGeo (SNCR via Infosimples): situação da taxa, boleto e auditoria da cobrança em créditos."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Integer, LargeBinary, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class CcirEmission(Base):
    """Última emissão do CCIR de um imóvel. Com a taxa paga o PDF vai para os documentos do imóvel; em aberto, fica o boleto."""

    __tablename__ = "ccir_emissions"
    __table_args__ = (UniqueConstraint("organization_id", "property_id", name="uq_ccir_emission_org_prop"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, index=True)
    codigo_imovel: Mapped[str] = mapped_column(String(24), default="")
    numero_ccir: Mapped[str] = mapped_column(String(40), default="")
    situacao_ccir: Mapped[str] = mapped_column(String(80), default="")
    situacao_pagamento: Mapped[str] = mapped_column(String(80), default="")
    pago: Mapped[bool] = mapped_column(Boolean, default=False)
    valor_total: Mapped[str] = mapped_column(String(40), default="")
    valor_total_num: Mapped[float] = mapped_column(Float, default=0.0)
    vencimento: Mapped[str] = mapped_column(String(20), default="")
    data_geracao: Mapped[str] = mapped_column(String(20), default="")
    numero_autenticidade: Mapped[str] = mapped_column(String(60), default="")
    payload: Mapped[dict] = mapped_column(JSON, default=dict)
    ccir_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    boleto_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    has_ccir: Mapped[bool] = mapped_column(Boolean, default=False)
    has_boleto: Mapped[bool] = mapped_column(Boolean, default=False)
    credits_charged: Mapped[int] = mapped_column(Integer, default=0)
    price_brl: Mapped[float] = mapped_column(Float, default=0.0)
    consent_confirmed: Mapped[bool] = mapped_column(Boolean, default=True)
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    consulted_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())
