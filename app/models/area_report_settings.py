"""Configurações dos laudos do SiSGeo (aba Laudos das Configurações) e os números que cada laudo já recebeu."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Integer, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class AreaReportSettings(Base):
    """Uma por empresa: prefixo da numeração, rodapé e o modelo de cada tipo de laudo (partes e texto final)."""

    __tablename__ = "area_report_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    prefix: Mapped[str] = mapped_column(String(10), default="LA")
    footer: Mapped[bool] = mapped_column(Boolean, default=True)
    models: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # {tipo: {"partes": {chave: bool}, "texto": str | None}}
    created_by: Mapped[str] = mapped_column(String(255), default="", index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaReportNumber(Base):
    """Número dado a um laudo. Com referência (mesma produção, mesmo imóvel no ano), o laudo gerado de novo guarda o número."""

    __tablename__ = "area_report_numbers"
    __table_args__ = (UniqueConstraint("organization_id", "created_by", "year", "sequence", name="uq_area_report_number"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    kind: Mapped[str] = mapped_column(String(20))
    ref: Mapped[str] = mapped_column(String(80), default="", index=True)
    year: Mapped[int] = mapped_column(Integer)
    sequence: Mapped[int] = mapped_column(Integer)
    number: Mapped[str] = mapped_column(String(20))
    created_by: Mapped[str] = mapped_column(String(255), default="", index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
