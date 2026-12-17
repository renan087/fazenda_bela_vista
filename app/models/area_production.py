"""Produção agropecuária do cliente no SiSGeo (pecuária): uma produção por ano e forma de exploração, e as planilhas de custo e receita da empresa."""

from datetime import date, datetime

from sqlalchemy import JSON, Date, DateTime, ForeignKey, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class AreaProduction(Base):
    """Uma produção: o ano, a forma de exploração, quantos animais da unidade (vacas, bezerros…) e os imóveis com a área de cada um."""

    __tablename__ = "area_productions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    year: Mapped[int] = mapped_column(Integer, index=True)
    form: Mapped[str] = mapped_column(String(20))  # chave da forma de exploração (cria, cc, leite…)
    quantity: Mapped[int] = mapped_column(Integer)
    cycle_start: Mapped[date] = mapped_column(Date)
    cycle_end: Mapped[date] = mapped_column(Date)
    places: Mapped[list | None] = mapped_column(JSON, nullable=True)  # [{id, name, ha, ua}], o nome guardado para continuar legível se o imóvel sair
    model: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # {"nv": "m", "mo": "fam", "m": {...}}: cópia do modelo da planilha usada
    report: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # o que o técnico completou no laudo (tecnologia, origem dos imóveis, custos, RT…)
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaProductionSheet(Base):
    """Planilhas de custo e receita da empresa: preços por ano e quantidades por cabeça. Uma linha por empresa (ou por técnico sem empresa)."""

    __tablename__ = "area_production_sheets"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    data: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # {"anos": {"2026": {...preços}}, "ins": [...], "srv": [...]}
    created_by: Mapped[str] = mapped_column(String(255), default="")
    updated_by: Mapped[str] = mapped_column(String(255), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaPastureSetup(Base):
    """Capacidade dos pastos. Com imóvel: o capim, o estado e a adubação de cada pasto, o cenário e o sistema escolhidos pelo técnico.
    Sem imóvel (property_id vazio): o teto de UA/ha por sistema que a empresa usa na região."""

    __tablename__ = "area_pasture_setups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), nullable=True, index=True)
    data: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    updated_by: Mapped[str] = mapped_column(String(255), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())
