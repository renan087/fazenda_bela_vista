"""Carteira de créditos pré-pagos do SiSGeo (ASTEC / organizações) para certidões oficiais pagas."""

from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class SisgeoCreditWallet(Base):
    """Saldo atual de créditos de certidões oficiais por organização."""

    __tablename__ = "sisgeo_credit_wallets"
    __table_args__ = (
        UniqueConstraint("organization_id", name="uq_sisgeo_credit_wallets_org"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True
    )
    balance: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_purchased: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_consumed: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class SisgeoCreditLedger(Base):
    """Extrato imutável de compras, consumos, estornos e ajustes de créditos da ASTEC."""

    __tablename__ = "sisgeo_credit_ledger"
    __table_args__ = (
        Index("ix_sisgeo_credit_ledger_org_created", "organization_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True
    )
    delta: Mapped[int] = mapped_column(Integer, nullable=False)  # positivo = crédito; negativo = consumo
    balance_after: Mapped[int] = mapped_column(Integer, nullable=False)
    kind: Mapped[str] = mapped_column(String(24), nullable=False)  # compra | consumo | estorno | ajuste_admin
    service: Mapped[str] = mapped_column(String(48), default="")  # ex.: ibama_cne, caf_ufpa
    reference_id: Mapped[str] = mapped_column(String(80), default="")
    description: Mapped[str] = mapped_column(String(240), default="")
    actor_email: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), index=True)
