"""Peça usada numa manutenção: do estoque (gera saída no estoque, sem despesa) ou comprada fora."""
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Numeric, String, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class EquipmentMaintenancePart(Base):
    __tablename__ = "equipment_maintenance_parts"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    maintenance_id: Mapped[int] = mapped_column(ForeignKey("equipment_maintenances.id", ondelete="CASCADE"), nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(20), nullable=False, default="fora")  # estoque | fora
    input_id: Mapped[int | None] = mapped_column(ForeignKey("input_catalog.id", ondelete="SET NULL"), nullable=True)
    stock_output_id: Mapped[int | None] = mapped_column(ForeignKey("stock_outputs.id", ondelete="SET NULL"), nullable=True)
    description: Mapped[str] = mapped_column(String(220), nullable=False)
    quantity: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    unit: Mapped[str | None] = mapped_column(String(20), nullable=True)
    unit_cost: Mapped[float | None] = mapped_column(Numeric(12, 4), nullable=True)
    total_cost: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    maintenance = relationship("EquipmentMaintenance", back_populates="parts")
