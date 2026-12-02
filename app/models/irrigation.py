import uuid as uuid_lib
from datetime import date, datetime

from sqlalchemy import Date, DateTime, ForeignKey, Index, Integer, Numeric, String, Text, Uuid, event, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class IrrigationRecord(Base):
    __tablename__ = "irrigation_records"
    __table_args__ = (Index("ux_irrigation_records_uuid", "uuid", unique=True),)

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    plot_id: Mapped[int] = mapped_column(ForeignKey("plots.id"), nullable=False)
    irrigation_date: Mapped[date] = mapped_column(Date, nullable=False)
    volume_liters: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    duration_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    origin: Mapped[str] = mapped_column(String(40), nullable=False, default="manual")
    reference_type: Mapped[str] = mapped_column(String(40), nullable=True)
    reference_id: Mapped[int] = mapped_column(Integer, nullable=True)
    notes: Mapped[str] = mapped_column(Text, nullable=True)
    # Sincronização com o app (Alembic 0003; no PostgreSQL, gatilhos mantêm version/updated_at e farm_id).
    farm_id: Mapped[int | None] = mapped_column(ForeignKey("farms.id", ondelete="SET NULL"), nullable=True, index=True)
    uuid: Mapped[uuid_lib.UUID] = mapped_column(Uuid, nullable=False, default=uuid_lib.uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    plot = relationship("Plot", back_populates="irrigations")


@event.listens_for(IrrigationRecord, "before_insert")
@event.listens_for(IrrigationRecord, "before_update")
def _irrigation_farm(mapper, connection, target):  # noqa: ARG001
    """Fazenda da irrigação = fazenda do setor (no PostgreSQL um gatilho faz o mesmo; aqui vale para qualquer banco)."""
    if target.plot_id is not None:
        farm_id = connection.execute(text("SELECT farm_id FROM plots WHERE id = :id"), {"id": target.plot_id}).scalar()
        if farm_id is not None:
            target.farm_id = farm_id
