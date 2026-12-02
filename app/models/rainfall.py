import uuid as uuid_lib
from datetime import date, datetime

from sqlalchemy import Date, DateTime, ForeignKey, Index, Integer, Numeric, String, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class RainfallRecord(Base):
    __tablename__ = "rainfall_records"
    __table_args__ = (Index("ux_rainfall_records_uuid", "uuid", unique=True),)

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id"), nullable=False)
    plot_id: Mapped[int | None] = mapped_column(ForeignKey("plots.id", ondelete="SET NULL"), nullable=True)
    rainfall_date: Mapped[date] = mapped_column(Date, nullable=False)
    millimeters: Mapped[float] = mapped_column(Numeric(10, 2), nullable=False)
    source: Mapped[str] = mapped_column(String(120), nullable=True)
    notes: Mapped[str] = mapped_column(Text, nullable=True)
    # Sincronizacao com o app (colunas criadas pelo Alembic; no PostgreSQL, gatilhos mantem version/updated_at).
    uuid: Mapped[uuid_lib.UUID] = mapped_column(Uuid, nullable=False, default=uuid_lib.uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    farm = relationship("Farm", back_populates="rainfalls")
    plot = relationship("Plot")
