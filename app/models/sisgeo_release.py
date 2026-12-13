from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, func, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

_OPEN = text("ended_at IS NULL")


class SisgeoRelease(Base):
    """SiSGeo liberado pela equipe para uma conta do SiSFarm, sem mexer no plano nem na cobrança.

    Vale até ser encerrado (ended_at). Cada liberação é uma linha; as encerradas ficam como histórico."""

    __tablename__ = "sisgeo_releases"
    __table_args__ = (
        Index("uq_sisgeo_releases_open", "organization_id", unique=True, postgresql_where=_OPEN, sqlite_where=_OPEN),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    ended_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    organization = relationship("Organization")
