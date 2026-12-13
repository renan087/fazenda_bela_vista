from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Integer, LargeBinary, String, UniqueConstraint
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base
from app.models import area_record, area_report  # noqa: F401  (tabelas ligadas a esta)


class SisgeoAnalysisPart(Base):
    """SiSGeo: última análise de um perímetro, uma linha por parte (uso, relevo, solo…), para abrir o imóvel sem refazer tudo.

    Cada parte chega por um pedido diferente e ao mesmo tempo: separadas, uma não apaga a outra."""

    __tablename__ = "sisgeo_analysis_parts"
    __table_args__ = (UniqueConstraint("owner", "geometry_key", "part", name="uq_sisgeo_analysis_parts"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    owner: Mapped[str] = mapped_column(String(255), nullable=False)  # e-mail em minúsculas: cada um vê só o que é seu, como nos imóveis
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), nullable=True, index=True)
    geometry_key: Mapped[str] = mapped_column(String(64), nullable=False)
    part: Mapped[str] = mapped_column(String(16), nullable=False)
    data: Mapped[bytes] = deferred(mapped_column(LargeBinary, nullable=False))  # JSON compactado (gzip)
    analyzed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
