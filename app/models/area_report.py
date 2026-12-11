from datetime import datetime

from sqlalchemy import JSON, DateTime, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class AreaReport(Base):
    """Laudo em PDF da Análise de área: número, código de verificação e resumo do que foi emitido."""

    __tablename__ = "area_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    year: Mapped[int] = mapped_column(Integer, index=True)
    sequence: Mapped[int] = mapped_column(Integer)
    code: Mapped[str] = mapped_column(String(12), unique=True, index=True)
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    summary: Mapped[dict] = mapped_column(JSON, default=dict)

    @property
    def number(self) -> str:
        return f"{self.year}-{self.sequence:04d}"
