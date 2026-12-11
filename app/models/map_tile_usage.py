from datetime import date

from sqlalchemy import Date, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class MapTileUsage(Base):
    """Pedaços (tiles) de mapa pagos baixados por dia e fornecedor — controle da franquia gratuita."""

    __tablename__ = "map_tile_usage"

    day: Mapped[date] = mapped_column(Date, primary_key=True)
    provider: Mapped[str] = mapped_column(String(30), primary_key=True)
    tiles: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    blocked: Mapped[int] = mapped_column(Integer, nullable=False, default=0)  # 1 = Google recusou (cota esgotada)
