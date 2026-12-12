from datetime import datetime

from sqlalchemy import JSON, BigInteger, Boolean, DateTime, Float, Integer, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class AreaCacheBlock(Base):
    """SiSGeo (experimental): bloco de 0,1° com as composições de um ano gravado no Earth Engine.

    A linha é criada antes de a gravação começar (status "gerando"): a chave única impede duas gravações do mesmo bloco,
    e o nome da operação do Earth Engine fica salvo para retomar o acompanhamento depois de reinícios do servidor."""

    __tablename__ = "sisgeo_cache_blocks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    key: Mapped[str] = mapped_column(String(80), nullable=False, unique=True, index=True)  # versão_ano_radar_coluna_linha
    col: Mapped[int] = mapped_column(Integer, nullable=False)
    row: Mapped[int] = mapped_column(Integer, nullable=False)
    year: Mapped[int] = mapped_column(Integer, nullable=False)
    version: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    radar: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, index=True)  # gerando | pronto | falhou | expirado | invalido
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    asset: Mapped[str | None] = mapped_column(String(240), nullable=True)
    operation: Mapped[str | None] = mapped_column(String(240), nullable=True)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    eecu_export: Mapped[float | None] = mapped_column(Float, nullable=True)  # EECU·s da gravação (lote)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    hits: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class AreaCacheUse(Base):
    """SiSGeo (experimental): cada conferência do motor 4 com cache — de onde vieram as composições e quanto custou."""

    __tablename__ = "sisgeo_cache_uses"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    mode: Mapped[str] = mapped_column(String(12), nullable=False, index=True)  # cache | normal | reserva (cache falhou → normal)
    blocks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started: Mapped[int] = mapped_column(Integer, nullable=False, default=0)  # gravações disparadas por esta conferência
    eecu_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    area_ha: Mapped[float | None] = mapped_column(Float, nullable=True)
    note: Mapped[str | None] = mapped_column(String(240), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), index=True)


class MapbiomasAlertCache(Base):
    """Alertas do MapBiomas já consultados para um perímetro (dados públicos, guardados por 7 dias)."""

    __tablename__ = "mapbiomas_alert_cache"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)  # sha256 do retângulo + CAR
    payload: Mapped[list] = mapped_column(JSON, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
