"""Pecuária (etapa 1): pastos e piquetes, lotes, animais e movimentações.

Tabelas criadas pelo Alembic (``info={"managed_by": "alembic"}``, migration 0010). Já nascem com
``uuid`` e ``version`` porque o app do curral vai sincronizar o rebanho; os gatilhos de
``sync_changes`` entram quando o módulo chegar ao app.

A categoria do animal (bezerro, novilha, vaca, garrote, boi, touro) não é gravada: sai da idade,
do sexo e de dois sinais (já pariu, é reprodutor). Regras em app/services/livestock_herd.py.
"""

from __future__ import annotations

import uuid as uuid_lib
from datetime import date, datetime

from sqlalchemy import Boolean, Column, Date, DateTime, ForeignKey, Index, Integer, Numeric, String, Table, Text, UniqueConstraint, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

ALEMBIC = {"managed_by": "alembic"}


class _Sync:
    uuid: Mapped[uuid_lib.UUID] = mapped_column(Uuid, nullable=False, default=uuid_lib.uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class LivestockPasture(_Sync, Base):
    __tablename__ = "livestock_pastures"
    __table_args__ = (UniqueConstraint("farm_id", "name", name="uq_livestock_pastures_farm_name"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    grass: Mapped[str | None] = mapped_column(String(80), nullable=True)
    area_ha: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    capacity_ua_ha: Mapped[float | None] = mapped_column(Numeric(6, 2), nullable=True)
    water: Mapped[str | None] = mapped_column(String(40), nullable=True)
    boundary_geojson: Mapped[str | None] = mapped_column(Text, nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="true")


class LivestockLot(_Sync, Base):
    __tablename__ = "livestock_lots"
    __table_args__ = (UniqueConstraint("farm_id", "name", name="uq_livestock_lots_farm_name"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    description: Mapped[str | None] = mapped_column(String(200), nullable=True)
    pasture_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="SET NULL"), nullable=True, index=True)
    pasture_since: Mapped[date | None] = mapped_column(Date, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="true")

    pasture = relationship("LivestockPasture")


class LivestockAnimal(_Sync, Base):
    __tablename__ = "livestock_animals"
    __table_args__ = (Index("ix_livestock_animals_farm_tag", "farm_id", "tag"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    tag: Mapped[str | None] = mapped_column(String(30), nullable=True)  # brinco
    sisbov: Mapped[str | None] = mapped_column(String(30), nullable=True)
    sex: Mapped[str] = mapped_column(String(1), nullable=False)  # F ou M
    birth_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    birth_estimated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    category_hint: Mapped[str | None] = mapped_column(String(20), nullable=True)  # quando não há nascimento
    breed: Mapped[str | None] = mapped_column(String(60), nullable=True)
    marks: Mapped[str | None] = mapped_column(String(160), nullable=True)  # pelagem e sinais
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True, index=True)
    pasture_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="SET NULL"), nullable=True, index=True)
    mother_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_animals.id", ondelete="SET NULL"), nullable=True, index=True)
    mother_tag: Mapped[str | None] = mapped_column(String(30), nullable=True)  # mãe fora do sistema
    father: Mapped[str | None] = mapped_column(String(80), nullable=True)
    origin: Mapped[str] = mapped_column(String(20), nullable=False, default="existente")  # nascido, comprado, existente
    is_breeder: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    has_calved: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ativo", index=True)  # ativo, morto, transferido
    exit_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    exit_cause: Mapped[str | None] = mapped_column(String(80), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)

    lot = relationship("LivestockLot")
    pasture = relationship("LivestockPasture")


livestock_movement_animals = Table(
    "livestock_movement_animals",
    Base.metadata,
    Column("movement_id", ForeignKey("livestock_movements.id", ondelete="CASCADE"), primary_key=True),
    Column("animal_id", ForeignKey("livestock_animals.id", ondelete="CASCADE"), primary_key=True, index=True),
    info=ALEMBIC,
)


class LivestockMovement(_Sync, Base):
    """Nascimento, morte, troca de pasto, troca de lote, transferência ou entrada de animais."""

    __tablename__ = "livestock_movements"
    __table_args__ = (Index("ix_livestock_movements_farm_date", "farm_id", "move_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    kind: Mapped[str] = mapped_column(String(20), nullable=False)
    move_date: Mapped[date] = mapped_column(Date, nullable=False)
    head_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    from_pasture_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="SET NULL"), nullable=True, index=True)
    to_pasture_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="SET NULL"), nullable=True, index=True)
    from_lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    to_lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    to_farm_id: Mapped[int | None] = mapped_column(ForeignKey("farms.id", ondelete="SET NULL"), nullable=True)
    destination: Mapped[str | None] = mapped_column(String(160), nullable=True)
    gta_number: Mapped[str | None] = mapped_column(String(40), nullable=True)
    cause: Mapped[str | None] = mapped_column(String(80), nullable=True)
    details: Mapped[str | None] = mapped_column(String(300), nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)

    animals = relationship("LivestockAnimal", secondary=livestock_movement_animals)
