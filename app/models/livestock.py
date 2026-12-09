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
    target_weight_kg: Mapped[float | None] = mapped_column(Numeric(6, 1), nullable=True)  # meta de abate (etapa 2)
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


# ---------------------------------------------------------------- Etapa 2: curral (migration 0011)


class LivestockProduct(_Sync, Base):
    """Como um insumo do estoque é usado no gado: dose, carência e reforço (um por insumo na organização)."""

    __tablename__ = "livestock_products"
    __table_args__ = (UniqueConstraint("organization_id", "input_id", name="uq_livestock_products_org_input"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    input_id: Mapped[int] = mapped_column(ForeignKey("input_catalog.id", ondelete="CASCADE"), nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(20), nullable=False, default="vacina")  # vacina, vermifugo, remedio, outro
    dose_mode: Mapped[str] = mapped_column(String(10), nullable=False, default="fixa")  # fixa | peso
    dose_ml: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)
    dose_per_kg: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)  # dose_ml a cada X kg
    withdrawal_days: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    booster_days: Mapped[int | None] = mapped_column(Integer, nullable=True)
    notes: Mapped[str | None] = mapped_column(String(200), nullable=True)

    input_catalog = relationship("InputCatalog")


class LivestockSession(_Sync, Base):
    """Um manejo no curral: quem passou, o que foi feito; as pesagens e aplicações apontam para ele."""

    __tablename__ = "livestock_sessions"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    session_date: Mapped[date] = mapped_column(Date, nullable=False)
    corral: Mapped[str | None] = mapped_column(String(80), nullable=True)
    lot_names: Mapped[str | None] = mapped_column(String(300), nullable=True)
    actions: Mapped[str | None] = mapped_column(String(120), nullable=True)  # pesar,vacinar,...
    head_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_cost: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockWeighing(_Sync, Base):
    __tablename__ = "livestock_weighings"
    __table_args__ = (Index("ix_livestock_weighings_animal_date", "animal_id", "weigh_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    animal_id: Mapped[int] = mapped_column(ForeignKey("livestock_animals.id", ondelete="CASCADE"), nullable=False)
    session_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_sessions.id", ondelete="SET NULL"), nullable=True, index=True)
    weigh_date: Mapped[date] = mapped_column(Date, nullable=False)
    weight_kg: Mapped[float] = mapped_column(Numeric(7, 1), nullable=False)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True, index=True)
    source: Mapped[str] = mapped_column(String(12), nullable=False, default="curral")  # curral, avulsa, balanca
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockApplication(_Sync, Base):
    __tablename__ = "livestock_applications"
    __table_args__ = (Index("ix_livestock_applications_animal_date", "animal_id", "applied_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    animal_id: Mapped[int] = mapped_column(ForeignKey("livestock_animals.id", ondelete="CASCADE"), nullable=False)
    session_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_sessions.id", ondelete="SET NULL"), nullable=True, index=True)
    product_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_products.id", ondelete="SET NULL"), nullable=True, index=True)
    product_name: Mapped[str] = mapped_column(String(160), nullable=False)
    applied_date: Mapped[date] = mapped_column(Date, nullable=False)
    dose: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)
    dose_unit: Mapped[str] = mapped_column(String(10), nullable=False, default="ml")
    reason: Mapped[str | None] = mapped_column(String(160), nullable=True)
    withdrawal_until: Mapped[date | None] = mapped_column(Date, nullable=True, index=True)
    cost: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True, index=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockHealthTask(_Sync, Base):
    """Algo marcado para fazer (reforço de vacina, tratamento a repetir)."""

    __tablename__ = "livestock_health_tasks"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    title: Mapped[str] = mapped_column(String(160), nullable=False)
    due_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    product_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_products.id", ondelete="SET NULL"), nullable=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    head_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    session_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_sessions.id", ondelete="SET NULL"), nullable=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="pendente")  # pendente, feito, cancelado
    notes: Mapped[str | None] = mapped_column(String(200), nullable=True)


class LivestockHealthRule(_Sync, Base):
    """Regra da fazenda para o calendário: o que aplicar, em quem e em quais meses."""

    __tablename__ = "livestock_health_rules"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    title: Mapped[str] = mapped_column(String(160), nullable=False)
    product_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_products.id", ondelete="SET NULL"), nullable=True)
    months: Mapped[str] = mapped_column(String(40), nullable=False)  # "2,5,9"
    day: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    target: Mapped[str] = mapped_column(String(20), nullable=False, default="todos")  # todos | lotes | categorias
    target_values: Mapped[str | None] = mapped_column(String(200), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="true")
