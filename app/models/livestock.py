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

from sqlalchemy import Boolean, Column, Date, DateTime, ForeignKey, Index, Integer, LargeBinary, Numeric, String, Table, Text, UniqueConstraint, Uuid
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
    occupation_days: Mapped[int | None] = mapped_column(Integer, nullable=True)  # vazio: pelo capim
    rest_days: Mapped[int | None] = mapped_column(Integer, nullable=True)
    continuous: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")  # pastejo contínuo
    deferred_until: Mapped[date | None] = mapped_column(Date, nullable=True)  # vedado para a seca até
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
    id_device: Mapped[str | None] = mapped_column(String(20), nullable=True)  # número oficial: brinco_botton, botton, brinco
    id_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    sex: Mapped[str] = mapped_column(String(1), nullable=False)  # F ou M
    birth_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    birth_estimated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    category_hint: Mapped[str | None] = mapped_column(String(20), nullable=True)  # quando não há nascimento, ou a escolhida
    category_fixed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")  # escolhida pelo produtor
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
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ativo", index=True)  # ativo, morto, transferido, vendido
    exit_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    exit_cause: Mapped[str | None] = mapped_column(String(80), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    entry_cost: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)  # custo de compra por cabeça (etapa 3)
    purchase_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_purchases.id", ondelete="SET NULL"), nullable=True, index=True)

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


# ---------------------------------------------------------------- Etapa 3: compra e venda (migration 0012)


class LivestockPurchase(_Sync, Base):
    """Compra de gado: o que chegou, quanto custou e para onde foi."""

    __tablename__ = "livestock_purchases"
    __table_args__ = (Index("ix_livestock_purchases_farm_date", "farm_id", "arrival_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    arrival_date: Mapped[date] = mapped_column(Date, nullable=False)
    seller_name: Mapped[str] = mapped_column(String(180), nullable=False)
    seller_city: Mapped[str | None] = mapped_column(String(120), nullable=True)
    description: Mapped[str | None] = mapped_column(String(160), nullable=True)
    categories: Mapped[str] = mapped_column(Text, nullable=False, default="[]")  # [{"cat","sex","heads","kg"}]
    head_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_kg: Mapped[float | None] = mapped_column(Numeric(12, 1), nullable=True)
    price_mode: Mapped[str] = mapped_column(String(10), nullable=False, default="kg")  # kg, arroba, cabeca
    price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    animals_value: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    freight: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False, default=0)
    commission: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False, default=0)
    total_cost: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    installments: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    first_due: Mapped[date | None] = mapped_column(Date, nullable=True)
    gta_number: Mapped[str | None] = mapped_column(String(40), nullable=True)
    gta_series: Mapped[str | None] = mapped_column(String(10), nullable=True)
    nfe_number: Mapped[str | None] = mapped_column(String(60), nullable=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    pasture_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="SET NULL"), nullable=True)
    quarantine_until: Mapped[date | None] = mapped_column(Date, nullable=True)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    freight_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockSale(_Sync, Base):
    """Venda de gado: animais, comprador, preço, GTA, nota e, no abate, o fechamento pelo romaneio."""

    __tablename__ = "livestock_sales"
    __table_args__ = (Index("ix_livestock_sales_farm_date", "farm_id", "sale_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    sale_date: Mapped[date] = mapped_column(Date, nullable=False)  # embarque
    buyer_id: Mapped[int | None] = mapped_column(ForeignKey("coffee_buyers.id", ondelete="SET NULL"), nullable=True)
    buyer_name: Mapped[str] = mapped_column(String(180), nullable=False)
    buyer_city: Mapped[str | None] = mapped_column(String(120), nullable=True)
    purpose: Mapped[str] = mapped_column(String(12), nullable=False, default="abate")  # abate, recria, reproducao
    price_mode: Mapped[str] = mapped_column(String(10), nullable=False, default="arroba")  # arroba (carcaça), kg (vivo), cabeca
    price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    yield_pct: Mapped[float | None] = mapped_column(Numeric(5, 2), nullable=True)
    funrural_pct: Mapped[float] = mapped_column(Numeric(5, 2), nullable=False, default=0)
    head_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    live_kg: Mapped[float | None] = mapped_column(Numeric(12, 1), nullable=True)
    gross: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    net: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    estimated_net: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    carcass_kg: Mapped[float | None] = mapped_column(Numeric(12, 1), nullable=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="fechada")  # romaneio (esperando), fechada
    closed_on: Mapped[date | None] = mapped_column(Date, nullable=True)
    due_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    gta_number: Mapped[str | None] = mapped_column(String(40), nullable=True)
    gta_series: Mapped[str | None] = mapped_column(String(10), nullable=True)
    gta_valid_until: Mapped[date | None] = mapped_column(Date, nullable=True)
    nfe_number: Mapped[str | None] = mapped_column(String(60), nullable=True)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)

    items = relationship("LivestockSaleItem", cascade="all, delete-orphan", order_by="LivestockSaleItem.id")


class LivestockSaleItem(_Sync, Base):
    __tablename__ = "livestock_sale_items"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    sale_id: Mapped[int] = mapped_column(ForeignKey("livestock_sales.id", ondelete="CASCADE"), nullable=False, index=True)
    animal_id: Mapped[int] = mapped_column(ForeignKey("livestock_animals.id", ondelete="CASCADE"), nullable=False, index=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    live_kg: Mapped[float | None] = mapped_column(Numeric(7, 1), nullable=True)
    carcass_kg: Mapped[float | None] = mapped_column(Numeric(7, 1), nullable=True)
    grading: Mapped[str | None] = mapped_column(String(80), nullable=True)  # tipificação do frigorífico

    animal = relationship("LivestockAnimal")


class LivestockDocument(Base):
    """PDF da GTA, da nota ou do romaneio. Fica fora da sincronização do app (arquivo pesado)."""

    __tablename__ = "livestock_documents"
    __table_args__ = (Index("ix_livestock_documents_owner", "owner_type", "owner_id"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    owner_type: Mapped[str] = mapped_column(String(10), nullable=False)  # venda, compra
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False)
    kind: Mapped[str] = mapped_column(String(10), nullable=False)  # gta, nota, romaneio
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    content_type: Mapped[str] = mapped_column(String(120), nullable=False)
    file_data: Mapped[bytes] = mapped_column(LargeBinary, nullable=False, deferred=True)
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


# ---------------------------------------------------------------- etapa 5: reprodução (migration 0014)


class LivestockBreedingSeason(_Sync, Base):
    """Estação de monta da fazenda (ex.: novembro a fevereiro)."""

    __tablename__ = "livestock_breeding_seasons"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    starts_on: Mapped[date] = mapped_column(Date, nullable=False)
    ends_on: Mapped[date] = mapped_column(Date, nullable=False)
    notes: Mapped[str | None] = mapped_column(String(200), nullable=True)


livestock_protocol_animals = Table(
    "livestock_protocol_animals",
    Base.metadata,
    Column("protocol_id", ForeignKey("livestock_protocols.id", ondelete="CASCADE"), primary_key=True),
    Column("animal_id", ForeignKey("livestock_animals.id", ondelete="CASCADE"), primary_key=True, index=True),
    info=ALEMBIC,
)


class LivestockProtocol(_Sync, Base):
    """Protocolo de IATF (passos com datas a partir do D0) ou monta com touro, para um grupo de fêmeas."""

    __tablename__ = "livestock_protocols"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    season_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_breeding_seasons.id", ondelete="SET NULL"), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    kind: Mapped[str] = mapped_column(String(10), nullable=False, default="iatf")  # iatf | touro
    model: Mapped[str] = mapped_column(String(12), nullable=False, default="3")  # 3, 4, ressinc, touro
    d0: Mapped[date] = mapped_column(Date, nullable=False)
    steps: Mapped[str] = mapped_column(Text, nullable=False)  # JSON: [{"day": 0, "label": "...", "action": "protocolo"}]
    done: Mapped[str] = mapped_column(String(60), nullable=False, default="", server_default="")  # índices dos passos feitos: "0,1"
    semen_input_id: Mapped[int | None] = mapped_column(ForeignKey("input_catalog.id", ondelete="SET NULL"), nullable=True)
    sire: Mapped[str | None] = mapped_column(String(80), nullable=True)  # nome do sêmen ou do touro
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="ativo")  # ativo, encerrado
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)

    animals = relationship("LivestockAnimal", secondary=livestock_protocol_animals)


class LivestockBreedingEvent(_Sync, Base):
    """Inseminação, diagnóstico de prenhez, decisão sobre vazia ou desmama de um animal."""

    __tablename__ = "livestock_breeding_events"
    __table_args__ = (Index("ix_livestock_breeding_events_animal_date", "animal_id", "event_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    animal_id: Mapped[int] = mapped_column(ForeignKey("livestock_animals.id", ondelete="CASCADE"), nullable=False)
    protocol_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_protocols.id", ondelete="SET NULL"), nullable=True, index=True)
    session_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_sessions.id", ondelete="SET NULL"), nullable=True)
    kind: Mapped[str] = mapped_column(String(14), nullable=False)  # inseminacao, diagnostico, decisao, desmama
    event_date: Mapped[date] = mapped_column(Date, nullable=False)
    result: Mapped[str | None] = mapped_column(String(14), nullable=True)  # prenhe/vazia/duvidosa · ressincronizar/touro/descarte
    source: Mapped[str | None] = mapped_column(String(10), nullable=True)  # de quem é a prenhez: iatf, touro, nao_sei
    sire: Mapped[str | None] = mapped_column(String(80), nullable=True)
    ecc: Mapped[float | None] = mapped_column(Numeric(2, 1), nullable=True)  # escore corporal 1 a 5
    expected_calving: Mapped[date | None] = mapped_column(Date, nullable=True)
    weight_kg: Mapped[float | None] = mapped_column(Numeric(6, 1), nullable=True)
    notes: Mapped[str | None] = mapped_column(String(160), nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockCostShare(_Sync, Base):
    """Parte de uma despesa do Financeiro (ou saída do estoque) sem lote que coube a um lote do gado (etapa 6).
    lot_id vazio com method "fora" marca que a despesa não é do gado."""

    __tablename__ = "livestock_cost_shares"
    __table_args__ = (Index("ix_livestock_cost_shares_farm_date", "farm_id", "share_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="CASCADE"), nullable=True, index=True)
    stock_output_id: Mapped[int | None] = mapped_column(ForeignKey("stock_outputs.id", ondelete="CASCADE"), nullable=True, index=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True, index=True)
    category: Mapped[str] = mapped_column(String(20), nullable=False)  # nutricao, mao_obra, pasto, sanidade, reproducao, outros
    method: Mapped[str] = mapped_column(String(10), nullable=False)  # ua, cabeca, area, manual, fora
    share_date: Mapped[date] = mapped_column(Date, nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    heads: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockPastureCheck(_Sync, Base):
    """Altura do capim medida num pasto (na entrada, na saída do lote ou numa volta pelo pasto)."""

    __tablename__ = "livestock_pasture_checks"
    __table_args__ = (Index("ix_livestock_pasture_checks_pasture", "pasture_id", "check_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    pasture_id: Mapped[int] = mapped_column(ForeignKey("livestock_pastures.id", ondelete="CASCADE"), nullable=False)
    check_date: Mapped[date] = mapped_column(Date, nullable=False)
    height_cm: Mapped[float] = mapped_column(Numeric(5, 1), nullable=False)
    moment: Mapped[str] = mapped_column(String(10), nullable=False, default="medida")  # entrada, saida, medida
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockFeedPlan(_Sync, Base):
    """Plano de suplementação de um lote: produto do estoque e quanto por cabeça (g por dia ou g por kg de peso)."""

    __tablename__ = "livestock_feed_plans"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    lot_id: Mapped[int] = mapped_column(ForeignKey("livestock_lots.id", ondelete="CASCADE"), nullable=False, index=True)
    input_id: Mapped[int] = mapped_column(ForeignKey("input_catalog.id", ondelete="CASCADE"), nullable=False)
    mode: Mapped[str] = mapped_column(String(6), nullable=False, default="g_cab")  # g_cab (g por cabeça/dia), g_kg (g por kg de peso)
    amount: Mapped[float] = mapped_column(Numeric(8, 2), nullable=False)
    pack_kg: Mapped[float | None] = mapped_column(Numeric(8, 2), nullable=True)  # peso do saco quando o estoque é em sacos
    starts_on: Mapped[date] = mapped_column(Date, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="true")
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    lot = relationship("LivestockLot")
    input_catalog = relationship("InputCatalog")


class LivestockFeeding(_Sync, Base):
    """Abastecimento do cocho de um lote: saída do estoque (custo direto na Nutrição do lote)."""

    __tablename__ = "livestock_feedings"
    __table_args__ = (Index("ix_livestock_feedings_farm_date", "farm_id", "feed_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True, index=True)
    input_id: Mapped[int] = mapped_column(ForeignKey("input_catalog.id", ondelete="CASCADE"), nullable=False)
    stock_output_id: Mapped[int | None] = mapped_column(ForeignKey("stock_outputs.id", ondelete="SET NULL"), nullable=True)
    feed_date: Mapped[date] = mapped_column(Date, nullable=False)
    quantity: Mapped[float] = mapped_column(Numeric(10, 2), nullable=False)  # na unidade do estoque
    unit: Mapped[str] = mapped_column(String(20), nullable=False)
    kg: Mapped[float] = mapped_column(Numeric(10, 2), nullable=False)
    heads: Mapped[int] = mapped_column(Integer, nullable=False)
    cost: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    leftover: Mapped[str | None] = mapped_column(String(10), nullable=True)  # vazio, pouco, muito, molhado
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    lot = relationship("LivestockLot")
    input_catalog = relationship("InputCatalog")


class LivestockTagRange(_Sync, Base):
    """Faixa de números oficiais (brincos eletrônicos/bottons) recebida do fornecedor."""

    __tablename__ = "livestock_tag_ranges"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    first_number: Mapped[str] = mapped_column(String(20), nullable=False)
    last_number: Mapped[str] = mapped_column(String(20), nullable=False)
    device: Mapped[str] = mapped_column(String(20), nullable=False)  # brinco_botton, botton, brinco
    supplier: Mapped[str | None] = mapped_column(String(120), nullable=True)
    invoice: Mapped[str | None] = mapped_column(String(40), nullable=True)
    received_on: Mapped[date] = mapped_column(Date, nullable=False)
    unit_cost: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


class LivestockTagEvent(_Sync, Base):
    """Histórico do número oficial de um animal: colocado, perdido, trocado ou corrigido (nada é apagado)."""

    __tablename__ = "livestock_tag_events"
    __table_args__ = (Index("ix_livestock_tag_events_farm_date", "farm_id", "event_date"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    animal_id: Mapped[int] = mapped_column(ForeignKey("livestock_animals.id", ondelete="CASCADE"), nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(12), nullable=False)  # colocado, perdido, trocado, corrigido
    number: Mapped[str | None] = mapped_column(String(20), nullable=True)
    old_number: Mapped[str | None] = mapped_column(String(20), nullable=True)
    event_date: Mapped[date] = mapped_column(Date, nullable=False)
    device: Mapped[str | None] = mapped_column(String(20), nullable=True)
    range_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_tag_ranges.id", ondelete="SET NULL"), nullable=True)
    lot_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_lots.id", ondelete="SET NULL"), nullable=True)
    session_id: Mapped[int | None] = mapped_column(ForeignKey("livestock_sessions.id", ondelete="SET NULL"), nullable=True)
    cost: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)
    notes: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    animal = relationship("LivestockAnimal")


class LivestockDevice(_Sync, Base):
    """Equipamento do curral: bastão leitor de brinco, balança ou arquivo da balança."""

    __tablename__ = "livestock_devices"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(10), nullable=False)  # bastao, balanca, arquivo
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    link: Mapped[str] = mapped_column(String(12), nullable=False)  # teclado, bluetooth, usb, manual, arquivo
    stable_secs: Mapped[int] = mapped_column(Integer, nullable=False, default=2, server_default="2")
    after_read: Mapped[str] = mapped_column(String(10), nullable=False, default="peso", server_default="peso")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="true")
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_value: Mapped[str | None] = mapped_column(String(40), nullable=True)
    reads: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
