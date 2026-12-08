"""Equipe e diárias: pessoas, valores, apontamentos, vales e acertos.

Tabelas criadas pelo Alembic (``info={"managed_by": "alembic"}``, migration 0007). As que o app
vai sincronizar já nascem com ``uuid`` e ``version``.

Fluxo: apontamento (labor_entries + labor_allocations) gera o custo apurado por setor; o acerto
(labor_settlements) junta os dias, abate os vales e cria o lançamento no Financeiro (origem
"Equipe e diárias", fora da soma de custos para não contar duas vezes); o pagamento usa as
parcelas que já existem no Financeiro.
"""

from __future__ import annotations

import uuid as uuid_lib
from datetime import date, datetime

from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Index, Integer, Numeric, String, Text, UniqueConstraint, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

ALEMBIC = {"managed_by": "alembic"}


class _Sync:
    uuid: Mapped[uuid_lib.UUID] = mapped_column(Uuid, nullable=False, default=uuid_lib.uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class TeamSettings(Base):
    """Preferências da organização (padrões que o sistema lembra)."""

    __tablename__ = "team_settings"
    __table_args__ = {"info": ALEMBIC}

    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), primary_key=True)
    # Último método de rateio confirmado; vazio = ainda não usou (começa por "igual").
    last_allocation_method: Mapped[str | None] = mapped_column(String(20), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class TeamFixedCostRule(Base):
    """Critério do custo do dia dos fixos, com vigência. Mudar o critério cria outra linha."""

    __tablename__ = "team_fixed_cost_rules"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    criterion: Mapped[str] = mapped_column(String(20), nullable=False)  # uteis | d22 | d30 | horas | custom
    divisor: Mapped[float | None] = mapped_column(Numeric(8, 2), nullable=True)  # custom: dias; horas: horas no mês
    valid_from: Mapped[date] = mapped_column(Date, nullable=False)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TeamCrew(_Sync, Base):
    __tablename__ = "team_crews"
    __table_args__ = (Index("ux_team_crews_uuid", "uuid", unique=True), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    leader_name: Mapped[str | None] = mapped_column(String(120), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class TeamWorker(_Sync, Base):
    __tablename__ = "team_workers"
    __table_args__ = (Index("ux_team_workers_uuid", "uuid", unique=True), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    nickname: Mapped[str | None] = mapped_column(String(80), nullable=True)
    kind: Mapped[str] = mapped_column(String(20), nullable=False, default="diarista")  # fixo | diarista | producao | empreiteiro
    role_title: Mapped[str | None] = mapped_column(String(80), nullable=True)
    crew_id: Mapped[int | None] = mapped_column(ForeignKey("team_crews.id", ondelete="SET NULL"), nullable=True, index=True)
    user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    monthly_salary: Mapped[float | None] = mapped_column(Numeric(14, 2), nullable=True)
    # Dados pessoais: só aparecem para quem tem a permissão team.personal.
    cpf: Mapped[str | None] = mapped_column(String(14), nullable=True)
    phone: Mapped[str | None] = mapped_column(String(30), nullable=True)
    email: Mapped[str | None] = mapped_column(String(160), nullable=True)
    pix_key: Mapped[str | None] = mapped_column(String(140), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

    crew = relationship("TeamCrew")
    farm_links = relationship("TeamWorkerFarm", cascade="all, delete-orphan", back_populates="worker")

    @property
    def display_name(self) -> str:
        return f"{self.name} ({self.nickname})" if self.nickname else self.name


class TeamWorkerFarm(Base):
    __tablename__ = "team_worker_farms"
    __table_args__ = (UniqueConstraint("worker_id", "farm_id", name="uq_team_worker_farms"), {"info": ALEMBIC})

    id: Mapped[int] = mapped_column(primary_key=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("team_workers.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)

    worker = relationship("TeamWorker", back_populates="farm_links")


class LaborService(Base):
    """Serviço (roçagem, colheita, capina...). `unit` diz como costuma ser pago."""

    __tablename__ = "labor_services"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    unit: Mapped[str] = mapped_column(String(20), nullable=False, default="diaria")  # diaria | hora | producao | empreita
    unit_label: Mapped[str | None] = mapped_column(String(40), nullable=True)  # producao: litro, lata, balaio, cova...
    is_harvest: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class LaborRate(Base):
    """Valor com vigência. Nunca é editado: um valor novo encerra o anterior."""

    __tablename__ = "labor_rates"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    service_id: Mapped[int | None] = mapped_column(ForeignKey("labor_services.id", ondelete="CASCADE"), nullable=True, index=True)
    worker_id: Mapped[int | None] = mapped_column(ForeignKey("team_workers.id", ondelete="CASCADE"), nullable=True, index=True)
    plot_id: Mapped[int | None] = mapped_column(ForeignKey("plots.id", ondelete="CASCADE"), nullable=True)
    unit: Mapped[str] = mapped_column(String(20), nullable=False)  # diaria | hora | producao
    amount: Mapped[float] = mapped_column(Numeric(14, 4), nullable=False)
    valid_from: Mapped[date] = mapped_column(Date, nullable=False)
    valid_until: Mapped[date | None] = mapped_column(Date, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class LaborContract(Base):
    """Empreita: valor fechado (global, pago ao empreiteiro) ou por pessoa (individual)."""

    __tablename__ = "labor_contracts"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    service_id: Mapped[int | None] = mapped_column(ForeignKey("labor_services.id", ondelete="SET NULL"), nullable=True)
    mode: Mapped[str] = mapped_column(String(20), nullable=False, default="global")  # global | individual
    contractor_worker_id: Mapped[int | None] = mapped_column(ForeignKey("team_workers.id", ondelete="SET NULL"), nullable=True)
    total_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="aberta")  # aberta | concluida | cancelada
    start_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Medição (migration 0009). medida: unit_price por unidade, planned_quantity previsto;
    # fechado: total_amount, medido em % (unit "%", previsto 100).
    pay_mode: Mapped[str] = mapped_column(String(20), nullable=False, default="fechado", server_default="fechado")  # medida | fechado
    unit: Mapped[str | None] = mapped_column(String(20), nullable=True)  # ha | m | pe | cova | saco | %
    unit_price: Mapped[float | None] = mapped_column(Numeric(14, 4), nullable=True)
    planned_quantity: Mapped[float | None] = mapped_column(Numeric(14, 3), nullable=True)
    plot_ids: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    worker_ids: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")  # mode individual
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    service = relationship("LaborService")
    contractor = relationship("TeamWorker")


class LaborMeasurement(Base):
    """Medição de uma empreita. Gera os apontamentos (kind empreita) que vão para o acerto e o custo."""

    __tablename__ = "labor_measurements"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    contract_id: Mapped[int] = mapped_column(ForeignKey("labor_contracts.id", ondelete="CASCADE"), nullable=False, index=True)
    measure_date: Mapped[date] = mapped_column(Date, nullable=False)
    quantity: Mapped[float] = mapped_column(Numeric(14, 3), nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    measured_by: Mapped[str | None] = mapped_column(String(120), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ativa")  # ativa | cancelada
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    contract = relationship("LaborContract")


class LaborEntry(_Sync, Base):
    """Um dia (ou medida) de uma pessoa. Guarda o valor da época: mudar a tabela não muda o passado."""

    __tablename__ = "labor_entries"
    __table_args__ = (
        Index("ux_labor_entries_uuid", "uuid", unique=True),
        Index("ix_labor_entries_farm_date", "farm_id", "work_date"),
        {"info": ALEMBIC},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False)
    season_id: Mapped[int | None] = mapped_column(ForeignKey("crop_seasons.id", ondelete="SET NULL"), nullable=True, index=True)
    work_date: Mapped[date] = mapped_column(Date, nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("team_workers.id", ondelete="RESTRICT"), nullable=False, index=True)
    service_id: Mapped[int | None] = mapped_column(ForeignKey("labor_services.id", ondelete="SET NULL"), nullable=True)
    # diaria | meia | hora | producao | empreita | fixo | ajuste_fixo
    kind: Mapped[str] = mapped_column(String(20), nullable=False)
    quantity: Mapped[float] = mapped_column(Numeric(12, 3), nullable=False, default=1)
    unit_label: Mapped[str | None] = mapped_column(String(40), nullable=True)
    unit_value: Mapped[float] = mapped_column(Numeric(14, 4), nullable=False, default=0)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    allocation_method: Mapped[str | None] = mapped_column(String(20), nullable=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="apontado")  # apontado | acertado | cancelado
    settlement_id: Mapped[int | None] = mapped_column(ForeignKey("labor_settlements.id", ondelete="SET NULL"), nullable=True, index=True)
    contract_id: Mapped[int | None] = mapped_column(ForeignKey("labor_contracts.id", ondelete="SET NULL"), nullable=True, index=True)
    agricultural_operation_id: Mapped[int | None] = mapped_column(
        ForeignKey("agricultural_operations.id", ondelete="SET NULL"), nullable=True, index=True
    )
    measurement_id: Mapped[int | None] = mapped_column(ForeignKey("labor_measurements.id", ondelete="SET NULL"), nullable=True, index=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)

    worker = relationship("TeamWorker")
    service = relationship("LaborService")
    allocations = relationship("LaborAllocation", cascade="all, delete-orphan", back_populates="entry")


class LaborAllocation(Base):
    """Parte do custo de um apontamento em um setor (plot_id vazio = geral da fazenda). A soma fecha no total."""

    __tablename__ = "labor_allocations"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    entry_id: Mapped[int] = mapped_column(ForeignKey("labor_entries.id", ondelete="CASCADE"), nullable=False, index=True)
    plot_id: Mapped[int | None] = mapped_column(ForeignKey("plots.id", ondelete="SET NULL"), nullable=True, index=True)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)

    entry = relationship("LaborEntry", back_populates="allocations")


class LaborAdvance(Base):
    """Vale (adiantamento). Sai no Extrato como adiantamento, não é custo; o acerto abate."""

    __tablename__ = "labor_advances"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("team_workers.id", ondelete="RESTRICT"), nullable=False, index=True)
    advance_date: Mapped[date] = mapped_column(Date, nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    method: Mapped[str] = mapped_column(String(40), nullable=False, default="PIX")
    # Retrato do momento: saldo a receber antes do vale e se passou dele (confirmado por quem tinha permissão).
    balance_before: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    over_balance: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ativo")  # ativo | cancelado
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class LaborSettlement(Base):
    __tablename__ = "labor_settlements"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    period_start: Mapped[date] = mapped_column(Date, nullable=False)
    period_end: Mapped[date] = mapped_column(Date, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="confirmado")  # confirmado | cancelado
    payment_when: Mapped[str] = mapped_column(String(10), nullable=False, default="paid")  # paid | due
    due_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    finance_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True)
    total_net: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by_user_id: Mapped[int | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    items = relationship("LaborSettlementItem", cascade="all, delete-orphan", back_populates="settlement")


class LaborSettlementItem(Base):
    __tablename__ = "labor_settlement_items"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[int] = mapped_column(primary_key=True)
    settlement_id: Mapped[int] = mapped_column(ForeignKey("labor_settlements.id", ondelete="CASCADE"), nullable=False, index=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("team_workers.id", ondelete="RESTRICT"), nullable=False, index=True)
    days: Mapped[float] = mapped_column(Numeric(8, 2), nullable=False, default=0)
    worked_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    fixed_adjustment: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    advances_open: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    advances_deducted: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    net_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    signing_document_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    settlement = relationship("LaborSettlement", back_populates="items")
    worker = relationship("TeamWorker")


class TeamWorkLink(Base):
    """Quem fez: liga pessoas da equipe a um registro (operação, adubação, agendamento, ronda).

    O texto ``responsible_name`` do registro continua sendo gravado (nomes juntos), para o app e
    para relatórios antigos. Criada pelo Alembic (migration 0008), como as outras da Equipe.
    """

    __tablename__ = "team_work_links"
    __table_args__ = (
        UniqueConstraint("record_type", "record_id", "worker_id", name="uq_team_work_links"),
        Index("ix_team_work_links_record", "record_type", "record_id"),
        {"info": ALEMBIC},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    record_type: Mapped[str] = mapped_column(String(20), nullable=False)  # operacao | adubacao | agenda | ronda
    record_id: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("team_workers.id", ondelete="CASCADE"), nullable=False, index=True)
    legacy: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)  # ligado depois (registro antigo)
    created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    worker = relationship("TeamWorker")
