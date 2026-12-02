from datetime import date, datetime

from sqlalchemy import (
    Boolean,
    Date,
    DateTime,
    ForeignKey,
    Integer,
    LargeBinary,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class RuralCreditProgramRate(Base):
    """Tabela local de taxas oficiais do Plano Safra por linha e vigência (01/07 a 30/06)."""

    __tablename__ = "rural_credit_program_rates"
    __table_args__ = (
        UniqueConstraint("program_key", "safra_cycle", name="uq_rural_program_rate_cycle"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    program_key: Mapped[str] = mapped_column(String(40), nullable=False, index=True)
    program_name: Mapped[str] = mapped_column(String(120), nullable=False)
    tag: Mapped[str] = mapped_column(String(80), nullable=False, default="Plano Safra")
    safra_cycle: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    valid_from: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    valid_until: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    rate_annual: Mapped[float] = mapped_column(Numeric(7, 4), nullable=False)
    purpose: Mapped[str] = mapped_column(String(40), nullable=False, default="Custeio")
    instrument: Mapped[str] = mapped_column(String(100), nullable=False, default="CCR — Cédula de Crédito Rural")
    default_frequency: Mapped[str] = mapped_column(String(20), nullable=False, default="anual")
    default_amortization: Mapped[str] = mapped_column(String(20), nullable=False, default="sac")
    default_installments: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    default_grace_months: Mapped[int] = mapped_column(Integer, nullable=False, default=12)
    source: Mapped[str] = mapped_column(String(180), nullable=False, default="Resoluções CMN / MCR")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class EconomicIndexRate(Base):
    """Tabela local de índices econômicos oficiais (IRP, CDI, IPCA, SELIC, TLP, TR) via BCB/SGS."""

    __tablename__ = "economic_index_rates"
    __table_args__ = (
        UniqueConstraint("index_code", "reference_year", name="uq_economic_index_year"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    index_code: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    reference_year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    reference_date: Mapped[date] = mapped_column(Date, nullable=False)
    rate_annual: Mapped[float] = mapped_column(Numeric(8, 4), nullable=False)
    sgs_series: Mapped[str | None] = mapped_column(String(40), nullable=True)
    source: Mapped[str] = mapped_column(String(180), nullable=False, default="BCB / SGS")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class RuralFinancing(Base):
    """Contrato de financiamento rural bancário vinculado à fazenda e integrado ao Financeiro."""

    __tablename__ = "rural_financings"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    season_id: Mapped[int | None] = mapped_column(ForeignKey("crop_seasons.id", ondelete="SET NULL"), nullable=True, index=True)
    finance_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True, index=True)
    payables_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True, index=True)

    title: Mapped[str] = mapped_column(String(200), nullable=False)
    line_key: Mapped[str] = mapped_column(String(40), nullable=False, default="outro")
    line_name: Mapped[str] = mapped_column(String(120), nullable=False, default="Personalizado / Outro")
    resource_origin: Mapped[str] = mapped_column(String(120), nullable=False, default="Controlados (Plano Safra)")
    purpose: Mapped[str] = mapped_column(String(40), nullable=False, default="Custeio")
    instrument: Mapped[str] = mapped_column(String(120), nullable=False, default="CCR — Cédula de Crédito Rural")
    contract_number: Mapped[str | None] = mapped_column(String(120), nullable=True)

    # Banco do contrato (separado da conta vinculada no SiSFarm)
    contract_bank_code: Mapped[str] = mapped_column(String(16), nullable=False, default="001")
    contract_bank_name: Mapped[str] = mapped_column(String(160), nullable=False, default="Banco do Brasil")
    contract_branch: Mapped[str | None] = mapped_column(String(60), nullable=True)
    season_label: Mapped[str | None] = mapped_column(String(80), nullable=True)

    contract_date: Mapped[date] = mapped_column(Date, nullable=False)
    principal: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    rate_annual: Mapped[float] = mapped_column(Numeric(8, 4), nullable=False, default=0)
    indexer: Mapped[str] = mapped_column(String(40), nullable=False, default="Prefixada")
    indexer_rate_snapshot: Mapped[float] = mapped_column(Numeric(8, 4), nullable=False, default=0)
    effective_rate_annual: Mapped[float] = mapped_column(Numeric(8, 4), nullable=False, default=0)

    amortization: Mapped[str] = mapped_column(String(24), nullable=False, default="sac")
    frequency: Mapped[str] = mapped_column(String(20), nullable=False, default="anual")
    capital_installments_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    first_due_date: Mapped[date] = mapped_column(Date, nullable=False)
    grace_months: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    interest_during_grace: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    interest_calc_mode: Mapped[str] = mapped_column(String(24), nullable=False, default="integral")

    guarantee_type: Mapped[str | None] = mapped_column(String(120), nullable=True)
    guarantee_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    insurance_info: Mapped[str | None] = mapped_column(String(255), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    farm = relationship("Farm", back_populates="rural_financings")
    season = relationship("CropSeason")
    finance_account = relationship("FinanceAccount")
    payables_transaction = relationship("FinanceTransaction", foreign_keys=[payables_transaction_id])
    disbursements = relationship("RuralFinancingDisbursement", back_populates="financing", cascade="all, delete-orphan", order_by="RuralFinancingDisbursement.id")
    installments = relationship("RuralFinancingInstallment", back_populates="financing", cascade="all, delete-orphan", order_by="RuralFinancingInstallment.sequence_number")
    documents = relationship("RuralFinancingDocument", back_populates="financing", cascade="all, delete-orphan", order_by="RuralFinancingDocument.created_at.desc()")
    extra_amortizations = relationship("RuralFinancingExtraAmortization", back_populates="financing", cascade="all, delete-orphan", order_by="RuralFinancingExtraAmortization.payment_date.desc()")


class RuralFinancingDisbursement(Base):
    """Liberação de recursos (tranche única ou parcial) com impacto positivo (+) e encargos (-) no Extrato."""

    __tablename__ = "rural_financing_disbursements"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    financing_id: Mapped[int] = mapped_column(ForeignKey("rural_financings.id", ondelete="CASCADE"), nullable=False, index=True)
    finance_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True, index=True)
    credit_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True, index=True)
    fee_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True, index=True)

    label: Mapped[str] = mapped_column(String(180), nullable=False)
    scheduled_date: Mapped[date] = mapped_column(Date, nullable=False)
    released_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    gross_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    fee_proagro: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    fee_iof: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    fee_tac: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    fee_mode: Mapped[str] = mapped_column(String(20), nullable=False, default="separate")
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="aguardando")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    financing = relationship("RuralFinancing", back_populates="disbursements")
    finance_account = relationship("FinanceAccount")
    credit_transaction = relationship("FinanceTransaction", foreign_keys=[credit_transaction_id])
    fee_transaction = relationship("FinanceTransaction", foreign_keys=[fee_transaction_id])


class RuralFinancingInstallment(Base):
    """Parcela do cronograma do financiamento (inclui carência e amortização), sincronizada com Contas a Pagar."""

    __tablename__ = "rural_financing_installments"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    financing_id: Mapped[int] = mapped_column(ForeignKey("rural_financings.id", ondelete="CASCADE"), nullable=False, index=True)
    finance_installment_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transaction_installments.id", ondelete="SET NULL"), nullable=True, index=True)
    paid_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True, index=True)

    sequence_number: Mapped[int] = mapped_column(Integer, nullable=False)
    amort_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_grace: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    due_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    days_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    principal_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    interest_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    total_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False, default=0)

    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pendente")
    paid_at: Mapped[date | None] = mapped_column(Date, nullable=True)
    payment_notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    recalculated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    financing = relationship("RuralFinancing", back_populates="installments")
    finance_installment = relationship("FinanceTransactionInstallment", foreign_keys=[finance_installment_id])
    paid_account = relationship("FinanceAccount")


class RuralFinancingExtraAmortization(Base):
    """Amortização extraordinária de principal com débito automático no Extrato e recálculo de parcelas futuras."""

    __tablename__ = "rural_financing_extra_amortizations"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    financing_id: Mapped[int] = mapped_column(ForeignKey("rural_financings.id", ondelete="CASCADE"), nullable=False, index=True)
    finance_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True, index=True)
    finance_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True, index=True)

    payment_date: Mapped[date] = mapped_column(Date, nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    financing = relationship("RuralFinancing", back_populates="extra_amortizations")
    finance_account = relationship("FinanceAccount")
    finance_transaction = relationship("FinanceTransaction", foreign_keys=[finance_transaction_id])


class RuralFinancingDocument(Base):
    """Documentos anexados ao financiamento rural (cédula CCR/CCB/CPR, apólice PROAGRO, planilhas, comprovantes)."""

    __tablename__ = "rural_financing_documents"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    financing_id: Mapped[int] = mapped_column(ForeignKey("rural_financings.id", ondelete="CASCADE"), nullable=False, index=True)
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    content_type: Mapped[str] = mapped_column(String(120), nullable=False)
    category: Mapped[str] = mapped_column(String(120), nullable=False, default="Cédula / Contrato Assinado (CCR/CCB/CPR)")
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    file_data: Mapped[bytes] = mapped_column(LargeBinary, nullable=False, deferred=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    financing = relationship("RuralFinancing", back_populates="documents")
