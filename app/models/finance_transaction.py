from datetime import date, datetime

from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Integer, Numeric, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class FinanceTransaction(Base):
    __tablename__ = "finance_transactions"
    # Impede que duas telas abertas ao mesmo tempo criem a mesma cobrança recorrente.
    __table_args__ = (UniqueConstraint("recurrence_id", "recurrence_seq", name="uq_finance_transactions_recurrence_seq"),)

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    plot_id: Mapped[int] = mapped_column(ForeignKey("plots.id", ondelete="SET NULL"), nullable=True, index=True)
    season_id: Mapped[int] = mapped_column(ForeignKey("crop_seasons.id", ondelete="SET NULL"), nullable=True, index=True)
    finance_account_id: Mapped[int] = mapped_column(ForeignKey("finance_accounts.id", ondelete="CASCADE"), nullable=False, index=True)
    credit_card_id: Mapped[int] = mapped_column(ForeignKey("finance_credit_cards.id", ondelete="SET NULL"), nullable=True, index=True)
    operation_type: Mapped[str] = mapped_column(String(20), nullable=False)
    launch_date: Mapped[date] = mapped_column(Date, nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    category: Mapped[str] = mapped_column(String(160), nullable=False)
    product_service: Mapped[str] = mapped_column(String(180), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=True)
    counterparty_name: Mapped[str] = mapped_column(String(180), nullable=True)
    document_number: Mapped[str] = mapped_column(String(120), nullable=True)
    payment_method: Mapped[str] = mapped_column(String(80), nullable=True)
    payment_condition: Mapped[str] = mapped_column(String(20), nullable=False, default="a_vista")
    installment_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    installment_frequency: Mapped[str] = mapped_column(String(20), nullable=True)
    first_installment_date: Mapped[date] = mapped_column(Date, nullable=True)
    notes: Mapped[str] = mapped_column(Text, nullable=True)
    source: Mapped[str] = mapped_column(String(40), nullable=True)
    is_reversed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    reversed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    recurrence_id: Mapped[int | None] = mapped_column(ForeignKey("finance_recurrences.id", ondelete="SET NULL"), nullable=True, index=True)
    recurrence_seq: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    recurrence = relationship("FinanceRecurrence", back_populates="transactions")
    farm = relationship("Farm", back_populates="finance_transactions")
    plot = relationship("Plot")
    season = relationship("CropSeason")
    finance_account = relationship("FinanceAccount", back_populates="transactions")
    credit_card = relationship("FinanceCreditCard", back_populates="finance_transactions")
    attachments = relationship("FinanceTransactionAttachment", back_populates="transaction", cascade="all, delete-orphan")
    installments = relationship("FinanceTransactionInstallment", back_populates="transaction", cascade="all, delete-orphan")
    purchased_inputs = relationship("PurchasedInput", back_populates="finance_transaction", cascade="all, delete-orphan")
    equipment_assets = relationship("EquipmentAsset", back_populates="finance_transaction", cascade="all, delete-orphan")
    maintenance_records = relationship("EquipmentMaintenance", back_populates="finance_transaction")
    commercializations = relationship("CoffeeCommercializationRecord", back_populates="finance_transaction", cascade="all, delete-orphan")
