from datetime import date

from sqlalchemy import Date, ForeignKey, Integer, Numeric, String, Text, Boolean
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class EquipmentAsset(Base):
    __tablename__ = "equipment_assets"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id"), nullable=True)
    finance_account_id: Mapped[int] = mapped_column(ForeignKey("finance_accounts.id"), nullable=True)
    credit_card_id: Mapped[int] = mapped_column(ForeignKey("finance_credit_cards.id", ondelete="SET NULL"), nullable=True, index=True)
    finance_transaction_id: Mapped[int] = mapped_column(ForeignKey("finance_transactions.id", ondelete="SET NULL"), nullable=True)
    name: Mapped[str] = mapped_column(String(180), nullable=False)
    category: Mapped[str] = mapped_column(String(120), nullable=False)
    subtype: Mapped[str] = mapped_column(String(120), nullable=True)
    manufacturer: Mapped[str] = mapped_column(String(180), nullable=True)
    manufacture_year: Mapped[int] = mapped_column(Integer, nullable=True)
    brand_model: Mapped[str] = mapped_column(String(180), nullable=True)
    asset_code: Mapped[str] = mapped_column(String(120), nullable=True)
    measurement_label: Mapped[str] = mapped_column(String(120), nullable=True)
    measurement_value: Mapped[float] = mapped_column(Numeric(12, 2), nullable=True)
    measurement_unit: Mapped[str] = mapped_column(String(30), nullable=True)
    acquisition_date: Mapped[date] = mapped_column(Date, nullable=True)
    acquisition_value: Mapped[float] = mapped_column(Numeric(12, 2), nullable=True)
    status: Mapped[str] = mapped_column(String(60), nullable=False, default="ativo")
    notes: Mapped[str] = mapped_column(Text, nullable=True)
    payment_condition: Mapped[str] = mapped_column(String(20), nullable=False, default="a_vista")
    payment_method: Mapped[str] = mapped_column(String(80), nullable=True)
    installment_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    installment_frequency: Mapped[str] = mapped_column(String(20), nullable=True)
    first_installment_date: Mapped[date] = mapped_column(Date, nullable=True)
    # Identificação e patrimônio (nova página Máquinas e bens)
    serial_number: Mapped[str | None] = mapped_column(String(120), nullable=True)
    plate: Mapped[str | None] = mapped_column(String(20), nullable=True)
    towed_by_asset_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    useful_life_years: Mapped[int | None] = mapped_column(Integer, nullable=True)
    residual_value: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    source_access_key: Mapped[str | None] = mapped_column(String(44), nullable=True)
    supplier_name: Mapped[str | None] = mapped_column(String(180), nullable=True)
    invoice_number: Mapped[str | None] = mapped_column(String(40), nullable=True)
    down_payment_transaction_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Usa combustível (aparece em Abastecer). Vazio = regra padrão pelo tipo/subtipo (inputs_hub.default_uses_fuel).
    uses_fuel: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # Leitura do horímetro/hodômetro no cadastro (antes de qualquer abastecimento ou manutenção)
    initial_meter: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    # Financiamento (Moderfrota, FINAME, Pronaf...)
    financing_bank: Mapped[str | None] = mapped_column(String(120), nullable=True)
    financing_line: Mapped[str | None] = mapped_column(String(120), nullable=True)
    interest_rate: Mapped[float | None] = mapped_column(Numeric(6, 2), nullable=True)
    down_payment: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    # Venda ou baixa: o bem sai da lista ativa sem apagar o histórico
    disposed_at: Mapped[date | None] = mapped_column(Date, nullable=True)
    disposal_reason: Mapped[str | None] = mapped_column(String(30), nullable=True)
    disposal_value: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    disposal_buyer: Mapped[str | None] = mapped_column(String(180), nullable=True)
    disposal_meter: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)
    disposal_transaction_id: Mapped[int | None] = mapped_column(Integer, nullable=True)

    farm = relationship("Farm", back_populates="equipment_assets")
    finance_account = relationship("FinanceAccount", back_populates="equipment_assets")
    finance_credit_card = relationship("FinanceCreditCard", back_populates="equipment_assets")
    finance_transaction = relationship("FinanceTransaction", back_populates="equipment_assets")
    attachments = relationship("EquipmentAssetAttachment", back_populates="equipment_asset", cascade="all, delete-orphan")
    maintenance_records = relationship("EquipmentMaintenance", back_populates="asset", cascade="all, delete-orphan")
    maintenance_plans = relationship("EquipmentMaintenancePlan", back_populates="asset", cascade="all, delete-orphan")
    documents = relationship("EquipmentAssetDocument", back_populates="asset", cascade="all, delete-orphan")
