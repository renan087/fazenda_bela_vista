from datetime import date, datetime

from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Integer, Numeric, String, Text, func, text
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates

from app.db.base import Base


class FinanceTransactionInstallment(Base):
    __tablename__ = "finance_transaction_installments"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    finance_transaction_id: Mapped[int] = mapped_column(ForeignKey("finance_transactions.id", ondelete="CASCADE"), nullable=False, index=True)
    installment_number: Mapped[int] = mapped_column(Integer, nullable=False)
    due_date: Mapped[date] = mapped_column(Date, nullable=False)
    amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="pendente")
    paid_at: Mapped[date] = mapped_column(Date, nullable=True)
    payment_notes: Mapped[str] = mapped_column(Text, nullable=True)
    # Conta e valor do pagamento de verdade; vazios = conta do lançamento e valor combinado.
    paid_account_id: Mapped[int | None] = mapped_column(ForeignKey("finance_accounts.id", ondelete="SET NULL"), nullable=True, index=True)
    paid_amount: Mapped[float | None] = mapped_column(Numeric(14, 2), nullable=True)
    is_remainder: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    has_own_amount: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    transaction = relationship("FinanceTransaction", back_populates="installments")
    rural_financing_installment = relationship(
        "RuralFinancingInstallment",
        primaryjoin="FinanceTransactionInstallment.id == foreign(RuralFinancingInstallment.finance_installment_id)",
        viewonly=True,
        uselist=False,
    )
    paid_account = relationship("FinanceAccount", foreign_keys=[paid_account_id])

    @validates("status")
    def _clear_payment_when_reopened(self, _key: str, value: str) -> str:
        """Qualquer módulo que reabra a parcela apaga também a conta e o valor pagos."""
        if (value or "").strip().lower() != "pago":
            self.paid_account_id = None
            self.paid_amount = None
        return value
