from datetime import date, datetime

from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Integer, Numeric, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class FinanceRecurrence(Base):
    """Conta que se repete. Cada cobrança é um FinanceTransaction próprio, para cair no mês certo dos custos."""

    __tablename__ = "finance_recurrences"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    farm_id: Mapped[int] = mapped_column(ForeignKey("farms.id", ondelete="CASCADE"), nullable=False, index=True)
    step_months: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    start_date: Mapped[date] = mapped_column(Date, nullable=False)
    first_date: Mapped[date] = mapped_column(Date, nullable=False)
    # Sem total = segue até o usuário encerrar; com total = termina sozinha.
    total_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    current_amount: Mapped[float] = mapped_column(Numeric(14, 2), nullable=False)
    amount_history: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_ended: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    transactions = relationship("FinanceTransaction", back_populates="recurrence")
