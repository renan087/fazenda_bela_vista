from sqlalchemy import ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class MonthlyUsage(Base):
    """Uso mensal de recursos com cota no plano (Pezinho, NF-e, documentos), por organizacao."""

    __tablename__ = "monthly_usage"
    __table_args__ = (UniqueConstraint("organization_id", "period", "resource", name="uq_monthly_usage_org_period_resource"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    period: Mapped[str] = mapped_column(String(7), nullable=False)  # AAAA-MM no fuso do app
    resource: Mapped[str] = mapped_column(String(20), nullable=False)  # pezinho | nfe | documents
    count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
