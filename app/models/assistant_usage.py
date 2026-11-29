from sqlalchemy import ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class AssistantUsage(Base):
    """Mensagens do Pezinho respondidas pela IA, por organizacao e mes (cota do plano)."""

    __tablename__ = "assistant_usage"
    __table_args__ = (UniqueConstraint("organization_id", "period", name="uq_assistant_usage_org_period"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    period: Mapped[str] = mapped_column(String(7), nullable=False)  # AAAA-MM no fuso do app
    messages: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
