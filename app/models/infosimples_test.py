"""Emissão de teste das certidões pela InfoSimples (página Documentos): o PDF recebido fica só aqui, fora do dossiê."""

from datetime import datetime

from sqlalchemy import DateTime, Float, ForeignKey, Integer, LargeBinary, String, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class InfosimplesTestDoc(Base):
    __tablename__ = "infosimples_test_docs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, index=True)
    key: Mapped[str] = mapped_column(String(40), default="")  # caf | cne | cnd_cpf | ccir:<imóvel>
    code: Mapped[int] = mapped_column(Integer, default=0)  # código da InfoSimples (200 = recebido)
    message: Mapped[str] = mapped_column(String(400), default="")
    pdf_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    file_name: Mapped[str] = mapped_column(String(160), default="")
    credits_charged: Mapped[int] = mapped_column(Integer, default=0)
    price_brl: Mapped[float] = mapped_column(Float, default=0.0)
    requested_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
