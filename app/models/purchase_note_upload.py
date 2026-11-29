"""Anexo de nota de compra guardado entre a leitura automática e o "Confirmar compra"."""
from datetime import datetime

from sqlalchemy import DateTime, Index, Integer, LargeBinary, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class PurchaseNoteUpload(Base):
    """Arquivo enviado uma vez na leitura e reaproveitado ao confirmar a compra.

    O código entregue ao navegador nunca é gravado: só o hash dele. ``file_data`` é adiado
    e só é lido pelo próprio banco (INSERT … SELECT) ao virar anexo definitivo.
    """

    __tablename__ = "purchase_note_uploads"
    __table_args__ = (
        Index("ix_purchase_note_uploads_user_active", "user_id", "claimed_at", "expires_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    organization_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    farm_id: Mapped[int] = mapped_column(Integer, nullable=False)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    content_type: Mapped[str] = mapped_column(String(120), nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    file_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    file_data: Mapped[bytes] = mapped_column(LargeBinary, nullable=False, deferred=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    # Preenchido ao confirmar a compra: o código não pode ser usado de novo.
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
