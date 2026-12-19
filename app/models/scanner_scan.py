from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Integer, LargeBinary, String, Text
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class ScannerScan(Base):
    """Documento que veio do scanner (SiSFarm e SiSGeo): páginas viram um PDF, o leitor preenche e a pessoa confere.

    Rascunho e descartado somem um dia depois; o confirmado fica até o módulo que o pediu guardar o arquivo."""

    __tablename__ = "scanner_scans"
    __table_args__ = (Index("ix_scanner_scans_status_created", "status", "created_at"),)

    id: Mapped[str] = mapped_column(String(32), primary_key=True)  # uuid4 sem traços
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    user_id: Mapped[int] = mapped_column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False)  # rascunho | confirmado | descartado
    destination: Mapped[str] = mapped_column(String(40), nullable=False, default="")  # quem pediu: sisgeo, sisfarm, ...
    scanner_model_id: Mapped[str] = mapped_column(String(60), nullable=False, default="")
    scanner_name: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    source: Mapped[str] = mapped_column(String(10), nullable=False, default="")  # twain | wia | ica | escl | sane | arquivo
    page_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    blank_pages_removed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    pdf: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    pdf_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    kind: Mapped[str] = mapped_column(String(40), nullable=False, default="")  # tipo reconhecido (ccir, cnd_itr, matricula...)
    read_method: Mapped[str] = mapped_column(String(10), nullable=False, default="")  # texto | ia | ocr | "" (não leu)
    reading_json: Mapped[str | None] = mapped_column(Text, nullable=True)  # o que o leitor achou
    confirmed_json: Mapped[str | None] = mapped_column(Text, nullable=True)  # o que a pessoa conferiu
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
