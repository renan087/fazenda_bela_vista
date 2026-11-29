"""Modelos globais do repositório centralizado de NF-e e métricas de consultas (MeuDanfe)."""
from datetime import date, datetime

from sqlalchemy import JSON, Date, DateTime, ForeignKey, Integer, Numeric, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class CentralNfeDocument(Base):
    """Documento NF-e armazenado globalmente por chave de acesso (independente de organização/fazenda)."""

    __tablename__ = "central_nfe_documents"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    access_key: Mapped[str] = mapped_column(String(44), unique=True, index=True, nullable=False)
    document_type: Mapped[str] = mapped_column(String(16), nullable=False, default="NFE")
    source_provider: Mapped[str] = mapped_column(String(32), nullable=False, default="meudanfe")
    response_format: Mapped[str] = mapped_column(String(16), nullable=False, default="XML")
    raw_xml: Mapped[str] = mapped_column(Text, nullable=False)
    raw_api_response_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    add_api_response_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    xml_sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    xml_size_bytes: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    invoice_number: Mapped[str | None] = mapped_column(String(32), nullable=True)
    invoice_series: Mapped[str | None] = mapped_column(String(16), nullable=True)
    issuer_name: Mapped[str | None] = mapped_column(String(180), nullable=True)
    issuer_document: Mapped[str | None] = mapped_column(String(20), nullable=True)
    issue_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    total_amount: Mapped[float | None] = mapped_column(Numeric(14, 2), nullable=True)
    fetch_cost_brl: Mapped[float] = mapped_column(Numeric(10, 4), nullable=False, default=0.03)
    hit_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    last_accessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class CentralNfeLookupLog(Base):
    """Registro de auditoria e telemetria de cada consulta (local vs. externa) ao repositório NF-e."""

    __tablename__ = "central_nfe_lookup_logs"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    access_key: Mapped[str] = mapped_column(String(44), index=True, nullable=False)
    document_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("central_nfe_documents.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    organization_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    farm_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    source: Mapped[str] = mapped_column(String(24), nullable=False, index=True)  # local_cache | meudanfe_api | rejected
    outcome: Mapped[str] = mapped_column(String(24), nullable=False, index=True)  # success | not_found | error | rate_limited | disabled
    provider_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    cost_brl: Mapped[float] = mapped_column(Numeric(10, 4), nullable=False, default=0.0)
    saved_brl: Mapped[float] = mapped_column(Numeric(10, 4), nullable=False, default=0.0)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )


class PurchaseNoteReadCache(Base):
    """Resultado temporário, identificado pelo hash do arquivo e do contexto autorizado."""

    __tablename__ = "purchase_note_read_cache"

    fingerprint: Mapped[str] = mapped_column(String(64), primary_key=True)
    data: Mapped[dict] = mapped_column(JSON, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)


class PurchaseNoteReadMetric(Base):
    """Métricas da leitura de anexos sem conteúdo do arquivo ou chave de acesso."""

    __tablename__ = "purchase_note_read_metrics"

    id: Mapped[int] = mapped_column(primary_key=True)
    mechanism: Mapped[str] = mapped_column(String(24), nullable=False)
    outcome: Mapped[str] = mapped_column(String(24), nullable=False)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    cost_usd: Mapped[float] = mapped_column(Numeric(12, 6), nullable=False, default=0)
    avoided_ai: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
