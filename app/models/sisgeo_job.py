from datetime import datetime

from sqlalchemy import DateTime, Double, Float, ForeignKey, Index, Integer, String, Text, func, text
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base

_ACTIVE = text("status IN ('na_fila', 'processando')")


class SisgeoJob(Base):
    """SiSGeo: cada análise enviada ao executor. Esta tabela é a referência do estado; o executor não acessa o banco.

    Entrada e resultado são apagados depois de um dia; a linha fica, com duração, memória e custos."""

    __tablename__ = "sisgeo_jobs"
    __table_args__ = (
        # O mesmo pedido do mesmo usuário não entra duas vezes na fila (clique duplo, duas abas, rede repetindo).
        Index("uq_sisgeo_jobs_active_request", "user_id", "request_key", unique=True, postgresql_where=_ACTIVE, sqlite_where=_ACTIVE),
        Index("ix_sisgeo_jobs_status_next", "status", "next_attempt_at"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)  # uuid4 sem traços
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    user_id: Mapped[int] = mapped_column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    request_key: Mapped[str] = mapped_column(String(64), nullable=False)  # sha256 de perímetro, motor e opções
    status: Mapped[str] = mapped_column(String(12), nullable=False)  # na_fila | processando | pronto | erro | cancelado
    engine: Mapped[int] = mapped_column(Integer, nullable=False)
    engine_used: Mapped[int | None] = mapped_column(Integer, nullable=True)  # difere de engine quando a reserva entrou
    area_ha: Mapped[float] = mapped_column(Float, nullable=False)
    payload: Mapped[str | None] = deferred(mapped_column(Text, nullable=True))  # contrato de entrada (JSON)
    result: Mapped[str | None] = deferred(mapped_column(Text, nullable=True))  # campo "data" do contrato de saída (JSON)
    executor: Mapped[str | None] = mapped_column(String(20), nullable=True)
    # Execução no fornecedor. Em uma análise cancelada, continua preenchida até o fornecedor confirmar que parou.
    external_ref: Mapped[str | None] = mapped_column(String(200), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)  # da tentativa atual
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    error_code: Mapped[str | None] = mapped_column(String(40), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(300), nullable=True)
    elapsed_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    cpu_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    peak_mb: Mapped[float | None] = mapped_column(Float, nullable=True)
    eecu_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    ai_cost_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    cost_usd: Mapped[float] = mapped_column(Double, nullable=False, default=0, server_default=text("0"))  # estimativa, com todas as tentativas
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), index=True)
