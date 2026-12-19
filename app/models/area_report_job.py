from datetime import datetime

from sqlalchemy import DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, Text
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base
from app.models import area_report as _area_report  # noqa: F401  (a tabela area_reports da chave estrangeira)


class AreaReportJob(Base):
    """Pedido de laudo em PDF da Análise de área. A tela pede, a fila monta (no próprio site ou no executor) e a tela baixa.

    Os dados e o PDF são apagados um dia depois de terminar; a linha fica, com a duração de cada laudo."""

    __tablename__ = "area_report_jobs"
    __table_args__ = (Index("ix_area_report_jobs_status_created", "status", "created_at"),)

    id: Mapped[str] = mapped_column(String(32), primary_key=True)  # uuid4 sem traços
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    user_id: Mapped[int] = mapped_column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    user_email: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(12), nullable=False)  # na_fila | processando | pronto | erro | cancelado
    area_ha: Mapped[float | None] = mapped_column(Float, nullable=True)  # imóvel grande vai ao Render Workflows
    cost_usd: Mapped[float] = mapped_column(Float, nullable=False, default=0)  # gasto no Render Workflows
    property_name: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    payload: Mapped[str | None] = deferred(mapped_column(Text, nullable=True))  # dados do laudo (JSON), com o registro do INCRA
    pdf: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    file_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    report_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_reports.id", ondelete="SET NULL"), nullable=True)
    number: Mapped[str | None] = mapped_column(String(12), nullable=True)  # 2026-0042, reservado ao começar a montar
    saved_id: Mapped[int | None] = mapped_column(Integer, nullable=True)  # laudo guardado em Laudos do cliente
    property_id: Mapped[int | None] = mapped_column(Integer, nullable=True)  # imóvel cadastrado junto com o laudo
    executor: Mapped[str | None] = mapped_column(String(20), nullable=True)  # site | render (Workflow, para laudos grandes)
    external_ref: Mapped[str | None] = mapped_column(String(200), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    stage: Mapped[str | None] = mapped_column(String(60), nullable=True)  # etapa da montagem, para a tela
    progress: Mapped[int] = mapped_column(Integer, nullable=False, default=0)  # 0 a 100
    elapsed_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(300), nullable=True)
