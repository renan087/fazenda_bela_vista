"""Proprietários do imóvel e cessões de uso (comodato, arrendamento, parceria) do SiSGeo.

O imóvel continua no nome de quem é proprietário; a cessão diz quem usa, quanto, por quanto tempo e com que contrato.
"""

from datetime import date, datetime

from sqlalchemy import JSON, Boolean, Date, DateTime, Float, ForeignKey, Integer, LargeBinary, String, Text, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class AreaPropertyOwner(Base):
    """Um proprietário do imóvel e a parte dele. Sem linhas aqui, o proprietário é o cliente do imóvel, com 100%."""

    __tablename__ = "area_property_owners"
    __table_args__ = (UniqueConstraint("property_id", "client_id", name="uq_area_property_owner"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    share: Mapped[float] = mapped_column(Float, default=100)  # % do imóvel
    position: Mapped[int] = mapped_column(Integer, default=0)
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaCession(Base):
    """Cessão do imóvel (ou de parte dele) a quem vai usar: o contrato que o SiSGeo emite e guarda assinado."""

    __tablename__ = "area_cessions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    kind: Mapped[str] = mapped_column(String(15), default="comodato")  # comodato, arrendamento ou parceria
    lessee_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="SET NULL"), nullable=True, index=True)
    lessee_name: Mapped[str] = mapped_column(String(160), default="")  # guardado para o histórico continuar legível
    grantors: Mapped[list] = mapped_column(JSON, default=list)  # [{client_id, name, share}] de quem cede
    whole: Mapped[bool] = mapped_column(Boolean, default=True)
    area_ha: Mapped[float] = mapped_column(Float, default=0)
    start_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    end_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    uses: Mapped[list] = mapped_column(JSON, default=list)  # o que vai ser explorado
    improvements: Mapped[list] = mapped_column(JSON, default=list)  # benfeitorias cedidas
    price: Mapped[dict] = mapped_column(JSON, default=dict)  # arrendamento: value, payment, readjust, due, place; parceria: share, delivery
    witnesses: Mapped[list] = mapped_column(JSON, default=list)  # [{name, document}]; vazio = linhas em branco no papel
    sign_place: Mapped[str] = mapped_column(String(120), default="")
    sign_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    status: Mapped[str] = mapped_column(String(12), default="rascunho")  # rascunho, emitido, assinado
    issued_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    ended_on: Mapped[date | None] = mapped_column(Date, nullable=True)  # encerrada antes do fim: fica no histórico
    signed_name: Mapped[str] = mapped_column(String(200), default="")
    signed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    signed_pdf: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    notes: Mapped[str] = mapped_column(Text, default="")
    clauses: Mapped[list | None] = mapped_column(JSON, nullable=True)  # cláusulas deste contrato; vazio = as do contrato padrão
    template_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)  # versão do contrato padrão em que se baseia
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaContractClause(Base):
    """Uma das "Minhas cláusulas": texto que a empresa guarda para usar nos contratos de cessão."""

    __tablename__ = "area_contract_clauses"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    title: Mapped[str] = mapped_column(String(120), default="")
    paras: Mapped[list] = mapped_column(JSON, default=list)  # texto principal e parágrafos, com marcas [[...]] de dados do cadastro
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaContractTemplate(Base):
    """Uma versão do contrato padrão da empresa para um tipo de cessão (comodato, arrendamento ou parceria).

    Só a versão "ativo" vale para os contratos novos; "rascunho" está em edição e "anterior" fica no histórico.
    As cláusulas seguem o mesmo formato das do contrato: vazio = o modelo do SiSGeo.
    """

    __tablename__ = "area_contract_templates"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    kind: Mapped[str] = mapped_column(String(15), default="comodato", index=True)
    number: Mapped[int] = mapped_column(Integer, default=1)
    status: Mapped[str] = mapped_column(String(10), default="rascunho")  # rascunho, ativo ou anterior
    clauses: Mapped[list | None] = mapped_column(JSON, nullable=True)
    note: Mapped[str] = mapped_column(String(300), default="")
    source: Mapped[str] = mapped_column(String(10), default="")  # "sisgeo" na versão criada sozinha
    approved_by: Mapped[str] = mapped_column(String(255), default="")
    approved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())
