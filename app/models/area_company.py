"""Empresa de assistência técnica do usuário do SiSGeo e os técnicos que assinam os documentos."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Integer, LargeBinary, String, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class AreaCompany(Base):
    """Uma por usuário do SiSGeo. Laudo, semoventes e os próximos documentos leem os dados daqui."""

    __tablename__ = "area_companies"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    document: Mapped[str] = mapped_column(String(14), default="")  # CNPJ, só números
    legal_name: Mapped[str] = mapped_column(String(180))  # razão social
    name: Mapped[str] = mapped_column(String(120))  # nome que sai nos documentos
    registry: Mapped[str] = mapped_column(String(40), default="")  # CREA ou CFTA da empresa
    phone: Mapped[str] = mapped_column(String(20), default="")
    email: Mapped[str] = mapped_column(String(160), default="")
    # Endereço com os mesmos campos do cliente: as regras de area_records valem para os dois.
    postal_code: Mapped[str | None] = mapped_column(String(9), nullable=True)
    street: Mapped[str | None] = mapped_column(String(180), nullable=True)
    number: Mapped[str | None] = mapped_column(String(20), nullable=True)
    complement: Mapped[str | None] = mapped_column(String(120), nullable=True)
    district: Mapped[str | None] = mapped_column(String(120), nullable=True)
    city: Mapped[str | None] = mapped_column(String(120), nullable=True)
    state: Mapped[str | None] = mapped_column(String(2), nullable=True)
    reference: Mapped[str | None] = mapped_column(String(180), nullable=True)
    manager_name: Mapped[str] = mapped_column(String(160), default="")  # responsável legal
    manager_document: Mapped[str] = mapped_column(String(11), default="")  # CPF, só números
    logo: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))  # recortado, sempre PNG
    logo_source: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))  # imagem inteira, para ajustar de novo
    logo_edit: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # recorte, zoom e giro escolhidos
    logo_version: Mapped[int] = mapped_column(Integer, default=0)  # sobe a cada troca
    has_logo: Mapped[bool] = mapped_column(Boolean, default=False)
    created_by: Mapped[str] = mapped_column(String(255), default="", index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaTechnician(Base):
    """Técnico que assina laudos e relações."""

    __tablename__ = "area_technicians"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(120))
    role: Mapped[str] = mapped_column(String(80), default="")  # profissão
    registry: Mapped[str] = mapped_column(String(40), default="")  # "CREA-BA 12345/D" ou "CFTA 000.000.000-00"
    document: Mapped[str] = mapped_column(String(11), default="")  # CPF, só números
    phone: Mapped[str] = mapped_column(String(20), default="")
    is_default: Mapped[bool] = mapped_column(Boolean, default=False)  # já vem escolhido nos documentos
    created_by: Mapped[str] = mapped_column(String(255), default="", index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
