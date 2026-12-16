"""Relação de semoventes do cliente no SiSGeo: animais por imóvel, marca a ferro, declaração do rebanho e PDFs emitidos."""

from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import JSON, Boolean, Date, DateTime, ForeignKey, Integer, LargeBinary, Numeric, String, func
from sqlalchemy.orm import Mapped, deferred, mapped_column

from app.db.base import Base


class AreaLivestockSheet(Base):
    """Dados únicos da relação: marca a ferro e quem assina como técnico."""

    __tablename__ = "area_livestock_sheets"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), unique=True)
    brand_image: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))  # sempre PNG
    brand_version: Mapped[int] = mapped_column(Integer, default=0)  # 0 = sem desenho; sobe a cada troca
    brand_place: Mapped[str] = mapped_column(String(10), default="")  # cara, pescoco, paleta, costela, quarto ou perna
    brand_side: Mapped[str] = mapped_column(String(10), default="")  # direita ou esquerda
    brand_for: Mapped[str] = mapped_column(String(300), default="")  # vale para: categorias separadas por "|"; vazio = todos os animais
    ear_mark: Mapped[str] = mapped_column(String(80), default="")
    brand_registry: Mapped[str] = mapped_column(String(60), default="")
    company: Mapped[str] = mapped_column(String(120), default="")
    technician: Mapped[str] = mapped_column(String(120), default="")
    technician_role: Mapped[str] = mapped_column(String(80), default="")
    technician_registry: Mapped[str] = mapped_column(String(40), default="")  # CREA
    created_by: Mapped[str] = mapped_column(String(255), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaLivestockBrandLink(Base):
    """Link (e QR Code) para o cliente desenhar a marca no telefone. O desenho espera aqui até alguém conferir e salvar a marca."""

    __tablename__ = "area_livestock_brand_links"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    nonce: Mapped[str] = mapped_column(String(32))
    expires_at: Mapped[datetime] = mapped_column(DateTime)
    image: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))  # sempre PNG
    received_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    closed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)  # o desenho virou a marca: o link não aceita outro
    created_by: Mapped[str] = mapped_column(String(255), default="")


class AreaLivestockGroup(Base):
    """Um grupo de animais iguais: uma linha da relação."""

    __tablename__ = "area_livestock_groups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="SET NULL"), nullable=True, index=True)
    place: Mapped[str] = mapped_column(String(160))  # nome do imóvel, guardado para a relação continuar legível se o cadastro sair
    species: Mapped[str] = mapped_column(String(30))
    category: Mapped[str] = mapped_column(String(40))
    quantity: Mapped[int] = mapped_column(Integer)
    breed: Mapped[str] = mapped_column(String(40), default="")
    blood: Mapped[str] = mapped_column(String(40), default="")  # grau de mestiçagem
    color: Mapped[str] = mapped_column(String(40), default="")
    purpose: Mapped[str] = mapped_column(String(40), default="")
    age_months: Mapped[int | None] = mapped_column(Integer, nullable=True)
    unit_value: Mapped[Decimal] = mapped_column(Numeric(14, 2))
    share: Mapped[int] = mapped_column(Integer, default=100)  # % do produtor
    partner_name: Mapped[str] = mapped_column(String(160), default="")
    partner_document: Mapped[str] = mapped_column(String(20), default="")
    pledgeable: Mapped[bool] = mapped_column(Boolean, default=True)  # penhorável
    lien: Mapped[str] = mapped_column(String(10), default="nao")  # gravame: nao, interno (este banco) ou externo
    lien_holder: Mapped[str] = mapped_column(String(120), default="")
    lien_contract: Mapped[str] = mapped_column(String(60), default="")
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaLivestockDeclaration(Base):
    """Declaração do rebanho na defesa animal (ADAB, na Bahia), uma por imóvel. Serve só para conferir na tela."""

    __tablename__ = "area_livestock_declarations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="SET NULL"), nullable=True, index=True)
    place: Mapped[str] = mapped_column(String(160))
    animals: Mapped[int | None] = mapped_column(Integer, nullable=True)
    declared_on: Mapped[date | None] = mapped_column(Date, nullable=True)
    file_name: Mapped[str] = mapped_column(String(200), default="")
    file_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    pdf: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    created_by: Mapped[str] = mapped_column(String(255), default="")


class AreaLivestockDocument(Base):
    """PDF emitido. O retrato dos grupos permite copiar a última relação."""

    __tablename__ = "area_livestock_documents"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    animals: Mapped[int] = mapped_column(Integer, default=0)
    total: Mapped[Decimal] = mapped_column(Numeric(16, 2), default=0)
    groups: Mapped[list] = mapped_column(JSON, default=list)
    file_name: Mapped[str] = mapped_column(String(200), default="relacao-de-semoventes.pdf")
    pdf: Mapped[bytes] = deferred(mapped_column(LargeBinary))
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime)
