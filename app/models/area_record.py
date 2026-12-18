"""Cadastros da Análise de área: clientes, imóveis e laudos salvos (por organização)."""

from datetime import datetime

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Integer, LargeBinary, String, Text, UniqueConstraint, func
from sqlalchemy.orm import Mapped, deferred, mapped_column, validates

from app.db.base import Base
from app.services.property_names import format_name, name_key


class AreaClient(Base):
    """Cliente do técnico (produtor ou empresa dono do imóvel analisado)."""

    __tablename__ = "area_clients"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(160))
    document: Mapped[str] = mapped_column(String(20), default="")  # CPF ou CNPJ, só números
    birth_date: Mapped[str | None] = mapped_column(String(10), nullable=True)  # YYYY-MM-DD (opcional, PF)
    # Documento de identificação, todo opcional (tipos e campos de cada um em area_records.ID_DOC_TYPES).
    id_doc_type: Mapped[str | None] = mapped_column(String(20), nullable=True)
    id_doc_number: Mapped[str | None] = mapped_column(String(30), nullable=True)
    id_doc_expiry: Mapped[str | None] = mapped_column(String(10), nullable=True)  # YYYY-MM-DD
    id_doc_rg: Mapped[str | None] = mapped_column(String(30), nullable=True)  # identidade impressa na CNH
    id_doc_issuer: Mapped[str | None] = mapped_column(String(20), nullable=True)
    id_doc_issuer_state: Mapped[str | None] = mapped_column(String(2), nullable=True)
    marital_status: Mapped[str | None] = mapped_column(String(20), nullable=True)  # vai nos contratos de cessão do imóvel
    spouse_name: Mapped[str | None] = mapped_column(String(160), nullable=True)
    phone: Mapped[str] = mapped_column(String(30), default="")
    email: Mapped[str] = mapped_column(String(160), default="")
    # Endereço, todo opcional.
    postal_code: Mapped[str | None] = mapped_column(String(9), nullable=True)
    street: Mapped[str | None] = mapped_column(String(180), nullable=True)
    number: Mapped[str | None] = mapped_column(String(20), nullable=True)
    complement: Mapped[str | None] = mapped_column(String(120), nullable=True)
    district: Mapped[str | None] = mapped_column(String(120), nullable=True)
    city: Mapped[str | None] = mapped_column(String(120), nullable=True)
    state: Mapped[str | None] = mapped_column(String(2), nullable=True)
    reference: Mapped[str | None] = mapped_column(String(180), nullable=True)
    notes: Mapped[str] = mapped_column(Text, default="")
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaClientDocument(Base):
    """Documento do cliente guardado para baixar depois (CNH, RG, comprovante de residência). Dado pessoal: nunca tem link público."""

    __tablename__ = "area_client_documents"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="CASCADE"), index=True)
    name: Mapped[str] = mapped_column(String(60), default="Documento")
    content_type: Mapped[str] = mapped_column(String(40), default="application/pdf")
    size_bytes: Mapped[int] = mapped_column(Integer, default=0)
    content: Mapped[bytes] = deferred(mapped_column(LargeBinary))
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaProperty(Base):
    """Imóvel cadastrado para análise: nome da fazenda, cliente, CAR e perímetro."""

    __tablename__ = "area_properties"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    client_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="SET NULL"), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(160))  # sempre padronizado: "Fazenda Bela Vista"
    normalized_name: Mapped[str | None] = mapped_column(String(160), nullable=True, index=True)  # "FAZENDA BELA VISTA", para ordenar e procurar
    location: Mapped[str] = mapped_column(String(160), default="")  # município e UF
    car_number: Mapped[str] = mapped_column(String(80), default="")
    registration: Mapped[str] = mapped_column(String(120), default="")  # matrícula
    # Dados opcionais para o laudo, iguais aos do cadastro de fazenda do SiSFarm
    ccir_number: Mapped[str | None] = mapped_column(String(80), nullable=True)
    itr_number: Mapped[str | None] = mapped_column(String(100), nullable=True)
    registry_office: Mapped[str | None] = mapped_column(String(180), nullable=True)
    legal_reserve_ha: Mapped[float | None] = mapped_column(Float, nullable=True)
    app_ha: Mapped[float | None] = mapped_column(Float, nullable=True)
    activities: Mapped[str | None] = mapped_column(String(60), nullable=True)  # códigos separados por vírgula
    declared_area_ha: Mapped[float | None] = mapped_column(Float, nullable=True)  # área total informada no cadastro
    access_route: Mapped[str | None] = mapped_column(Text, nullable=True)  # como chegar, para os contratos
    parcels: Mapped[list | None] = mapped_column(JSON, nullable=True)  # matrícula de cada parcela: name, registration, book, sheet, date, office
    notes: Mapped[str] = mapped_column(Text, default="")
    sisfarm_farm_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)  # fazenda do SiSFarm de onde o imóvel veio
    area_ha: Mapped[float | None] = mapped_column(Float, nullable=True)
    geometry: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    geometry_source: Mapped[str] = mapped_column(String(160), default="")
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

    @validates("name")
    def _standard_name(self, _key: str, value: str) -> str:
        self.normalized_name = name_key(value)
        return format_name(value)


class AreaSavedReport(Base):
    """Laudo guardado: o PDF emitido e o perímetro para reabrir a análise no mapa."""

    __tablename__ = "area_saved_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    report_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_reports.id", ondelete="SET NULL"), nullable=True, index=True)
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="SET NULL"), nullable=True, index=True)
    client_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_clients.id", ondelete="SET NULL"), nullable=True, index=True)
    number: Mapped[str] = mapped_column(String(20), default="")
    property_name: Mapped[str] = mapped_column(String(160), default="")  # guardados para o laudo continuar legível se o cadastro mudar
    client_name: Mapped[str] = mapped_column(String(160), default="")
    location: Mapped[str] = mapped_column(String(160), default="")
    car_number: Mapped[str] = mapped_column(String(80), default="")
    area_ha: Mapped[float | None] = mapped_column(Float, nullable=True)
    purpose: Mapped[str] = mapped_column(String(80), default="")
    geometry: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    file_name: Mapped[str] = mapped_column(String(200), default="laudo.pdf")
    pdf: Mapped[bytes] = deferred(mapped_column(LargeBinary))
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaGleba(Base):
    """Gleba do imóvel para crédito rural: pedaço do perímetro (lavoura, pasto) ou faixa fina de cerca, com margem por dentro da divisa."""

    __tablename__ = "area_glebas"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    kind: Mapped[str] = mapped_column(String(10), default="area")  # area ou cerca
    name: Mapped[str] = mapped_column(String(60))
    description: Mapped[str] = mapped_column(String(80), default="")
    geometry: Mapped[dict] = mapped_column(JSON)  # Polygon de um anel só, como o banco recebe
    uncultivated: Mapped[list] = mapped_column(JSON, default=list)  # anéis das partes sem lavoura
    drawing: Mapped[dict] = mapped_column(JSON, default=dict)  # cantos marcados e opções, para reabrir a edição
    margin_m: Mapped[int] = mapped_column(Integer, default=5)
    area_ha: Mapped[float] = mapped_column(Float, default=0)
    uncultivated_ha: Mapped[float] = mapped_column(Float, default=0)
    length_m: Mapped[float | None] = mapped_column(Float, nullable=True)  # só cerca
    beneficiary_name: Mapped[str] = mapped_column(String(160), default="")
    beneficiary_document: Mapped[str] = mapped_column(String(20), default="")
    incra_code: Mapped[str] = mapped_column(String(13), default="")
    perimeter_key: Mapped[str] = mapped_column(String(64), default="")  # perímetro em que foi conferida; se ele mudar, confere de novo
    sent_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)  # enviada ao banco: contorno travado
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaPropertyDocument(Base):
    """Documento oficial em PDF anexado ao imóvel rural no SiSGeo (ex.: CCIR do INCRA)."""

    __tablename__ = "area_property_documents"
    __table_args__ = (UniqueConstraint("property_id", "doc_kind", name="uq_area_property_doc_kind"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    doc_kind: Mapped[str] = mapped_column(String(32), default="ccir")
    file_name: Mapped[str] = mapped_column(String(200), default="documento.pdf")
    content_type: Mapped[str] = mapped_column(String(80), default="application/pdf")
    size_bytes: Mapped[int] = mapped_column(Integer, default=0)
    doc_number: Mapped[str] = mapped_column(String(80), default="")
    year_ref: Mapped[str] = mapped_column(String(20), default="")
    pdf_bytes: Mapped[bytes] = deferred(mapped_column(LargeBinary))
    uploaded_by: Mapped[str] = mapped_column(String(255), default="")
    uploaded_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class AreaPropertyDocVersion(Base):
    """Cada PDF que já passou por um documento do imóvel: a versão atual e as trocadas, tiradas ou apagadas."""

    __tablename__ = "area_property_doc_versions"
    __table_args__ = (UniqueConstraint("property_id", "doc_kind", "version", name="uq_area_property_doc_version"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    doc_kind: Mapped[str] = mapped_column(String(40), default="")
    version: Mapped[int] = mapped_column(Integer, default=1)
    status: Mapped[str] = mapped_column(String(12), default="atual")  # atual | trocada | retirada | apagada
    file_name: Mapped[str] = mapped_column(String(200), default="documento.pdf")
    size_bytes: Mapped[int] = mapped_column(Integer, default=0)
    pages: Mapped[int] = mapped_column(Integer, default=0)
    fields: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # o que foi lido e conferido
    pdf_bytes: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))  # vazio quando apagada de vez
    uploaded_by: Mapped[str] = mapped_column(String(255), default="")
    uploaded_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class AreaPropertyDocEvent(Base):
    """Linha do tempo de um documento do imóvel: envio, troca, leitura, uso em laudo, retirada, volta, apagamento e aviso de prazo."""

    __tablename__ = "area_property_doc_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    doc_kind: Mapped[str] = mapped_column(String(40), default="")
    version: Mapped[int] = mapped_column(Integer, default=0)
    kind: Mapped[str] = mapped_column(String(12), default="enviado")
    by: Mapped[str] = mapped_column(String(255), default="")
    note: Mapped[str] = mapped_column(String(300), default="")
    meta: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaValuation(Base):
    """Avaliação do imóvel rural: terra nua por uso do solo, pesquisa de mercado, benfeitorias e os dados do laudo."""

    __tablename__ = "area_valuations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    property_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="CASCADE"), index=True)
    data: Mapped[dict | None] = mapped_column(JSON, nullable=True)  # classes, amostras, benfeitorias e dados do laudo
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class AreaValuationPhoto(Base):
    """Foto de uma benfeitoria da avaliação (vai para o anexo do laudo)."""

    __tablename__ = "area_valuation_photos"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    valuation_id: Mapped[int] = mapped_column(Integer, ForeignKey("area_valuations.id", ondelete="CASCADE"), index=True)
    content_type: Mapped[str] = mapped_column(String(60), default="image/jpeg")
    image: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaValuationReport(Base):
    """Laudo de avaliação emitido: o PDF fica guardado como saiu, com os anexos que levou."""

    __tablename__ = "area_valuation_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    valuation_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_valuations.id", ondelete="SET NULL"), nullable=True, index=True)
    property_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("area_properties.id", ondelete="SET NULL"), nullable=True, index=True)
    number: Mapped[str] = mapped_column(String(20), default="")
    value: Mapped[float | None] = mapped_column(Float, nullable=True)
    purpose: Mapped[str] = mapped_column(String(120), default="")
    attachments: Mapped[list | None] = mapped_column(JSON, nullable=True)
    file_name: Mapped[str] = mapped_column(String(200), default="laudo_avaliacao.pdf")
    pdf: Mapped[bytes | None] = deferred(mapped_column(LargeBinary, nullable=True))
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class AreaImprovementCatalog(Base):
    """Nomes de benfeitorias usados pelos bancos (código, unidade e RTA), com o tipo do SiSGeo. Sugestão no cadastro."""

    __tablename__ = "area_improvement_catalog"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    code: Mapped[int] = mapped_column(Integer, unique=True, index=True)
    name: Mapped[str] = mapped_column(String(160), default="")
    kind: Mapped[str] = mapped_column(String(20), default="outra")
    unit: Mapped[str] = mapped_column(String(30), default="un")
    rta: Mapped[bool] = mapped_column(Boolean, default=False)  # só guardado; não aparece para o usuário
