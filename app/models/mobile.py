"""Tabelas do SiSFarm Mobile (aparelhos, tokens, autorizacao offline, sincronizacao e anexos no R2).

Todas sao criadas e evoluidas pelo Alembic (``info={"managed_by": "alembic"}``); o ``create_all``
do arranque as ignora. As tabelas ``sync_changes`` e ``sync_state`` usam tipos exclusivos do
PostgreSQL (``xid8``) e existem apenas na migration, consultadas por SQL direto.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base

ALEMBIC = {"managed_by": "alembic"}


class MobileDevice(Base):
    __tablename__ = "mobile_devices"
    __table_args__ = (
        UniqueConstraint("user_id", "installation_id", name="uq_mobile_devices_user_installation"),
        {"info": ALEMBIC},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    organization_id: Mapped[int | None] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True, index=True)
    installation_id: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(120), nullable=False, default="")
    platform: Mapped[str] = mapped_column(String(16), nullable=False, default="android")
    os_version: Mapped[str] = mapped_column(String(40), nullable=False, default="")
    app_version: Mapped[str] = mapped_column(String(40), nullable=False, default="")
    # Chave do "cofre" local (banco SQLite e arquivos), cifrada no servidor. Apagar = destruir os dados do aparelho.
    vault_key_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Hash de senha + versão do 2FA no login: se mudar, o refresh deixa de valer (exige novo login).
    credential_stamp: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_reason: Mapped[str | None] = mapped_column(String(120), nullable=True)


class MobileRefreshToken(Base):
    __tablename__ = "mobile_refresh_tokens"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    device_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("mobile_devices.id", ondelete="CASCADE"), nullable=False, index=True)
    family_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False, index=True)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    issued_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MobileOfflineGrant(Base):
    """Autorizacao offline assinada entregue ao aparelho: o que o usuario podia fazer e ate quando."""

    __tablename__ = "mobile_offline_grants"
    __table_args__ = {"info": ALEMBIC}

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    device_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("mobile_devices.id", ondelete="CASCADE"), nullable=False, index=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    issued_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    permissions_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    farm_ids_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    read_only: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class MobileOrganizationSettings(Base):
    __tablename__ = "mobile_organization_settings"
    __table_args__ = {"info": ALEMBIC}

    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), primary_key=True)
    offline_days: Mapped[int] = mapped_column(Integer, nullable=False, default=7)


class SyncOperation(Base):
    """Registro idempotente de cada operacao enviada pelo app (op_id gerado no aparelho)."""

    __tablename__ = "sync_operations"
    __table_args__ = (
        Index("ix_sync_operations_org_status", "organization_id", "status"),
        {"info": ALEMBIC},
    )

    op_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    organization_id: Mapped[int] = mapped_column(Integer, nullable=False)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    device_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False, index=True)
    entity: Mapped[str] = mapped_column(String(40), nullable=False)
    action: Mapped[str] = mapped_column(String(10), nullable=False)
    record_uuid: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    # Guardado apenas quando a operacao fica em quarentena (precisa de revisao humana).
    payload_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    result_json: Mapped[str] = mapped_column(Text, nullable=False, default="{}")
    grant_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    client_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class MediaObject(Base):
    """Anexo novo guardado no Cloudflare R2. Anexos antigos continuam no PostgreSQL."""

    __tablename__ = "media_objects"
    __table_args__ = (
        Index("ix_media_objects_record", "entity", "record_uuid"),
        Index("ix_media_objects_org_status", "organization_id", "status"),
        {"info": ALEMBIC},
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    farm_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    uploaded_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    device_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    entity: Mapped[str] = mapped_column(String(40), nullable=False)
    record_uuid: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    storage: Mapped[str] = mapped_column(String(12), nullable=False, default="r2")
    object_key: Mapped[str] = mapped_column(String(300), nullable=False, unique=True)
    content_type: Mapped[str] = mapped_column(String(80), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MediaUsageMonthly(Base):
    __tablename__ = "media_usage_monthly"
    __table_args__ = {"info": ALEMBIC}

    organization_id: Mapped[int] = mapped_column(ForeignKey("organizations.id", ondelete="CASCADE"), primary_key=True)
    month: Mapped[str] = mapped_column(String(7), primary_key=True)
    uploaded_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    upload_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
