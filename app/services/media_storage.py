"""Anexos novos no Cloudflare R2 (bucket privado). Os anexos antigos continuam no PostgreSQL.

Fluxo do app:
1. ``reserve_upload``: confere permissões e cotas, cria ``media_objects`` (pendente) e devolve uma
   URL assinada de PUT válida por poucos minutos, presa ao tipo e ao tamanho declarados.
2. O app envia o arquivo direto ao R2 (o servidor não trafega o arquivo nem guarda credenciais no app).
3. ``complete_upload``: o servidor confere no R2 (HEAD) o tamanho e o sha256 gravado nos metadados;
   se não bater, apaga o objeto. Só então soma o consumo do mês.

Proteção de custos: kill switch (``MEDIA_UPLOADS_ENABLED``), tamanho máximo por arquivo e por tipo,
quantidade por registro, envios por usuário/dia, volume mensal e armazenamento por organização e
um teto global do bucket. Reservas abandonadas são apagadas por ``cleanup_stale_uploads``.
Nunca registrar URLs assinadas nem credenciais em log.
"""

from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass
from datetime import timedelta
from functools import lru_cache

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.timezone import utc_now
from app.models import MediaObject, MediaUsageMonthly

logger = logging.getLogger(__name__)

IMAGE_TYPES = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp", "image/heic": "heic"}
DOCUMENT_TYPES = {"application/pdf": "pdf"}
ALLOWED_TYPES = {**IMAGE_TYPES, **DOCUMENT_TYPES}
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MB = 1024 * 1024
PENDING_TTL = timedelta(hours=24)
MEDIA_LOCK_BASE = 0x5346_4D00_0000_0000  # 'SFM' + organização: trava das cotas de anexos


class MediaError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


def r2_configured() -> bool:
    s = get_settings()
    return all([s.r2_access_key_id, s.r2_secret_access_key, s.r2_endpoint_url, s.r2_bucket_name])


@lru_cache(maxsize=1)
def _client_for(endpoint: str, key_id: str, bucket: str):
    import boto3  # importação tardia: só quem usa anexos paga a memória do boto3
    from botocore.config import Config

    s = get_settings()
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key_id,
        aws_secret_access_key=s.r2_secret_access_key,
        region_name="auto",
        config=Config(signature_version="s3v4", retries={"max_attempts": 3, "mode": "standard"}),
    )


def _client():
    if not r2_configured():
        raise MediaError("storage_unavailable", "Envio de arquivos indisponível no momento.", 503)
    s = get_settings()
    return _client_for(s.r2_endpoint_url, s.r2_access_key_id, s.r2_bucket_name)


def _month(now=None) -> str:
    return (now or utc_now()).strftime("%Y-%m")


def _object_key(organization_id: int, entity: str, media_id: uuid.UUID, content_type: str) -> str:
    now = utc_now()
    return f"org/{organization_id}/{entity}/{now:%Y/%m}/{media_id}.{ALLOWED_TYPES[content_type]}"


@dataclass(frozen=True)
class UploadTicket:
    media_id: str
    upload_url: str | None
    headers: dict[str, str]
    expires_in: int
    already_uploaded: bool = False


def _check_limits(db: Session, organization_id: int, user_id: int, entity: str, record_uuid: uuid.UUID,
                  content_type: str, size_bytes: int) -> None:
    s = get_settings()
    if not s.media_uploads_enabled:
        raise MediaError("uploads_disabled", "Envio de arquivos pausado temporariamente. Seus arquivos ficam guardados no aparelho.", 503)
    if content_type not in ALLOWED_TYPES:
        raise MediaError("type_not_allowed", "Tipo de arquivo não permitido. Envie foto (JPG, PNG, WEBP, HEIC) ou PDF.")
    max_mb = s.media_max_image_mb if content_type in IMAGE_TYPES else s.media_max_file_mb
    if size_bytes <= 0 or size_bytes > max_mb * MB:
        raise MediaError("too_large", f"Arquivo maior que o permitido ({max_mb} MB).")

    per_record = db.execute(
        select(func.count()).select_from(MediaObject).where(
            MediaObject.entity == entity, MediaObject.record_uuid == record_uuid, MediaObject.status != "deleted"
        )
    ).scalar_one()
    if per_record >= s.media_max_files_per_record:
        raise MediaError("too_many_files", f"Limite de {s.media_max_files_per_record} arquivos por registro.")

    since = utc_now() - timedelta(days=1)
    per_user_day = db.execute(
        select(func.count()).select_from(MediaObject).where(
            MediaObject.uploaded_by_user_id == user_id, MediaObject.created_at >= since
        )
    ).scalar_one()
    if per_user_day >= s.media_max_uploads_per_user_day:
        raise MediaError("daily_limit", "Limite diário de envios atingido. Os arquivos seguem no aparelho e sobem amanhã.", 429)

    usage = db.get(MediaUsageMonthly, (organization_id, _month()))
    if (usage.uploaded_bytes if usage else 0) + size_bytes > s.media_org_monthly_upload_mb * MB:
        raise MediaError("monthly_limit", "Limite mensal de envio de arquivos da organização atingido.", 429)

    live = (MediaObject.status.in_(("pending", "ready")))
    org_bytes = db.execute(
        select(func.coalesce(func.sum(MediaObject.size_bytes), 0)).where(MediaObject.organization_id == organization_id, live)
    ).scalar_one()
    if org_bytes + size_bytes > s.media_org_storage_mb * MB:
        raise MediaError("storage_limit", "Espaço de arquivos da organização esgotado.", 429)
    global_bytes = db.execute(select(func.coalesce(func.sum(MediaObject.size_bytes), 0)).where(live)).scalar_one()
    if global_bytes + size_bytes > s.media_global_storage_mb * MB:
        logger.error("Teto global de armazenamento do R2 atingido (%s bytes).", global_bytes)
        raise MediaError("storage_limit", "Envio de arquivos indisponível no momento.", 503)


def reserve_upload(db: Session, *, media_id: uuid.UUID, organization_id: int, farm_id: int | None, user_id: int,
                   device_id: uuid.UUID | None, entity: str, record_uuid: uuid.UUID, content_type: str,
                   size_bytes: int, sha256: str) -> UploadTicket:
    sha256 = (sha256 or "").lower()
    if not SHA256_RE.match(sha256):
        raise MediaError("invalid_checksum", "Arquivo inválido. Tente anexar novamente.")
    # Serializa reservas da organização: as cotas não estouram com envios simultâneos.
    db.execute(text("SELECT pg_advisory_xact_lock(CAST(:k AS bigint))"), {"k": MEDIA_LOCK_BASE + organization_id})
    existing = db.get(MediaObject, media_id)
    if existing is not None:
        same = (existing.organization_id == organization_id and existing.record_uuid == record_uuid
                and existing.sha256 == sha256 and existing.size_bytes == size_bytes)
        if not same:
            raise MediaError("invalid_id", "Identificador de arquivo já utilizado.", 409)
        if existing.status == "ready":
            return UploadTicket(str(media_id), None, {}, 0, already_uploaded=True)
        return _ticket(existing)
    _check_limits(db, organization_id, user_id, entity, record_uuid, content_type, size_bytes)
    media = MediaObject(
        id=media_id, organization_id=organization_id, farm_id=farm_id, uploaded_by_user_id=user_id,
        device_id=device_id, entity=entity, record_uuid=record_uuid, storage="r2",
        object_key=_object_key(organization_id, entity, media_id, content_type), content_type=content_type,
        size_bytes=size_bytes, sha256=sha256, status="pending",
    )
    db.add(media)
    db.flush()
    return _ticket(media)


def _ticket(media: MediaObject) -> UploadTicket:
    s = get_settings()
    headers = {"Content-Type": media.content_type, "x-amz-meta-sha256": media.sha256}
    url = _client().generate_presigned_url(
        "put_object",
        Params={"Bucket": s.r2_bucket_name, "Key": media.object_key, "ContentType": media.content_type,
                "ContentLength": media.size_bytes, "Metadata": {"sha256": media.sha256}},
        ExpiresIn=s.media_presign_seconds,
    )
    return UploadTicket(str(media.id), url, headers, s.media_presign_seconds)


def complete_upload(db: Session, media: MediaObject) -> MediaObject:
    if media.status == "ready":
        return media
    if media.status != "pending":
        raise MediaError("invalid_state", "Arquivo não está aguardando envio.", 409)
    s = get_settings()
    client = _client()
    try:
        head = client.head_object(Bucket=s.r2_bucket_name, Key=media.object_key)
    except Exception:
        raise MediaError("not_uploaded", "O arquivo ainda não chegou ao servidor. Tente enviar novamente.", 409) from None
    size_ok = int(head.get("ContentLength", -1)) == media.size_bytes
    sha_ok = (head.get("Metadata") or {}).get("sha256") == media.sha256
    if not (size_ok and sha_ok):
        client.delete_object(Bucket=s.r2_bucket_name, Key=media.object_key)
        raise MediaError("checksum_mismatch", "O arquivo chegou incompleto. Ele será enviado de novo.", 409)
    media.status = "ready"
    media.completed_at = utc_now()
    db.execute(
        pg_insert(MediaUsageMonthly.__table__)
        .values(organization_id=media.organization_id, month=_month(), uploaded_bytes=media.size_bytes, upload_count=1)
        .on_conflict_do_update(
            index_elements=["organization_id", "month"],
            set_={"uploaded_bytes": MediaUsageMonthly.__table__.c.uploaded_bytes + media.size_bytes,
                  "upload_count": MediaUsageMonthly.__table__.c.upload_count + 1},
        )
    )
    return media


def download_url(media: MediaObject) -> str:
    if media.status != "ready":
        raise MediaError("not_ready", "Arquivo ainda não disponível.", 409)
    s = get_settings()
    return _client().generate_presigned_url(
        "get_object", Params={"Bucket": s.r2_bucket_name, "Key": media.object_key}, ExpiresIn=s.media_presign_seconds
    )


def delete_media(db: Session, media: MediaObject) -> None:
    if media.status == "deleted":
        return
    s = get_settings()
    _client().delete_object(Bucket=s.r2_bucket_name, Key=media.object_key)
    media.status = "deleted"
    media.deleted_at = utc_now()


def cleanup_stale_uploads(db: Session, limit: int = 200) -> int:
    """Remove reservas nunca concluídas (e o objeto parcial, se houver)."""
    if not r2_configured():
        return 0
    cutoff = utc_now() - PENDING_TTL
    stale = db.execute(
        select(MediaObject).where(MediaObject.status == "pending", MediaObject.created_at < cutoff).limit(limit)
    ).scalars().all()
    for media in stale:
        try:
            delete_media(db, media)
        except Exception:
            logger.warning("Falha ao limpar anexo pendente %s", media.id)
    db.commit()
    return len(stale)
