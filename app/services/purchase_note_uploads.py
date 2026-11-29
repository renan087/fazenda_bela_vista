"""Anexo enviado uma única vez: guardado na leitura da nota e anexado ao confirmar a compra.

Regras:
- O navegador recebe um código aleatório; o banco guarda só o hash dele.
- O código vale para a mesma organização, fazenda e usuário, por ``UPLOAD_TTL``, e uma única vez.
- O conteúdo do arquivo nunca volta para o Python depois de gravado: a cópia para o anexo
  definitivo é feita pelo banco (INSERT … SELECT) e as consultas de controle leem só metadados.
- Cada usuário tem no máximo ``MAX_FILES_PER_USER`` arquivos e ``MAX_BYTES_PER_USER`` guardados;
  ao passar disso, os mais antigos (abandonados) saem primeiro.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import secrets
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import Integer, cast, delete, insert, literal, or_, select, update
from sqlalchemy.orm import Session

from app.models.purchase_note_upload import PurchaseNoteUpload
from app.models.purchased_input_attachment import PurchasedInputAttachment

logger = logging.getLogger(__name__)

UPLOAD_TTL = timedelta(hours=24)
# Código reservado por um envio que não terminou (queda do processo) volta a ser lixo depois disso.
CLAIM_TIMEOUT = timedelta(minutes=30)
MAX_FILE_BYTES = 10 * 1024 * 1024  # mesmo limite do anexo definitivo
MAX_FILES_PER_USER = 5
MAX_BYTES_PER_USER = 40 * 1024 * 1024
CLEANUP_INTERVAL_SECONDS = 30 * 60
CLEANUP_BATCH = 200


@dataclass(frozen=True)
class UploadScope:
    organization_id: int | None
    farm_id: int
    user_id: int


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _valid_token(token: str | None) -> str | None:
    token = (token or "").strip()
    return token if 20 <= len(token) <= 100 else None


def _scope_filter(scope: UploadScope):
    org = (PurchaseNoteUpload.organization_id.is_(None) if scope.organization_id is None
           else PurchaseNoteUpload.organization_id == scope.organization_id)
    return (org, PurchaseNoteUpload.farm_id == scope.farm_id, PurchaseNoteUpload.user_id == scope.user_id)


def _available_filter(now: datetime):
    return (PurchaseNoteUpload.claimed_at.is_(None), PurchaseNoteUpload.expires_at > now)


def store_upload(db: Session, *, raw_bytes: bytes, filename: str, content_type: str, scope: UploadScope) -> str | None:
    """Guarda o arquivo e devolve o código. ``None`` quando não cabe (o navegador envia como antes)."""
    size = len(raw_bytes or b"")
    if not size or size > MAX_FILE_BYTES:
        return None
    now = _now()
    token = secrets.token_urlsafe(32)
    digest = hashlib.sha256(raw_bytes).hexdigest()
    try:
        # Mesmo arquivo lido de novo pelo mesmo usuário: troca só o código, sem gravar o conteúdo outra vez.
        same = db.execute(
            select(PurchaseNoteUpload.id).where(
                *_scope_filter(scope), *_available_filter(now), PurchaseNoteUpload.file_sha256 == digest,
            ).limit(1)
        ).scalar_one_or_none()
        if same is not None:
            db.execute(update(PurchaseNoteUpload).where(PurchaseNoteUpload.id == same).values(
                token_hash=_hash_token(token), expires_at=now + UPLOAD_TTL, filename=filename[:255],
            ))
            db.commit()
            return token

        # Limites por usuário: só metadados, nunca o conteúdo.
        rows = db.execute(
            select(PurchaseNoteUpload.id, PurchaseNoteUpload.size_bytes).where(
                PurchaseNoteUpload.user_id == scope.user_id, *_available_filter(now),
            ).order_by(PurchaseNoteUpload.created_at.desc(), PurchaseNoteUpload.id.desc())
        ).all()
        keep_files, keep_bytes, evict = 1, size, []
        for row_id, row_size in rows:
            if keep_files < MAX_FILES_PER_USER and keep_bytes + (row_size or 0) <= MAX_BYTES_PER_USER:
                keep_files += 1
                keep_bytes += row_size or 0
            else:
                evict.append(row_id)
        if evict:
            db.execute(delete(PurchaseNoteUpload).where(PurchaseNoteUpload.id.in_(evict)))
        db.execute(insert(PurchaseNoteUpload).values(
            token_hash=_hash_token(token), organization_id=scope.organization_id, farm_id=scope.farm_id,
            user_id=scope.user_id, filename=filename[:255], content_type=(content_type or "application/octet-stream")[:120],
            size_bytes=size, file_sha256=digest, file_data=raw_bytes, expires_at=now + UPLOAD_TTL,
        ))
        db.commit()
        return token
    except Exception:
        db.rollback()
        logger.exception("Falha ao guardar o anexo temporário da compra")
        return None


def claim_upload(db: Session, token: str | None, scope: UploadScope) -> int | None:
    """Reserva o código para esta compra (uso único). Devolve o id ou ``None`` se venceu/já foi usado."""
    token = _valid_token(token)
    if not token:
        return None
    now = _now()
    upload_id = db.execute(
        select(PurchaseNoteUpload.id).where(
            PurchaseNoteUpload.token_hash == _hash_token(token), *_scope_filter(scope), *_available_filter(now),
        )
    ).scalar_one_or_none()
    if upload_id is None:
        return None
    # Atualização condicional: entre dois envios simultâneos do mesmo código, só um vence.
    result = db.execute(
        update(PurchaseNoteUpload)
        .where(PurchaseNoteUpload.id == upload_id, PurchaseNoteUpload.claimed_at.is_(None))
        .values(claimed_at=now)
    )
    db.commit()
    return upload_id if result.rowcount == 1 else None


def release_upload(db: Session, upload_id: int | None) -> None:
    """Devolve o código quando a compra não foi registrada (a pessoa pode tentar de novo)."""
    if not upload_id:
        return
    try:
        db.rollback()
        db.execute(update(PurchaseNoteUpload).where(PurchaseNoteUpload.id == upload_id).values(claimed_at=None))
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("Falha ao liberar o anexo temporário da compra")


def attach_upload(db: Session, upload_id: int, purchased_input_id: int) -> bool:
    """Copia o arquivo para o anexo definitivo e apaga o temporário na mesma transação.

    A cópia acontece dentro do banco: o conteúdo não passa pela memória do processo web.
    Se algo falhar, nada muda (o temporário continua, o anexo definitivo não é criado).
    """
    source = select(
        PurchaseNoteUpload.filename,
        PurchaseNoteUpload.content_type,
        PurchaseNoteUpload.file_data,
        cast(literal(int(purchased_input_id)), Integer).label("purchased_input_id"),
    ).where(PurchaseNoteUpload.id == upload_id, PurchaseNoteUpload.claimed_at.is_not(None))
    try:
        copied = db.execute(insert(PurchasedInputAttachment).from_select(
            ["filename", "content_type", "file_data", "purchased_input_id"], source,
        ))
        if copied.rowcount != 1:
            db.rollback()
            return False
        db.execute(delete(PurchaseNoteUpload).where(PurchaseNoteUpload.id == upload_id))
        db.commit()
        return True
    except Exception:
        db.rollback()
        raise


def attach_upload_to_assets(db: Session, upload_id: int, asset_ids: list[int], *, commit: bool = True) -> bool:
    """Copia o arquivo para o anexo de cada bem e apaga o temporário.

    Com ``commit=False`` a cópia entra na transação de quem chamou (ex.: o cadastro dos bens),
    que decide gravar ou desfazer tudo junto. Sem ``commit``, quem chama faz rollback em caso de falha.
    """
    from app.models.equipment_asset_attachment import EquipmentAssetAttachment

    if not asset_ids:
        return False
    try:
        for asset_id in asset_ids:
            source = select(
                PurchaseNoteUpload.filename, PurchaseNoteUpload.content_type, PurchaseNoteUpload.file_data,
                cast(literal(int(asset_id)), Integer).label("equipment_asset_id"),
            ).where(PurchaseNoteUpload.id == upload_id, PurchaseNoteUpload.claimed_at.is_not(None))
            copied = db.execute(insert(EquipmentAssetAttachment).from_select(
                ["filename", "content_type", "file_data", "equipment_asset_id"], source,
            ))
            if copied.rowcount != 1:
                if commit:
                    db.rollback()
                return False
        db.execute(delete(PurchaseNoteUpload).where(PurchaseNoteUpload.id == upload_id))
        if commit:
            db.commit()
        return True
    except Exception:
        if commit:
            db.rollback()
        raise


def delete_expired_uploads(db: Session, *, batch: int = CLEANUP_BATCH) -> int:
    """Apaga vencidos e reservas abandonadas, em lotes pequenos (sem ler o conteúdo)."""
    now = _now()
    removed = 0
    while True:
        ids = db.execute(
            select(PurchaseNoteUpload.id).where(or_(
                PurchaseNoteUpload.expires_at <= now,
                PurchaseNoteUpload.claimed_at <= now - CLAIM_TIMEOUT,
            )).limit(batch)
        ).scalars().all()
        if not ids:
            return removed
        db.execute(delete(PurchaseNoteUpload).where(PurchaseNoteUpload.id.in_(ids)))
        db.commit()
        removed += len(ids)
        if len(ids) < batch:
            return removed


async def upload_cleanup_loop() -> None:
    from app.db.session import SessionLocal

    def cleanup():
        with SessionLocal() as db:
            removed = delete_expired_uploads(db)
            if removed:
                logger.info("Anexos temporários de compra removidos: %s", removed)

    while True:
        try:
            await asyncio.to_thread(cleanup)
        except Exception:
            logger.exception("Falha ao remover anexos temporários de compra")
        await asyncio.sleep(CLEANUP_INTERVAL_SECONDS)
