"""Orquestra a leitura autorizada de um anexo de compra."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import logging
from io import BytesIO
from threading import BoundedSemaphore
from time import monotonic

from PIL import Image
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from app.models.nfe_repository import PurchaseNoteReadCache, PurchaseNoteReadMetric
from app.services import meudanfe_service, purchase_import
from app.services.nfe_work_lock import try_work_lock
from app.services.purchase_local_scan import MAX_IMAGE_PIXELS, heavy_work_slot, scan_purchase_note
from app.services.soil_import.pdf_extractor import ExtractedPage

logger = logging.getLogger(__name__)
request_slots = BoundedSemaphore(2)
PENDING_MESSAGE = "A leitura da nota ainda está em andamento. Tente novamente em instantes."
BUSY_MESSAGE = "Há outras notas sendo lidas. Tente novamente em instantes."
UNREADABLE_MESSAGE = "Não foi possível ler os dados da nota. Envie um arquivo mais nítido ou preencha manualmente."
# Origem exibida ao produtor: nunca revela repositório interno, provedor ou custo.
SOURCE_OFFICIAL = "oficial"
SOURCE_AI = "ia"
SAME_NOTE = "mesma_nota"


class PurchaseReadError(ValueError):
    def __init__(self, message: str, status_code: int = 422):
        super().__init__(message)
        self.status_code = status_code


def _metric(mechanism, outcome, duration_ms=0, *, cost_usd=0, avoided_ai=0):
    return PurchaseNoteReadMetric(
        mechanism=mechanism, outcome=outcome, duration_ms=duration_ms,
        cost_usd=cost_usd, avoided_ai=avoided_ai,
    )


def _load_cache(db, key):
    return db.scalar(select(PurchaseNoteReadCache.data).where(
        PurchaseNoteReadCache.fingerprint == key,
        PurchaseNoteReadCache.expires_at > datetime.now(timezone.utc),
    ))


def _reuse_ai_result(cached, metrics):
    if cached.get("extracted"):
        metrics.append(_metric("read_cache", "success", avoided_ai=1))
        note = purchase_import.ExtractedPurchaseNote.model_validate(cached["extracted"])
        return note, cached.get("warnings", []), cached.get("source", SOURCE_AI)
    if cached.get("in_progress"):
        raise PurchaseReadError(PENDING_MESSAGE, 202)
    if cached.get("failed"):
        metrics.append(_metric("read_cache", "error"))
        raise PurchaseReadError(cached.get("message", UNREADABLE_MESSAGE), cached["failed"])
    return None


def _read_authorized_file(db, raw_bytes, filename, content_type, scope, cached, save_cache, metrics, imported_key=None):
    is_pdf = purchase_import.purchase_document_is_pdf(filename, content_type, raw_bytes)
    # Lê só o cabeçalho da imagem no processo web, inclusive quando o leitor local
    # atinge seu limite e a imagem segue para a leitura integral. Resultado já pronto dispensa a checagem.
    if not is_pdf and not (cached and cached.get("extracted")):
        try:
            with Image.open(BytesIO(raw_bytes), formats=["JPEG", "PNG", "WEBP"]) as image:
                if image.width * image.height > MAX_IMAGE_PIXELS:
                    raise PurchaseReadError("A foto tem resolução muito alta. Envie uma versão menor.")
        except (OSError, Image.DecompressionBombError):
            raise PurchaseReadError("Não foi possível abrir a foto. Envie um JPG, PNG ou WEBP válido.") from None

    # None = sem leitura local nesta tentativa; a leitura integral extrai o texto do PDF de novo.
    text_pages = None
    if not cached:
        local = scan_purchase_note(raw_bytes, is_pdf)
        if local is None:
            raise PurchaseReadError(BUSY_MESSAGE, 503)
        if local.get("error"):
            metrics.append(_metric("local_scan", "error"))
            raise PurchaseReadError(local["error"])
        metrics.extend(_metric(*stage) for stage in local.get("stages", []))
        keys = local.get("keys", [])
        if len(keys) > 1:
            save_cache({"multiple": True}, minutes=15)
            raise PurchaseReadError("O arquivo contém mais de uma nota fiscal. Envie uma nota por arquivo.")
        cached = {"key": keys[0] if keys else None}
        text_pages = local.get("pages")
        # O texto local fica só na memória. Uma nova tentativa de consulta pode reutilizar a chave.
        if keys:
            save_cache(cached, minutes=15)
    if cached.get("multiple"):
        raise PurchaseReadError("O arquivo contém mais de uma nota fiscal. Envie uma nota por arquivo.")

    key = cached.get("key")
    if key and imported_key and key == imported_key:
        # A mesma nota já foi importada pela chave: o arquivo só fica anexado.
        return None, [], SAME_NOTE
    if key:
        try:
            result = meudanfe_service.lookup_nfe_by_access_key(db, key, **scope)
        except meudanfe_service.MeuDanfeError as exc:
            if exc.status_code == 202:
                raise PurchaseReadError(PENDING_MESSAGE, 202) from None
            if exc.provider_status == "RATE_LIMITED":
                raise PurchaseReadError(
                    "O limite de consultas foi atingido. Aguarde alguns minutos antes de tentar novamente.", 429,
                ) from None
            # Qualquer outra falha da consulta (configuração, provedor fora do ar, nota indisponível)
            # não impede a leitura do arquivo: segue para a leitura integral.
            metrics.append(_metric("attachment_lookup", "error"))
        else:
            note = result.extracted
            mechanism = f"attachment_{result.source}"
            if note.supplier and note.invoice_number and note.purchase_date and note.items:
                metrics.append(_metric(mechanism, "success", result.duration_ms, avoided_ai=1))
                return note, [], SOURCE_OFFICIAL
            metrics.append(_metric(mechanism, "incomplete", result.duration_ms))

    if reused := _reuse_ai_result(cached, metrics):
        return reused

    ai_args = {
        "raw_bytes": raw_bytes, "filename": filename, "content_type": content_type,
        "pdf_pages": text_pages if is_pdf and text_pages is not None else None, "key": key, "save_cache": save_cache, "metrics": metrics,
    }
    if not key:
        return _read_with_ai(**ai_args)

    # Formatos diferentes da mesma nota não disparam leitura integral simultânea
    # na mesma fazenda. Só um resultado completo é reutilizado entre arquivos.
    scoped_key = sha256(f"purchase-ai:{scope['organization_id']}:{scope['farm_id']}:{key}".encode()).hexdigest()
    with try_work_lock(db, f"purchase-ai:{scoped_key}") as claimed:
        if not claimed:
            raise PurchaseReadError(PENDING_MESSAGE, 202)
        shared = _load_cache(db, scoped_key)
        db.commit()
        if shared and (reused := _reuse_ai_result(shared, metrics)):
            return reused
        return _read_with_ai(**ai_args, shared_cache_key=scoped_key)


def _read_with_ai(*, raw_bytes, filename, content_type, pdf_pages, key, save_cache, metrics, shared_cache_key=None):
    if not heavy_work_slot.acquire(blocking=False):
        raise PurchaseReadError(BUSY_MESSAGE, 503)

    started = monotonic()
    result = None
    invoice_matches_key = False
    try:
        # Se o processo cair após enviar a leitura, aguarda seu prazo antes de repetir.
        save_cache({"key": key, "in_progress": True}, minutes=3)
        if shared_cache_key:
            save_cache({"in_progress": True}, minutes=3, cache_key=shared_cache_key)
        pdf_text = None
        if pdf_pages is not None:
            pdf_text = purchase_import._evaluate_purchase_pdf_quality([
                ExtractedPage(page_number=index, text=text, has_images=not text.strip())
                for index, text in enumerate(pdf_pages, 1)
            ])
        result = purchase_import.interpret_purchase_document(
            filename=filename, content_type=content_type, raw_bytes=raw_bytes, local_pdf_text=pdf_text,
        )
        note = result.extracted
        if not note.is_purchase_document:
            raise PurchaseReadError("O arquivo não parece ser uma nota ou um recibo de compra.")
        if not (note.supplier or note.invoice_number or note.items):
            raise PurchaseReadError(UNREADABLE_MESSAGE)
        if key and note.invoice_number:
            invoice = "".join(char for char in note.invoice_number if "0" <= char <= "9")
            invoice_matches_key = bool(invoice) and invoice.lstrip("0") == key[25:34].lstrip("0")
            if invoice and not invoice_matches_key:
                raise PurchaseReadError("O número lido na nota não confere com a chave. Confira o arquivo antes de continuar.")
    except Exception as exc:
        metrics.append(_metric("ai", "error", round((monotonic() - started) * 1000),
                               cost_usd=result.estimated_cost_usd if result else 0))
        status = 503 if result is None else 422
        message = str(exc) if isinstance(exc, PurchaseReadError) else UNREADABLE_MESSAGE
        save_cache({"key": key, "failed": status, "message": message}, minutes=2)
        if shared_cache_key and result is not None:
            save_cache({}, minutes=2, cache_key=shared_cache_key)
        if isinstance(exc, PurchaseReadError):
            raise
        logger.warning("Leitura integral de compra falhou: %s", type(exc).__name__)
        raise PurchaseReadError(UNREADABLE_MESSAGE, status) from None
    finally:
        heavy_work_slot.release()

    metrics.append(_metric("ai", "success", round((monotonic() - started) * 1000),
                           cost_usd=result.estimated_cost_usd))
    cache_payload = {"key": key, "extracted": note.model_dump(), "warnings": result.pre_warnings, "source": SOURCE_AI}
    if len(json.dumps(cache_payload, ensure_ascii=True)) <= 256 * 1024:
        save_cache(cache_payload, minutes=15)
        if shared_cache_key:
            complete = (note.overall_confidence == "high" and note.supplier and note.purchase_date and note.items
                        and invoice_matches_key)
            save_cache(cache_payload if complete else {}, minutes=15, cache_key=shared_cache_key)
    else:
        save_cache({"key": key}, minutes=2)
        if shared_cache_key:
            save_cache({}, minutes=2, cache_key=shared_cache_key)
    return note, result.pre_warnings, SOURCE_AI


def read_purchase_note(
    db: Session, *, raw_bytes: bytes, filename: str, content_type: str,
    organization_id: int | None, farm_id: int, user_id: int, imported_key: str | None = None,
):
    """Retorna ``(nota, avisos, origem)``. Origem ``mesma_nota`` vem com nota ``None``."""
    scope = {"organization_id": organization_id, "farm_id": farm_id, "user_id": user_id}
    fingerprint = sha256(f"{organization_id}:{farm_id}:".encode())
    fingerprint.update(raw_bytes)
    key = fingerprint.hexdigest()
    metrics = []
    started = monotonic()
    outcome = "error"

    try:
        with try_work_lock(db, f"purchase-file:{key}") as claimed:
            if not claimed:
                raise PurchaseReadError(PENDING_MESSAGE, 202)
            now = datetime.now(timezone.utc)
            cache_table = PurchaseNoteReadCache
            expired = select(cache_table.fingerprint).where(
                cache_table.expires_at <= now, cache_table.fingerprint != key,
            ).order_by(cache_table.expires_at).limit(50)
            # A limpeza limitada evita acumular anexos interpretados após o prazo de reuso.
            db.execute(delete(cache_table).where(
                cache_table.expires_at <= now, cache_table.fingerprint.in_(expired),
            ))
            cached = _load_cache(db, key)
            db.commit()

            def save_cache(data, *, minutes, cache_key=key):
                insert = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
                row = insert(cache_table).values(
                    fingerprint=cache_key, data=data, expires_at=datetime.now(timezone.utc) + timedelta(minutes=minutes),
                )
                db.execute(row.on_conflict_do_update(
                    index_elements=[cache_table.fingerprint],
                    set_={"data": row.excluded.data, "expires_at": row.excluded.expires_at},
                ))
                db.commit()

            result = _read_authorized_file(
                db, raw_bytes, filename, content_type, scope, cached, save_cache, metrics, imported_key,
            )
            outcome = "success"
            return result
    except PurchaseReadError as exc:
        if exc.status_code == 202:
            outcome = "pending"
        raise
    finally:
        try:
            db.rollback()
            db.add_all(metrics + [_metric("attachment", outcome, round((monotonic() - started) * 1000))])
            db.commit()
        except Exception:
            db.rollback()
            logger.exception("Falha ao gravar métricas da leitura de compra")
