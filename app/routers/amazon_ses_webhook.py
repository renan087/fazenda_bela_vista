"""Webhook do Amazon SES via SNS.

POST /api/webhooks/amazon-ses
- Recusa (503) enquanto AWS_SES_SNS_TOPIC_ARN não estiver configurado.
- Recusa (403) qualquer notificação sem assinatura válida do SNS ou de outro tópico (email_events.verify).
- SubscriptionConfirmation: confirma a inscrição só depois de verificada.
- Notification: aplica o evento do SES uma única vez (idempotente pelo MessageId do SNS).
"""

from __future__ import annotations

import json
import logging

from fastapi import APIRouter, HTTPException, Request
from fastapi.concurrency import run_in_threadpool

from app.db.session import SessionLocal
from app.services import email_events

logger = logging.getLogger("uvicorn.error.amazon_ses")

router = APIRouter(prefix="/api/webhooks", tags=["amazon-ses-webhook"])
MAX_BODY_BYTES = 256_000
SESSION_FACTORY = SessionLocal


def _process(payload: dict) -> str:
    with SESSION_FACTORY() as db:
        try:
            outcome = email_events.handle(db, payload)
            db.commit()
            return outcome
        except Exception:
            db.rollback()
            raise


@router.post("/amazon-ses")
async def amazon_ses_receive(request: Request):
    if not email_events.allowed_topics():
        logger.warning("Webhook do SES rejeitado: AWS_SES_SNS_TOPIC_ARN não configurado.")
        raise HTTPException(status_code=503, detail="Webhook não configurado no servidor")
    raw = await request.body()
    if not raw or len(raw) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413 if raw else 400, detail="Corpo inválido")
    try:
        payload = json.loads(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail="JSON inválido") from None
    header = request.headers.get("x-amz-sns-message-type")
    try:
        await run_in_threadpool(email_events.verify, payload, message_type_header=header)
    except email_events.SnsVerificationError as exc:
        logger.warning("Webhook do SES recusado: %s", exc)
        raise HTTPException(status_code=403, detail="Notificação não autenticada") from None
    except Exception:
        logger.exception("Webhook do SES: falha ao conferir a assinatura")
        raise HTTPException(status_code=503, detail="Não foi possível conferir a assinatura agora") from None
    try:
        outcome = await run_in_threadpool(_process, payload)
    except Exception:
        logger.exception("Webhook do SES: falha ao processar %s", payload.get("Type"))
        raise HTTPException(status_code=500, detail="Falha ao processar; o SNS vai tentar de novo") from None
    return {"ok": True, "resultado": outcome}
