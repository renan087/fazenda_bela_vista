"""Eventos do Amazon SES recebidos pelo SNS: autenticidade da notificação e efeito no SiSFarm.

Autenticidade (https://docs.aws.amazon.com/sns/latest/dg/sns-verify-signature-of-message.html):
- TopicArn precisa estar em AWS_SES_SNS_TOPIC_ARN (lista fechada);
- o certificado só é buscado em https://sns.<região-do-tópico>.amazonaws.com/<…>.pem (sem redirecionamento,
  tamanho limitado, cache em memória) — nada de URL arbitrária vinda do corpo (SSRF);
- a assinatura (SignatureVersion 1 = SHA1, 2 = SHA256, RSA PKCS#1 v1.5) é conferida sobre os campos canônicos;
- notificações velhas demais são recusadas; o MessageId do SNS é gravado (EmailWebhookEvent) e uma repetição
  não tem efeito nenhum.

Efeito (eventos do Configuration Set): a situação do envio (EmailDelivery) só avança pela ordem de RANK, então
eventos fora de ordem não desfazem uma devolução ou reclamação. Devolução permanente e reclamação bloqueiam o
endereço para o Marketing; reclamação e descadastro pelo provedor tiram a pessoa da lista na hora.
"""

from __future__ import annotations

import base64
import json
import logging
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.models.email_delivery import EmailDelivery, EmailWebhookEvent
from app.services.email_delivery import mask_email

logger = logging.getLogger("uvicorn.error.amazon_ses")

MAX_AGE = timedelta(hours=6)
MAX_SKEW = timedelta(minutes=5)
MAX_CERT_BYTES = 16_384
_SNS_HOST = re.compile(r"^sns\.([a-z0-9-]+)\.amazonaws\.com$")
_ARN = re.compile(r"^arn:aws:sns:([a-z0-9-]+):(\d{12}):([A-Za-z0-9_-]{1,256})$")
NOTIFICATION_KEYS = ("Message", "MessageId", "Subject", "Timestamp", "TopicArn", "Type")
SUBSCRIPTION_KEYS = ("Message", "MessageId", "SubscribeURL", "Timestamp", "Token", "TopicArn", "Type")
TYPES = ("Notification", "SubscriptionConfirmation", "UnsubscribeConfirmation")

# Situação do envio e sua gravidade: um evento só muda a situação se for de gravidade igual ou maior.
RANK = {
    "enviado": 1, "atrasado": 2, "devolucao_temporaria": 2, "entregue": 3,
    "devolvido": 5, "rejeitado": 5, "falha_renderizacao": 5, "reclamacao": 6,
}


class SnsVerificationError(Exception):
    pass


# ---------------------------------------------------------------- autenticidade


def allowed_topics() -> set[str]:
    raw = get_settings().aws_ses_sns_topic_arn or ""
    return {item.strip() for item in raw.split(",") if item.strip()}


def _topic_region(topic_arn: str) -> str:
    match = _ARN.match(topic_arn or "")
    if not match:
        raise SnsVerificationError("TopicArn inválido")
    return match.group(1)


def _check_sns_url(url: str, region: str, *, suffix: str | None = None) -> str:
    """Só https://sns.<região>.amazonaws.com, porta padrão, sem usuário/senha embutidos."""
    parts = urlsplit(url or "")
    host = (parts.hostname or "").lower()
    match = _SNS_HOST.match(host)
    if parts.scheme != "https" or not match or match.group(1) != region:
        raise SnsVerificationError("Endereço fora do SNS da região do tópico")
    if parts.username or parts.password or parts.port not in (None, 443):
        raise SnsVerificationError("Endereço do SNS com componentes não permitidos")
    if suffix and not parts.path.endswith(suffix):
        raise SnsVerificationError("Endereço do certificado inválido")
    return url


_cert_cache: dict[str, object] = {}
_cert_lock = threading.Lock()


def _fetch(url: str, *, limit: int) -> bytes:
    import httpx

    with httpx.Client(timeout=5.0, follow_redirects=False) as client:
        with client.stream("GET", url) as response:
            if response.status_code != 200:
                raise SnsVerificationError(f"SNS respondeu {response.status_code}")
            data = b""
            for chunk in response.iter_bytes():
                data += chunk
                if len(data) > limit:
                    raise SnsVerificationError("Resposta do SNS grande demais")
            return data


def _public_key(cert_url: str):
    from cryptography import x509

    with _cert_lock:
        cached = _cert_cache.get(cert_url)
    if cached is not None:
        return cached
    cert = x509.load_pem_x509_certificate(FETCH(cert_url, limit=MAX_CERT_BYTES))
    now = datetime.now(timezone.utc)
    if not (cert.not_valid_before_utc <= now <= cert.not_valid_after_utc):
        raise SnsVerificationError("Certificado do SNS fora da validade")
    key = cert.public_key()
    with _cert_lock:
        if len(_cert_cache) > 20:
            _cert_cache.clear()
        _cert_cache[cert_url] = key
    return key


FETCH = _fetch  # trocado nos testes


def string_to_sign(payload: dict) -> bytes:
    keys = NOTIFICATION_KEYS if payload.get("Type") == "Notification" else SUBSCRIPTION_KEYS
    out = []
    for key in keys:
        if key in payload and payload[key] is not None:
            out.append(f"{key}\n{payload[key]}\n")
    return "".join(out).encode("utf-8")


def _parse_time(value: str) -> datetime:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError as exc:
        raise SnsVerificationError("Timestamp inválido") from exc


def verify(payload: dict, *, message_type_header: str | None = None) -> dict:
    """Confere tudo antes de qualquer efeito. Devolve o próprio payload se for autêntico."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding

    if not isinstance(payload, dict) or payload.get("Type") not in TYPES:
        raise SnsVerificationError("Tipo de mensagem desconhecido")
    if message_type_header and message_type_header != payload["Type"]:
        raise SnsVerificationError("Cabeçalho do tipo diferente do corpo")
    topic = str(payload.get("TopicArn") or "")
    if topic not in allowed_topics():
        raise SnsVerificationError("Tópico não autorizado")
    region = _topic_region(topic)
    version = str(payload.get("SignatureVersion") or "")
    algorithm = {"1": hashes.SHA1(), "2": hashes.SHA256()}.get(version)
    if algorithm is None:
        raise SnsVerificationError("Versão de assinatura não suportada")
    sent_at = _parse_time(payload.get("Timestamp"))
    now = datetime.now(timezone.utc)
    if sent_at < now - MAX_AGE or sent_at > now + MAX_SKEW:
        raise SnsVerificationError("Notificação fora do prazo")
    cert_url = _check_sns_url(str(payload.get("SigningCertURL") or ""), region, suffix=".pem")
    try:
        signature = base64.b64decode(str(payload.get("Signature") or ""), validate=True)
    except ValueError as exc:
        raise SnsVerificationError("Assinatura mal formada") from exc
    try:
        _public_key(cert_url).verify(signature, string_to_sign(payload), padding.PKCS1v15(), algorithm)
    except InvalidSignature as exc:
        raise SnsVerificationError("Assinatura inválida") from exc
    if payload["Type"] != "Notification":
        url = _check_sns_url(str(payload.get("SubscribeURL") or ""), region)
        query = parse_qs(urlsplit(url).query)
        if query.get("Action") != ["ConfirmSubscription"] or query.get("TopicArn") != [topic]:
            raise SnsVerificationError("SubscribeURL não corresponde ao tópico")
    return payload


def confirm_subscription(payload: dict) -> None:
    """Só depois de verify(): abre a SubscribeURL (já conferida) para confirmar a inscrição."""
    FETCH(payload["SubscribeURL"], limit=65_536)


# ---------------------------------------------------------------- efeito dos eventos do SES


@dataclass
class Outcome:
    kind: str
    status: str
    detail: str = ""


def _event_time(event: dict, section: dict | None) -> datetime | None:
    for value in ((section or {}).get("timestamp"), (event.get("mail") or {}).get("timestamp")):
        if value:
            try:
                return _parse_time(value)
            except SnsVerificationError:
                continue
    return None


def _status_for(kind: str, event: dict) -> tuple[str | None, dict]:
    if kind == "Send":
        return "enviado", event.get("send") or {}
    if kind == "Delivery":
        return "entregue", event.get("delivery") or {}
    if kind == "DeliveryDelay":
        return "atrasado", event.get("deliveryDelay") or {}
    if kind == "Bounce":
        bounce = event.get("bounce") or {}
        permanent = bounce.get("bounceType") == "Permanent"
        return ("devolvido" if permanent else "devolucao_temporaria"), bounce
    if kind == "Complaint":
        return "reclamacao", event.get("complaint") or {}
    if kind == "Reject":
        return "rejeitado", event.get("reject") or {}
    if kind in ("Rendering Failure", "RenderingFailure"):
        return "falha_renderizacao", event.get("failure") or {}
    return None, {}


def _tag(event: dict, name: str) -> str | None:
    values = ((event.get("mail") or {}).get("tags") or {}).get(name) or []
    return str(values[0]) if values else None


def _delivery_for(db: Session, event: dict) -> EmailDelivery | None:
    mail = event.get("mail") or {}
    message_id = str(mail.get("messageId") or "")[:160]
    if not message_id:
        return None
    row = db.scalar(select(EmailDelivery).where(EmailDelivery.provider_message_id == message_id))
    if row is not None:
        return row
    # Envio que ficou "incerto" (sem resposta do SES) ou cujo registro falhou: a etiqueta liga de volta.
    destination = [str(item) for item in (mail.get("destination") or []) if item]
    if not destination:
        return None
    message = _marketing_message(db, _tag(event, "sisfarm_ref"))
    category = _tag(event, "categoria") or ("marketing" if message is not None else "transacional")
    row = EmailDelivery(provider="ses", provider_message_id=message_id, category=category[:20],
                        context=(_tag(event, "contexto") or "")[:60], recipient=destination[0].lower()[:254],
                        marketing_message_id=message.id if message is not None else None,
                        status="enviado", status_rank=0, status_at=None)
    with db.begin_nested():
        db.add(row)
    return row


def _marketing_message(db: Session, token: str | None):
    if not token:
        return None
    from app.models.marketing import MarketingMessage

    return db.scalar(select(MarketingMessage).where(MarketingMessage.token == token[:40]))


def _lead_by_email(db: Session, email: str):
    from app.models.marketing import MarketingLead

    email = (email or "").strip().lower()
    if not email:
        return None
    return db.scalar(select(MarketingLead).where(func.lower(MarketingLead.email) == email))


def apply_ses_event(db: Session, event: dict) -> Outcome:
    from app.services.marketing import email_controls
    from app.services.marketing import leads as lead_svc
    from app.services.marketing import messages as mk_messages

    kind = str(event.get("eventType") or event.get("notificationType") or "")
    if kind == "Subscription":
        return _apply_subscription(db, event)
    status, section = _status_for(kind, event)
    if status is None:
        return Outcome(kind or "desconhecido", "ignorado")
    row = _delivery_for(db, event)
    if row is None:
        return Outcome(kind, "sem_envio")
    when = _event_time(event, section)
    rank = RANK[status]
    changed = rank >= (row.status_rank or 0) and not (rank == row.status_rank and row.status == status)
    if changed:
        row.status, row.status_rank, row.status_at = status, rank, when
    if kind == "Bounce":
        row.bounce_type = "/".join(filter(None, [section.get("bounceType"), section.get("bounceSubType")]))[:40]
        codes = [r.get("diagnosticCode") for r in section.get("bouncedRecipients") or [] if r.get("diagnosticCode")]
        row.detail = (codes[0] if codes else row.detail or "")[:300] or None
    elif kind == "Reject":
        row.detail = str(section.get("reason") or "")[:300] or None
    elif kind in ("Rendering Failure", "RenderingFailure"):
        row.detail = str(section.get("errorMessage") or "")[:300] or None

    message = None
    if row.marketing_message_id:
        from app.models.marketing import MarketingMessage

        message = db.get(MarketingMessage, row.marketing_message_id)
    if message is not None:
        if message.status in ("enviando", "incerta"):  # a resposta do SES não chegou, mas o evento sim
            if status in ("rejeitado", "falha_renderizacao"):
                message.status, message.hold_reason = "falhou", "O Amazon SES não enviou esta mensagem."
            else:
                message.status, message.hold_reason = "enviada", None
            message.provider_id = message.provider_id or row.provider_message_id
        if changed:
            message.delivery_status = status

    recipients: list[str] = []
    if kind == "Bounce" and status == "devolvido":
        recipients = [r.get("emailAddress") for r in section.get("bouncedRecipients") or []]
        for email in filter(None, recipients):
            if email_controls.suppress(db, email, "devolucao_permanente", detail=row.bounce_type,
                                       provider_message_id=row.provider_message_id):
                lead = _lead_by_email(db, email)
                if lead is not None:
                    lead_svc.record(db, lead, "nota", "E-mail devolvido",
                                    "O endereço não existe ou recusou: não recebe mais e-mails de Marketing",
                                    signal=False)
    elif kind == "Complaint":
        recipients = [r.get("emailAddress") for r in section.get("complainedRecipients") or []]
        for email in filter(None, recipients):
            email_controls.suppress(db, email, "reclamacao", detail=section.get("complaintFeedbackType"),
                                    provider_message_id=row.provider_message_id)
            lead = _lead_by_email(db, email)
            if lead is not None and lead.unsubscribed_at is None:
                mk_messages.unsubscribe(db, lead)
                lead_svc.record(db, lead, "nota", "Marcou o e-mail como spam",
                                "Saiu da lista na hora", signal=False)
    if row.category == "marketing" and status in ("devolvido", "reclamacao"):
        from app.services.marketing import runner

        reason = email_controls.check_health(db, runner.settings(db))
        if reason:
            logger.warning("Marketing: e-mail suspenso preventivamente (%s)", reason)
    logger.info("SES %s id=%s situacao=%s%s", kind, row.provider_message_id, row.status,
                f" para {', '.join(mask_email(e) for e in recipients if e)}" if recipients else "")
    return Outcome(kind, "aplicado" if changed else "sem_mudanca", row.provider_message_id)


def _apply_subscription(db: Session, event: dict) -> Outcome:
    """Descadastro pela gestão de inscrições do SES: respeita na hora."""
    from app.services.marketing import messages as mk_messages

    section = event.get("subscription") or {}
    prefs = section.get("newTopicPreferences") or {}
    if not prefs.get("unsubscribeAll"):
        return Outcome("Subscription", "sem_mudanca")
    count = 0
    for email in (event.get("mail") or {}).get("destination") or []:
        lead = _lead_by_email(db, email)
        if lead is not None and lead.unsubscribed_at is None:
            mk_messages.unsubscribe(db, lead)
            count += 1
    return Outcome("Subscription", "aplicado" if count else "sem_mudanca")


def handle(db: Session, payload: dict) -> str:
    """Processa uma notificação JÁ VERIFICADA, uma única vez (pelo MessageId do SNS)."""
    sns_id = str(payload.get("MessageId") or "")[:100]
    kind = str(payload.get("Type") or "")
    if not sns_id:
        return "sem_id"
    if db.scalar(select(EmailWebhookEvent.id).where(EmailWebhookEvent.sns_message_id == sns_id)):
        return "duplicado"
    record = EmailWebhookEvent(sns_message_id=sns_id, kind=kind[:40], outcome="")
    try:
        with db.begin_nested():
            db.add(record)
    except IntegrityError:
        return "duplicado"
    if kind == "SubscriptionConfirmation":
        confirm_subscription(payload)
        record.outcome = "inscricao_confirmada"
    elif kind == "UnsubscribeConfirmation":
        record.outcome = "inscricao_cancelada"
        logger.warning("SNS: inscrição do webhook do SES cancelada no tópico %s", payload.get("TopicArn"))
    else:
        try:
            event = json.loads(payload.get("Message") or "{}")
        except ValueError:
            event = {}
        outcome = apply_ses_event(db, event if isinstance(event, dict) else {})
        record.kind = outcome.kind[:40] or kind
        record.provider_message_id = outcome.detail[:160] or None
        record.outcome = outcome.status[:40]
    db.flush()
    return record.outcome
