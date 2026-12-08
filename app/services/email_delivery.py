"""Camada única de envio de e-mail do SiSFarm, com provedor escolhido por configuração.

Provedores:
- "smtp": o envio de sempre pelas variáveis SMTP_* (Brevo ou Amelu, conforme o servidor configurado).
- "ses": Amazon SES pela API v2 (boto3 "sesv2"), sempre com o ConfigurationSetName — é ele que publica os
  eventos no SNS (webhook em app/routers/amazon_ses_webhook.py). O rastreio de cliques e aberturas do SES fica
  desligado no Configuration Set: os links saem exatamente como o SiSFarm escreveu (/m/c/...).

Escolha: EMAIL_PROVIDER (e-mails do sistema e de segurança) e MARKETING_EMAIL_PROVIDER (vazio = o mesmo).

Categorias (vão como etiqueta "categoria" no SES):
- "seguranca": códigos de acesso/2FA (web e app), cadastro, senha e códigos de assinatura de documentos.
- "transacional": os demais avisos do sistema (boas-vindas, cobrança, convites, backup...).
- "marketing": réguas e campanhas — só ela passa pelos limites, pelo aumento gradual e pela suspensão do Marketing.

Salvaguarda dos e-mails do sistema (EMAIL_SMTP_FALLBACK, desligada em produção): só quando o SES falha por
CONFIGURAÇÃO nossa (sem variáveis, credencial inválida, conjunto de configuração inexistente — nada saiu) e o SMTP
ainda está configurado. Restrições do SES (conta pausada, mensagem rejeitada, limites, lista de supressão) nunca são
contornadas; resposta inconclusiva (EmailSendUncertain) nunca é reenviada. O Marketing nunca usa a salvaguarda.

Erros:
- EmailNotConfigured: o provedor escolhido não tem as variáveis necessárias (nada saiu).
- EmailSendError: o provedor recusou (nada saiu).
- EmailSendUncertain: a resposta não chegou (tempo esgotado, conexão caiu depois do pedido). A mensagem pode ter
  saído; quem chamou não deve reenviar sozinho. O evento "Send" do SNS confirma depois (pela etiqueta sisfarm_ref).
"""

from __future__ import annotations

import logging
import re
import threading
import time
from dataclasses import dataclass, field
from email.message import EmailMessage
from email.utils import formataddr, formatdate
from functools import lru_cache

from app.core.config import get_settings

logger = logging.getLogger(__name__)

PROVIDERS = ("smtp", "ses")
CATEGORIES = ("seguranca", "transacional", "marketing")
SYSTEM_CATEGORIES = ("seguranca", "transacional")
# Cabeçalhos de descadastro: o SES envia os do SiSFarm; no SMTP da Brevo eles são trocados pelos do provedor
# (ela injeta o próprio List-Unsubscribe), por isso o SMTP não os repassa — evita cabeçalho duplicado.
UNSUBSCRIBE_HEADERS = ("List-Unsubscribe", "List-Unsubscribe-Post")
_RESERVED_HEADERS = {"from", "to", "cc", "bcc", "subject", "reply-to", "date", "mime-version", "content-type",
                     "content-transfer-encoding", "message-id", "return-path", "sender"}
_HEADER_NAME = re.compile(r"^[A-Za-z0-9-]{1,76}$")
_TAG_VALUE = re.compile(r"[^A-Za-z0-9_\-]")
RETRYABLE_CODES = {"TooManyRequestsException", "ThrottlingException", "Throttling"}
# A salvaguarda do SMTP só cobre falha de CONFIGURAÇÃO do nosso lado (credencial inválida, conjunto de configuração
# inexistente). Restrições — conta pausada, mensagem rejeitada, limite, supressão e também AccessDenied (a política
# IAM só libera os remetentes autorizados) — nunca são contornadas pelo SMTP.
FALLBACK_CODES = {"InvalidClientTokenId", "UnrecognizedClientException", "SignatureDoesNotMatch",
                  "IncompleteSignature", "MissingAuthenticationToken", "NotFoundException",
                  "ConfigurationSetDoesNotExistException"}
MAX_ATTEMPTS = 3


class EmailNotConfigured(RuntimeError):
    pass


class EmailSendError(RuntimeError):
    def __init__(self, message: str, code: str = ""):
        super().__init__(message)
        self.code = code


class EmailSendUncertain(RuntimeError):
    pass


@dataclass
class Attachment:
    filename: str
    content: bytes
    mime_type: str = "application/octet-stream"


@dataclass
class OutgoingEmail:
    to: str
    subject: str
    text: str
    html: str | None = None
    reply_to: str | None = None
    category: str = "transacional"
    context: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    attachments: list[Attachment] = field(default_factory=list)
    # Referência própria (ex.: token da mensagem do Marketing): vai como etiqueta no SES e volta nos eventos.
    reference: str | None = None
    marketing_message_id: int | None = None


@dataclass
class SendResult:
    provider: str
    message_id: str | None = None


def mask_email(email: str | None) -> str:
    """Para logs: 're***@gmail.com' — nunca o endereço inteiro."""
    email = (email or "").strip()
    if "@" not in email:
        return "***"
    local, domain = email.split("@", 1)
    return f"{local[:2]}***@{domain}"


def provider_for(category: str = "transacional") -> str:
    s = get_settings()
    name = (s.email_provider or "smtp").strip().lower()
    if category == "marketing" and (s.marketing_email_provider or "").strip():
        name = s.marketing_email_provider.strip().lower()
    return name if name in PROVIDERS else "smtp"


def provider_ready(name: str) -> bool:
    s = get_settings()
    if name == "ses":
        return bool(s.aws_access_key_id and s.aws_secret_access_key and s.aws_region and s.aws_ses_from_email
                    and s.aws_ses_configuration_set)
    return bool(s.smtp_host and s.smtp_from_email)


def ready(category: str = "transacional") -> bool:
    return provider_ready(provider_for(category))


def sender_email(category: str = "transacional") -> str:
    s = get_settings()
    return (s.aws_ses_from_email if provider_for(category) == "ses" else s.smtp_from_email) or ""


def send(email: OutgoingEmail, *, db=None) -> SendResult:
    """Envia pelo provedor da categoria. Com SES, grava o MessageId (no `db` dado ou numa sessão própria)."""
    name = provider_for(email.category)
    if name == "ses":
        try:
            if not provider_ready(name):
                raise EmailNotConfigured("Servico de email nao configurado.")
            result = _send_ses(email)
        except (EmailNotConfigured, EmailSendError) as exc:  # recusa certa: nada saiu
            if not _can_fall_back(email, exc):
                raise
            logger.warning("SES recusou e-mail %s (%s) para %s: %s — enviado pelo SMTP (salvaguarda)",
                           email.category, email.context, mask_email(email.to), getattr(exc, "code", "") or exc)
            return _send_smtp(email)
        _record(email, result, db)
        return result
    return _send_smtp(email)


def _send_smtp(email: OutgoingEmail) -> SendResult:
    from app.services import email_service

    email_service._send_via_smtp(email)  # confere as variáveis SMTP_* por conta própria
    return SendResult("smtp", None)


def _can_fall_back(email: OutgoingEmail, exc: Exception) -> bool:
    s = get_settings()
    if email.category not in SYSTEM_CATEGORIES or not bool(getattr(s, "email_smtp_fallback", True)):
        return False
    config_failure = isinstance(exc, EmailNotConfigured) or getattr(exc, "code", "") in FALLBACK_CODES
    return config_failure and provider_ready("smtp")


# ---------------------------------------------------------------- MIME


def clean_headers(headers: dict[str, str] | None, *, provider: str) -> dict[str, str]:
    """Só cabeçalhos próprios válidos, sem quebra de linha (evita injeção de cabeçalho)."""
    out: dict[str, str] = {}
    for name, value in (headers or {}).items():
        name, value = str(name).strip(), " ".join(str(value or "").split())
        if not value or not _HEADER_NAME.match(name) or name.lower() in _RESERVED_HEADERS:
            continue
        if provider == "smtp" and name in UNSUBSCRIBE_HEADERS:
            continue
        out[name] = value
    return out


def build_mime(email: OutgoingEmail, *, from_email: str, from_name: str, provider: str) -> EmailMessage:
    message = EmailMessage()
    message["Subject"] = email.subject
    message["From"] = formataddr((from_name, from_email)) if from_name else from_email
    message["To"] = email.to
    message["Date"] = formatdate(localtime=False, usegmt=True)
    if email.reply_to:
        message["Reply-To"] = email.reply_to
    for name, value in clean_headers(email.headers, provider=provider).items():
        message[name] = value
    message.set_content(email.text or "")
    if email.html:
        message.add_alternative(email.html, subtype="html")
    for item in email.attachments:
        maintype, _, subtype = (item.mime_type or "application/octet-stream").partition("/")
        message.add_attachment(item.content, maintype=maintype or "application",
                               subtype=subtype or "octet-stream", filename=item.filename)
    return message


# ---------------------------------------------------------------- Amazon SES


_SLOT_SQL = """
INSERT INTO email_rate_slots (bucket, next_at) VALUES (:bucket, clock_timestamp() + make_interval(secs => :step))
ON CONFLICT (bucket) DO UPDATE
   SET next_at = GREATEST(email_rate_slots.next_at, clock_timestamp()) + make_interval(secs => :step)
RETURNING EXTRACT(EPOCH FROM (next_at - make_interval(secs => :step) - clock_timestamp()))
"""
RATE_ENGINE = None  # trocado nos testes


class _RateLimiter:
    """Espaça os envios. No PostgreSQL a vez de cada envio fica na tabela email_rate_slots (linha travada na
    atualização): vale para todos os workers e instâncias e sobrevive a reinícios. Sem PostgreSQL (testes,
    desenvolvimento) ou se o banco falhar, cai para o controle do próprio processo — nunca trava o envio."""

    def __init__(self, bucket: str, rate_getter):
        self.bucket = bucket
        self._rate_getter = rate_getter
        self._lock = threading.Lock()
        self._next = 0.0

    def step(self) -> float:
        return 1.0 / max(0.1, float(self._rate_getter() or 1))

    def _shared_wait(self, step: float) -> float | None:
        from sqlalchemy import text

        engine = RATE_ENGINE
        if engine is None:
            from app.db.session import engine
        if engine.dialect.name != "postgresql":
            return None
        try:
            with engine.begin() as conn:
                first = conn.execute(text(_SLOT_SQL), {"bucket": self.bucket, "step": step}).scalar()
                # espera = quanto falta para a vez reservada (0 se o balde estava livre)
                return max(0.0, float(first or 0.0))
        except Exception:
            logger.warning("Vazão compartilhada indisponível (%s); usando o controle local", self.bucket)
            return None

    def acquire(self) -> None:
        step = self.step()
        wait = self._shared_wait(step)
        if wait is None:
            with self._lock:
                now = time.monotonic()
                wait = self._next - now
                self._next = max(now, self._next) + step
        if wait > 0:
            time.sleep(min(wait, 60.0))


_global_limiter = _RateLimiter("total", lambda: get_settings().aws_ses_max_send_rate)
_marketing_limiter = _RateLimiter("marketing", lambda: min(get_settings().aws_ses_marketing_max_rate,
                                                           get_settings().aws_ses_max_send_rate))


@lru_cache(maxsize=2)
def _ses_client_for(key_id: str, region: str):
    import boto3
    from botocore.config import Config

    # Credenciais sempre explícitas (nada de cadeia padrão do boto3) e sem retentativa automática do botocore:
    # quem decide se pode repetir é _send_ses, que só repete quando o pedido comprovadamente não foi aceito.
    return boto3.client(
        "sesv2",
        region_name=region,
        aws_access_key_id=key_id,
        aws_secret_access_key=get_settings().aws_secret_access_key,
        config=Config(retries={"total_max_attempts": 1, "mode": "standard"}, connect_timeout=5, read_timeout=20),
    )


def ses_client():
    s = get_settings()
    return _ses_client_for(s.aws_access_key_id, s.aws_region)


def _tag(value: str) -> str:
    return _TAG_VALUE.sub("_", value or "")[:256] or "-"


def ses_request(email: OutgoingEmail) -> dict:
    s = get_settings()
    from_email = s.aws_ses_from_email
    mime = build_mime(email, from_email=from_email, from_name=s.aws_ses_from_name, provider="ses")
    tags = [{"Name": "categoria", "Value": _tag(email.category)}]
    if email.context:
        tags.append({"Name": "contexto", "Value": _tag(email.context)})
    if email.reference:
        tags.append({"Name": "sisfarm_ref", "Value": _tag(email.reference)})
    return {
        "FromEmailAddress": from_email,
        "Destination": {"ToAddresses": [email.to]},
        "Content": {"Raw": {"Data": mime.as_bytes()}},
        "ConfigurationSetName": s.aws_ses_configuration_set,
        "EmailTags": tags,
    }


def _send_ses(email: OutgoingEmail) -> SendResult:
    from botocore.exceptions import (
        ClientError,
        ConnectTimeoutError,
        EndpointConnectionError,
    )

    request = ses_request(email)
    client = ses_client()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if email.category == "marketing":
            _marketing_limiter.acquire()
        _global_limiter.acquire()
        try:
            response = client.send_email(**request)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in RETRYABLE_CODES and attempt < MAX_ATTEMPTS:
                time.sleep(0.5 * 2 ** (attempt - 1))
                continue
            logger.warning("SES recusou o envio (%s) context=%s to=%s", code, email.context, mask_email(email.to))
            raise EmailSendError(_friendly(code), code) from exc
        except (EndpointConnectionError, ConnectTimeoutError) as exc:
            # A conexão nem abriu: o pedido não chegou ao SES, repetir é seguro.
            if attempt < MAX_ATTEMPTS:
                time.sleep(0.5 * 2 ** (attempt - 1))
                continue
            raise EmailSendError("Nao foi possivel conectar ao servico de email.", "connect") from exc
        except Exception as exc:  # tempo de leitura esgotado, conexão cortada…: pode ter saído
            logger.warning("SES sem resposta conclusiva context=%s to=%s (%s)", email.context,
                           mask_email(email.to), type(exc).__name__)
            raise EmailSendUncertain("O envio pode ter saído, mas a confirmação não chegou.") from exc
        message_id = (response or {}).get("MessageId")
        logger.info("SES aceitou o envio context=%s categoria=%s id=%s", email.context, email.category, message_id)
        return SendResult("ses", message_id)
    raise EmailSendError("Nao foi possivel enviar o email.")  # pragma: no cover


def _friendly(code: str) -> str:
    return {
        "MessageRejected": "O Amazon SES recusou a mensagem.",
        "AccountSuspendedException": "O envio está suspenso na conta do Amazon SES.",
        "SendingPausedException": "O envio está pausado no Amazon SES.",
        "MailFromDomainNotVerifiedException": "O domínio de envio não está verificado no Amazon SES.",
        "LimitExceededException": "A cota diária do Amazon SES acabou.",
        "NotFoundException": "Configuration Set do Amazon SES não encontrado.",
    }.get(code, "Nao foi possivel enviar o email.")


SESSION_FACTORY = None


def _record(email: OutgoingEmail, result: SendResult, db) -> None:
    """Guarda o MessageId para ligar os eventos do SNS. Falha aqui nunca derruba um envio que já saiu."""
    if not result.message_id:
        return
    from app.models.email_delivery import EmailDelivery
    from app.services.marketing.common import now

    row = EmailDelivery(provider=result.provider, provider_message_id=result.message_id, category=email.category,
                        context=(email.context or "")[:60], recipient=email.to.strip().lower()[:254],
                        marketing_message_id=email.marketing_message_id, status="enviado", status_rank=1,
                        status_at=now())
    try:
        if db is not None:
            with db.begin_nested():  # savepoint: um erro aqui não desfaz o resto da rodada
                db.add(row)
            return
        factory = SESSION_FACTORY
        if factory is None:
            from app.db.session import SessionLocal as factory
        with factory() as own:
            own.add(row)
            own.commit()
    except Exception:
        logger.exception("Envio saiu, mas o registro do MessageId falhou (id=%s)", result.message_id)
