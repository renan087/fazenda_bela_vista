"""Mensagens das réguas: aprovar, descartar, envio simulado, abertura, clique e saída da lista.

Fase 1: o envio é simulado. A mensagem é montada como iria (com o link rastreável e o pixel de abertura),
fica registrada como enviada e pode ser aberta pela própria tela — assim o rastreio funciona de ponta a ponta
sem nada sair do servidor.
"""

from __future__ import annotations

import re
import secrets
from datetime import timedelta
from html import escape

from markupsafe import Markup

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingLead, MarketingMessage
from app.services.marketing import flows
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import DESTINATIONS, WEEKLY_LIMIT, aware, first_name, next_window, now

PIXEL = (b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!\xf9\x04\x01\x00\x00\x00\x00,"
         b"\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;")


def by_token(db: Session, token: str) -> MarketingMessage | None:
    token = (token or "").strip()[:40]
    return db.scalar(select(MarketingMessage).where(MarketingMessage.token == token)) if token else None


def approve(db: Session, message: MarketingMessage, *, by_email: str | None, body: str | None = None,
            subject: str | None = None) -> MarketingMessage:
    if message.status not in ("pendente", "falhou", "incerta"):
        raise ValueError("Esta mensagem já foi decidida.")
    if body is not None:
        body = body.strip()
        if len(body) < 10:
            raise ValueError("O texto ficou curto demais.")
        message.body = body[:4000]
    if subject is not None and message.channel == "email":
        subject = " ".join(subject.split())
        if len(subject) < 4:
            raise ValueError("Escreva um assunto.")
        message.subject = subject[:200]
    message.decided_by_email = by_email
    message.decided_at = now()
    lead = message.lead
    if message.channel == "equipe":
        message.status = "feita"
        lead_svc.record(db, lead, "ia", "Equipe avisada para falar com a pessoa", message.subject, signal=False)
    else:
        message.status = "agendada"
        message.scheduled_for = next_window(now())
    flows.resume_after_decision(db, message)
    db.flush()
    return message


def discard(db: Session, message: MarketingMessage, *, by_email: str | None) -> MarketingMessage:
    if message.status != "pendente":
        raise ValueError("Esta mensagem já foi decidida.")
    message.status = "descartada"
    message.decided_by_email = by_email
    message.decided_at = now()
    flows.resume_after_decision(db, message)
    db.flush()
    return message


def sent_last_week(db: Session, lead_id: int) -> int:
    since = now() - timedelta(days=7)
    return db.scalar(select(func.count(MarketingMessage.id)).where(
        MarketingMessage.lead_id == lead_id, MarketingMessage.status == "enviada",
        MarketingMessage.sent_at >= since)) or 0


STUCK_MINUTES = 15


def send_due(db: Session, config=None, base_url: str | None = None) -> dict:
    """Envia as mensagens aprovadas que chegaram no horário, respeitando o limite semanal.

    Cada canal sai de verdade só quando ligado nas Configurações de envio (e com o serviço configurado no
    servidor); senão o envio é simulado, com o mesmo rastreio.

    E-mail real: uma rodada por vez (trava entre processos); cada mensagem fica "enviando" e é gravada antes de
    ir ao provedor, e o resultado é gravado logo depois — uma queda no meio nunca faz a mesma mensagem sair duas
    vezes. Sem confirmação do provedor, ela fica "incerta" e não é reenviada sozinha.
    """
    from app.core.config import get_settings

    base_url = base_url or get_settings().app_public_url
    summary = {"enviadas": 0, "seguradas": 0}
    db.flush()
    _expire_stuck(db)
    if not email_ready(config):
        return _send_batch(db, config, base_url, summary, real_email=False)
    from app.services.nfe_work_lock import try_work_lock

    with try_work_lock(db, "marketing-envio-email") as acquired:
        if not acquired:
            summary["ocupado"] = True
            return summary
        return _send_batch(db, config, base_url, summary, real_email=True)


def _expire_stuck(db: Session) -> None:
    """"Enviando" há muito tempo = o processo caiu no meio. Sem reenvio automático: fica para conferir."""
    limit = now() - timedelta(minutes=STUCK_MINUTES)
    for message in db.scalars(select(MarketingMessage).where(
            MarketingMessage.status == "enviando", MarketingMessage.sent_at < limit)):
        message.status = "incerta"
        message.hold_reason = "Envio sem confirmação do provedor. Confira antes de mandar de novo."


def _send_batch(db: Session, config, base_url: str, summary: dict, *, real_email: bool) -> dict:
    from app.services.marketing import email_controls

    limit = min(WEEKLY_LIMIT, max(1, getattr(config, "weekly_limit", WEEKLY_LIMIT) or WEEKLY_LIMIT))
    due = db.scalars(select(MarketingMessage).where(
        MarketingMessage.status.in_(("agendada", "segurada")), MarketingMessage.scheduled_for <= now())
        .order_by(MarketingMessage.scheduled_for, MarketingMessage.id)).all()
    if real_email and due:
        email_controls.check_health(db, config)
    for message in due:
        lead = message.lead
        if lead.unsubscribed_at is not None:
            message.status, message.hold_reason = "cancelada", "Pediu para sair da lista"
            continue
        if lead.automations_paused and message.campaign_id is None:
            message.status, message.hold_reason = "cancelada", "Automações pausadas para esta pessoa"
            continue
        if message.channel == "email" and email_controls.suppressed(db, lead.email) is not None:
            message.status = "cancelada"
            message.hold_reason = "E-mail bloqueado: devolução permanente ou reclamação de spam"
            continue
        if sent_last_week(db, lead.id) >= limit:
            message.status = "segurada"
            message.hold_reason = f"Já recebeu {limit} mensage{'m' if limit == 1 else 'ns'} nesta semana"
            message.scheduled_for = next_window(now() + timedelta(days=1))
            summary["seguradas"] += 1
            continue
        real = real_email and message.channel == "email"
        if real:
            blocked = email_controls.block_reason(db, config)
            if blocked:
                message.status, message.hold_reason = "segurada", blocked[:160]
                message.scheduled_for = next_window(now() + timedelta(days=1))
                summary["seguradas"] += 1
                continue
            if getattr(config, "email_warmup_start", None) is None:
                config.email_warmup_start = now().date()
            message.status, message.sent_at, message.simulated = "enviando", now(), False
            db.commit()  # gravado antes de sair: se o processo cair, a mensagem não volta para a fila
        try:
            real = deliver(message, config, base_url, db=db)
        except DeliveryUncertain as exc:
            message.status, message.hold_reason = "incerta", str(exc)[:160]
            summary["incertas"] = summary.get("incertas", 0) + 1
            if real_email:
                db.commit()
            continue
        except DeliveryError as exc:
            message.status, message.hold_reason, message.sent_at = "falhou", str(exc)[:160], None
            lead_svc.record(db, lead, "nota", "Envio não saiu", str(exc)[:200], signal=False)
            summary.setdefault("falharam", 0)
            summary["falharam"] += 1
            if real_email:
                db.commit()
            continue
        message.status = "enviada"
        message.simulated = not real
        message.sent_at = message.sent_at if real and message.sent_at else now()
        message.hold_reason = None
        label = "e-mail" if message.channel == "email" else "WhatsApp"
        lead_svc.record(db, lead, "mensagem", f"Recebeu {label}: “{message.subject or _short(message.body)}”",
                        f"{_flow_name(message)} · {'enviado' if real else 'envio simulado'}", signal=False)
        summary["enviadas"] += 1
        if real_email and message.channel == "email":
            db.commit()
    db.flush()
    return summary


class DeliveryError(RuntimeError):
    pass


class DeliveryUncertain(DeliveryError):
    """O provedor não confirmou: pode ter saído. Não reenviar sozinho."""


def email_ready(config) -> bool:
    from app.services import email_delivery

    return getattr(config, "email_mode", "simulado") == "real" and email_delivery.ready("marketing")


def whatsapp_ready(config) -> bool:
    from app.services import whatsapp

    return (getattr(config, "whatsapp_mode", "simulado") == "real" and whatsapp.is_configured()
            and bool((getattr(config, "whatsapp_template", "") or "").strip()))


def wa_number(phone: str | None) -> str | None:
    digits = re.sub(r"\D", "", phone or "")
    if len(digits) in (10, 11):
        digits = "55" + digits
    return digits if 12 <= len(digits) <= 13 else None


def _greetless(text: str) -> str:
    """Tira o “Oi, Fulano!” do começo: no WhatsApp o modelo da Meta já cumprimenta com o nome."""
    return re.sub(r"^\s*oi,?\s*[^!\n]{0,40}!\s*", "", text or "", flags=re.IGNORECASE).strip()


def unsubscribe_headers(base_url: str, token: str) -> dict[str, str]:
    """Descadastro com um clique (RFC 8058): o Gmail e o Yahoo fazem POST nesse endereço."""
    url = f"{base_url.rstrip('/')}/m/sair/{token}/um-clique"
    return {"List-Unsubscribe": f"<{url}>", "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}


def deliver(message: MarketingMessage, config, base_url: str, db: Session | None = None) -> bool:
    """Manda a mensagem pelo canal. Devolve True se saiu de verdade e False se foi simulada."""
    if message.channel == "email":
        if not email_ready(config):
            return False
        from app.services import email_delivery
        from app.services.email_service import _send_email
        from app.services.marketing import email_renderer

        if not (message.lead.email or "").strip():
            raise DeliveryError("A pessoa não tem e-mail cadastrado.")
        base = base_url.rstrip("/")
        card = (message.design or {}).get("card") if isinstance(message.design, dict) else None
        text = email_renderer.render_plain_text(message.body, card=card)
        if message.cta_label:
            text += f"\n\n{message.cta_label}: {base}/m/c/{message.token}"
        text += f"\n\nNão quer mais receber? {base}/m/sair/{message.token}"
        try:
            result = _send_email(message.lead.email, message.subject, text, "marketing",
                                 html_body=email_html(message, base_url, db=db),
                                 reply_to=getattr(config, "reply_to", None) or None, category="marketing",
                                 headers=unsubscribe_headers(base, message.token), reference=message.token,
                                 marketing_message_id=message.id, db=db)
        except email_delivery.EmailSendUncertain as exc:
            raise DeliveryUncertain("O provedor não confirmou o envio. Confira antes de mandar de novo.") from exc
        except email_delivery.EmailSendError as exc:
            raise DeliveryError(f"O provedor de e-mail recusou o envio: {exc}") from exc
        except Exception as exc:
            raise DeliveryError("O servidor de e-mail recusou o envio. Confira o SMTP nas variáveis do Render.") from exc
        message_id = getattr(result, "message_id", None)
        if message_id:
            message.provider_id = message_id[:160]
        return True
    if message.channel == "whatsapp":
        if not whatsapp_ready(config):
            return False
        from app.core.config import get_settings
        from app.services.whatsapp import WhatsAppClient

        to = wa_number(message.lead.phone)
        if not to:
            raise DeliveryError("Telefone inválido para WhatsApp.")
        body = " ".join(_greetless(whatsapp_text(message, base_url)).split())  # a Meta não aceita quebra de linha
        try:
            result = WhatsAppClient().send_template(
                to, config.whatsapp_template.strip(), language=get_settings().whatsapp_template_language,
                body_params=[first_name(message.lead.name) or "tudo bem", body[:900]])
        except Exception as exc:
            raise DeliveryError("O WhatsApp recusou o envio. Confira se o modelo está aprovado na Meta.") from exc
        ids = (result or {}).get("messages") or []
        message.provider_id = (ids[0].get("id") if ids else None) or None
        return True
    return False


def record_whatsapp_statuses(db: Session, statuses) -> int:
    """Lido no WhatsApp conta como abertura (o clique continua pelo link rastreável)."""
    count = 0
    for status in statuses:
        if status.status not in ("read", "failed") or not status.wamid:
            continue
        message = db.scalar(select(MarketingMessage).where(MarketingMessage.provider_id == status.wamid))
        if message is None:
            continue
        if status.status == "read":
            mark_open(db, message)
        else:
            message.hold_reason = ("O WhatsApp não entregou: " + (status.error_message or "sem detalhe"))[:160]
        count += 1
    db.flush()
    return count


def on_whatsapp_reply(db: Session, wa_id: str) -> MarketingLead | None:
    """A pessoa respondeu no WhatsApp: a régua para na hora e a conversa vai para a equipe."""
    from app.services.whatsapp import wa_id_variants

    variants = set(wa_id_variants(wa_id))
    since = now() - timedelta(days=14)
    recent = db.scalars(select(MarketingMessage).where(
        MarketingMessage.channel == "whatsapp", MarketingMessage.status == "enviada",
        MarketingMessage.sent_at >= since).order_by(MarketingMessage.sent_at.desc())).all()
    message = next((m for m in recent if wa_number(m.lead.phone) in variants), None)
    if message is None:
        return None
    lead = message.lead
    if message.replied_at is None:
        message.replied_at = now()
    lead_svc.record(db, lead, "resposta", "Respondeu no WhatsApp", message.subject or _short(message.body))
    for enrollment in db.scalars(select(MarketingEnrollment).where(
            MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.status == "ativa")):
        flows._finish(db, enrollment, "Respondeu no WhatsApp")
    already = db.scalar(select(MarketingMessage.id).where(
        MarketingMessage.lead_id == lead.id, MarketingMessage.channel == "equipe",
        MarketingMessage.status == "pendente").limit(1))
    if not already:
        db.add(MarketingMessage(
            lead_id=lead.id, channel="equipe", subject=f"Responder {first_name(lead.name) or lead.name} no WhatsApp",
            body="A pessoa respondeu a uma mensagem do Marketing. A régua parou; a conversa segue com a equipe.",
            status="pendente", token=secrets.token_urlsafe(18), created_at=now()))
    db.flush()
    return lead


def _flow_name(message: MarketingMessage) -> str:
    if message.campaign_id and message.campaign is not None:
        return f"Campanha {message.campaign.name}"
    flow = flows.flow_for(message.flow)
    return flow.name if flow else "Mensagem"


def _short(text: str, size: int = 60) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= size else text[: size - 1] + "…"


def mark_open(db: Session, message: MarketingMessage) -> None:
    if message.status != "enviada" or message.opened_at is not None:
        return
    message.opened_at = now()
    lead_svc.record(db, message.lead, "abertura", "Abertura provável do e-mail", message.subject or None)


def mark_click(db: Session, message: MarketingMessage) -> str:
    """Registra o clique e devolve o destino (com a origem no endereço)."""
    if message.status == "enviada":
        if message.opened_at is None and message.channel == "email":
            message.opened_at = now()
        if message.clicked_at is None:
            message.clicked_at = now()
            where = "no e-mail" if message.channel == "email" else "no WhatsApp"
            lead_svc.record(db, message.lead, "clique", f"Clicou em “{message.cta_label or 'link'}” {where}",
                            message.subject or None)
    path = DESTINATIONS.get(message.cta_destination or "inicio", DESTINATIONS["inicio"])[1]
    anchor = ""
    if "#" in path:
        path, anchor = path.split("#", 1)
        anchor = "#" + anchor
    if message.campaign_id:
        medium, name = "campanha", f"campanha-{message.campaign_id}"
    else:
        medium, name = "regua", message.flow.key if message.flow else "mensagem"
    return f"{path}?utm_source={message.channel}&utm_medium={medium}&utm_campaign={name}{anchor}"


def unsubscribe(db: Session, lead: MarketingLead) -> None:
    if lead.unsubscribed_at is not None:
        return
    lead.unsubscribed_at = now()
    lead_svc.record(db, lead, "nota", "Pediu para sair da lista", "Não recebe mais mensagens automáticas", signal=False)
    for message in db.scalars(select(MarketingMessage).where(
            MarketingMessage.lead_id == lead.id, MarketingMessage.status.in_(("pendente", "agendada", "segurada")))):
        message.status, message.hold_reason = "cancelada", "Pediu para sair da lista"
    for enrollment in db.scalars(select(MarketingEnrollment).where(
            MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.status == "ativa")):
        enrollment.status, enrollment.stop_reason = "encerrada", "Pediu para sair da lista"
        enrollment.finished_at, enrollment.next_run_at = now(), None


def email_html(message: MarketingMessage, base_url: str, *, db: Session | None = None,
               force_mobile: bool = False) -> str:
    """O e-mail como iria para a pessoa: visual completo, botão rastreável, pixel e saída da lista."""
    from app.services.marketing import email_renderer, library

    base = base_url.rstrip("/")
    design = message.design if isinstance(message.design, dict) else {}
    if db is not None and design and (design.get("banner_id") or design.get("card_id")):
        design = library.resolve_design(db, design, base_url=base)
    return email_renderer.render_marketing_email_html(
        subject=message.subject,
        body=message.body,
        base_url=base,
        cta_label=message.cta_label,
        cta_url=f"{base}/m/c/{message.token}" if message.cta_label else None,
        unsubscribe_url=f"{base}/m/sair/{message.token}",
        open_pixel_url=f"{base}/m/a/{message.token}.gif",
        design=design,
        force_mobile=force_mobile,
    )


def whatsapp_text(message: MarketingMessage, base_url: str) -> str:
    link = f"{base_url.rstrip('/')}/m/c/{message.token}" if message.cta_label else ""
    return (message.body + (f"\n{link}" if link else "")).strip()


def pending_count(db: Session) -> int:
    return db.scalar(select(func.count(MarketingMessage.id)).where(MarketingMessage.status == "pendente")) or 0


def scheduled_label(message: MarketingMessage) -> str:
    from app.services.marketing.common import when_label

    return when_label(aware(message.scheduled_for))
