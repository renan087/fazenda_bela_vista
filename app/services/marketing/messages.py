"""Mensagens das réguas: aprovar, descartar, envio simulado, abertura, clique e saída da lista.

Fase 1: o envio é simulado. A mensagem é montada como iria (com o link rastreável e o pixel de abertura),
fica registrada como enviada e pode ser aberta pela própria tela — assim o rastreio funciona de ponta a ponta
sem nada sair do servidor.
"""

from __future__ import annotations

from datetime import timedelta
from html import escape

from markupsafe import Markup

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingLead, MarketingMessage
from app.services.marketing import flows
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import DESTINATIONS, WEEKLY_LIMIT, aware, next_window, now

PIXEL = (b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!\xf9\x04\x01\x00\x00\x00\x00,"
         b"\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;")


def by_token(db: Session, token: str) -> MarketingMessage | None:
    token = (token or "").strip()[:40]
    return db.scalar(select(MarketingMessage).where(MarketingMessage.token == token)) if token else None


def approve(db: Session, message: MarketingMessage, *, by_email: str | None, body: str | None = None,
            subject: str | None = None) -> MarketingMessage:
    if message.status != "pendente":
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


def send_due(db: Session) -> dict:
    """Envia (simulado) as mensagens aprovadas que chegaram no horário, respeitando o limite semanal."""
    summary = {"enviadas": 0, "seguradas": 0}
    due = db.scalars(select(MarketingMessage).where(
        MarketingMessage.status.in_(("agendada", "segurada")), MarketingMessage.scheduled_for <= now())).all()
    for message in due:
        lead = message.lead
        if lead.unsubscribed_at is not None and message.channel == "email":
            message.status, message.hold_reason = "cancelada", "Pediu para sair da lista"
            continue
        if lead.automations_paused:
            message.status, message.hold_reason = "cancelada", "Automações pausadas para esta pessoa"
            continue
        if sent_last_week(db, lead.id) >= WEEKLY_LIMIT:
            message.status = "segurada"
            message.hold_reason = f"Já recebeu {WEEKLY_LIMIT} mensagens nesta semana"
            message.scheduled_for = next_window(now() + timedelta(days=1))
            summary["seguradas"] += 1
            continue
        message.status = "enviada"
        message.simulated = True
        message.sent_at = now()
        message.hold_reason = None
        label = "e-mail" if message.channel == "email" else "WhatsApp"
        lead_svc.record(db, lead, "mensagem", f"Recebeu {label}: “{message.subject or _short(message.body)}”",
                        f"{_flow_name(message)} · envio simulado", signal=False)
        summary["enviadas"] += 1
    db.flush()
    return summary


def _flow_name(message: MarketingMessage) -> str:
    flow = flows.BY_KEY.get(message.flow.key) if message.flow else None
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
    flow_key = message.flow.key if message.flow else "mensagem"
    return f"{path}?utm_source={message.channel}&utm_medium=regua&utm_campaign={flow_key}{anchor}"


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


def email_html(message: MarketingMessage, base_url: str) -> str:
    """O e-mail como iria para a pessoa: texto, botão com link rastreável, pixel e saída da lista."""
    from app.services.email_service import _render_transactional_html

    base = base_url.rstrip("/")
    paragraphs = [p.strip() for p in (message.body or "").split("\n\n") if p.strip()]
    cta = {"label": message.cta_label, "url": f"{base}/m/c/{message.token}"} if message.cta_label else None
    html = _render_transactional_html(
        subject=message.subject, title=message.subject, intro_paragraphs=paragraphs, cta=cta,
        footnotes=[Markup(f'Não quer mais receber? <a href="{escape(base)}/m/sair/{escape(message.token)}">Sair da lista</a>.')],
        base_url=base,
    )
    pixel = f'<img src="{escape(base)}/m/a/{escape(message.token)}.gif" width="1" height="1" alt="" style="display:block">'
    return html.replace("</body>", pixel + "</body>") if "</body>" in html else html + pixel


def whatsapp_text(message: MarketingMessage, base_url: str) -> str:
    link = f"{base_url.rstrip('/')}/m/c/{message.token}" if message.cta_label else ""
    return (message.body + (f"\n{link}" if link else "")).strip()


def pending_count(db: Session) -> int:
    return db.scalar(select(func.count(MarketingMessage.id)).where(MarketingMessage.status == "pendente")) or 0


def scheduled_label(message: MarketingMessage) -> str:
    from app.services.marketing.common import when_label

    return when_label(aware(message.scheduled_for))
