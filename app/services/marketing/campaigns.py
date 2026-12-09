"""Campanhas: um envio único para um grupo de pessoas (rascunho → texto com a IA → conferir e confirmar).

A campanha confirmada vira mensagens agendadas para a próxima janela de envio; cada uma tem link rastreável e
respeita o limite semanal e quem pediu para sair. Dá para cancelar enquanto nada saiu.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingCampaign, MarketingLead, MarketingMessage
from app.services.marketing import checks
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import (
    CHANNELS, COFFEE_TYPES, DESTINATIONS, UFS, WEEKLY_LIMIT, first_name, next_window, now,
)

AUDIENCES = {
    "leads_testes": ("Leads e testes", ("lead", "teste")),
    "quentes": ("Leads quentes (pontuação 40+)", ("lead", "teste")),
    "leads": ("Só leads", ("lead",)),
    "testes": ("Quem está no teste grátis", ("teste",)),
    "assinantes": ("Assinantes", ("assinante", "risco")),
    "cancelaram": ("Quem cancelou", ("cancelou",)),
}
HOT_SCORE = 40
STATUS = {"rascunho": "Rascunho", "agendada": "Agendada", "enviada": "Enviada", "cancelada": "Cancelada"}


@dataclass
class Audience:
    eligible: list[MarketingLead]
    held: int
    unsubscribed: int
    no_contact: int


def audience_label(campaign_or_data) -> str:
    get = (lambda k: getattr(campaign_or_data, k, None)) if not isinstance(campaign_or_data, dict) else campaign_or_data.get
    parts = [AUDIENCES.get(get("audience") or "", ("Grupo",))[0]]
    if get("coffee_type"):
        parts.append(get("coffee_type"))
    if get("state"):
        parts.append(get("state"))
    if get("tag"):
        parts.append(f"etiqueta “{get('tag')}”")
    return " · ".join(parts)


def recipients(db: Session, audience: str, coffee: str | None, state: str | None, channel: str,
               weekly_limit: int = WEEKLY_LIMIT, tag: str | None = None) -> Audience:
    from app.services.marketing.messages import sent_last_week

    label, stages = AUDIENCES.get(audience, AUDIENCES["leads_testes"])
    query = select(MarketingLead).where(MarketingLead.stage.in_(stages))
    if audience == "quentes":
        query = query.where(MarketingLead.score >= HOT_SCORE)
    if state:
        query = query.where(MarketingLead.state == state)
    leads = db.scalars(query.order_by(MarketingLead.score.desc(), MarketingLead.id)).all()
    if coffee:
        key = "Conilon" if coffee == "Conilon" else "Arábica"
        leads = [lead for lead in leads if key in (lead.coffee_type or "")]
    if tag:
        leads = [lead for lead in leads if lead_svc.has_tag(lead, tag)]
    eligible, held, unsubscribed, no_contact = [], 0, 0, 0
    for lead in leads:
        if lead.unsubscribed_at is not None:
            unsubscribed += 1
        elif not (lead.email if channel == "email" else lead.phone):
            no_contact += 1
        elif sent_last_week(db, lead.id) >= weekly_limit:
            held += 1
        else:
            eligible.append(lead)
    return Audience(eligible, held, unsubscribed, no_contact)


def clean(data: dict) -> dict:
    name = " ".join(str(data.get("name") or "").split())[:120]
    if len(name) < 3:
        raise ValueError("Dê um nome para a campanha.")
    audience = data.get("audience") if data.get("audience") in AUDIENCES else "leads_testes"
    channel = data.get("channel") if data.get("channel") in CHANNELS else "email"
    coffee = data.get("coffee_type") if data.get("coffee_type") in COFFEE_TYPES else None
    state = (data.get("state") or "").upper() or None
    tag = lead_svc.clean_tag(str(data.get("tag") or "")) or None
    if tag and len(tag) < 2:
        tag = None
    if state and state not in UFS:
        state = None
    destination = data.get("cta_destination") if data.get("cta_destination") in DESTINATIONS else "inicio"
    from app.services.marketing import library

    raw_design = data.get("design") if isinstance(data.get("design"), dict) else {
        "preheader": data.get("preheader"),
        "badge": data.get("badge"),
        "banner_id": data.get("banner_id"),
        "card_id": data.get("card_id"),
        "mobile": data.get("mobile"),
    }
    design = library.normalize_design(raw_design) if channel == "email" else {}
    return {
        "name": name, "audience": audience, "channel": channel, "coffee_type": coffee, "state": state, "tag": tag,
        "intent": (str(data.get("intent") or "").strip() or None),
        "subject": " ".join(str(data.get("subject") or "").split())[:200] if channel == "email" else "",
        "body": str(data.get("body") or "").strip()[:4000],
        "cta_label": " ".join(str(data.get("cta_label") or "").split())[:60] or None,
        "cta_destination": destination,
        "design": design or None,
    }


def save(db: Session, data: dict, *, by_email: str | None, campaign: MarketingCampaign | None = None) -> MarketingCampaign:
    values = clean(data)
    if campaign is None:
        campaign = MarketingCampaign(status="rascunho", created_by_email=by_email, created_at=now())
        db.add(campaign)
    elif campaign.status != "rascunho":
        raise ValueError("Só dá para mudar uma campanha em rascunho.")
    for key, value in values.items():
        setattr(campaign, key, value)
    campaign.updated_at = now()
    db.flush()
    return campaign


def _values(lead: MarketingLead) -> dict:
    from app.services.marketing.flows import personal_values

    return personal_values(lead)


def preview(campaign_or_data, lead: MarketingLead | None) -> dict:
    get = campaign_or_data.get if isinstance(campaign_or_data, dict) else (lambda k: getattr(campaign_or_data, k))
    values = _values(lead) if lead is not None else {"nome": "Pedro", "cidade": "sua cidade", "fazenda": "sua fazenda"}
    subject, body = get("subject") or "", get("body") or ""
    try:
        return {"subject": subject.format_map(values), "body": body.format_map(values)}
    except (ValueError, IndexError):
        return {"subject": subject, "body": body}


def schedule(db: Session, campaign: MarketingCampaign, *, by_email: str | None, weekly_limit: int = WEEKLY_LIMIT) -> int:
    """Confirma a campanha: cria uma mensagem agendada por pessoa. Devolve quantas."""
    if campaign.status != "rascunho":
        raise ValueError("Esta campanha já foi confirmada.")
    issues = checks.problems(campaign.subject, campaign.body, campaign.channel, template=True)
    if issues:
        raise ValueError(issues[0])
    group = recipients(db, campaign.audience, campaign.coffee_type, campaign.state, campaign.channel, weekly_limit,
                       tag=campaign.tag)
    if not group.eligible:
        raise ValueError("Ninguém deste grupo pode receber agora. Mude o grupo ou o canal.")
    from app.services.marketing import library

    when = next_window(now())
    for lead in group.eligible:
        values = _values(lead)
        resolved_design = (
            library.resolve_design(db, campaign.design, values)
            if campaign.channel == "email" and campaign.design else None
        )
        db.add(MarketingMessage(
            lead_id=lead.id, campaign_id=campaign.id, channel=campaign.channel,
            subject=campaign.subject.format_map(values)[:200], body=campaign.body.format_map(values),
            cta_label=campaign.cta_label, cta_destination=campaign.cta_destination, design=resolved_design,
            status="agendada", scheduled_for=when, token=secrets.token_urlsafe(18), decided_by_email=by_email,
            decided_at=now(), created_at=now()))
    campaign.status, campaign.scheduled_for, campaign.recipients = "agendada", when, len(group.eligible)
    db.flush()
    return len(group.eligible)


def cancel(db: Session, campaign: MarketingCampaign) -> int:
    if campaign.status != "agendada":
        raise ValueError("Só dá para cancelar uma campanha agendada.")
    sent = db.scalar(select(func.count(MarketingMessage.id)).where(
        MarketingMessage.campaign_id == campaign.id, MarketingMessage.status == "enviada")) or 0
    if sent:
        raise ValueError("Esta campanha já começou a sair e não pode mais ser cancelada.")
    count = 0
    for message in db.scalars(select(MarketingMessage).where(
            MarketingMessage.campaign_id == campaign.id, MarketingMessage.status.in_(("agendada", "segurada")))):
        message.status, message.hold_reason = "cancelada", "Campanha cancelada"
        count += 1
    campaign.status = "cancelada"
    db.flush()
    return count


def refresh_status(db: Session) -> None:
    """Campanha agendada vira enviada quando não sobra nada na fila."""
    for campaign in db.scalars(select(MarketingCampaign).where(MarketingCampaign.status == "agendada")):
        waiting = db.scalar(select(MarketingMessage.id).where(
            MarketingMessage.campaign_id == campaign.id, MarketingMessage.status.in_(("agendada", "segurada"))).limit(1))
        if not waiting:
            campaign.status = "enviada"
    db.flush()


def results(db: Session, limit: int = 12) -> list[dict]:
    rows = []
    for campaign in db.scalars(select(MarketingCampaign).where(MarketingCampaign.status != "rascunho")
                               .order_by(MarketingCampaign.created_at.desc()).limit(limit)):
        sent = db.scalars(select(MarketingMessage).where(
            MarketingMessage.campaign_id == campaign.id, MarketingMessage.status == "enviada")).all()
        clicks = sum(1 for m in sent if m.clicked_at)
        trials = signups = 0
        for message in sent:
            lead, moment = message.lead, message.sent_at
            changed = lead.stage_changed_at
            if changed and moment and changed.replace(tzinfo=None) >= moment.replace(tzinfo=None):
                trials += lead.stage == "teste"
                signups += lead.stage == "assinante"
        rows.append({"campaign": campaign, "sent": len(sent),
                     "clicks": f"{round(clicks * 100 / len(sent))}%" if sent else "—",
                     "trials": trials, "signups": signups, "status": STATUS.get(campaign.status, campaign.status)})
    return rows


def drafts(db: Session) -> list[MarketingCampaign]:
    return db.scalars(select(MarketingCampaign).where(MarketingCampaign.status == "rascunho")
                      .order_by(MarketingCampaign.updated_at.desc()).limit(10)).all()


STATUS_TONES = {"rascunho": "muted", "agendada": "info", "enviada": "ok", "cancelada": "danger"}


def duplicate(db: Session, campaign: MarketingCampaign, *, by_email: str | None) -> MarketingCampaign:
    """Cria um novo rascunho a partir de qualquer campanha (preservando texto e visual)."""
    name = f"{campaign.name} (cópia)"[:120]
    copy = MarketingCampaign(
        name=name,
        audience=campaign.audience,
        coffee_type=campaign.coffee_type,
        state=campaign.state,
        tag=campaign.tag,
        channel=campaign.channel,
        intent=campaign.intent,
        subject=campaign.subject,
        body=campaign.body,
        cta_label=campaign.cta_label,
        cta_destination=campaign.cta_destination,
        design=dict(campaign.design) if isinstance(campaign.design, dict) else None,
        status="rascunho",
        created_by_email=by_email,
        created_at=now(),
        updated_at=now(),
    )
    db.add(copy)
    db.flush()
    return copy


def listing(db: Session, *, status: str = "", channel: str = "", q: str = "", limit: int = 80) -> dict:
    """Lista todas as campanhas com filtros, contadores por situação e resultados."""
    all_rows = db.scalars(select(MarketingCampaign).order_by(MarketingCampaign.updated_at.desc()).limit(250)).all()
    counts = {"todas": len(all_rows), "rascunho": 0, "agendada": 0, "enviada": 0, "cancelada": 0}
    for item in all_rows:
        if item.status in counts:
            counts[item.status] += 1

    needle = (q or "").strip().lower()
    filtered = []
    for item in all_rows:
        if status and item.status != status:
            continue
        if channel and item.channel != channel:
            continue
        if needle and needle not in (item.name or "").lower() and needle not in (item.subject or "").lower():
            continue
        filtered.append(item)

    rows = []
    for campaign in filtered[:limit]:
        sent_msgs = (
            db.scalars(select(MarketingMessage).where(
                MarketingMessage.campaign_id == campaign.id, MarketingMessage.status == "enviada")).all()
            if campaign.status != "rascunho" else []
        )
        clicks = sum(1 for m in sent_msgs if m.clicked_at)
        trials = signups = 0
        for message in sent_msgs:
            lead, moment = message.lead, message.sent_at
            changed = lead.stage_changed_at
            if changed and moment and changed.replace(tzinfo=None) >= moment.replace(tzinfo=None):
                trials += lead.stage == "teste"
                signups += lead.stage == "assinante"
        rows.append({
            "campaign": campaign,
            "audience_label": audience_label(campaign),
            "sent": len(sent_msgs),
            "clicks": f"{round(clicks * 100 / len(sent_msgs))}%" if sent_msgs else "—",
            "trials": trials,
            "signups": signups,
            "status_label": STATUS.get(campaign.status, campaign.status),
            "status_tone": STATUS_TONES.get(campaign.status, "muted"),
        })
    return {"rows": rows, "counts": counts}


def first_name_of(lead: MarketingLead | None) -> str:
    return first_name(lead.name) if lead else ""


def _plain(text: str) -> str:
    import re
    text = re.sub(r"\[(?:cor|marca)=[^\]]+\]|\[/(?:cor|marca)\]", "", text or "")
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"^(#{1,2}|\^|->|>|-|\d+\.)\s+", "", text, flags=re.M)
    text = text.replace("**", "").replace("__", "").replace("~~", "").replace("==", "")
    return " ".join(re.sub(r"\\(.)", r"\1", text).split())


def panel(db: Session, limit: int = 250) -> dict:
    """Tudo o que o painel de Campanhas mostra: linhas com o funil de cada envio e o resumo do topo."""
    from app.services.marketing.common import aware, relative

    camps = db.scalars(select(MarketingCampaign).order_by(MarketingCampaign.updated_at.desc()).limit(limit)).all()
    ids = [c.id for c in camps if c.status != "rascunho"]
    msgs: dict[int, list[MarketingMessage]] = {}
    if ids:
        for m in db.scalars(select(MarketingMessage).where(MarketingMessage.campaign_id.in_(ids))):
            msgs.setdefault(m.campaign_id, []).append(m)
    rows, rates, trials_total = [], [], 0
    for c in camps:
        all_msgs = msgs.get(c.id, [])
        sent = [m for m in all_msgs if m.status == "enviada"]
        opened = sum(1 for m in sent if m.opened_at or m.clicked_at)
        clicked = sum(1 for m in sent if m.clicked_at)
        trials = signups = 0
        for m in sent:
            lead, moment = m.lead, m.sent_at
            changed = lead.stage_changed_at if lead else None
            if changed and moment and changed.replace(tzinfo=None) >= moment.replace(tzinfo=None):
                trials += lead.stage == "teste"
                signups += lead.stage == "assinante"
        total = c.recipients or len(all_msgs)
        sending = c.status == "agendada" and 0 < len(sent) < total
        status = "enviando" if sending else c.status
        if sent:
            rates.append(clicked * 100 / len(sent))
            trials_total += trials
        when = aware(c.scheduled_for) if c.scheduled_for else aware(c.updated_at)
        rows.append({
            "id": c.id, "name": c.name, "group": audience_label(c), "channel": c.channel, "status": status,
            "status_label": "Enviando agora" if sending else STATUS.get(c.status, c.status),
            "people": total, "sent": len(sent), "opened": round(opened * 100 / len(sent)) if sent else None,
            "clicked": round(clicked * 100 / len(sent)) if sent else None, "trials": trials, "signups": signups,
            "when": relative(when) if when else "", "when_iso": when.isoformat() if when else "",
            "subject": c.subject or "", "body": _plain(c.body)[:600], "cta_label": c.cta_label or "",
            "body_raw": c.body or "", "design": c.design if isinstance(c.design, dict) else {},
            "cta_destination": c.cta_destination or "inicio",
            "n": c.id,
        })
    counts = {k: sum(1 for r in rows if r["status"] == k) for k in ("rascunho", "agendada", "enviando", "enviada", "cancelada")}
    return {"rows": rows, "counts": counts, "avg_click": round(sum(rates) / len(rates)) if rates else None,
            "trials": trials_total}
