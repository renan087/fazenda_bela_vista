"""Números do painel, da lista de leads, das réguas e do relatório da IA."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta

from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from app.models.marketing import (
    MarketingEnrollment, MarketingEvent, MarketingFlow, MarketingLead, MarketingLink, MarketingLinkClick,
    MarketingMessage,
)
from app.services.marketing import flows
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import LEVELS, SOURCES, STAGES, aware, now

PERIODS = {"7": 7, "30": 30, "90": 90}


def _pct(part: int, total: int) -> str:
    if not total:
        return "—"
    value = part * 100 / total
    return f"{value:.1f}".replace(".", ",").replace(",0", "") + "%"


def dashboard(db: Session, period: str = "30") -> dict:
    days = PERIODS.get(period, 30)
    since = now() - timedelta(days=days)
    clicks = db.scalar(select(func.count(MarketingLinkClick.id)).where(MarketingLinkClick.created_at >= since)) or 0
    new_leads = db.scalars(select(MarketingLead).where(MarketingLead.created_at >= since)).all()
    trials = db.scalar(select(func.count(func.distinct(MarketingEvent.lead_id))).where(
        MarketingEvent.kind == "teste", MarketingEvent.created_at >= since)) or 0
    subscribers = db.scalar(select(func.count(func.distinct(MarketingEvent.lead_id))).where(
        MarketingEvent.kind == "etapa", MarketingEvent.title == f"Passou para {STAGES['assinante']}",
        MarketingEvent.created_at >= since)) or 0
    top = max(clicks, len(new_leads), trials, subscribers, 1)
    funnel = [
        {"label": "Cliques nos links", "value": clicks, "note": "Links rastreáveis e mensagens"},
        {"label": "Leads novos", "value": len(new_leads), "note": "Contatos que entraram no período"},
        {"label": "Começaram o teste", "value": trials, "note": f"{_pct(trials, len(new_leads))} dos leads novos"},
        {"label": "Assinantes novos", "value": subscribers, "note": f"{_pct(subscribers, trials)} de quem testou"},
    ]
    for item in funnel:
        item["width"] = max(4, round(item["value"] * 100 / top)) if item["value"] else 0

    # Origens: cliques por origem do link, leads, testes e assinantes pela origem do lead
    click_rows = db.execute(select(MarketingLink.source, func.count(MarketingLinkClick.id))
                            .join(MarketingLinkClick, MarketingLinkClick.link_id == MarketingLink.id)
                            .where(MarketingLinkClick.created_at >= since).group_by(MarketingLink.source)).all()
    by_source: dict[str, dict] = {}
    for source, count in click_rows:
        by_source.setdefault(source, {"clicks": 0, "leads": 0, "trials": 0, "subs": 0})["clicks"] = count
    trial_ids = set(db.scalars(select(MarketingEvent.lead_id).where(
        MarketingEvent.kind == "teste", MarketingEvent.created_at >= since)))
    sub_ids = set(db.scalars(select(MarketingEvent.lead_id).where(
        MarketingEvent.kind == "etapa", MarketingEvent.title == f"Passou para {STAGES['assinante']}",
        MarketingEvent.created_at >= since)))
    for lead in new_leads:
        by_source.setdefault(lead.source, {"clicks": 0, "leads": 0, "trials": 0, "subs": 0})["leads"] += 1
    for lead_id in trial_ids | sub_ids:
        lead = db.get(MarketingLead, lead_id)
        if lead is None:
            continue
        row = by_source.setdefault(lead.source, {"clicks": 0, "leads": 0, "trials": 0, "subs": 0})
        row["trials"] += lead_id in trial_ids
        row["subs"] += lead_id in sub_ids
    sources = sorted(
        ({"key": key, "label": SOURCES.get(key, key), **row, "rate": _pct(row["subs"], row["leads"])}
         for key, row in by_source.items()),
        key=lambda r: (-r["subs"], -r["leads"], -r["clicks"]))
    hot = db.scalars(select(MarketingLead).where(MarketingLead.stage.in_(("lead", "teste")))
                     .order_by(MarketingLead.score.desc(), MarketingLead.last_signal_at.desc()).limit(4)).all()
    return {"funnel": funnel, "sources": sources, "hot": hot, "feed": activity(db, limit=6), "days": days}


def activity(db: Session, limit: int = 30) -> list[MarketingEvent]:
    return db.scalars(select(MarketingEvent).where(MarketingEvent.kind.in_(("ia", "mensagem", "etapa")))
                      .order_by(MarketingEvent.created_at.desc(), MarketingEvent.id.desc()).limit(limit)).all()


def lead_list(db: Session, *, stage: str = "", source: str = "", q: str = "", tag: str = "", page: int = 1,
              per_page: int = 50):
    query = select(MarketingLead)
    if tag:
        # etiquetas ficam numa lista JSON: filtra aqui, sem depender do banco (PostgreSQL e SQLite dos testes)
        wanted = lead_svc.clean_tag(tag).casefold()
        ids = [i for i, tags in db.execute(select(MarketingLead.id, MarketingLead.tags).where(MarketingLead.tags.is_not(None)))
               if any(isinstance(t, str) and t.casefold() == wanted for t in tags or [])]
        query = query.where(MarketingLead.id.in_(ids or [0]))
    if stage in STAGES:
        query = query.where(MarketingLead.stage == stage)
    if source in SOURCES:
        query = query.where(MarketingLead.source == source)
    term = " ".join((q or "").split())[:80]
    if term:
        like = f"%{term.lower()}%"
        query = query.where(or_(func.lower(MarketingLead.name).like(like), func.lower(MarketingLead.email).like(like),
                                func.lower(MarketingLead.farm_name).like(like), func.lower(MarketingLead.city).like(like)))
    total = db.scalar(select(func.count()).select_from(query.subquery())) or 0
    rows = db.scalars(query.order_by(MarketingLead.score.desc(), MarketingLead.id.desc())
                      .offset((max(page, 1) - 1) * per_page).limit(per_page)).all()
    return rows, total


def stage_counts(db: Session) -> dict[str, int]:
    counts = dict(db.execute(select(MarketingLead.stage, func.count(MarketingLead.id)).group_by(MarketingLead.stage)).all())
    counts["todos"] = sum(counts.values())
    return counts


def lead_summary(db: Session) -> list[dict]:
    month = now() - timedelta(days=30)
    return [
        {"label": "Leads no mês", "value": db.scalar(select(func.count(MarketingLead.id)).where(MarketingLead.created_at >= month)) or 0},
        {"label": "Quentes (nota 75+)", "value": db.scalar(select(func.count(MarketingLead.id)).where(MarketingLead.score >= 75)) or 0, "tone": "ok"},
        {"label": "Em teste agora", "value": db.scalar(select(func.count(MarketingLead.id)).where(MarketingLead.stage == "teste")) or 0},
        {"label": "Em risco", "value": db.scalar(select(func.count(MarketingLead.id)).where(MarketingLead.stage == "risco")) or 0, "tone": "warn"},
        {"label": "Saíram da lista", "value": db.scalar(select(func.count(MarketingLead.id)).where(MarketingLead.unsubscribed_at.is_not(None))) or 0, "tone": "muted"},
    ]


def next_step(db: Session, lead: MarketingLead) -> dict | None:
    """O que a régua vai fazer com a pessoa: mensagem esperando, agendada ou o próximo passo."""
    message = db.scalar(select(MarketingMessage).where(
        MarketingMessage.lead_id == lead.id, MarketingMessage.status.in_(("pendente", "agendada", "segurada")))
        .order_by(MarketingMessage.created_at.desc()).limit(1))
    if message is not None:
        from app.services.marketing.common import when_label

        flow = flows.flow_for(message.flow)
        state = {"pendente": "Aguarda sua aprovação", "agendada": when_label(aware(message.scheduled_for)),
                 "segurada": "Segurada pelo limite da semana"}[message.status]
        return {"when": state, "channel": message.channel, "text": message.subject or message.body,
                "why": f"Régua {flow.name}" if flow else "", "message": message}
    enrollment = db.scalar(select(MarketingEnrollment).where(
        MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.status == "ativa").limit(1))
    if enrollment is not None:
        from app.services.marketing.common import when_label

        flow = flows.flow_for(enrollment.flow)
        return {"when": when_label(aware(enrollment.next_run_at)) or "em breve", "channel": "espera",
                "text": f"Próximo passo da régua {flow.name if flow else ''}".strip(),
                "why": flow.description if flow else "", "message": None}
    return None


def flow_cards(db: Session) -> list[dict]:
    since = now() - timedelta(days=30)
    cards = []
    for flow, row in flows.all_flows(db):
        enrolled = db.scalar(select(func.count(MarketingEnrollment.id)).where(
            MarketingEnrollment.flow_id == row.id, MarketingEnrollment.started_at >= since)) or 0
        now_in = db.scalar(select(func.count(MarketingEnrollment.id)).where(
            MarketingEnrollment.flow_id == row.id, MarketingEnrollment.status == "ativa")) or 0
        stats = Counter()
        for message in db.scalars(select(MarketingMessage).where(
                MarketingMessage.flow_id == row.id, MarketingMessage.created_at >= since)):
            stats[message.status] += 1
            stats["abriram"] += message.opened_at is not None
            stats["clicaram"] += message.clicked_at is not None
        sent = stats["enviada"]
        cards.append({
            "flow": flow, "row": row, "now_in": now_in,
            "status": (f"{LEVELS.get(row.level, LEVELS['sugere'])[0]} · {now_in} pessoa{'s' if now_in != 1 else ''} agora"
                       if row.active else ("Sugerida pela IA · aguarda você" if row.origin == "ia" and not row.approved_at
                                           else "Desligada")),
            "result": [("Entraram", enrolled), ("Enviadas", sent), ("Cliques", _pct(stats["clicaram"], sent)),
                       ("Aguardam você", stats["pendente"])],
        })
    return cards


def channel_results(db: Session) -> list[dict]:
    since = now() - timedelta(days=30)
    result = []
    for channel, label in (("email", "E-mail"), ("whatsapp", "WhatsApp")):
        sent = db.scalar(select(func.count(MarketingMessage.id)).where(
            MarketingMessage.channel == channel, MarketingMessage.status == "enviada", MarketingMessage.sent_at >= since)) or 0
        opened = db.scalar(select(func.count(MarketingMessage.id)).where(
            MarketingMessage.channel == channel, MarketingMessage.opened_at.is_not(None), MarketingMessage.sent_at >= since)) or 0
        clicked = db.scalar(select(func.count(MarketingMessage.id)).where(
            MarketingMessage.channel == channel, MarketingMessage.clicked_at.is_not(None), MarketingMessage.sent_at >= since)) or 0
        result.append({"label": label, "sent": sent, "open": _pct(opened, sent) if channel == "email" else "—",
                       "click": _pct(clicked, sent)})
    return result


def links_table(db: Session, source: str = ""):
    query = select(MarketingLink).where(MarketingLink.archived.is_(False))
    if source:
        query = query.where(MarketingLink.source == source)
    links = db.scalars(query.order_by(MarketingLink.created_at.desc(), MarketingLink.id.desc())).all()
    lead_counts = dict(db.execute(select(MarketingLead.source_link_id, func.count(MarketingLead.id))
                                  .where(MarketingLead.source_link_id.is_not(None)).group_by(MarketingLead.source_link_id)).all())
    sub_counts = dict(db.execute(select(MarketingLead.source_link_id, func.count(MarketingLead.id))
                                 .where(MarketingLead.source_link_id.is_not(None), MarketingLead.stage == "assinante")
                                 .group_by(MarketingLead.source_link_id)).all())
    month = now() - timedelta(days=30)
    clicks_month = db.scalar(select(func.count(MarketingLinkClick.id)).where(MarketingLinkClick.created_at >= month)) or 0
    rows = [{"link": link, "leads": lead_counts.get(link.id, 0), "subs": sub_counts.get(link.id, 0)} for link in links]
    best = max(rows, key=lambda r: (r["subs"], r["leads"], r["link"].clicks), default=None)
    return rows, {"active": len(links), "clicks": clicks_month, "leads": sum(lead_counts.values()),
                  "best": best["link"].slug if best and best["link"].clicks else "—"}


def flow_rows(db: Session) -> dict[str, MarketingFlow]:
    return flows.ensure(db)
