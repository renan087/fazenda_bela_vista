"""Modelos de mensagem da Biblioteca e onde cada peça (modelo, capa, quadro, botão) foi usada."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingCampaign, MarketingMessage, MarketingTemplate
from app.services.marketing import library
from app.services.marketing.campaigns import STATUS
from app.services.marketing.common import now


def list_templates(db: Session) -> list[MarketingTemplate]:
    return db.scalars(select(MarketingTemplate).where(MarketingTemplate.archived.is_(False))
                      .order_by(MarketingTemplate.updated_at.desc(), MarketingTemplate.id.desc())).all()


def serialize(tpl: MarketingTemplate) -> dict:
    return {
        "id": tpl.id, "name": tpl.name, "channel": tpl.channel, "subject": tpl.subject or "", "body": tpl.body or "",
        "cta_label": tpl.cta_label or "", "cta_destination": tpl.cta_destination or "inicio",
        "design": library.normalize_design(tpl.design), "source_campaign_id": tpl.source_campaign_id,
        "use_count": tpl.use_count or 0, "created": tpl.created_at.strftime("%d/%m") if tpl.created_at else "",
    }


def _clean_name(name, fallback: str) -> str:
    name = " ".join(str(name or "").split())[:80] or fallback[:80]
    if len(name) < 2:
        raise ValueError("Dê um nome ao modelo (pelo menos 2 letras).")
    return name


def save_from_campaign(db: Session, campaign: MarketingCampaign, *, name: str | None, by_email: str | None) -> MarketingTemplate:
    """Guarda o texto e o visual de uma campanha como modelo. A campanha não muda."""
    if not (campaign.body or "").strip():
        raise ValueError("A campanha ainda não tem texto. Escreva a mensagem antes de salvar como modelo.")
    tpl = MarketingTemplate(
        name=_clean_name(name, campaign.name), channel=campaign.channel, subject=campaign.subject or "",
        body=campaign.body, cta_label=campaign.cta_label, cta_destination=campaign.cta_destination,
        design=library.normalize_design(campaign.design), source_campaign_id=campaign.id,
        created_by_email=by_email, created_at=now(), updated_at=now(),
    )
    db.add(tpl)
    db.flush()
    return tpl


def rename(db: Session, tpl: MarketingTemplate, name: str) -> MarketingTemplate:
    tpl.name = _clean_name(name, "")
    tpl.updated_at = now()
    db.flush()
    return tpl


def duplicate(db: Session, tpl: MarketingTemplate, *, by_email: str | None) -> MarketingTemplate:
    copy = MarketingTemplate(
        name=f"{tpl.name} (cópia)"[:80], channel=tpl.channel, subject=tpl.subject, body=tpl.body,
        cta_label=tpl.cta_label, cta_destination=tpl.cta_destination, design=dict(tpl.design or {}),
        source_campaign_id=tpl.source_campaign_id, created_by_email=by_email, created_at=now(), updated_at=now(),
    )
    db.add(copy)
    db.flush()
    return copy


def archive(db: Session, tpl: MarketingTemplate) -> None:
    """Some das opções; campanhas já criadas com ele não mudam."""
    tpl.archived = True
    tpl.updated_at = now()
    db.flush()


def start_campaign(db: Session, tpl: MarketingTemplate, *, by_email: str | None, name: str | None = None,
                   audience: str | None = None) -> MarketingCampaign:
    """Cria um rascunho de campanha com o conteúdo do modelo; a pessoa só ajusta e escolhe quem recebe."""
    campaign = MarketingCampaign(
        name=(" ".join(str(name or "").split()) or tpl.name)[:120], audience=audience or "leads_testes", channel=tpl.channel,
        subject=tpl.subject, body=tpl.body, cta_label=tpl.cta_label, cta_destination=tpl.cta_destination,
        design=dict(tpl.design or {}), status="rascunho", created_by_email=by_email, created_at=now(), updated_at=now(),
    )
    db.add(campaign)
    tpl.use_count = (tpl.use_count or 0) + 1
    db.flush()
    return campaign


def usage(db: Session) -> dict:
    """Onde cada peça foi usada: {("cover"|"card"|"btn"|"model", id ou texto): {"count", "uses": [...], "clicks"}}."""
    camps = db.scalars(select(MarketingCampaign).where(MarketingCampaign.status != "cancelada")
                       .order_by(MarketingCampaign.updated_at.desc()).limit(300)).all()
    rates: dict[int, tuple[int, int]] = {}
    sent_ids = [c.id for c in camps if c.status in ("agendada", "enviada")]
    if sent_ids:
        for cid, clicked in db.execute(select(MarketingMessage.campaign_id, MarketingMessage.clicked_at)
                                       .where(MarketingMessage.campaign_id.in_(sent_ids),
                                              MarketingMessage.status == "enviada")):
            sent, clicks = rates.get(cid, (0, 0))
            rates[cid] = (sent + 1, clicks + (1 if clicked else 0))
    out: dict = {}

    def add(key, camp: MarketingCampaign):
        slot = out.setdefault(key, {"count": 0, "uses": [], "sent": 0, "clicks": 0})
        slot["count"] += 1
        sent, clicks = rates.get(camp.id, (0, 0))
        slot["sent"] += sent
        slot["clicks"] += clicks
        if len(slot["uses"]) < 5:
            slot["uses"].append({"name": camp.name, "status": STATUS.get(camp.status, camp.status),
                                 "href": f"/marketing/campanhas?ver={camp.id}",
                                 "res": f"{round(clicks * 100 / sent)}% cliques" if sent else STATUS.get(camp.status, "")})

    for camp in camps:
        design = camp.design if isinstance(camp.design, dict) else {}
        banner_id, card_id = library._optional_int(design.get("banner_id")), library._optional_int(design.get("card_id"))
        if banner_id:
            add(("cover", banner_id), camp)
        if card_id:
            add(("card", card_id), camp)
        if (camp.cta_label or "").strip():
            add(("btn", camp.cta_label.strip().lower()), camp)
    for slot in out.values():
        slot["rate"] = round(slot["clicks"] * 100 / slot["sent"]) if slot["sent"] else None
    return out
