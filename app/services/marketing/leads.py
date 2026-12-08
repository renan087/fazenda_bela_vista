"""Leads: cadastro, linha do tempo, nota (0–100) e etapa."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingEvent, MarketingLead, MarketingMessage
from app.services.marketing.common import (
    COFFEE_TYPES, SOURCES, STAGES, UFS, aware, clean_email, clean_phone, now,
)

# Pontos de cada sinal; a nota soma os sinais dos últimos 30 dias mais a base da etapa.
POINTS = {
    "cadastro": 10,
    "link": 8,
    "abertura": 2,
    "clique": 12,
    "teste": 20,
    "talhao": 15,
    "acesso": 4,
    "resposta": 15,
}
STAGE_BASE = {"lead": 0, "teste": 20, "assinante": 30, "risco": 5, "cancelou": 0}
SCORE_WINDOW = timedelta(days=30)


@dataclass
class LeadData:
    name: str
    email: str | None = None
    phone: str | None = None
    farm_name: str | None = None
    city: str | None = None
    state: str | None = None
    coffee_type: str | None = None
    area_ha: float | None = None
    source: str = "manual"
    notes: str | None = None

    def cleaned(self) -> "LeadData":
        name = " ".join((self.name or "").split())[:120]
        if len(name) < 2:
            raise ValueError("Informe o nome da pessoa.")
        email = clean_email(self.email)
        phone = clean_phone(self.phone)
        if not email and not phone:
            raise ValueError("Informe o e-mail ou o telefone, para a régua ter como falar com a pessoa.")
        state = (self.state or "").strip().upper() or None
        if state and state not in UFS:
            raise ValueError("Confira a UF.")
        coffee = (self.coffee_type or "").strip() or None
        if coffee and coffee not in COFFEE_TYPES:
            raise ValueError("Escolha o tipo de café da lista.")
        area = self.area_ha
        if area not in (None, ""):
            try:
                area = round(float(str(area).replace(",", ".")), 2)
            except ValueError:
                raise ValueError("Confira a área em hectares.") from None
            if area <= 0 or area > 100000:
                raise ValueError("Confira a área em hectares.")
        else:
            area = None
        source = self.source if self.source in SOURCES else "manual"
        return LeadData(name=name, email=email, phone=phone, farm_name=(self.farm_name or "").strip()[:160] or None,
                        city=(self.city or "").strip()[:120] or None, state=state, coffee_type=coffee, area_ha=area,
                        source=source, notes=(self.notes or "").strip()[:2000] or None)


def by_email(db: Session, email: str | None) -> MarketingLead | None:
    if not email:
        return None
    return db.scalar(select(MarketingLead).where(MarketingLead.email == email.strip().lower()))


def create(db: Session, data: LeadData, *, stage: str = "lead", link_id: int | None = None,
           event_title: str | None = None, event_detail: str | None = None) -> MarketingLead:
    data = data.cleaned()
    if data.email and by_email(db, data.email):
        raise ValueError("Já existe um lead com esse e-mail.")
    lead = MarketingLead(
        name=data.name, email=data.email, phone=data.phone, farm_name=data.farm_name, city=data.city,
        state=data.state, coffee_type=data.coffee_type, area_ha=data.area_ha, source=data.source,
        source_link_id=link_id, stage=stage if stage in STAGES else "lead", stage_changed_at=now(), notes=data.notes,
    )
    db.add(lead)
    db.flush()
    record(db, lead, "cadastro", event_title or "Entrou como lead",
           event_detail or f"Origem: {SOURCES.get(data.source, data.source)}")
    return lead


def update(db: Session, lead: MarketingLead, data: LeadData) -> MarketingLead:
    data = data.cleaned()
    other = by_email(db, data.email)
    if other is not None and other.id != lead.id:
        raise ValueError("Já existe outro lead com esse e-mail.")
    for field in ("name", "email", "phone", "farm_name", "city", "state", "coffee_type", "area_ha", "notes"):
        setattr(lead, field, getattr(data, field))
    if lead.source in ("manual", "direto") and data.source not in ("manual", "direto"):
        lead.source = data.source
    db.flush()
    return lead


def record(db: Session, lead: MarketingLead, kind: str, title: str, detail: str | None = None,
           *, signal: bool = True) -> MarketingEvent:
    """Anota na linha do tempo, atualiza o último sinal e recalcula a nota."""
    event = MarketingEvent(lead_id=lead.id, kind=kind, title=title[:200], detail=(detail or None) and detail[:300],
                           points=POINTS.get(kind, 0), created_at=now())
    db.add(event)
    if signal and kind not in ("etapa", "ia", "nota", "mensagem"):
        lead.last_signal = title[:200]
        lead.last_signal_at = event.created_at
    db.flush()
    refresh_score(db, lead)
    return event


def refresh_score(db: Session, lead: MarketingLead) -> int:
    since = now() - SCORE_WINDOW
    points = db.scalar(select(func.coalesce(func.sum(MarketingEvent.points), 0)).where(
        MarketingEvent.lead_id == lead.id, MarketingEvent.created_at >= since)) or 0
    lead.score = max(0, min(100, int(points) + STAGE_BASE.get(lead.stage, 0)))
    return lead.score


def set_stage(db: Session, lead: MarketingLead, stage: str, *, reason: str | None = None) -> bool:
    if stage not in STAGES:
        raise ValueError("Etapa desconhecida.")
    if lead.stage == stage:
        return False
    before = STAGES[lead.stage]
    lead.stage = stage
    lead.stage_changed_at = now()
    record(db, lead, "etapa", f"Passou para {STAGES[stage]}", reason or f"Antes: {before}")
    return True


TAG_MAX = 30


def clean_tag(value) -> str:
    """Etiqueta como a pessoa escreveu, sem espaços sobrando e sem ":" (que separa as partes das condições)."""
    return " ".join(str(value or "").replace(":", " ").split())[:TAG_MAX]


def tags_of(lead: MarketingLead) -> list[str]:
    return [t for t in (lead.tags or []) if isinstance(t, str) and t]


def has_tag(lead: MarketingLead, tag: str) -> bool:
    tag = clean_tag(tag).casefold()
    return any(t.casefold() == tag for t in tags_of(lead))


def add_tag(db: Session, lead: MarketingLead, tag: str, *, detail: str | None = None) -> bool:
    tag = clean_tag(tag)
    if len(tag) < 2:
        raise ValueError("A etiqueta precisa de pelo menos 2 letras.")
    if has_tag(lead, tag):
        return False
    if len(tags_of(lead)) >= 20:
        raise ValueError("Cada pessoa tem no máximo 20 etiquetas.")
    lead.tags = [*tags_of(lead), tag]
    record(db, lead, "etiqueta", f"Ganhou a etiqueta “{tag}”", detail, signal=False)
    return True


def remove_tag(db: Session, lead: MarketingLead, tag: str, *, detail: str | None = None) -> bool:
    if not has_tag(lead, tag):
        return False
    key = clean_tag(tag).casefold()
    kept = [t for t in tags_of(lead) if t.casefold() != key]
    lead.tags = kept or None
    record(db, lead, "etiqueta", f"Perdeu a etiqueta “{clean_tag(tag)}”", detail, signal=False)
    return True


def all_tags(db: Session) -> list[str]:
    """Etiquetas já usadas em algum lead (para sugerir na hora de escrever)."""
    seen: dict[str, str] = {}
    for tags in db.scalars(select(MarketingLead.tags).where(MarketingLead.tags.is_not(None))):
        for t in tags or []:
            if isinstance(t, str) and t:
                seen.setdefault(t.casefold(), t)
    return sorted(seen.values(), key=str.casefold)


def set_paused(db: Session, lead: MarketingLead, paused: bool) -> None:
    if lead.automations_paused == paused:
        return
    lead.automations_paused = paused
    record(db, lead, "nota", "Automações pausadas para esta pessoa" if paused else "Automações retomadas",
           signal=False)
    if paused:
        for message in db.scalars(select(MarketingMessage).where(
                MarketingMessage.lead_id == lead.id, MarketingMessage.status.in_(("pendente", "agendada")))):
            message.status = "cancelada"
            message.hold_reason = "Automações pausadas para esta pessoa"
    else:
        for enrollment in db.scalars(select(MarketingEnrollment).where(
                MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.status == "ativa")):
            enrollment.next_run_at = now()


def delete(db: Session, lead: MarketingLead) -> None:
    """Apaga o lead e tudo dele (pedido de exclusão de dados)."""
    db.query(MarketingMessage).filter(MarketingMessage.lead_id == lead.id).delete(synchronize_session=False)
    db.query(MarketingEnrollment).filter(MarketingEnrollment.lead_id == lead.id).delete(synchronize_session=False)
    db.delete(lead)
    db.flush()


def is_recent(lead: MarketingLead, days: int) -> bool:
    moment = aware(lead.last_signal_at)
    return bool(moment and now() - moment <= timedelta(days=days))
