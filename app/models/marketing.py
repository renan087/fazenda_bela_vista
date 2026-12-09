"""Marketing do SiSFarm (área só do super administrador): leads, links rastreáveis, réguas e mensagens.

Níveis da IA por régua: Sugere (cada mensagem espera aprovação), Automática (envia sozinha dentro dos limites) e
Piloto (também testa assuntos e propõe mudanças, que esperam aprovação). O envio real por e-mail e WhatsApp é ligado
nas Configurações de envio; até lá é simulado (registrado, com rastreio de abertura e clique).
"""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import JSON, Boolean, Date, DateTime, ForeignKey, Index, Integer, LargeBinary, Numeric, String, Text, func, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

LEAD_STAGES = ("lead", "teste", "assinante", "risco", "cancelou")


class MarketingLead(Base):
    __tablename__ = "marketing_leads"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    email: Mapped[str | None] = mapped_column(String(254), nullable=True, unique=True, index=True)
    phone: Mapped[str | None] = mapped_column(String(30), nullable=True)
    farm_name: Mapped[str | None] = mapped_column(String(160), nullable=True)
    city: Mapped[str | None] = mapped_column(String(120), nullable=True)
    state: Mapped[str | None] = mapped_column(String(2), nullable=True)
    coffee_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    area_ha: Mapped[float | None] = mapped_column(Numeric(10, 2), nullable=True)
    source: Mapped[str] = mapped_column(String(40), nullable=False, default="direto", server_default="direto")
    source_link_id: Mapped[int | None] = mapped_column(ForeignKey("marketing_links.id", ondelete="SET NULL"), nullable=True)
    stage: Mapped[str] = mapped_column(String(20), nullable=False, default="lead", server_default="lead", index=True)
    stage_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    score: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    organization_id: Mapped[int | None] = mapped_column(ForeignKey("organizations.id", ondelete="SET NULL"), nullable=True, unique=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    unsubscribed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    automations_paused: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    # Etiquetas livres (ex.: "Interessado em NF-e"): postas à mão na ficha ou por uma régua
    tags: Mapped[list | None] = mapped_column(JSON, nullable=True)
    last_signal: Mapped[str | None] = mapped_column(String(200), nullable=True)
    last_signal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())

    events = relationship("MarketingEvent", back_populates="lead", cascade="all, delete-orphan",
                          order_by="desc(MarketingEvent.id)")


class MarketingEvent(Base):
    """Linha do tempo do lead: cadastro, cliques, aberturas, mudanças de etapa, mensagens."""

    __tablename__ = "marketing_events"
    __table_args__ = (Index("ix_marketing_events_lead_created", "lead_id", "created_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("marketing_leads.id", ondelete="CASCADE"), nullable=False)
    kind: Mapped[str] = mapped_column(String(30), nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    detail: Mapped[str | None] = mapped_column(String(300), nullable=True)
    points: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    lead = relationship("MarketingLead", back_populates="events")


class MarketingLink(Base):
    __tablename__ = "marketing_links"

    id: Mapped[int] = mapped_column(primary_key=True)
    slug: Mapped[str] = mapped_column(String(60), nullable=False, unique=True, index=True)
    destination: Mapped[str] = mapped_column(String(30), nullable=False)
    source: Mapped[str] = mapped_column(String(30), nullable=False)
    campaign: Mapped[str] = mapped_column(String(120), nullable=False, default="", server_default="")
    clicks: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class MarketingLinkClick(Base):
    __tablename__ = "marketing_link_clicks"
    __table_args__ = (Index("ix_marketing_link_clicks_created", "created_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    link_id: Mapped[int] = mapped_column(ForeignKey("marketing_links.id", ondelete="CASCADE"), nullable=False, index=True)
    lead_id: Mapped[int | None] = mapped_column(ForeignKey("marketing_leads.id", ondelete="SET NULL"), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class MarketingFlow(Base):
    """Régua automática. Os passos vêm do catálogo (app/services/marketing/flows.py), pela chave."""

    __tablename__ = "marketing_flows"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String(40), nullable=False, unique=True)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    level: Mapped[str] = mapped_column(String(12), nullable=False, default="sugere", server_default="sugere")
    # Régua própria (criada na tela ou sugerida pela IA): nome, gatilho e passos. Vazio = régua do catálogo.
    definition: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    origin: Mapped[str] = mapped_column(String(10), nullable=False, default="catalogo", server_default="catalogo")
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    # Ajustes aprovados por passo: {"<passo>": {"subject": ..., "subject_b": ...}} (subject_b = assunto em teste)
    overrides: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    approved_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class MarketingEnrollment(Base):
    """Um lead dentro de uma régua: em que passo está e quando a régua olha de novo."""

    __tablename__ = "marketing_enrollments"
    __table_args__ = (Index("ix_marketing_enrollments_due", "status", "next_run_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("marketing_leads.id", ondelete="CASCADE"), nullable=False, index=True)
    flow_id: Mapped[int] = mapped_column(ForeignKey("marketing_flows.id", ondelete="CASCADE"), nullable=False)
    step: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="ativa", server_default="ativa")
    stop_reason: Mapped[str | None] = mapped_column(String(120), nullable=True)
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Dentro de um Sim/Não (ou de um "esperar até"): caminho até o passo, ex. "2s:1/0n:0". Vazio = linha principal.
    path: Mapped[str | None] = mapped_column(String(60), nullable=True)
    # "Esperar até acontecer": prazo máximo do passo em que a pessoa está esperando
    until_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Gatilho pelo qual a pessoa entrou (réguas com mais de um): decide a saída dela
    entry_trigger: Mapped[str | None] = mapped_column(String(30), nullable=True)
    # Meta da régua: quando a pessoa chegou lá e em que ponto estava ("ja" = já tinha feito ao entrar;
    # "depois" = fez nos dias seguintes à saída)
    goal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    goal_step: Mapped[str | None] = mapped_column(String(60), nullable=True)

    lead = relationship("MarketingLead")
    flow = relationship("MarketingFlow")


class MarketingMessage(Base):
    """Mensagem preparada pela régua. Pendente até aprovação; o envio da fase 1 é simulado."""

    __tablename__ = "marketing_messages"
    __table_args__ = (Index("ix_marketing_messages_status", "status", "created_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("marketing_leads.id", ondelete="CASCADE"), nullable=False, index=True)
    flow_id: Mapped[int | None] = mapped_column(ForeignKey("marketing_flows.id", ondelete="SET NULL"), nullable=True)
    enrollment_id: Mapped[int | None] = mapped_column(ForeignKey("marketing_enrollments.id", ondelete="SET NULL"), nullable=True)
    channel: Mapped[str] = mapped_column(String(12), nullable=False)
    subject: Mapped[str] = mapped_column(String(200), nullable=False, default="", server_default="")
    body: Mapped[str] = mapped_column(Text, nullable=False)
    cta_label: Mapped[str | None] = mapped_column(String(60), nullable=True)
    cta_destination: Mapped[str | None] = mapped_column(String(30), nullable=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="pendente", server_default="pendente")
    hold_reason: Mapped[str | None] = mapped_column(String(160), nullable=True)
    token: Mapped[str] = mapped_column(String(40), nullable=False, unique=True, index=True)
    scheduled_for: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    simulated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    clicked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    decided_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    campaign_id: Mapped[int | None] = mapped_column(ForeignKey("marketing_campaigns.id", ondelete="SET NULL"), nullable=True, index=True)
    step_key: Mapped[str | None] = mapped_column(String(12), nullable=True)
    variant: Mapped[str | None] = mapped_column(String(1), nullable=True)
    provider_id: Mapped[str | None] = mapped_column(String(160), nullable=True, index=True)
    delivery_status: Mapped[str | None] = mapped_column(String(20), nullable=True)  # eventos do provedor (SES)
    replied_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    design: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    # Aviso para a equipe: quem cuida e até quando
    assignee: Mapped[str | None] = mapped_column(String(60), nullable=True)
    due_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    lead = relationship("MarketingLead")
    flow = relationship("MarketingFlow")
    campaign = relationship("MarketingCampaign")


class MarketingCampaign(Base):
    """Envio único para um grupo de pessoas. Rascunho → conferir → agendada → enviada."""

    __tablename__ = "marketing_campaigns"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    audience: Mapped[str] = mapped_column(String(30), nullable=False, default="leads_testes")
    coffee_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    state: Mapped[str | None] = mapped_column(String(2), nullable=True)
    tag: Mapped[str | None] = mapped_column(String(30), nullable=True)  # só quem tem esta etiqueta
    channel: Mapped[str] = mapped_column(String(12), nullable=False, default="email")
    intent: Mapped[str | None] = mapped_column(Text, nullable=True)
    subject: Mapped[str] = mapped_column(String(200), nullable=False, default="", server_default="")
    body: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    cta_label: Mapped[str | None] = mapped_column(String(60), nullable=True)
    cta_destination: Mapped[str | None] = mapped_column(String(30), nullable=True)
    design: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="rascunho", server_default="rascunho")
    recipients: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    scheduled_for: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class MarketingSuggestion(Base):
    """Mudança proposta pela IA no nível Piloto (ex.: trocar o assunto de um passo). Espera aprovação."""

    __tablename__ = "marketing_suggestions"

    id: Mapped[int] = mapped_column(primary_key=True)
    flow_id: Mapped[int] = mapped_column(ForeignKey("marketing_flows.id", ondelete="CASCADE"), nullable=False, index=True)
    step_key: Mapped[str] = mapped_column(String(12), nullable=False)
    field: Mapped[str] = mapped_column(String(20), nullable=False, default="subject")
    current: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    proposed: Mapped[str] = mapped_column(String(200), nullable=False)
    reason: Mapped[str] = mapped_column(String(300), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="pendente", server_default="pendente")
    decided_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    flow = relationship("MarketingFlow")


class MarketingSetting(Base):
    """Chave única: IA pausada, limite semanal e como cada canal envia (simulado ou de verdade)."""

    __tablename__ = "marketing_settings"

    id: Mapped[int] = mapped_column(primary_key=True)
    paused: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    weekly_limit: Mapped[int] = mapped_column(Integer, nullable=False, default=3, server_default=text("3"))
    windows: Mapped[list] = mapped_column(JSON, nullable=False, default=lambda: [[6, 8], [18, 21]])
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    email_mode: Mapped[str] = mapped_column(String(10), nullable=False, default="simulado", server_default="simulado")
    whatsapp_mode: Mapped[str] = mapped_column(String(10), nullable=False, default="simulado", server_default="simulado")
    whatsapp_template: Mapped[str | None] = mapped_column(String(80), nullable=True)
    reply_to: Mapped[str | None] = mapped_column(String(254), nullable=True)
    # Controles do e-mail de Marketing (email_controls): volume, aumento gradual e suspensão preventiva.
    email_daily_limit: Mapped[int] = mapped_column(Integer, nullable=False, default=300, server_default=text("300"))
    email_monthly_limit: Mapped[int] = mapped_column(Integer, nullable=False, default=5000, server_default=text("5000"))
    email_warmup_initial: Mapped[int] = mapped_column(Integer, nullable=False, default=50, server_default=text("50"))
    email_warmup_start: Mapped[date | None] = mapped_column(Date, nullable=True)
    # Teto atual do aumento gradual (sobe só com entregabilidade boa; cai se piorar) e a última avaliação.
    email_warmup_level: Mapped[int | None] = mapped_column(Integer, nullable=True)
    email_warmup_checked_on: Mapped[date | None] = mapped_column(Date, nullable=True)
    email_warmup_note: Mapped[str | None] = mapped_column(String(200), nullable=True)
    email_suspended_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)
    email_suspended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MarketingCard(Base):
    """Cartão de destaque reutilizável em campanhas e réguas de e-mail."""

    __tablename__ = "marketing_cards"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str | None] = mapped_column(String(40), nullable=True, unique=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    icon: Mapped[str] = mapped_column(String(12), nullable=False, default="", server_default="")
    eyebrow: Mapped[str] = mapped_column(String(40), nullable=False, default="", server_default="")
    title: Mapped[str] = mapped_column(String(120), nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    tone: Mapped[str] = mapped_column(String(16), nullable=False, default="brand", server_default="brand")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class MarketingBanner(Base):
    """Banner ou imagem reutilizável no topo dos e-mails de marketing."""

    __tablename__ = "marketing_banners"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str | None] = mapped_column(String(40), nullable=True, unique=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    kind: Mapped[str] = mapped_column(String(12), nullable=False, default="text", server_default="text")
    theme: Mapped[str] = mapped_column(String(16), nullable=False, default="green", server_default="green")
    eyebrow: Mapped[str] = mapped_column(String(60), nullable=False, default="", server_default="")
    title: Mapped[str] = mapped_column(String(140), nullable=False, default="", server_default="")
    icon: Mapped[str] = mapped_column(String(12), nullable=False, default="", server_default="")
    right_label: Mapped[str] = mapped_column(String(30), nullable=False, default="", server_default="")
    right_value: Mapped[str] = mapped_column(String(30), nullable=False, default="", server_default="")
    image_token: Mapped[str | None] = mapped_column(String(40), nullable=True, unique=True, index=True)
    image_mime: Mapped[str | None] = mapped_column(String(40), nullable=True)
    image_data: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class MarketingCtaPreset(Base):
    """Texto de botão (CTA) reutilizável em campanhas e réguas."""

    __tablename__ = "marketing_cta_presets"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str | None] = mapped_column(String(40), nullable=True, unique=True)
    label: Mapped[str] = mapped_column(String(60), nullable=False)
    destination: Mapped[str] = mapped_column(String(30), nullable=False, default="inicio", server_default="inicio")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class MarketingTemplate(Base):
    """Modelo de mensagem: uma campanha que deu certo, guardada para repetir (assunto, texto, botão e visual)."""

    __tablename__ = "marketing_templates"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    channel: Mapped[str] = mapped_column(String(12), nullable=False, default="email", server_default="email")
    subject: Mapped[str] = mapped_column(String(200), nullable=False, default="", server_default="")
    body: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    cta_label: Mapped[str | None] = mapped_column(String(60), nullable=True)
    cta_destination: Mapped[str | None] = mapped_column(String(30), nullable=True)
    design: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    source_campaign_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    use_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_by_email: Mapped[str | None] = mapped_column(String(254), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())
