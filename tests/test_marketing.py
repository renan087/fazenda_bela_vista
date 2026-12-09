"""Marketing do SiSFarm: leads, links rastreáveis, réguas no nível Sugere, envio simulado, rastreio e telas."""

from __future__ import annotations

from datetime import date, timedelta

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.csrf import ensure_csrf_token
from app.core.deps import get_current_user_web
from app.core.path_access import is_public_web_prefix
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, OrganizationAccessGrant, User
from app.models.marketing import (
    MarketingCampaign, MarketingEnrollment, MarketingEvent, MarketingFlow, MarketingLead, MarketingMessage, MarketingSuggestion,
)
from app.services.marketing import (
    campaigns, checks, custom, customers, flows, links, messages, pilot, runner, trial, writer,
)
from app.services.marketing import leads as lead_svc
from app.core.timezone import get_app_timezone
from app.services.marketing.common import aware, in_window, next_window, now

ADMIN = "dono@sisfarm.test"


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def sessions(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    event.listen(engine, "connect", lambda c, _: c.execute("PRAGMA foreign_keys=ON"))
    Base.metadata.create_all(engine)
    monkeypatch.setattr("app.services.marketing.customers.is_super_admin_email", lambda e: e == ADMIN)
    monkeypatch.setattr("app.web.marketing.is_super_admin_email", lambda e: e == ADMIN)
    yield sessionmaker(bind=engine, autoflush=False)
    engine.dispose()


@pytest.fixture
def db(sessions):
    with sessions() as s:
        yield s


def _lead(db, **kw):
    data = {"name": "Carlos Henrique", "email": "carlos@fazenda.test", "phone": "35998124471",
            "farm_name": "Fazenda Santa Rita", "city": "Três Pontas", "state": "MG", "coffee_type": "Arábica",
            "area_ha": "48", "source": "manual", **kw}
    return lead_svc.create(db, lead_svc.LeadData(**data))


def _customer(db, email="maria@cafe.test", trial=True):
    org = Organization(name="Sítio Boa Vista", slug=email.split("@")[0], is_active=True)
    db.add(org)
    db.flush()
    user = User(name="Maria Souza", email=email, phone="(34) 99140-2287", hashed_password="x", is_active=True,
                organization_id=org.id)
    db.add(user)
    db.flush()
    org.primary_user_id = user.id
    if trial:
        today = now().date()
        db.add(OrganizationAccessGrant(organization_id=org.id, reason="teste_gratis", justification="Teste",
                                       starts_on=today, ends_on=today + timedelta(days=14)))
    db.flush()
    return org, user


# ---------- leads ----------

def test_lead_validation_and_contact_cleanup(db):
    lead = _lead(db)
    assert lead.phone == "(35) 99812-4471" and lead.email == "carlos@fazenda.test" and float(lead.area_ha) == 48
    assert lead.events[0].title == "Entrou como lead" and lead.score > 0
    with pytest.raises(ValueError, match="Já existe"):
        _lead(db, name="Outro")
    with pytest.raises(ValueError, match="e-mail ou o telefone"):
        lead_svc.create(db, lead_svc.LeadData(name="Sem contato"))
    with pytest.raises(ValueError, match="telefone"):
        _lead(db, email="x@y.test", phone="123")


def test_stage_change_and_score(db):
    lead = _lead(db)
    base = lead.score
    lead_svc.record(db, lead, "clique", "Clicou no e-mail")
    assert lead.score == base + lead_svc.POINTS["clique"] and lead.last_signal == "Clicou no e-mail"
    assert lead_svc.set_stage(db, lead, "teste") and not lead_svc.set_stage(db, lead, "teste")
    assert lead.score >= base + lead_svc.POINTS["clique"] + lead_svc.STAGE_BASE["teste"]


# ---------- links ----------

def test_link_slug_click_and_signup_attribution(db):
    link = links.create(db, destination="teste", source="feira", campaign="Feira do Café de Franca")
    assert link.slug == "feira-feira-do-cafe-de-franca"
    again = links.create(db, destination="teste", source="feira", campaign="Feira do Café de Franca")
    assert again.slug != link.slug and again.slug.startswith(link.slug)
    assert links.target_url(link).startswith("/cadastro?utm_source=feira")
    with pytest.raises(ValueError):
        links.create(db, destination="nada", source="feira")
    links.register_click(db, link)
    assert link.clicks == 1
    org, user = _customer(db)
    lead = customers.on_signup(db, user, link_slug=link.slug)
    assert lead.stage == "teste" and lead.source == "feira" and lead.source_link_id == link.id
    assert lead.organization_id == org.id
    assert any(e.kind == "teste" and "/l/feira" in (e.detail or "") for e in lead.events)
    assert "<svg" in links.qr_svg("https://app.sisfarm.com.br/l/x")


# ---------- clientes ----------

def test_sync_creates_leads_with_the_right_stage(db):
    org, user = _customer(db)
    _customer(db, email=ADMIN)  # o próprio super administrador fica de fora
    assert customers.sync(db) == {"novos": 1, "mudaram": 0}
    lead = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == org.id))
    assert lead.stage == "teste" and lead.source == "cadastro"
    db.query(OrganizationAccessGrant).delete()
    assert customers.sync(db)["mudaram"] == 1 and lead.stage == "lead"


# ---------- réguas ----------

def test_flows_start_off_and_only_suggest(db):
    org, user = _customer(db)
    customers.sync(db)
    assert flows.run(db)["inscritos"] == 0  # tudo desligado
    flows.set_active(db, "teste_gratis", True, by_email=ADMIN)
    summary = flows.run(db)
    assert summary["inscritos"] == 1 and summary["mensagens"] == 1
    message = db.scalar(select(MarketingMessage))
    assert message.status == "pendente" and message.channel == "email" and "Maria" in message.subject
    assert "{" not in message.body
    # a régua espera a decisão antes de seguir
    assert flows.run(db)["mensagens"] == 0
    messages.approve(db, message, by_email=ADMIN, subject="Bem-vinda, Maria")
    assert message.status == "agendada" and message.subject == "Bem-vinda, Maria"
    assert in_window(message.scheduled_for)
    enrollment = db.scalar(select(MarketingEnrollment))
    assert enrollment.next_run_at is not None
    flows.run(db)
    assert enrollment.step == 2 and enrollment.next_run_at > now()  # esperando 2 dias


def test_send_is_simulated_tracked_and_limited(db):
    lead = _lead(db, coffee_type=None)
    flows.set_active(db, "boas_vindas", True, by_email=ADMIN)
    flows.run(db)
    message = db.scalar(select(MarketingMessage))
    messages.approve(db, message, by_email=ADMIN)
    message.scheduled_for = now() - timedelta(minutes=1)
    assert messages.send_due(db)["enviadas"] == 1
    assert message.status == "enviada" and message.simulated and message.sent_at
    html = messages.email_html(message, "https://app.sisfarm.test")
    assert f"/m/c/{message.token}" in html and f"/m/a/{message.token}.gif" in html and f"/m/sair/{message.token}" in html
    messages.mark_open(db, message)
    target = messages.mark_click(db, message)
    assert message.opened_at and message.clicked_at and target.startswith("/cadastro?utm_source=email")
    kinds = {e.kind for e in db.scalars(select(MarketingEvent).where(MarketingEvent.lead_id == lead.id))}
    assert {"abertura", "clique", "mensagem"} <= kinds
    # limite semanal
    for _ in range(3):
        db.add(MarketingMessage(lead_id=lead.id, channel="email", subject="x", body="y" * 20, status="agendada",
                                token=f"t{_}", scheduled_for=now() - timedelta(minutes=1)))
    db.flush()
    assert messages.send_due(db) == {"enviadas": 2, "seguradas": 1}
    held = db.scalar(select(MarketingMessage).where(MarketingMessage.status == "segurada"))
    assert "3 mensagens" in held.hold_reason and aware(held.scheduled_for) > now()


def test_unsubscribe_and_pause_cancel_pending(db):
    lead = _lead(db)
    flows.set_active(db, "boas_vindas", True, by_email=ADMIN)
    flows.run(db)
    message = db.scalar(select(MarketingMessage))
    messages.unsubscribe(db, lead)
    assert message.status == "cancelada" and lead.unsubscribed_at
    flows.run(db)
    assert db.scalar(select(MarketingEnrollment)).status == "encerrada"
    other = _lead(db, name="Ana", email="ana@x.test")
    flows.run(db)  # ainda é lead novo: entra
    lead_svc.set_paused(db, other, True)
    assert all(m.status == "cancelada" for m in db.scalars(select(MarketingMessage).where(MarketingMessage.lead_id == other.id)))


def test_paused_ai_only_syncs(db):
    _customer(db)
    flows.set_active(db, "teste_gratis", True, by_email=ADMIN)
    runner.settings(db).paused = True
    summary = runner.tick(db)
    assert "reguas" not in summary and db.scalar(select(MarketingMessage)) is None


def test_send_windows():
    from datetime import datetime

    from app.core.timezone import get_app_timezone

    tz = get_app_timezone()
    assert in_window(datetime(2026, 12, 7, 7, 30, tzinfo=tz))
    assert not in_window(datetime(2026, 12, 7, 12, 0, tzinfo=tz))
    assert next_window(datetime(2026, 12, 7, 12, 0, tzinfo=tz)).hour == 18
    late = next_window(datetime(2026, 12, 7, 22, 0, tzinfo=tz))
    assert late.hour == 6 and late.date() == date(2026, 12, 8)


def test_catalog_texts_pass_the_checks():
    for flow in flows.FLOWS:
        for key, msg in flows.iter_messages(flow):
            if msg.channel != "equipe":
                assert checks.problems(msg.subject, msg.body, msg.channel, template=True) == [], (flow.key, key)
    assert checks.problems("Oi", "Assine com 30% de desconto hoje mesmo, só R$ 99", "email")
    assert checks.problems("{nome}, oi", "Texto com um campo {sobra} que não existe aqui", "email", template=True)


# ---------- fase 2: níveis, calendário, campanhas e envio real ----------

def test_automatic_level_sends_without_waiting(db):
    _lead(db)
    flows.set_active(db, "boas_vindas", True, by_email=ADMIN)
    flows.set_level(db, "boas_vindas", "auto", by_email=ADMIN)
    flows.run(db)
    message = db.scalar(select(MarketingMessage))
    assert message.status == "agendada" and message.decided_by_email == "IA · Automática" and message.step_key == "0"
    enrollment = db.scalar(select(MarketingEnrollment))
    assert enrollment.next_run_at is not None  # não espera aprovação
    with pytest.raises(ValueError):
        flows.set_level(db, "boas_vindas", "turbo", by_email=ADMIN)


def test_automatic_level_holds_text_that_breaks_the_rules(db):
    _lead(db)
    row = flows.set_active(db, "boas_vindas", True, by_email=ADMIN)
    flows.set_level(db, "boas_vindas", "auto", by_email=ADMIN)
    flows.set_override(row, "0", body="Oi, {nome}! Assine hoje com 50% de desconto no plano anual.")
    flows.run(db)
    message = db.scalar(select(MarketingMessage))
    assert message.status == "pendente" and "A IA segurou" in message.hold_reason


def test_pilot_tests_subjects_and_proposes_the_winner(db, monkeypatch):
    monkeypatch.setattr(writer, "available", lambda: True)
    monkeypatch.setattr(writer, "subject_variant", lambda subject, body: "{nome}, veja o SiSFarm na sua fazenda")
    row = flows.set_active(db, "boas_vindas", True, by_email=ADMIN)
    flows.set_level(db, "boas_vindas", "piloto", by_email=ADMIN)
    assert pilot.tick(db)["novos_testes"] == 2 and flows.subject_b(row, "0")
    for i in range(40):
        lead = _lead(db, name=f"Pessoa {i}", email=f"p{i}@x.test", phone=None)
        flows.run(db)
    sent = db.scalars(select(MarketingMessage)).all()
    assert {m.variant for m in sent} == {"A", "B"}
    for m in sent:
        m.status, m.sent_at = "enviada", now()
        m.opened_at = now() if m.variant == "B" or m.id % 4 == 0 else None
    db.flush()
    assert pilot.tick(db)["sugestoes"] == 1
    suggestion = db.scalar(select(MarketingSuggestion))
    assert "abriu" in suggestion.reason
    pilot.decide(db, suggestion, True, by_email=ADMIN)
    assert flows.step_text(row, "0", flows.BY_KEY["boas_vindas"].steps[0])[0] == suggestion.proposed
    assert not flows.subject_b(row, "0")
    with pytest.raises(ValueError):
        pilot.decide(db, suggestion, False, by_email=ADMIN)


def test_coffee_calendar_windows(db):
    from datetime import datetime

    from app.core.timezone import get_app_timezone

    tz = get_app_timezone()
    conilon = _lead(db, coffee_type="Conilon")
    arabica = _lead(db, name="Ana", email="ana@x.test", coffee_type="Arábica especial")
    flow, harvest = flows.BY_KEY["colheita_conilon"], flows.BY_KEY["florada"]
    assert flows.in_season(flow, conilon, datetime(2027, 4, 3, 9, tzinfo=tz))
    assert not flows.in_season(flow, conilon, datetime(2027, 4, 20, 9, tzinfo=tz))
    assert not flows.in_season(flow, arabica, datetime(2027, 4, 3, 9, tzinfo=tz))
    assert flows.in_season(harvest, arabica, datetime(2027, 10, 5, 9, tzinfo=tz))
    assert flows.in_season(flows.BY_KEY["fechamento_safra"], conilon, datetime(2027, 9, 20, 9, tzinfo=tz))
    assert flows.season_label(flow) == "01/04 a 15/04"


def test_campaign_from_draft_to_sent(db):
    hot = _lead(db, coffee_type="Conilon", state="ES")
    _lead(db, name="Sem email", email=None, phone="27999990000", coffee_type="Conilon", state="ES")
    gone = _lead(db, name="Saiu", email="saiu@x.test", coffee_type="Conilon", state="ES")
    messages.unsubscribe(db, gone)
    _lead(db, name="Outro estado", email="mg@x.test", coffee_type="Conilon", state="MG")
    data = {"name": "Colheita do Conilon", "audience": "leads_testes", "coffee_type": "Conilon", "state": "ES",
            "channel": "email", "subject": "{nome}, sua colheita com nota",
            "body": "Oi, {nome}! A colheita em {cidade} está chegando. Registre a produção por talhão no SiSFarm.",
            "cta_label": "Ver como funciona", "cta_destination": "inicio"}
    campaign = campaigns.save(db, data, by_email=ADMIN)
    group = campaigns.recipients(db, "leads_testes", "Conilon", "ES", "email")
    assert [l.id for l in group.eligible] == [hot.id] and group.unsubscribed == 1 and group.no_contact == 1
    # Só quem tem a etiqueta escolhida
    assert campaigns.recipients(db, "leads_testes", "Conilon", "ES", "email", tag="Quer NF-e").eligible == []
    lead_svc.add_tag(db, hot, "Quer NF-e")
    assert campaigns.recipients(db, "leads_testes", "Conilon", "ES", "email", tag="quer nf-e").eligible == [hot]
    tagged = campaigns.save(db, {**data, "name": "Só NF-e", "tag": " Quer NF-e "}, by_email=ADMIN)
    assert tagged.tag == "Quer NF-e" and campaigns.audience_label(tagged).endswith("etiqueta “Quer NF-e”")
    assert campaigns.duplicate(db, tagged, by_email=ADMIN).tag == "Quer NF-e"
    with pytest.raises(ValueError):
        campaigns.save(db, {**data, "name": "x"}, by_email=ADMIN)
    assert campaigns.schedule(db, campaign, by_email=ADMIN) == 1
    message = db.scalar(select(MarketingMessage).where(MarketingMessage.campaign_id == campaign.id))
    assert message.subject == "Carlos, sua colheita com nota" and "Três Pontas" in message.body
    message.scheduled_for = now() - timedelta(minutes=1)
    assert messages.send_due(db)["enviadas"] == 1
    assert messages.mark_click(db, message).endswith(f"utm_medium=campanha&utm_campaign=campanha-{campaign.id}")
    campaigns.refresh_status(db)
    assert campaign.status == "enviada"
    row = campaigns.results(db)[0]
    assert row["sent"] == 1 and row["clicks"] == "100%"
    with pytest.raises(ValueError):
        campaigns.cancel(db, campaign)


def test_campaign_blocks_prices_and_can_be_cancelled(db):
    _lead(db)
    data = {"name": "Teste", "audience": "leads", "channel": "email", "subject": "Promoção",
            "body": "Oi, {nome}! Só hoje: desconto de 40% para assinar o SiSFarm."}
    bad = campaigns.save(db, data, by_email=ADMIN)
    with pytest.raises(ValueError, match="preço"):
        campaigns.schedule(db, bad, by_email=ADMIN)
    good = campaigns.save(db, {**data, "subject": "{nome}, conheça o SiSFarm",
                                "body": "Oi, {nome}! O SiSFarm junta talhões, estoque e custos num lugar só."},
                          by_email=ADMIN, campaign=bad)
    campaigns.schedule(db, good, by_email=ADMIN)
    assert campaigns.cancel(db, good) == 1 and good.status == "cancelada"


def _ready_lead(db, channel="email"):
    lead = _lead(db)
    message = MarketingMessage(lead_id=lead.id, channel=channel, subject="Oi" if channel == "email" else "",
                               body="Oi, Carlos! Texto de teste do SiSFarm.", cta_label="Ver", cta_destination="inicio",
                               status="agendada", token="tok-real", scheduled_for=now() - timedelta(minutes=1))
    db.add(message)
    db.flush()
    return lead, message


def test_real_email_goes_through_smtp(db, monkeypatch):
    from app.core.config import get_settings

    sent = []
    monkeypatch.setattr(get_settings(), "smtp_host", "smtp.test")
    monkeypatch.setattr(get_settings(), "smtp_from_email", "contato@sisfarm.test")
    monkeypatch.setattr("app.services.email_service._send_email",
                        lambda to, subject, body, ctx, html_body=None, reply_to=None, **kw: sent.append((to, body, html_body, reply_to, kw)))
    lead, message = _ready_lead(db)
    config = runner.settings(db)
    config.email_mode, config.reply_to = "real", "resp@sisfarm.test"
    assert messages.send_due(db, config, "https://app.sisfarm.test")["enviadas"] == 1
    assert message.simulated is False and sent[0][0] == lead.email and sent[0][3] == "resp@sisfarm.test"
    assert "/m/sair/tok-real" in sent[0][1] and "/m/a/tok-real.gif" in sent[0][2]


def test_real_send_failure_is_kept_for_retry(db, monkeypatch):
    from app.core.config import get_settings

    def boom(*a, **k):
        raise RuntimeError("smtp fora")

    monkeypatch.setattr(get_settings(), "smtp_host", "smtp.test")
    monkeypatch.setattr(get_settings(), "smtp_from_email", "contato@sisfarm.test")
    monkeypatch.setattr("app.services.email_service._send_email", boom)
    _, message = _ready_lead(db)
    runner.settings(db).email_mode = "real"
    assert messages.send_due(db, runner.settings(db))["falharam"] == 1
    assert message.status == "falhou" and "variáveis de e-mail" in message.hold_reason
    messages.approve(db, message, by_email=ADMIN)
    assert message.status == "agendada"


def test_real_whatsapp_read_and_reply(db, monkeypatch):
    from app.services import whatsapp

    calls = []

    class FakeClient:
        def send_template(self, to, name, *, language, body_params):
            calls.append((to, name, body_params))
            return {"messages": [{"id": "wamid.X"}]}

    monkeypatch.setattr(whatsapp, "is_configured", lambda: True)
    monkeypatch.setattr(whatsapp, "WhatsAppClient", FakeClient)
    lead = _lead(db)
    row = flows.set_active(db, "risco", True, by_email=ADMIN)
    db.add(MarketingEnrollment(lead_id=lead.id, flow_id=row.id, step=1, status="ativa", next_run_at=now() + timedelta(days=3)))
    message = MarketingMessage(lead_id=lead.id, channel="whatsapp", body="Oi, Carlos!\nSentimos sua falta no SiSFarm.",
                               cta_label="Abrir", cta_destination="entrar", status="agendada", token="tok-zap",
                               scheduled_for=now() - timedelta(minutes=1))
    db.add(message)
    db.flush()
    config = runner.settings(db)
    config.whatsapp_mode, config.whatsapp_template = "real", "sisfarm_marketing"
    messages.send_due(db, config, "https://app.sisfarm.test")
    to, name, params = calls[0]
    assert to == "5535998124471" and name == "sisfarm_marketing" and params[0] == "Carlos"
    assert params[1].startswith("Sentimos sua falta") and "/m/c/tok-zap" in params[1] and "\n" not in params[1]
    assert message.provider_id == "wamid.X" and not message.simulated
    messages.record_whatsapp_statuses(db, [whatsapp.StatusUpdate("wamid.X", "read", "5535998124471", 0)])
    assert message.opened_at
    assert messages.on_whatsapp_reply(db, "553598124471") == lead  # sem o 9º dígito também acha
    assert db.scalar(select(MarketingEnrollment)).stop_reason == "Respondeu no WhatsApp"
    task = db.scalar(select(MarketingMessage).where(MarketingMessage.channel == "equipe"))
    assert task.status == "pendente" and "Responder Carlos" in task.subject


# ---------- réguas próprias ----------

CUSTOM = {
    "name": "Teste com talhão: conhecer a nota", "description": "Mostra a NF-e para quem já usa os talhões.",
    "trigger": "teste",
    "steps": [
        {"type": "email", "subject": "{nome}, sua venda com nota pelo SiSFarm",
         "body": "Oi, {nome}! Com os talhões da {fazenda} no SiSFarm, dá para emitir a nota da venda do café.",
         "cta_label": "Ver como funciona", "cta_destination": "inicio"},
        {"type": "esperar", "days": 4},
        {"type": "se", "cond": "clicou", "yes": None,
         "no": {"type": "whatsapp", "body": "Oi, {nome}! Quer ver como emitir a nota da venda no SiSFarm? Te mostro."}},
        {"type": "esperar", "days": 2},
    ],
}


def test_custom_flow_runs_like_the_catalog(db):
    org, user = _customer(db)
    customers.sync(db)
    row = custom.create(db, CUSTOM, by_email=ADMIN)
    assert row.key.startswith("p_") and not row.active and row.level == "sugere" and row.origin == "manual"
    assert len(row.definition["steps"]) == 3  # a espera do fim sai
    flow = flows.flow_for(row)
    assert flow.trigger_label == "Começou o teste grátis" and isinstance(flow.steps[2], flows.If)
    assert flow.name in flows.names(db) .values() and any(r is row for _, r in flows.all_flows(db))
    assert flows.run(db)["inscritos"] == 0  # desligada
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    message = db.scalar(select(MarketingMessage).where(MarketingMessage.flow_id == row.id))
    assert message.status == "pendente" and message.subject == "Maria, sua venda com nota pelo SiSFarm"
    with pytest.raises(ValueError, match="Desligue"):
        custom.update(db, row, CUSTOM)
    flows.set_active(db, row.key, False, by_email=ADMIN)
    custom.update(db, row, {**CUSTOM, "name": "Outro nome"})
    assert flows.flow_for(row).name == "Outro nome"
    custom.delete(db, row)
    assert db.get(type(row), row.id) is None


def test_custom_flow_settings_exits_and_reentry(db):
    org, user = _customer(db)
    customers.sync(db)
    old = custom.create(db, CUSTOM, by_email=ADMIN)  # régua antiga, sem settings: continua igual
    assert "settings" not in old.definition and flows.flow_for(old).exits == () and old.definition["edited_at"]
    data = {**CUSTOM, "settings": {"exits": ["clicou", "teste", "assinou", "x"], "reentry": True, "reentry_days": 30}}
    row = custom.create(db, data, by_email=ADMIN)
    # "teste" e "assinou" já são a saída do gatilho "teste": somem
    assert row.definition["settings"] == {"exits": ["clicou"], "reentry": True, "reentry_days": 30}
    assert flows.flow_for(row).reentry_days == 30
    with pytest.raises(ValueError, match="365"):
        custom.create(db, {**CUSTOM, "settings": {"reentry": True, "reentry_days": 400}}, by_email=ADMIN)
    with pytest.raises(ValueError, match="quantos dias"):
        custom.create(db, {**CUSTOM, "settings": {"reentry": True, "reentry_days": "x"}}, by_email=ADMIN)
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    enrollment = db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))
    assert enrollment.status == "ativa"
    info = flows.activity(db, row)
    assert info["totals"]["entraram"] == 1 and info["totals"]["agora"] == 1 and info["here"] == {"0": 1}
    assert info["people"]["0"][0]["name"] == "Maria Souza" and info["totals"]["aguardam"] == 1
    # Reentrada: passou o prazo, pode entrar de novo; antes disso, não
    enrollment.status, enrollment.finished_at = "encerrada", now() - timedelta(days=10)
    assert flows._blocks(flows.flow_for(row), enrollment)
    enrollment.finished_at = now() - timedelta(days=31)
    assert not flows._blocks(flows.flow_for(row), enrollment)
    assert flows._blocks(flows.flow_for(old), enrollment)  # sem reentrada: uma vez só
    assert flows._blocks(None, enrollment)


def test_custom_flow_nested_branches_and_wait_until(db):
    org, user = _customer(db)
    customers.sync(db)
    mail = lambda subject: {"type": "email", "subject": subject, "body": "Oi, {nome}! Tudo certo por aí na {fazenda}?"}
    data = {**CUSTOM, "steps": [
        mail("{nome}, comece pelo talhão"),
        {"type": "ate", "cond": "talhao", "days": 3,
         "yes": [mail("{nome}, talhão cadastrado")],
         "no": [{"type": "whatsapp", "body": "Oi, {nome}! Quer ajuda para cadastrar o talhão?"},
                {"type": "esperar", "days": 2},
                {"type": "se", "cond": "clicou", "yes": [],
                 "no": [{"type": "equipe", "subject": "Ligar para ajudar com o talhão", "body": ""}]}]},
        mail("{nome}, e a colheita?"),
    ]}
    row = custom.create(db, data, by_email=ADMIN)
    step = row.definition["steps"][1]
    assert step["type"] == "ate" and len(step["no"]) == 3 and step["no"][2]["yes"] == []
    flow = flows.flow_for(row)
    assert [k for k, _ in flows.iter_messages(flow)] == ["0", "1s", "1n", "1n2n", "2"]
    row.level = "auto"
    flows.set_active(db, row.key, True, by_email=ADMIN)

    def tick():
        for e in db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.status == "ativa")):
            e.next_run_at = now() - timedelta(minutes=1)
        db.flush()
        flows.run(db)
        return db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))

    e = tick()  # entra e manda o 1º e-mail
    e = tick()  # chega no "esperar até": ainda sem talhão, fica esperando
    assert e.until_at is not None and flows.position_key(flow, e) == "1" and e.status == "ativa"
    assert flows.activity(db, row)["here"] == {"1": 1}
    e = tick()  # olha de novo antes do prazo: continua esperando
    assert e.until_at is not None
    e.until_at = now() - timedelta(minutes=1)
    e = tick()  # passou o prazo: caminho "Não" -> WhatsApp
    assert e.until_at is None and e.path == "1n:1" and flows.position_key(flow, e) == "1n"
    e = tick()  # esperar 2 dias dentro do ramo
    e = tick()  # pergunta dentro do ramo: não clicou -> avisa a equipe (fica pendente)
    team = db.scalar(select(MarketingMessage).where(MarketingMessage.step_key == "1n2n"))
    assert team is not None and team.channel == "equipe" and e.next_run_at is None
    team.status = "enviada"
    e = tick()  # termina o ramo e volta para a linha principal
    e = tick()
    keys = [m.step_key for m in db.scalars(select(MarketingMessage).where(MarketingMessage.flow_id == row.id)
                                           .order_by(MarketingMessage.id))]
    assert keys == ["0", "1n", "1n2n", "2"] and e.status == "encerrada" and e.path is None
    # O teste com 1 pessoa entra no mesmo caminho
    lead = e.lead
    got = trial.run(db, row, lead)
    assert [s["key"] for s in got["steps"]] == ["0", "1", "1n", "1n1", "1n2", "1n2n", "2"]
    # Formato antigo (uma mensagem só no Sim) continua valendo
    old = custom.build("x", {**CUSTOM, "steps": [{"type": "se", "cond": "clicou", "yes": CUSTOM["steps"][0], "no": None}]})
    assert [k for k, _ in flows.iter_messages(old)] == ["0s"]
    with pytest.raises(ValueError, match="o que esperar"):
        custom.create(db, {**CUSTOM, "steps": [CUSTOM["steps"][0], {"type": "ate", "cond": "x", "days": 3}]}, by_email=ADMIN)
    deep = {"type": "se", "cond": "clicou", "yes": [CUSTOM["steps"][0]], "no": []}
    for _ in range(3):
        deep = {"type": "se", "cond": "clicou", "yes": [deep], "no": []}
    with pytest.raises(ValueError, match="uma dentro da outra"):
        custom.create(db, {**CUSTOM, "steps": [deep]}, by_email=ADMIN)


def test_custom_flow_step_off_and_own_window(db):
    from datetime import datetime

    from app.services.marketing.common import next_step_window

    org, user = _customer(db)
    customers.sync(db)
    first = {**CUSTOM["steps"][0], "off": True}
    lunch = {"type": "whatsapp", "body": "Oi, {nome}! Passando para ver se ficou alguma dúvida no SiSFarm.",
             "window": {"from": "12:00", "to": "13:30", "days": [0, 1, 2, 3, 4, 5]}}
    row = custom.create(db, {**CUSTOM, "steps": [first, lunch]}, by_email=ADMIN)
    steps = row.definition["steps"]
    assert steps[0]["off"] is True and "off" not in steps[1]
    assert steps[1]["window"] == {"from": "12:00", "to": "13:30", "days": [0, 1, 2, 3, 4, 5]}
    flow = flows.flow_for(row)
    assert flow.steps[0].off and flow.steps[1].window == ("12:00", "13:30", (0, 1, 2, 3, 4, 5))
    row.level = "auto"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    sent = db.scalars(select(MarketingMessage).where(MarketingMessage.flow_id == row.id)).all()
    assert [m.step_key for m in sent] == ["1"]  # o e-mail desligado foi pulado
    when = sent[0].scheduled_for  # o SQLite guarda a hora local, sem fuso
    assert when.weekday() != 6 and (12, 0) <= (when.hour, when.minute) < (13, 30)
    sunday = next_step_window(datetime(2026, 12, 12, 14, 0, tzinfo=get_app_timezone()), flow.steps[1].window)
    assert (sunday.weekday(), sunday.hour, sunday.minute) == (0, 12, 0)  # sábado depois do horário: só na segunda
    got = trial.run(db, row, sent[0].lead)
    assert got["steps"][0]["skip"] and "desligado" in got["steps"][0]["note"] and "12:00 às 13:30" in got["steps"][1]["note"]
    bad = {**lunch, "window": {"from": "14:00", "to": "13:00", "days": [1]}}
    with pytest.raises(ValueError, match="depois do começo"):
        custom.create(db, {**CUSTOM, "steps": [bad]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="pelo menos um dia"):
        custom.create(db, {**CUSTOM, "steps": [{**lunch, "window": {"from": "12:00", "to": "13:00", "days": []}}]}, by_email=ADMIN)


def test_custom_flow_split_groups_and_winner(db):
    mail = CUSTOM["steps"][0]
    zap = {"type": "whatsapp", "body": "Oi, {nome}! Posso te mostrar o SiSFarm em 3 minutos?"}
    split = {"type": "dividir", "groups": [{"label": "E-mail", "pct": 50}, {"label": "WhatsApp", "pct": 50}],
             "a": [mail], "b": [zap], "days": 14, "by": "clicaram"}
    data = {**CUSTOM, "trigger": "lead_novo", "steps": [split]}
    row = custom.create(db, data, by_email=ADMIN)
    flow = flows.flow_for(row)
    assert isinstance(flow.steps[0], flows.Split) and [k for k, _ in flows.iter_messages(flow)] == ["0a", "0b"]
    row.level = "auto"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    people = [_lead(db, name=f"Pessoa {i}", email=f"p{i}@x.test", phone=f"3599812{i:04d}") for i in range(40)]
    flows.run(db)
    keys = [m.step_key for m in db.scalars(select(MarketingMessage).where(MarketingMessage.flow_id == row.id))]
    assert len(keys) == 40 and 8 <= keys.count("0a") <= 32 and keys.count("0a") + keys.count("0b") == 40
    assert flows.pick_group(flow.steps[0], "x") == flows.pick_group(flow.steps[0], "x")  # sorteio estável
    got = trial.run(db, row, people[0])
    assert got["steps"][0]["kind"] == "dividir" and got["steps"][0]["answer"] in ("a", "b")
    for m in db.scalars(select(MarketingMessage).where(MarketingMessage.flow_id == row.id)):
        m.status, m.created_at = "enviada", now()
        if m.step_key == "0b":
            m.clicked_at = now()
    row.approved_at = now() - timedelta(days=15)
    row.definition = {**row.definition, "edited_at": (now() - timedelta(days=16)).isoformat()}
    db.flush()
    info = flows.split_stats(db, row, flow)["0"]
    assert info["leader"] == "b" and info["left"] == 0 and info["groups"][1]["rate"] == 100
    pilot.MIN_SPLIT = 1
    try:
        assert pilot._split_winners(db) == 1 and pilot._split_winners(db) == 0
    finally:
        pilot.MIN_SPLIT = 20
    sug = db.scalar(select(MarketingSuggestion).where(MarketingSuggestion.field == "grupo"))
    assert sug.proposed == "B" and "Grupo B" in sug.reason
    pilot.decide(db, sug, True, by_email=ADMIN)
    assert row.definition["steps"][0]["chosen"] == "b"
    assert flows.pick_group(flows.flow_for(row).steps[0], "qualquer") == "b"
    with pytest.raises(ValueError, match="100%"):
        custom.create(db, {**data, "steps": [{**split, "groups": [{"pct": 50}, {"pct": 40}]}]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="pelo menos um grupo"):
        custom.create(db, {**data, "steps": [{**split, "a": [], "b": []}]}, by_email=ADMIN)


def test_custom_flow_several_triggers(db):
    data = {**CUSTOM, "trigger": "lead_novo", "also": ["cancelou_90", "lead_novo", "nada"]}
    row = custom.create(db, data, by_email=ADMIN)
    assert row.definition["also"] == ["cancelou_90"]
    flow = flows.flow_for(row)
    assert flow.triggers == ("lead_novo", "cancelou_90") and " ou " in flow.trigger_label
    assert flow.stops[1] == flows.TRIGGERS["cancelou_90"] and flow.stops[0][1] == flows.TRIGGERS["lead_novo"][1]
    lead = _lead(db)
    old = _lead(db, name="Ana Souza", email="ana@x.test", phone="35998120000")
    old.stage = "cancelou"
    old.stage_changed_at = now() - timedelta(days=95)
    db.flush()
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    got = {e.lead_id: e for e in db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))}
    assert got[lead.id].entry_trigger == "lead_novo" and got[old.id].entry_trigger == "cancelou_90"
    old.stage = "assinante"  # cada gatilho traz a sua saída
    got[old.id].next_run_at = now()
    db.flush()
    flows.run(db)
    assert got[old.id].status != "ativa" and got[old.id].stop_reason == flows.TRIGGERS["cancelou_90"][1]
    assert got[lead.id].status == "ativa"
    with pytest.raises(ValueError, match="calendário"):
        custom.create(db, {**data, "also": ["calendario"]}, by_email=ADMIN)


def test_custom_flow_sisfarm_use_stage_and_tags(db):
    from app.models import Farm, Plot

    # Rótulos das escolhas novas
    assert flows.trigger_info("usou:colheita")[0] == "Lançou uma colheita pela primeira vez"
    assert flows.trigger_info("nao_usou:nfe:7")[0] == "7 dias de conta sem começar uma nota fiscal"
    assert flows.trigger_info("etapa:assinante")[1] == "Saiu da etapa Assinante"
    assert flows.trigger_info("usou:nada") is None and flows.trigger_info("nao_usou:nfe:90") is None
    assert flows.condition_label("etiqueta:Quer NF-e") == "Tem a etiqueta “Quer NF-e”?"
    assert flows.until_label("usou:talhao") == "Cadastrar um talhão"

    # Quem já usava antes de a régua olhar não dispara "fez pela primeira vez"
    org, _user = _customer(db, email="antiga@cafe.test")
    farm = Farm(name="Sítio", location="MG", total_area=5, organization_id=org.id)
    db.add(farm)
    db.flush()
    db.add(Plot(name="Setor 1", farm_id=farm.id, area_hectares=1, plant_count=100))
    customers.sync(db)
    old = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == org.id))
    flows.scan_uses(db, customers.Facts(db))
    assert flows.first_use(db, old, "talhao") is None
    org2, _ = _customer(db, email="nova@cafe.test")
    customers.sync(db)
    new = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == org2.id))
    farm2 = Farm(name="Sítio Novo", location="MG", total_area=5, organization_id=org2.id)
    db.add(farm2)
    db.flush()
    db.add(Plot(name="Setor 1", farm_id=farm2.id, area_hectares=1, plant_count=100))
    db.flush()
    assert flows.scan_uses(db, customers.Facts(db)) == 1  # só a primeira vez da conta nova
    assert flows.first_use(db, new, "talhao") is not None
    assert new.last_signal == "Cadastrou um talhão pela primeira vez"

    data = {**CUSTOM, "trigger": "usou:talhao", "also": ["etapa:assinante"], "steps": [
        {"type": "etiqueta", "tag": "  Já tem  talhão: sim "},
        {"type": "se", "cond": "etiqueta:já tem talhão sim", "yes": [CUSTOM["steps"][0]], "no": []},
        {"type": "ate", "cond": "usou:colheita", "days": 3, "yes": [{"type": "etiqueta", "tag": "Já tem talhão sim",
                                                                    "remove": True}], "no": []},
        {"type": "etapa", "stage": "cancelou"},
    ]}
    row = custom.create(db, data, by_email=ADMIN)
    assert row.definition["steps"][0]["tag"] == "Já tem talhão sim"
    flow = flows.flow_for(row)
    assert flow.trigger_label == "Cadastrou um talhão pela primeira vez ou Passou para a etapa Assinante"
    assert isinstance(flow.steps[0], flows.Act) and flow.steps[3].label == "Mudar a etapa para Cancelou"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    got = {e.lead_id: e for e in db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))}
    assert set(got) == {new.id} and got[new.id].entry_trigger == "usou:talhao"
    assert lead_svc.tags_of(new) == ["Já tem talhão sim"]
    assert db.scalar(select(MarketingMessage).where(MarketingMessage.flow_id == row.id)) is not None  # Sim da etiqueta

    # Ação de etiqueta e etapa só na régua; quem tem conta não muda de etapa
    no_account = _lead(db, email="sem@conta.test", phone="35998120001")
    flows._do(db, no_account, flows.Act("etapa", "cancelou"), flow)
    flows._do(db, new, flows.Act("etapa", "cancelou"), flow)
    assert no_account.stage == "cancelou" and new.stage == "teste"

    # "N dias sem fazer": conta antiga sem colheita entra; sai quando lança
    org.created_at = now() - timedelta(days=10)
    db.flush()
    facts = customers.Facts(db)
    other = flows.Flow("x", "X", "", "nao_usou:colheita:7", "", "", ())
    assert flows._matches_one("nao_usou:colheita:7", other, old, facts)
    assert not flows._matches_one("nao_usou:colheita:30", other, old, facts)
    assert flows._should_stop(other, old, facts, db, trigger="nao_usou:colheita:7") is None

    with pytest.raises(ValueError, match="etiqueta"):
        custom.create(db, {**CUSTOM, "steps": [{"type": "etiqueta", "tag": "x"}]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="condição"):
        custom.create(db, {**CUSTOM, "steps": [{"type": "se", "cond": "etiqueta:", "yes": [CUSTOM["steps"][0]]}]},
                      by_email=ADMIN)
    only_tag = custom.create(db, {**CUSTOM, "name": "Só etiqueta", "steps": [{"type": "etiqueta", "tag": "Curioso"}]},
                             by_email=ADMIN)
    assert only_tag.definition["steps"] == [{"type": "etiqueta", "tag": "Curioso", "remove": False}]


def test_custom_flow_dates_trial_extension_handoff_and_team_task(db):
    from app.models import AuditLog

    assert flows.trigger_info("data:fim_teste:2")[0] == "Faltam 2 dias para o teste grátis acabar"
    assert flows.trigger_info("data:aniversario")[1] == "Cancelou a assinatura"
    assert flows.trigger_info("data:fim_teste:30") is None

    # Teste acabando: a conta de teste (14 dias) entra quando faltam 14 ou menos
    org, _ = _customer(db, email="teste@cafe.test")
    customers.sync(db)
    lead = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == org.id))
    facts = customers.Facts(db)
    probe = flows.Flow("x", "X", "", "data:fim_teste:3", "", "", ())
    assert not flows._matches_one("data:fim_teste:3", probe, lead, facts)
    assert flows._matches_one("data:fim_teste:14", probe, lead, facts)

    # Aniversário: assinante cuja conta fez 1 ano ontem
    org.created_at = now() - timedelta(days=366)
    lead.stage = "assinante"
    db.flush()
    assert flows._matches_one("data:aniversario", probe, lead, customers.Facts(db))
    org.created_at = now() - timedelta(days=300)
    db.flush()
    assert not flows._matches_one("data:aniversario", probe, lead, customers.Facts(db))
    lead.stage = "teste"
    db.flush()

    # Régua de destino (ligada) e régua que estende o teste, avisa a equipe sem esperar e passa adiante
    target = custom.create(db, {**CUSTOM, "name": "Depois do teste", "trigger": "cancelou_90"}, by_email=ADMIN)
    flows.set_active(db, target.key, True, by_email=ADMIN)
    data = {**CUSTOM, "name": "Teste acabando", "trigger": "data:fim_teste:14", "steps": [
        {"type": "teste", "days": 7},
        {"type": "equipe", "subject": "Ligar para {nome}", "who": "Renan", "due": 2, "nowait": True},
        {"type": "regua", "flow": target.key, "name": "Depois do teste"},
    ]}
    with pytest.raises(ValueError, match="último passo"):
        custom.create(db, {**data, "steps": [data["steps"][2], data["steps"][0]]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="1 a 14 dias"):
        custom.create(db, {**data, "steps": [{"type": "teste", "days": 30}]}, by_email=ADMIN)
    row = custom.create(db, data, by_email=ADMIN)
    assert row.definition["steps"][1]["who"] == "Renan" and row.definition["steps"][1]["nowait"] is True
    flow = flows.flow_for(row)
    assert flow.steps[0].label == "Estender o teste grátis em 7 dias"
    assert flow.steps[2].label == "Passar para a régua Depois do teste"
    grant = db.scalar(select(OrganizationAccessGrant).where(OrganizationAccessGrant.organization_id == org.id))
    before = grant.ends_on
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    mine = db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))
    assert grant.ends_on == before + timedelta(days=7) and grant.extension_count == 1
    assert db.scalar(select(AuditLog).where(AuditLog.event_type == "comercial.liberacao.prorrogar")) is not None
    task = db.scalar(select(MarketingMessage).where(MarketingMessage.flow_id == row.id, MarketingMessage.channel == "equipe"))
    assert task.assignee == "Renan" and task.due_at is not None and task.enrollment_id is None and task.status == "pendente"
    flows.run(db)  # a régua não espera a tarefa: segue na rodada seguinte
    assert mine.status == "encerrada" and mine.stop_reason == "Passou para a régua Depois do teste"
    moved = db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == target.id,
                                                        MarketingEnrollment.lead_id == lead.id))
    assert moved is not None and moved.status == "ativa"

    # Quem não está em teste não ganha dias
    other = _lead(db, email="nao@teste.test", phone="35998120002")
    assert flows._extend_trial(db, other, 7, flow) is False


def test_custom_flow_campaign_click_and_origin_triggers(db):
    from app.models.marketing import MarketingLink

    assert flows.trigger_info("origem:feira")[0] == "Lead novo vindo de Feira · QR Code"
    assert flows.trigger_info("campanha:7")[0] == "Clicou no link de uma campanha"
    assert flows.trigger_info("campanha:7", {"campanha:7": "Colheita"})[0] == "Clicou no link da campanha “Colheita”"
    assert flows.trigger_info("origem:nada") is None and flows.trigger_info("campanha:x") is None

    campaign = MarketingCampaign(name="Colheita 2026", status="enviada")
    link = MarketingLink(slug="feira-sul", destination="inicio", source="feira", campaign="Feira Sul de Minas")
    db.add_all([campaign, link])
    db.flush()
    clicked = _lead(db)
    db.add(MarketingMessage(lead_id=clicked.id, channel="email", subject="Oi", body="Oi", status="enviada",
                            token="tk-camp", campaign_id=campaign.id, clicked_at=now() - timedelta(days=1)))
    by_link = _lead(db, name="Ana Souza", email="ana@x.test", phone="35998120000", source="feira")
    by_link.source_link_id = link.id
    old = _lead(db, name="Beto Lima", email="beto@x.test", phone="35998120003", source="feira")
    old.created_at = now() - timedelta(days=30)
    db.flush()

    keys = [f"campanha:{campaign.id}", f"link:{link.id}"]
    row = custom.create(db, {**CUSTOM, "name": "Quem clicou ou veio da feira", "trigger": keys[0],
                             "also": [keys[1], "origem:feira"],
                             "names": {keys[0]: "Colheita 2026", keys[1]: "Feira Sul de Minas", "lixo": "x"}},
                        by_email=ADMIN)
    assert row.definition["names"] == {keys[0]: "Colheita 2026", keys[1]: "Feira Sul de Minas"}
    flow = flows.flow_for(row)
    assert flow.trigger_label.startswith("Clicou no link da campanha “Colheita 2026” ou Lead novo pelo link “Feira")
    assert flow.stops[1][0] == "Lead novo pelo link “Feira Sul de Minas”"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    got = {e.lead_id: e.entry_trigger for e in db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))}
    assert got == {clicked.id: keys[0], by_link.id: keys[1]}  # o lead antigo da feira não entra


def test_flow_goal_counts_where_the_person_was(db):
    # Meta padrão por gatilho, escolha nas Configurações e validação
    assert flows.default_goal("lead_novo") == "teste" and flows.default_goal("nao_usou:nfe:7") == "usou:nfe"
    assert flows.goal_label("usou:nfe") == "Começou uma nota fiscal"
    with pytest.raises(ValueError, match="meta"):
        custom.create(db, {**CUSTOM, "settings": {"goal": "xyz"}}, by_email=ADMIN)
    none = custom.create(db, {**CUSTOM, "name": "Sem meta", "settings": {"goal": ""}}, by_email=ADMIN)
    assert flows.goal_of(flows.flow_for(none)) == "" and flows.activity(db, none)["goal"] == ""

    data = {**CUSTOM, "name": "Lead até o teste", "trigger": "lead_novo", "steps": CUSTOM["steps"][:2] + [
        {"type": "whatsapp", "body": "Oi, {nome}! Quer ajuda para começar o teste grátis do SiSFarm?"}]}
    row = custom.create(db, data, by_email=ADMIN)
    row.level = "automatico"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    lead = _lead(db)
    flows.run(db)
    enrollment = db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))
    assert enrollment.goal_step is None and enrollment.goal_at is None

    # Começou o teste: conta na meta no ponto em que estava (depois do 1º envio) e sai da régua
    lead.stage = "teste"
    db.flush()
    flows.run(db)
    assert enrollment.goal_at is not None
    a = flows.activity(db, row)
    assert a["goal"] == "teste" and a["goal_label"] == "Começou o teste grátis"
    assert a["totals"]["meta"] == 1 and a["report"][0]["meta"] == 1 and a["report"][1]["meta"] == 0

    # Quem já cumpre a meta ao entrar fica fora da conta
    other = _lead(db, name="Ana", email="ana@fazenda.test", phone="35998124472")
    other.stage = "teste"
    flows._enrolled(db, flows.flow_for(row), other, customers.Facts(db), flow_id=row.id, entry_trigger="lead_novo")
    db.flush()
    flows.run(db)
    a = flows.activity(db, row)
    assert a["totals"]["meta_ja"] == 1 and a["totals"]["meta"] == 1


def test_custom_flow_whatsapp_reply_and_audience_filter(db):
    from app.services.marketing import reports

    # Filtro por etiqueta na lista de leads
    lead = _lead(db)
    other = _lead(db, name="Ana", email="ana@fazenda.test", phone="35998124472", state="ES", coffee_type="Conilon",
                  area_ha="5")
    lead_svc.add_tag(db, lead, "Quer NF-e")
    rows, total = reports.lead_list(db, tag="quer nf-e")
    assert total == 1 and rows[0] is lead
    assert reports.lead_list(db, tag="Outra")[1] == 0

    # Respondeu no WhatsApp: entra até 7 dias depois da resposta (qualquer mensagem ou a de uma campanha)
    probe = flows.Flow("x", "X", "", "respondeu:qualquer", "", "", ())
    facts = customers.Facts(db)
    assert flows.trigger_info("respondeu:qualquer")[0] == "Respondeu no WhatsApp"
    assert not flows._matches_one("respondeu:qualquer", probe, lead, facts, db)
    db.add(MarketingMessage(lead_id=lead.id, channel="whatsapp", body="Oi", status="enviada", token="tk-resp",
                            created_at=now(), sent_at=now(), replied_at=now()))
    db.flush()
    assert flows._matches_one("respondeu:qualquer", probe, lead, facts, db)
    assert not flows._matches_one("respondeu:99", probe, lead, facts, db)
    assert flows._should_stop(probe, lead, facts, db, trigger="respondeu:qualquer") is None

    # Atende a um filtro: estado, café e área; sai quem deixa de atender
    with pytest.raises(ValueError, match="pelo menos um critério"):
        custom.create(db, {**CUSTOM, "trigger": "filtro:1", "filter": {}}, by_email=ADMIN)
    with pytest.raises(ValueError, match="menor que a máxima"):
        custom.create(db, {**CUSTOM, "trigger": "filtro:1", "filter": {"area_min": 50, "area_max": 10}}, by_email=ADMIN)
    row = custom.create(db, {**CUSTOM, "name": "Arábica de MG", "trigger": "filtro:1",
                             "filter": {"states": ["MG", "XX"], "coffee": ["Arábica"], "area_min": "10"}}, by_email=ADMIN)
    assert row.definition["filter"]["states"] == ["MG"] and row.definition["filter"]["area_min"] == 10
    flow = flows.flow_for(row)
    assert flow.trigger_label == "Atende ao filtro: MG · café Arábica · 10 ha ou mais"
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    entered = {e.lead_id for e in db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))}
    assert entered == {lead.id}
    lead.state = "ES"
    assert flows._should_stop(flow, lead, customers.Facts(db), db, trigger="filtro:1") == "Deixou de atender ao filtro"


def test_custom_flow_extra_exit_finishes(db):
    lead = _lead(db)
    data = {**CUSTOM, "trigger": "lead_novo", "settings": {"exits": ["assinou"]}}
    row = custom.create(db, data, by_email=ADMIN)
    flows.set_active(db, row.key, True, by_email=ADMIN)
    flows.run(db)
    enrollment = db.scalar(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id))
    assert enrollment.status == "ativa"
    lead.stage = "assinante"
    enrollment.next_run_at = now()
    db.flush()
    flows.run(db)
    assert enrollment.status != "ativa" and enrollment.stop_reason == "Virou assinante"


def test_custom_flow_validation(db):
    with pytest.raises(ValueError, match="nome"):
        custom.create(db, {**CUSTOM, "name": "x"}, by_email=ADMIN)
    with pytest.raises(ValueError, match="quando"):
        custom.create(db, {**CUSTOM, "trigger": "sempre"}, by_email=ADMIN)
    with pytest.raises(ValueError, match="Passo 1.*preço"):
        custom.create(db, {**CUSTOM, "steps": [{**CUSTOM["steps"][0], "body": "Oi, {nome}! Assine com 30% de desconto."}]},
                      by_email=ADMIN)
    with pytest.raises(ValueError, match="Passo 1.*60 dias"):
        custom.create(db, {**CUSTOM, "steps": [{"type": "esperar", "days": 90}, CUSTOM["steps"][0]]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="pelo menos uma mensagem ou ação"):
        custom.create(db, {**CUSTOM, "steps": [{"type": "esperar", "days": 3}]}, by_email=ADMIN)
    with pytest.raises(ValueError, match="no máximo"):
        custom.create(db, {**CUSTOM, "steps": [CUSTOM["steps"][0]] * 11}, by_email=ADMIN)
    with pytest.raises(ValueError, match="catálogo|criadas"):
        custom.update(db, flows.ensure(db)["boas_vindas"], CUSTOM)
    row = custom.create(db, {**CUSTOM, "trigger": "calendario",
                             "season": {"month": 6, "from": 1, "to": 10, "coffee": "Conilon", "stages": ["lead"]}},
                        by_email=ADMIN)
    flow = flows.flow_for(row)
    assert flow.season == (6, 1, 10, "Conilon", ("lead",)) and "junho" in flow.trigger_label


def test_ai_proposes_a_flow_that_waits_for_approval(db, monkeypatch):
    import json as _json

    monkeypatch.setattr(writer, "complete", lambda system, user: "Aqui está: " + _json.dumps(CUSTOM))
    row = custom.propose(db, "Para quem está no teste, mostrar a nota fiscal", by_email=ADMIN)
    assert row.origin == "ia" and not row.active and row.approved_at is None
    card = next(c for c in __import__("app.services.marketing.reports", fromlist=["x"]).flow_cards(db) if c["row"] is row)
    assert card["status"] == "Sugerida pela IA · aguarda você"
    custom.discard(db, row)
    monkeypatch.setattr(writer, "complete", lambda system, user: _json.dumps({**CUSTOM, "trigger": "nunca"}))
    with pytest.raises(ValueError, match="fora das regras"):
        custom.propose(db, "Uma régua qualquer para os leads", by_email=ADMIN)
    with pytest.raises(ValueError, match="frases"):
        custom.propose(db, "oi", by_email=ADMIN)


def test_ai_uses_every_block_and_fixes_itself_once(db, monkeypatch):
    import json as _json

    rich = {"name": "Teste com nota fiscal", "description": "Mostra a NF-e e testa dois assuntos.",
            "trigger": "nao_usou:nfe:5", "also": ["origem:feira"], "settings": {"goal": "usou:nfe"}, "steps": [
                {"type": "dividir", "groups": [{"label": "Curto", "pct": 50}, {"label": "Longo", "pct": 50}],
                 "a": [{"type": "email", "subject": "{nome}, a nota do café", "body": "Oi, {nome}! A nota sai daqui."}],
                 "b": [{"type": "whatsapp", "body": "Oi, {nome}! Te mostro como sai a nota da venda do café?"}],
                 "by": "clicaram", "days": 14},
                {"type": "ate", "cond": "usou:nfe", "days": 7,
                 "yes": [{"type": "etiqueta", "tag": "Usa NF-e"}],
                 "no": [{"type": "equipe", "subject": "Ligar para {nome}", "who": "Renan", "due": 2, "nowait": True}]},
            ]}
    prompts = []
    answers = iter([_json.dumps({**rich, "trigger": "nunca"}), _json.dumps(rich)])

    def fake(system, user):
        prompts.append(user)
        return next(answers)

    monkeypatch.setattr(writer, "complete", fake)
    row = custom.propose(db, "Para quem não começou a nota fiscal, mostrar como faz e testar dois textos", by_email=ADMIN)
    assert len(prompts) == 2 and "fora das regras" in prompts[1]
    for word in ("type: ate", "type: dividir", "type: equipe", "type: etiqueta", "goal", "etiqueta:<texto>"):
        assert word in prompts[0]
    steps = row.definition["steps"]
    assert [x["type"] for x in steps] == ["dividir", "ate"] and row.definition["settings"]["goal"] == "usou:nfe"
    assert flows.goal_of(flows.flow_for(row)) == "usou:nfe"


def test_try_flow_with_a_lead_writes_nothing(db):
    from app.models.marketing import MarketingEnrollment as Enr

    org, user = _customer(db)
    customers.sync(db)
    lead = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == org.id))
    row = flows.ensure(db)["teste_gratis"]
    before = (db.query(MarketingMessage).count(), db.query(Enr).count())
    result = trial.run(db, row, lead)
    assert result["entry"][0] == "ok" and "desligada" in result["notes"][0]
    kinds = [s["kind"] for s in result["steps"]]
    assert kinds[0] == "email" and "esperar" in kinds
    first = result["steps"][0]
    assert first["subject"].startswith("Bem-vindo ao SiSFarm, Maria") and "Sítio Boa Vista" not in first["subject"]
    assert "aprovação" in first["note"]
    branch = next(s for s in result["steps"] if s.get("branch"))
    assert "Hoje: sim" in branch["branch"] and branch["kind"] == "whatsapp"  # ainda sem talhão
    assert (db.query(MarketingMessage).count(), db.query(Enr).count()) == before
    nobody = _lead(db, name="Sem contato", email="sc@x.test", phone=None)
    other = trial.run(db, flows.ensure(db)["boas_vindas"], nobody)
    skipped = [s for s in other["steps"] if s.get("skip")]
    assert other["entry"][0] == "ok" and skipped and "telefone" in skipped[0]["note"]
    messages.unsubscribe(db, nobody)
    assert trial.run(db, flows.ensure(db)["boas_vindas"], nobody)["entry"][0] == "err"
    assert [l.name for l in trial.search_leads(db, "maria")] == ["Maria Souza"]


# ---------- web ----------

@pytest.fixture
def client(sessions):
    from app.web.marketing import router

    web = FastAPI()
    web.add_middleware(SessionMiddleware, secret_key="secret-for-tests")
    web.include_router(router)
    web.mount("/static", StaticFiles(directory="app/static"), name="static")

    def db_dependency():
        with sessions() as s:
            yield s

    def user_dependency(request: Request):
        with sessions() as s:
            return s.get(User, request.session["user_id"])

    @web.get("/test-login")
    def login(request: Request, user_id: int):
        request.session.clear()
        request.session["user_id"] = user_id
        return {"csrf": ensure_csrf_token(request)}

    web.dependency_overrides[get_db] = db_dependency
    web.dependency_overrides[get_current_user_web] = user_dependency
    with sessions() as s:
        s.add_all([User(name="Dono", email=ADMIN, hashed_password="x", is_active=True),
                   User(name="Outro", email="outro@x.test", hashed_password="x", is_active=True)])
        s.commit()
    test_client = LocalTestClient(web)
    test_client.sessions = sessions
    return test_client


def _login(client, user_id=1):
    return {"X-CSRF-Token": client.get("/test-login", params={"user_id": user_id}).json()["csrf"]}


def test_pages_are_only_for_the_super_admin(client):
    _login(client, 2)
    assert client.get("/marketing", follow_redirects=False).status_code == 303
    headers = _login(client, 2)
    assert client.post("/marketing/leads", headers=headers, json={"name": "X", "email": "x@x.test"}).status_code == 403
    _login(client, 1)
    for path in ("/marketing", "/marketing/leads", "/marketing/reguas", "/marketing/links", "/marketing/ia",
                 "/marketing/ia?aba=feito", "/marketing/ia?aba=seguradas", "/marketing/campanhas",
                 "/marketing/configuracoes", "/marketing/reguas?regua=colheita_conilon"):
        page = client.get(path)
        assert page.status_code == 200, path
        assert "Voltar ao SiSFarm" in page.text and "mk-side" in page.text
    assert is_public_web_prefix("/l/feira") and is_public_web_prefix("/m/a/x.gif") and not is_public_web_prefix("/marketing")


def test_lead_flow_through_the_screens(client):
    headers = _login(client)
    created = client.post("/marketing/leads", headers=headers, json={
        "name": "Ana Paula Ribeiro", "email": "ana@pedrabranca.test", "phone": "28999036615", "area_ha": 15.5,
        "coffee_type": "Arábica especial", "city": "Venda Nova do Imigrante", "state": "ES", "source": "instagram"})
    assert created.status_code == 200, created.text
    lead_id = created.json()["id"]
    bad = client.post("/marketing/leads", headers=headers, json={"name": "A"})
    assert bad.status_code == 400 and "nome" in bad.json()["error"]
    card = client.get(f"/marketing/leads/{lead_id}/ficha")
    assert "ana@pedrabranca.test" in card.text and "(28) 99903-6615" in card.text and "Instagram" in card.text
    assert client.post(f"/marketing/leads/{lead_id}/etapa", headers=headers, json={"stage": "teste"}).json()["ok"]
    tagged = client.post(f"/marketing/leads/{lead_id}/etiquetas", headers=headers, json={"tag": "Quer NF-e"})
    listed = client.get("/marketing/leads", params={"etiqueta": "quer nf-e"})
    assert "Etiqueta: todas" in listed.text and "Ana Paula Ribeiro" in listed.text
    assert "Ana Paula Ribeiro" not in client.get("/marketing/leads", params={"etiqueta": "Quer NF-e", "q": "zzz"}).text
    counted = client.post("/marketing/reguas/filtro/contar", headers=headers, json={"filter": {"states": ["ES"]}}).json()
    assert counted["ok"] and counted["count"] == 1 and counted["label"] == "ES"
    assert client.post("/marketing/reguas/filtro/contar", headers=headers, json={"filter": {}}).status_code == 400
    assert tagged.json()["ok"] and "Quer NF-e" in client.get(f"/marketing/leads/{lead_id}/ficha").text
    assert client.post(f"/marketing/leads/{lead_id}/etiquetas", headers=headers, json={"tag": "quer nf-e"}).status_code == 400
    assert client.post(f"/marketing/leads/{lead_id}/etiquetas", headers=headers,
                       json={"tag": "Quer NF-e", "remove": True}).json()["ok"]
    assert client.post(f"/marketing/leads/{lead_id}/pausa", headers=headers, json={"paused": True}).json()["paused"]
    assert client.post("/marketing/reguas/teste_gratis/ligar", headers=headers).json()["ok"]
    client.post(f"/marketing/leads/{lead_id}/pausa", headers=headers, json={"paused": False})
    assert "mensagem(ns) preparada(s)" in client.post("/marketing/rodar", headers=headers).json()["message"]
    with client.sessions() as s:
        message = s.scalar(select(MarketingMessage))
        message_id, token = message.id, message.token
    assert "Ana" in client.get(f"/marketing/mensagens/{message_id}/previa").text
    assert "Aprovada" in client.post(f"/marketing/mensagens/{message_id}/aprovar", headers=headers,
                                     json={"subject": "Oi, Ana"}).json()["message"]
    assert client.post(f"/marketing/mensagens/{message_id}/aprovar", headers=headers).status_code == 400
    # rastreio público
    with client.sessions() as s:
        msg = s.get(MarketingMessage, message_id)
        msg.status, msg.sent_at = "enviada", now()
        s.commit()
    pixel = client.get(f"/m/a/{token}.gif")
    assert pixel.headers["content-type"] == "image/gif"
    click = client.get(f"/m/c/{token}", follow_redirects=False)
    assert click.status_code == 302 and click.headers["location"].startswith("/")
    assert "Sair da lista?" in client.get(f"/m/sair/{token}").text
    page = client.get(f"/m/sair/{token}")
    csrf = page.text.split('name="csrf_token" value="')[1].split('"')[0]
    assert "você saiu da lista" in client.post(f"/m/sair/{token}", data={"csrf_token": csrf}).text
    with client.sessions() as s:
        lead = s.get(MarketingLead, lead_id)
        assert lead.unsubscribed_at and {"abertura", "clique"} <= {e.kind for e in lead.events}
        s.add(MarketingMessage(lead_id=lead_id, channel="equipe", subject="Ligar para Ana", body="Ver o teste",
                               status="pendente", token="tk-tarefa", assignee="Renan", due_at=now() - timedelta(days=1)))
        s.commit()
    page = client.get("/marketing/ia").text
    assert "Responsável: <b>Renan</b>" in page and "Atrasada" in page


def test_public_link_sets_cookie_and_counts(client):
    headers = _login(client)
    made = client.post("/marketing/links", headers=headers, json={"destination": "planos", "source": "instagram",
                                                                  "campaign": "Colheita"})
    data = made.json()
    assert data["slug"] == "instagram-colheita" and data["url"].endswith("/l/instagram-colheita")
    assert client.get(f"/marketing/links/{data['id']}/qr.svg").text.startswith("<svg")
    hit = client.get("/l/instagram-colheita", follow_redirects=False)
    assert hit.status_code == 302 and hit.headers["location"].startswith("/?utm_source=instagram")
    assert hit.headers["location"].endswith("#planos") and "sf_mk=instagram-colheita" in hit.headers["set-cookie"]
    assert client.get("/l/nao-existe", follow_redirects=False).headers["location"] == "/"
    assert "/l/instagram-colheita" in client.get("/marketing/links").text


def test_campaign_and_settings_screens(client, monkeypatch):
    headers = _login(client)
    client.post("/marketing/leads", headers=headers, json={"name": "Pedro Lacerda", "email": "pedro@x.test",
                                                          "city": "Cacoal", "state": "RO", "coffee_type": "Conilon"})
    payload = {"name": "Colheita", "audience": "leads_testes", "coffee_type": "Conilon", "channel": "email",
               "subject": "{nome}, sua colheita", "body": "Oi, {nome}! A colheita em {cidade} chegou. Veja o SiSFarm.",
               "cta_label": "Ver", "cta_destination": "inicio"}
    info = client.post("/marketing/campanhas/publico", headers=headers, json=payload).json()
    assert info["count"] == 1 and info["subject"] == "Pedro, sua colheita" and "Cacoal" in info["body"]
    assert info["problems"] == [] and info["real"] is False
    monkeypatch.setattr(writer, "available", lambda: False)
    assert client.post("/marketing/campanhas/escrever", headers=headers,
                       json={**payload, "intent": "Falar da colheita do Conilon"}).status_code == 400
    draft = client.post("/marketing/campanhas", headers=headers, json=payload).json()
    assert "Rascunho" in draft["message"]
    assert "Colheita" in client.get(f"/marketing/campanhas?campanha={draft['id']}").text
    done = client.post("/marketing/campanhas", headers=headers, json={**payload, "id": draft["id"], "confirm": True})
    assert "Agendada para 1 pessoa" in done.json()["message"]
    assert "Cancelar" in client.get("/marketing/campanhas").text
    level = client.post("/marketing/reguas/teste_gratis/nivel", headers=headers, json={"level": "piloto"})
    assert level.json()["level"] == "piloto"
    refused = client.post("/marketing/configuracoes", headers=headers, json={"email_mode": "real"})
    assert refused.status_code == 400 and "SMTP" in refused.json()["error"]
    saved = client.post("/marketing/configuracoes", headers=headers, json={"weekly_limit": 9, "reply_to": "a@b.test"})
    assert saved.json()["ok"]
    with client.sessions() as s:
        config = runner.settings(s)
        assert config.weekly_limit == 3 and config.reply_to == "a@b.test" and config.email_mode == "simulado"


def test_flow_editor_screens(client, monkeypatch):
    headers = _login(client)
    page = client.get("/marketing/reguas")
    assert "Nova régua" in page.text and "Pedir régua à IA" in page.text
    novo = client.get("/marketing/reguas/nova").text
    assert "data-rb-config" in novo and "data-re-flow" in novo and "marketing_regua_editor.js" in novo
    assert "Teste grátis" in client.get("/marketing/reguas/nova?de=teste_gratis").text
    made = client.post("/marketing/reguas", headers=headers, json=CUSTOM).json()
    key = made["key"]
    detail = client.get(f"/marketing/reguas?regua={key}").text
    assert "Teste com talhão" in detail and f"/marketing/reguas/{key}/editar" in detail
    assert f'"key": "{key}"' in client.get(f"/marketing/reguas/{key}/editar").text
    assert client.post(f"/marketing/reguas/{key}/salvar", headers=headers, json={**CUSTOM, "name": "Nome novo"}).json()["ok"]
    bad = client.post(f"/marketing/reguas/{key}/salvar", headers=headers, json={**CUSTOM, "steps": []})
    assert bad.status_code == 400
    client.post(f"/marketing/reguas/{key}/ligar", headers=headers)
    ligada = client.get(f"/marketing/reguas/{key}/editar", follow_redirects=False)
    assert ligada.status_code == 200 and '"active": true' in ligada.text  # abre só para ver, na Atividade
    assert client.post(f"/marketing/reguas/{key}/apagar", headers=headers).status_code == 400
    monkeypatch.setattr(writer, "available", lambda: False)
    asked = client.post("/marketing/reguas/pedir-ia", headers=headers, json={"request": "Régua para quem cancelou há pouco"})
    assert asked.status_code == 400 and "IA" in asked.json()["error"]


def test_flow_gallery_catalog_view_and_activity_report(client):
    headers = _login(client)
    ready = {r["key"]: r for r in custom.ready_options()}
    boas = ready["boas_vindas"]
    assert boas["group"] == "atrair" and boas["days"] == 3 and boas["counts"] == {"email": 2, "whatsapp": 1}
    assert [line["t"] for line in boas["lines"]][:3] == ["E-mail · o SiSFarm em 3 minutos", "Esperar 3 dias",
                                                        "Clicou em algum link?"]
    assert not any("{" in line["t"] for r in ready.values() for line in r["lines"])
    assert ready["florada"]["group"] == "calendario" and ready["cartao_recusado"]["group"] == "cobranca"
    page = client.get("/marketing/reguas?regua=boas_vindas").text
    assert "data-rn-groups" in page and "/marketing/reguas/boas_vindas/editar" in page and "Ver no editor" in page
    view = client.get("/marketing/reguas/boas_vindas/editar", follow_redirects=False)
    assert view.status_code == 200 and '"catalog": true' in view.text and "data-re-ban" in view.text
    with client.sessions() as s:
        row = flows.ensure(s)["boas_vindas"]
        lead = MarketingLead(name="Pedro Alves", email="pedro@x.test")
        s.add(lead)
        s.flush()
        s.add(MarketingMessage(lead_id=lead.id, flow_id=row.id, step_key="0", channel="email", subject="Oi",
                               body="y" * 20, status="enviada", token="tk-galeria", opened_at=now(), clicked_at=now()))
        s.add(MarketingEnrollment(lead_id=lead.id, flow_id=row.id, step=2, status="encerrada", stop_reason="Pediu para sair"))
        s.commit()
    got = client.get("/marketing/reguas/boas_vindas/atividade?dias=7").json()
    assert got["ok"] and got["activity"]["days"] == 7
    first = got["activity"]["report"][0]
    assert first["key"] == "0" and first["enviadas"] == 1 and first["abriram"] == 1 and first["sairam"] == 1
    assert len(got["activity"]["report"]) == 3 and got["activity"]["totals"]["sairam"] == 1
    sheet = client.get("/marketing/reguas/boas_vindas/atividade.csv?dias=30")
    assert sheet.status_code == 200 and "attachment" in sheet.headers["content-disposition"]
    assert "regua-boas_vindas-30-dias.csv" in sheet.headers["content-disposition"]
    lines = sheet.text.lstrip("\ufeff").splitlines()
    assert lines[0].startswith("Passo;Canal;Enviadas") and ";E-mail;1;1;1;0;1;0;100%;100%" in lines[1]
    assert client.get("/marketing/reguas/nada/atividade").status_code == 404


def test_flow_editor_draft_test(client):
    headers = _login(client)
    made = client.post("/marketing/leads", headers=headers, json={"name": "Ana Paula Ribeiro", "email": "ana@x.test",
                                                                  "farm_name": "Sítio Pedra Branca"}).json()
    draft = {**CUSTOM, "trigger": "lead_novo"}
    got = client.post("/marketing/reguas/testar-rascunho", headers=headers,
                      json={"definition": draft, "level": "sugere", "lead": made["id"]}).json()
    assert got["lead"]["name"] == "Ana Paula Ribeiro"
    assert [s["index"] for s in got["steps"]][:2] == [0, 1] and got["steps"][1]["key"] == "1" and "Ana, sua venda" in got["steps"][0]["subject"]
    with client.sessions() as s:  # nada foi gravado
        assert not [r for r in s.scalars(select(MarketingFlow)) if r.origin == "manual"]
    bad = client.post("/marketing/reguas/testar-rascunho", headers=headers,
                      json={"definition": {**draft, "steps": []}, "level": "sugere", "lead": made["id"]})
    assert bad.status_code == 400


def test_try_flow_screen(client):
    headers = _login(client)
    made = client.post("/marketing/leads", headers=headers, json={"name": "Ana Paula Ribeiro", "email": "ana@x.test",
                                                                  "farm_name": "Sítio Pedra Branca"}).json()
    assert "Testar com um lead" in client.get("/marketing/reguas").text
    found = client.get("/marketing/leads/busca", params={"q": "pedra"}).json()
    assert found["leads"][0]["id"] == made["id"] and "Sítio Pedra Branca" in found["leads"][0]["detail"]
    page = client.get(f"/marketing/reguas/boas_vindas/testar?lead={made['id']}")
    assert page.status_code == 200 and "Ana, o SiSFarm em 3 minutos" in page.text and "nada foi gravado" in page.text
    assert client.get("/marketing/reguas/boas_vindas/testar?lead=999").status_code == 404
    _login(client, 2)
    assert client.get("/marketing/leads/busca").status_code == 403
