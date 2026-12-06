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
from app.models.marketing import MarketingEnrollment, MarketingEvent, MarketingLead, MarketingMessage
from app.services.marketing import customers, flows, links, messages, runner
from app.services.marketing import leads as lead_svc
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


def test_catalog_texts_avoid_prices_and_have_names():
    for flow in flows.FLOWS:
        for step in flow.steps:
            options = [step.yes, step.no] if isinstance(step, flows.If) else [step]
            for msg in options:
                if isinstance(msg, flows.Msg):
                    text = (msg.subject + msg.body).lower()
                    assert "r$" not in text and "desconto" not in text and "grátis para sempre" not in text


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
                 "/marketing/ia?aba=feito", "/marketing/ia?aba=seguradas"):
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
    assert client.post(f"/marketing/leads/{lead_id}/pausa", headers=headers, json={"paused": True}).json()["paused"]
    assert client.post("/marketing/reguas/teste_gratis/ligar", headers=headers).json()["ok"]
    client.post(f"/marketing/leads/{lead_id}/pausa", headers=headers, json={"paused": False})
    assert "mensagem(ns) para aprovar" in client.post("/marketing/rodar", headers=headers).json()["message"]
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
