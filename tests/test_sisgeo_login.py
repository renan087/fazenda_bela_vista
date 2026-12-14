"""Entrada própria do SiSGeo: mesmas contas do SiSFarm, destino certo, senha própria no primeiro acesso."""

import json
import re

import httpx
import pytest
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.config import get_settings
from app.core.security import get_password_hash, verify_password
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, User, area_record, area_report  # noqa: F401 (area_*: criam as tabelas)
from app.routers import auth
from app.services import audit_log_service, sisgeo_access
from app.services.password_reset import issue_password_reset_token
from app.services.user_preferences import get_user_preferences
from app.web import routes

ADMIN, FARMER, GUEST, PASSWORD = "dono@porta.example.test", "equipe@porta.example.test", "geo@porta.example.test", "Senha-Forte-42"


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def door(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    monkeypatch.setattr(get_settings(), "super_admin_email", ADMIN)
    monkeypatch.setattr(get_settings(), "sisgeo_release", "admin")
    monkeypatch.setattr(audit_log_service, "SessionLocal", sessions)
    sent = []
    monkeypatch.setattr(auth, "send_access_code_email", lambda email, code: sent.append((email, code)))
    monkeypatch.setattr(auth, "send_password_reset_email", lambda email, link, minutes: sent.append((email, link)))
    with sessions() as db:
        db.add(Organization(id=1, name="Org", slug="org-porta"))
        admin = User(id=1, organization_id=1, email=ADMIN, name="Dono", hashed_password=get_password_hash(PASSWORD), is_admin=True, is_two_factor_enabled=False)
        db.add(admin)
        db.add(User(id=2, organization_id=1, email=FARMER, name="Equipe", hashed_password=get_password_hash(PASSWORD), is_admin=True, is_two_factor_enabled=False))
        db.flush()
        guest, provisional = sisgeo_access.create_user(db, admin, "Visitante", GUEST)
        guest.is_two_factor_enabled = False
        db.commit()

    def db_dependency():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-porta")
    app.dependency_overrides[get_db] = db_dependency
    app.include_router(auth.router)
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")
    with LocalTestClient(app, follow_redirects=False) as client:
        yield client, sessions, sent, provisional
    engine.dispose()


def token(page) -> str:
    return re.search(r'name="csrf_token" value="([^"]+)"', page.text)[1]


def step(page) -> str:
    return re.search(r'data-step="(\w+)"', page.text)[1]


def enter(client, email, password=PASSWORD, **extra):
    page = client.get("/sisgeo/entrar")
    return client.post("/login", data={"csrf_token": token(page), "porta": "sisgeo", "email": email, "password": password}, **extra)


def test_sisgeo_pages_ask_for_the_sisgeo_login_and_the_rest_for_the_usual_one(door):
    client = door[0]
    for path in ("/sisgeo", "/sisgeo/laudos"):
        assert client.get(path).headers["location"] == "/sisgeo/entrar"
    assert client.get("/dashboard").headers["location"] == "/login"
    page = client.get("/sisgeo/entrar")
    assert page.status_code == 200 and step(page) == "entrar" and "/cadastro" not in page.text
    assert "data-au-login" in client.get("/login").text


def test_shared_sisgeo_link_has_its_own_card(door):
    page = door[0].get("/sisgeo", follow_redirects=True).text
    assert '<meta property="og:title" content="SiSGeo — Sua terra, vista do espaço">' in page
    image = re.search(r'property="og:image" content="(https://[^"]+)"', page)[1]
    answer = door[0].get("/static/" + image.split("/static/")[1])
    assert answer.status_code == 200 and len(answer.content) < 300_000  # acima disso o WhatsApp pode não mostrar


def test_wrong_password_stays_on_the_sisgeo_screen(door):
    answer = enter(door[0], FARMER, "errada")
    assert answer.status_code == 400 and step(answer) == "entrar"
    assert "E-mail ou senha não conferem" in answer.text and FARMER in answer.text


def test_sisfarm_account_enters_by_the_sisgeo_door_and_by_the_usual_one(door, monkeypatch):
    client = door[0]
    assert enter(client, ADMIN).headers["location"] == "/sisgeo"
    assert client.get("/sisgeo/clientes").status_code == 200
    assert client.get("/sisgeo/entrar").headers["location"] == "/sisgeo"
    assert client.get("/logout").headers["location"] == "/login"
    page = client.get("/login")
    usual = client.post("/login", data={"csrf_token": token(page), "email": ADMIN, "password": PASSWORD})
    assert usual.headers["location"] == "/dashboard"


def test_the_usual_login_clears_the_sisgeo_door(door):
    client = door[0]
    csrf = token(client.get("/sisgeo/entrar"))
    assert client.post("/login", data={"csrf_token": csrf, "email": ADMIN, "password": PASSWORD}).headers["location"] == "/dashboard"


def test_account_without_sisgeo_gets_a_clear_notice(door, monkeypatch):
    client = door[0]
    assert enter(client, FARMER).headers["location"] == "/login/sem-sisgeo"
    page = client.get("/login/sem-sisgeo")
    assert step(page) == "sem" and FARMER in page.text and "/dashboard" in page.text
    assert client.get("/logout?porta=sisgeo").headers["location"] == "/sisgeo/entrar"

    monkeypatch.setattr(get_settings(), "sisgeo_release", "todos")
    assert enter(client, FARMER).headers["location"] == "/sisgeo"
    assert client.get("/login/sem-sisgeo").headers["location"] == "/sisgeo"


def test_first_access_must_create_a_password_before_anything_else(door):
    client, sessions, _, provisional = door
    other = LocalTestClient(client.app, follow_redirects=False)
    assert enter(other, GUEST, provisional).headers["location"] == "/login/criar-senha"
    assert enter(client, GUEST, provisional).headers["location"] == "/login/criar-senha"
    assert client.get("/sisgeo").headers["location"] == "/login/criar-senha"
    page = client.get("/login/criar-senha")
    assert step(page) == "criar"

    def save(new, again=None):
        return client.post("/login/criar-senha", data={"csrf_token": token(page), "new_password": new, "confirm_password": again or new})

    for new, again, message in (("curta", None, "8 ou mais"), ("cafezal2026", "cafezal2027", "diferentes")):
        refused = save(new, again)
        assert refused.status_code == 400 and message in refused.text
    assert client.post("/login/criar-senha", data={"csrf_token": "x", "new_password": "cafezal2026", "confirm_password": "cafezal2026"}).status_code == 403
    assert save("cafezal2026").headers["location"] == "/sisgeo"
    assert client.get("/sisgeo/clientes").status_code == 200
    assert client.get("/login/criar-senha").headers["location"] == "/sisgeo"
    assert other.get("/sisgeo").headers["location"] == "/sisgeo/entrar"  # a sessão aberta com a senha provisória caiu
    with sessions() as db:
        user = db.query(User).filter(User.email == GUEST).one()
        assert verify_password("cafezal2026", user.hashed_password) and sisgeo_access.is_sisgeo_only(user)
    assert client.get("/logout").headers["location"] == "/sisgeo/entrar"
    assert enter(client, GUEST, "cafezal2026").headers["location"] == "/sisgeo"


def test_the_same_password_as_the_provisional_is_refused(door):
    client, sessions, _, _ = door
    with sessions() as db:
        user = db.query(User).filter(User.email == GUEST).one()
        user.hashed_password = get_password_hash("geo48275")
        db.commit()
    enter(client, GUEST, "geo48275")
    page = client.get("/login/criar-senha")
    answer = client.post("/login/criar-senha", data={"csrf_token": token(page), "new_password": "geo48275", "confirm_password": "geo48275"})
    assert answer.status_code == 400 and "diferente da provisória" in answer.text


def test_accounts_created_before_keep_working_until_a_new_password_is_generated(door):
    _, sessions, _, _ = door
    with sessions() as db:
        user = db.query(User).filter(User.email == GUEST).one()
        user.preferences_json = json.dumps({"sisgeo_only": True})
        assert not sisgeo_access.needs_new_password(user)
        sisgeo_access.reset_password(db, user)
        assert sisgeo_access.needs_new_password(user) and get_user_preferences(user)["sisgeo_new_password"] is True
        farmer = db.query(User).filter(User.email == FARMER).one()
        farmer.preferences_json = json.dumps({"sisgeo_new_password": True})
        assert not sisgeo_access.needs_new_password(farmer)  # só vale para o acesso próprio do SiSGeo


def test_email_code_step_keeps_the_sisgeo_screen(door):
    client, sessions, sent, _ = door
    with sessions() as db:
        db.query(User).filter(User.email == ADMIN).one().is_two_factor_enabled = True
        db.commit()
    assert enter(client, ADMIN, headers={"X-SF-Fetch": "1"}).json() == {"redirect": "/login/verificacao"}
    page = client.get("/login/verificacao")
    assert step(page) == "codigo" and ADMIN in page.text and "Confiar neste aparelho" in page.text
    wrong = client.post("/login/verificacao", data={"csrf_token": token(page), "code": "12"})
    assert wrong.status_code == 400 and step(wrong) == "codigo"
    right = client.post("/login/verificacao", data={"csrf_token": token(page), "code": sent[-1][1], "method": "email"})
    assert right.headers["location"] == "/sisgeo"


def test_expired_code_returns_to_the_sisgeo_login(door):
    client = door[0]
    client.get("/sisgeo/entrar")
    assert client.get("/login/verificacao").headers["location"] == "/sisgeo/entrar"


def test_password_recovery_stays_in_sisgeo_and_counts_as_own_password(door):
    client, sessions, sent, _ = door
    client.get("/sisgeo/entrar")
    page = client.get("/login/recuperar-senha")
    assert step(page) == "esqueci"
    assert step(client.post("/login/recuperar-senha", data={"csrf_token": token(page), "email": GUEST})) == "enviado"
    link = sent[-1][1]
    assert link.endswith("&porta=sisgeo")

    fresh = LocalTestClient(client.app, follow_redirects=False)  # o link costuma abrir em outro navegador
    page = fresh.get(link.replace("http://testserver", ""))
    assert step(page) == "redefinir"
    reset = re.search(r'name="token" value="([^"]+)"', page.text)[1]
    done = fresh.post("/login/redefinir-senha", data={"csrf_token": token(page), "token": reset, "new_password": "lavoura2026", "confirm_password": "lavoura2026"})
    assert done.headers["location"] == "/sisgeo/entrar?notice=password-reset-success"
    assert "Senha redefinida" in fresh.get(done.headers["location"]).text
    assert enter(fresh, GUEST, "lavoura2026").headers["location"] == "/sisgeo"
    assert step(client.get("/login/redefinir-senha?token=vencido&porta=sisgeo")) == "link"


def test_recovery_for_a_sisfarm_account_keeps_the_usual_screen(door):
    client, sessions, _, _ = door
    with sessions() as db:
        reset = issue_password_reset_token(db, db.query(User).filter(User.email == FARMER).one())
    client.get("/sisgeo/entrar")
    page = client.get(f"/login/redefinir-senha?token={reset}")
    assert page.status_code == 200 and "data-lg" not in page.text


def test_phone_login_layer_receives_touch_so_the_page_scrolls():
    """Sem isto, no celular o toque vai para o planeta e o botão do Google fica cortado, sem rolagem."""
    from pathlib import Path

    css = Path("app/static/css/sisgeo_entrar.css").read_text(encoding="utf-8")
    assert "@container (max-width:759px){.lg-scroll{pointer-events:auto!important" in css
    assert ".lg-scroll{scrollbar-width:none}" in css
