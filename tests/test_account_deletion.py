"""Página pública de exclusão de conta (Google Play / LGPD): explica sem login e recebe o pedido do próprio usuário."""

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import AccountDeletionRequest, Organization, User
from app.services import audit_log_service
from app.web import routes

EMAIL = "produtor@exclusao.example.test"


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def deletion_app(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    monkeypatch.setattr(get_settings(), "support_email", "equipe@exclusao.example.test")
    monkeypatch.setattr(audit_log_service, "SessionLocal", sessions)
    sent = []
    monkeypatch.setattr(routes, "send_plain_email", lambda to, subject, body, ctx: sent.append((to, subject)))
    with sessions() as db:
        db.add(Organization(id=1, name="Fazenda Exemplo", slug="fazenda-exemplo"))
        db.add(User(id=1, organization_id=1, email=EMAIL, name="Produtor", hashed_password="x"))
        db.commit()

    def db_dependency():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-exclusao")
    app.dependency_overrides[get_db] = db_dependency
    app.include_router(routes.router)

    @app.post("/test-session")
    def set_test_session(request: Request, email: str | None = None):
        request.session.clear()
        if email:
            request.session["user_email"] = email
        return {"csrf_token": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        yield client, sessions, sent
    engine.dispose()


def test_public_page_explains_how_to_delete_without_login(deletion_app):
    client, _, _ = deletion_app
    page = client.get("/excluir-conta")
    assert page.status_code == 200
    assert "Entrar no SiSFarm" in page.text and "O que é excluído" in page.text and "<form" not in page.text
    assert client.post("/excluir-conta", data={"csrf_token": "x", "confirm": "1"}).headers["location"] == "/login"


def test_logged_user_requests_deletion_once_and_team_is_notified(deletion_app):
    client, sessions, sent = deletion_app
    csrf = client.post("/test-session", params={"email": EMAIL}).json()["csrf_token"]
    assert f"Pedir a exclusão da conta {EMAIL}" in client.get("/excluir-conta").text

    unconfirmed = client.post("/excluir-conta", data={"csrf_token": csrf})
    assert unconfirmed.headers["location"] == "/excluir-conta?erro=confirmar"
    for _ in range(2):
        done = client.post("/excluir-conta", data={"csrf_token": csrf, "confirm": "1", "reason": "Vendi a fazenda"})
        assert done.headers["location"] == "/excluir-conta?enviado=1"

    with sessions() as db:
        items = db.query(AccountDeletionRequest).all()
        assert len(items) == 1 and items[0].status == "pendente" and items[0].reason == "Vendi a fazenda"
        assert items[0].organization_name == "Fazenda Exemplo"
    assert sorted(to for to, _ in sent) == ["equipe@exclusao.example.test", EMAIL]
    assert "já está em andamento" in client.get("/excluir-conta").text


def test_deletion_request_requires_csrf(deletion_app):
    client, _, _ = deletion_app
    client.post("/test-session", params={"email": EMAIL})
    assert client.post("/excluir-conta", data={"csrf_token": "errado", "confirm": "1"}).status_code == 403
