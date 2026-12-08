"""Acesso por página do menu: catálogo, compatibilidade com papéis antigos e tela de Usuários."""

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core import access_pages as ap
from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token
from app.core.path_access import required_access_for_web_path
from app.db.base import Base
from app.db.session import get_db
from app.middleware import web_module_permission
from app.middleware.web_module_permission import WebModulePermissionMiddleware
from app.models import Organization, User
from app.services import audit_log_service
from app.services.rbac_service import ensure_organization_roles, permission_codes_for_user, sync_roles_from_admin_flag
from app.services.user_access import access_summary, default_access, save_user_access, user_access_state
from app.web import routes

ADMIN = "admin@acesso.example.test"
MEMBER = "membro@acesso.example.test"


def test_every_menu_page_has_a_group_and_paths():
    assert len(ap.PAGE_KEYS) == len(set(ap.PAGE_KEYS))
    for key in ap.PAGE_KEYS:
        assert ap.PAGE_GROUP[key] in ap.GROUP_LABEL
    assert ap.page_for_path("/producao/comercializacao/12/editar") == "comercializacao"
    assert ap.page_for_path("/producao/99") == "lotes"
    assert ap.page_for_path("/fertilizacao/agendamentos") == "agenda"
    assert ap.page_for_path("/fertilizacao/nova") == "adubacao"
    assert ap.page_for_path("/insumos/patrimonio/manutencoes") == "manutencoes"
    assert ap.page_for_path("/notas-fiscais/3") == "notas"
    assert ap.page_for_path("/assinatura-digital") == "assinatura_docs"


def test_required_access_by_page_and_group():
    assert required_access_for_web_path("/notas-fiscais") == ("pg.notas",)
    assert required_access_for_web_path("/producao/comercializacao/4/excluir", "POST") == (
        "pg.comercializacao", "pg.comercializacao.edit", "del.colheita")
    assert required_access_for_web_path("/minha-assinatura") == ("billing.manage",)
    assert required_access_for_web_path("/minha-assinatura/contratar", "POST") == ("billing.manage",)
    assert required_access_for_web_path("/usuarios") == ("users.manage",)
    assert required_access_for_web_path("/meu-perfil", "POST") == ("pg.inicio",)


def test_legacy_roles_keep_their_pages():
    codes = ap.expand_access_codes({"page.dashboard", "page.production", "write.production", "data.delete"})
    assert {"pg.lotes", "pg.notas", "pg.notas.edit", "pg.inicio", "del.colheita"} <= codes
    assert "pg.extrato" not in codes
    # Documentos não tinham permissão própria: continuam liberados para quem já entrava.
    assert {"pg.assinatura_docs", "pg.certificados"} <= codes
    assert "pg.balanco" in ap.expand_access_codes({"page.irrigation"})


def test_page_access_derives_legacy_codes():
    codes = ap.expand_access_codes({"pg.inicio", "pg.notas"})
    assert "page.production" in codes and "write.production" not in codes
    assert "pg.lotes" not in codes
    codes = ap.expand_access_codes({"pg.inicio", "pg.lotes", "pg.lotes.edit", "del.colheita"})
    assert {"page.production", "write.production", "data.delete", "page.mobile", "write.mobile"} <= codes


def test_codes_from_access_rules():
    levels = {key: 0 for key in ap.PAGE_KEYS}
    levels["lotes"] = 1
    codes = ap.codes_from_access(levels, ["team.values"], ["colheita", "financeiro"])
    assert "pg.inicio" in codes  # Início sempre liberado
    assert "del.colheita" not in codes  # excluir só onde edita
    assert "team.values" not in codes  # dinheiro da equipe só com Equipe liberada
    levels.update(lotes=2, equipe=1)
    codes = ap.codes_from_access(levels, ["team.values"], ["colheita"])
    assert {"del.colheita", "team.values", "pg.lotes.edit"} <= codes


def test_ready_profiles():
    keys = [p["key"] for p in ap.ACCESS_PROFILES]
    assert keys == ["gerente", "encarregado", "agronomia", "colheita", "financeiro", "consulta"]
    enc = ap.PROFILE_BY_KEY["encarregado"]
    assert enc["levels"]["extrato"] == 0 and enc["levels"]["equipe"] == 2 and not enc["team"]
    assert all(v == 1 for v in ap.PROFILE_BY_KEY["consulta"]["levels"].values())


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def access_app(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    settings = get_settings()
    monkeypatch.setattr(settings, "super_admin_email", "suporte@acesso.example.test")
    monkeypatch.setattr(audit_log_service, "SessionLocal", sessions)
    monkeypatch.setattr(web_module_permission, "SessionLocal", sessions)
    with sessions() as db:
        db.add(Organization(id=1, name="Fazenda", slug="fazenda"))
        db.add_all([
            User(id=1, organization_id=1, email=ADMIN, name="Ana Admin", hashed_password="x", is_admin=True),
            User(id=2, organization_id=1, email=MEMBER, name="José Aparecido", hashed_password="x"),
        ])
        db.commit()
        ensure_organization_roles(db, 1)
        sync_roles_from_admin_flag(db, db.get(User, 1))
        save_user_access(db, db.get(User, 2), default_access("encarregado"))

    def db_dependency():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(WebModulePermissionMiddleware)
    app.add_middleware(SessionMiddleware, secret_key="test-acesso")
    app.dependency_overrides[get_db] = db_dependency
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")

    @app.post("/test-session")
    def set_test_session(request: Request, email: str | None = None):
        request.session.clear()
        if email:
            request.session["user_email"] = email
        return {"csrf_token": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        yield client, sessions
    engine.dispose()


def test_saved_access_and_profile_summary(access_app):
    _, sessions = access_app
    with sessions() as db:
        member = db.get(User, 2)
        codes = permission_codes_for_user(db, member)
        assert "pg.equipe.edit" in codes and "pg.extrato" not in codes and "billing.manage" not in codes
        assert "page.finance" not in codes and "users.manage" not in codes
        state = user_access_state(db, member)
        assert state["profile"] == "encarregado"
        summary = access_summary(state)
        assert summary["label"] == "Encarregado de campo" and not summary["adjusted"]


def test_member_is_blocked_by_page_and_billing(access_app):
    client, _ = access_app
    client.post("/test-session", params={"email": MEMBER})
    for path in ("/minha-assinatura", "/gestao-financeira", "/notas-fiscais", "/usuarios"):
        response = client.get(path)
        assert response.status_code == 303, path
        assert response.headers["location"] == "/dashboard", path


def test_admin_saves_page_access_from_the_users_screen(access_app):
    client, sessions = access_app
    csrf = client.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    page = client.get("/usuarios")
    assert page.status_code == 200
    assert "José Aparecido" in page.text and "Encarregado de campo" in page.text
    form = {f"lv_{key}": "0" for key in ap.PAGE_KEYS}
    form.update(lv_lotes="2", lv_notas="1", lv_equipe="1")
    form.update(csrf_token=csrf, name="José Aparecido", email=MEMBER, is_active="true", profile="colheita",
                team=["team.values"], **{"del": ["colheita", "financeiro"]})
    response = client.post("/usuarios/2/editar", data=form)
    assert response.status_code == 303
    with sessions() as db:
        codes = permission_codes_for_user(db, db.get(User, 2))
    assert {"pg.inicio", "pg.lotes.edit", "pg.notas", "del.colheita", "team.values", "data.delete"} <= codes
    assert "pg.notas.edit" not in codes and "del.financeiro" not in codes and "pg.agenda" not in codes


def test_admin_toggles_active_with_confirmation_route(access_app):
    client, sessions = access_app
    csrf = client.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert client.post("/usuarios/2/ativo", data={"csrf_token": csrf, "active": ""}).status_code == 303
    with sessions() as db:
        assert db.get(User, 2).is_active is False
    client.post("/usuarios/1/ativo", data={"csrf_token": csrf, "active": ""})
    with sessions() as db:
        assert db.get(User, 1).is_active is True  # não desativa o próprio acesso
