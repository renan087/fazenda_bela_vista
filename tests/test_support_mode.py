"""Modo suporte: o super admin entra em outra organização sem trocar o próprio cadastro."""

import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.core import support_session
from app.core.user_context import persist_user_context
from app.db.base import Base
from app.models import AuditLog, Farm, Organization, User
from app.web import routes

SUPER = "super@sisfarm.test"


def _request(session=None):
    return SimpleNamespace(session=session if session is not None else {}, headers={}, method="POST",
                           url=SimpleNamespace(path="/teste"), client=SimpleNamespace(host="127.0.0.1"))


@pytest.fixture
def ctx(monkeypatch):
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    db = Session(engine)
    own = Organization(name="SiSFarm", slug="sisfarm")
    client = Organization(name="Sítio Boa Esperança", slug="boa-esperanca")
    db.add_all([own, client])
    db.flush()
    admin = User(name="Super", email=SUPER, hashed_password="x", organization_id=own.id, is_active=True)
    other = User(name="Ana", email="ana@example.com", hashed_password="x", organization_id=client.id, is_active=True)
    db.add_all([admin, other, Farm(name="Fazenda do Cliente", location="Minas Gerais", total_area=10, organization_id=client.id)])
    db.commit()
    is_super = lambda email: (email or "").lower() == SUPER  # noqa: E731
    monkeypatch.setattr(support_session, "is_super_admin_email", is_super)
    monkeypatch.setattr(routes, "is_super_admin_email", is_super)
    monkeypatch.setattr(routes, "validate_csrf", lambda *args: None)
    monkeypatch.setattr(routes, "_require_super_admin", lambda request, user: None if is_super(user.email) else "negado")
    yield SimpleNamespace(engine=engine, db=db, own=own, client=client, admin=admin, other=other)
    db.close()


def _fresh_user(engine, email):
    db = Session(engine)
    return db, db.query(User).filter_by(email=email).one()


def test_entrar_trocar_organizacao_so_na_sessao_e_sair(ctx):
    request = _request()
    response = routes.enter_organization_support_action(ctx.client.id, request, "x", "ajudar a lançar a colheita", ctx.db, ctx.admin)
    assert response.headers["location"] == "/dashboard"
    assert request.session[support_session.SESSION_ORG_KEY] == ctx.client.id
    entrada = ctx.db.query(AuditLog).filter_by(event_type="suporte.entrar").one()
    assert entrada.organization_id == ctx.client.id and entrada.actor_email == SUPER
    assert json.loads(entrada.metadata_json)["motivo"] == "ajudar a lançar a colheita"

    # próxima requisição: o usuário carregado passa a estar na organização do cliente
    db, user = _fresh_user(ctx.engine, SUPER)
    org = support_session.apply_support_organization(request, db, user)
    assert org.id == ctx.client.id and user.organization_id == ctx.client.id and user.organization.name == "Sítio Boa Esperança"
    assert support_session.in_support(user) and support_session.real_organization_id(user) == ctx.own.id

    # commit e refresh no meio da requisição não devolvem a organização original nem gravam a troca
    farm_id = db.query(Farm.id).filter_by(organization_id=ctx.client.id).scalar()
    persist_user_context(request, db, user, farm_id, None)
    assert request.session["active_farm_id"] == farm_id
    user.name = "Super Admin"
    db.commit()
    db.refresh(user)
    assert user.organization_id == ctx.client.id
    check_db, stored = _fresh_user(ctx.engine, SUPER)
    assert stored.organization_id == ctx.own.id and stored.active_farm_id is None and stored.name == "Super Admin"
    check_db.close()

    # faixa no topo com o botão de sair
    html = routes.templates.env.get_template("partials/support_banner.html").render(
        support_mode={"organization": user.organization}, csrf_token="tok")
    assert "Modo suporte · Sítio Boa Esperança" in html and 'action="/suporte/sair"' in html

    routes.leave_organization_support_action(request, "x", db, user)
    assert support_session.SESSION_ORG_KEY not in request.session and "active_farm_id" not in request.session
    saida = db.query(AuditLog).filter_by(event_type="suporte.sair").one()
    assert saida.organization_id == ctx.client.id
    db.close()

    db, user = _fresh_user(ctx.engine, SUPER)
    assert support_session.apply_support_organization(request, db, user) is None
    assert user.organization_id == ctx.own.id
    db.close()


def test_so_super_admin_entra_e_sessao_de_outro_usuario_e_ignorada(ctx):
    request = _request()
    assert routes.enter_organization_support_action(ctx.own.id, request, "x", "", ctx.db, ctx.other) == "negado"
    assert support_session.SESSION_ORG_KEY not in request.session

    forged = _request({support_session.SESSION_ORG_KEY: ctx.own.id, support_session.SESSION_STARTED_KEY: time.time()})
    assert support_session.apply_support_organization(forged, ctx.db, ctx.other) is None
    assert ctx.other.organization_id == ctx.client.id and support_session.SESSION_ORG_KEY not in forged.session


def test_suporte_termina_sozinho_e_entrar_na_propria_organizacao_volta(ctx):
    old = time.time() - support_session.MAX_DURATION_SECONDS - 60
    request = _request({support_session.SESSION_ORG_KEY: ctx.client.id, support_session.SESSION_STARTED_KEY: old})
    assert support_session.apply_support_organization(request, ctx.db, ctx.admin) is None
    assert ctx.admin.organization_id == ctx.own.id and support_session.SESSION_ORG_KEY not in request.session

    request = _request()
    routes.enter_organization_support_action(ctx.client.id, request, "x", "", ctx.db, ctx.admin)
    db, user = _fresh_user(ctx.engine, SUPER)
    support_session.apply_support_organization(request, db, user)
    routes.enter_organization_support_action(ctx.own.id, request, "x", "", db, user)
    assert support_session.SESSION_ORG_KEY not in request.session
    db.close()


def test_organizacao_arquivada_ou_inexistente_encerra_o_suporte(ctx):
    request = _request({support_session.SESSION_ORG_KEY: 9999, support_session.SESSION_STARTED_KEY: time.time()})
    assert support_session.apply_support_organization(request, ctx.db, ctx.admin) is None
    assert support_session.SESSION_ORG_KEY not in request.session
    response = routes.enter_organization_support_action(9999, _request(), "x", "", ctx.db, ctx.admin)
    assert response.headers["location"] == "/organizacoes"


def test_sisgeo_em_suporte_ve_e_grava_como_usuario_da_organizacao(ctx):
    from app.services import area_records

    beto = User(name="Beto", email="beto@example.com", hashed_password="x", organization_id=ctx.client.id, is_active=True)
    ctx.db.add(beto)
    ctx.client.primary_user_id = ctx.other.id
    ctx.db.commit()
    area_records.save_client(ctx.db, area_records.Scope(ctx.client.id, "ana@example.com"), {"name": "Cliente da Ana"}, "ana@example.com")
    area_records.save_client(ctx.db, area_records.Scope(ctx.client.id, "beto@example.com"), {"name": "Cliente do Beto"}, "beto@example.com")
    ctx.db.commit()

    request = _request()
    routes.enter_organization_support_action(ctx.client.id, request, "x", "", ctx.db, ctx.admin)
    db, user = _fresh_user(ctx.engine, SUPER)
    support_session.apply_support_organization(request, db, user)
    # começa pelo responsável principal
    assert routes._sisgeo_email(user) == "ana@example.com"
    assert [c.name for c in area_records.list_clients(db, routes._area_scope(user))] == ["Cliente da Ana"]

    # trocar de usuário na faixa do topo
    routes.choose_support_user_action(request, "x", beto.id, "/sisgeo/clientes", db, user)
    assert db.query(AuditLog).filter_by(event_type="suporte.trocar_usuario").count() == 1
    db.close()
    db, user = _fresh_user(ctx.engine, SUPER)
    support_session.apply_support_organization(request, db, user)
    assert [c.name for c in area_records.list_clients(db, routes._area_scope(user))] == ["Cliente do Beto"]

    # o que o super admin cadastra aparece para o usuário escolhido
    area_records.save_client(db, routes._area_scope(user), {"name": "Feito no suporte"}, routes._sisgeo_email(user))
    db.commit()
    names = [c.name for c in area_records.list_clients(db, area_records.Scope(ctx.client.id, "beto@example.com"))]
    assert "Feito no suporte" in names

    # usuário de outra organização não pode ser escolhido
    routes.choose_support_user_action(request, "x", ctx.admin.id, "/sisgeo", db, user)
    assert request.session[support_session.SESSION_ACTING_KEY] == beto.id

    html = routes.templates.env.get_template("partials/support_banner.html").render(
        support_mode={"organization": user.organization, "acting": support_session.acting_user(user),
                      "members": support_session.organization_members(db, user.organization)}, csrf_token="tok")
    assert 'action="/suporte/usuario"' in html and "selected>Beto" in html
    db.close()

    # fora do suporte, o SiSGeo volta a usar o próprio e-mail
    assert routes._sisgeo_email(ctx.admin) == SUPER
