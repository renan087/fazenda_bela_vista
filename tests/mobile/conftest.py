"""Infra dos testes do app mobile em PostgreSQL REAL (não SQLite, não mocks de banco).

Banco: ``SISFARM_TEST_PG_URL`` (padrão: postgresql+psycopg://localhost/sisfarm_test). O esquema
``public`` é recriado a cada sessão de testes; nunca aponte para um banco com dados reais.
Sem PostgreSQL disponível, estes testes são pulados (com o motivo no relatório).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app.core.security import get_password_hash
from app.db.base import Base
from app.db.migrations import run_migrations
from app.db.session import get_db
from app.models import Farm, Organization, Plot, User
from app.services.entitlements import Entitlements

PG_URL = os.environ.get("SISFARM_TEST_PG_URL", "postgresql+psycopg://localhost/sisfarm_test")
PASSWORD = "Senha-forte-123"
SAFE_DB_MARKERS = ("test", "ci")


def _connectable():
    if not any(marker in PG_URL.rsplit("/", 1)[-1] for marker in SAFE_DB_MARKERS):
        pytest.skip("SISFARM_TEST_PG_URL precisa apontar para um banco de teste (nome com 'test').")
    engine = create_engine(PG_URL, future=True, pool_size=10, max_overflow=10)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:  # pragma: no cover - depende do ambiente
        engine.dispose()
        pytest.skip(f"PostgreSQL de teste indisponível: {exc.__class__.__name__}")
    return engine


@pytest.fixture(scope="session")
def pg_engine():
    engine = _connectable()
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    Base.metadata.create_all(engine, tables=[t for t in Base.metadata.tables.values() if t.info.get("managed_by") != "alembic"])
    run_migrations(engine)
    yield engine
    engine.dispose()


def _reset(engine) -> None:
    with engine.begin() as conn:
        # Só nos testes: desliga gatilhos (inclusive o bloqueio de TRUNCATE) durante a limpeza.
        conn.execute(text("SET LOCAL session_replication_role = replica"))
        names = conn.execute(text(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename <> 'alembic_version'"
        )).scalars().all()
        conn.execute(text("TRUNCATE " + ", ".join(f'"{n}"' for n in names) + " RESTART IDENTITY CASCADE"))


@dataclass
class World:
    engine: object
    sessions: sessionmaker
    ids: dict = field(default_factory=dict)

    def session(self):
        return self.sessions()


@pytest.fixture
def world(pg_engine, monkeypatch):
    _reset(pg_engine)
    sessions = sessionmaker(bind=pg_engine, autoflush=False, expire_on_commit=False)
    w = World(pg_engine, sessions)
    with sessions() as db:
        org1 = Organization(name="Fazenda Um", slug="org-um")
        org2 = Organization(name="Fazenda Dois", slug="org-dois")
        db.add_all([org1, org2])
        db.flush()
        u1 = User(name="Ana", email="ana@um.test", hashed_password=get_password_hash(PASSWORD), organization_id=org1.id, is_admin=True)
        u2 = User(name="Bia", email="bia@dois.test", hashed_password=get_password_hash(PASSWORD), organization_id=org2.id, is_admin=True)
        db.add_all([u1, u2])
        db.flush()
        f1 = Farm(organization_id=org1.id, name="Bela Vista", location="MG", total_area=100)
        f1b = Farm(organization_id=org1.id, name="Santa Rita", location="MG", total_area=50)
        f2 = Farm(organization_id=org2.id, name="Outra", location="SP", total_area=10)
        db.add_all([f1, f1b, f2])
        db.flush()
        p1 = Plot(farm_id=f1.id, name="Talhão 1", area_hectares=10, plant_count=1000)
        p2 = Plot(farm_id=f2.id, name="Talhão X", area_hectares=5, plant_count=500)
        db.add_all([p1, p2])
        db.commit()
        w.ids = {"org1": org1.id, "org2": org2.id, "u1": u1.id, "u2": u2.id, "f1": f1.id, "f1b": f1b.id,
                 "f2": f2.id, "p1": p1.id, "p2": p2.id}
    # Plano: por padrão sem restrição; cada teste ajusta com set_entitlements / set_permissions.
    w.entitlements = {}
    w.permissions = {}
    from app.services.mobile import scope as scope_module

    def fake_entitlements(db, organization_id, today):
        return w.entitlements.get(organization_id, Entitlements(organization_id=organization_id, exempt=True))

    original_perms = scope_module.permission_codes_for_user

    def fake_permissions(db, user):
        if user.id in w.permissions:
            return frozenset(w.permissions[user.id])
        return original_perms(db, user)

    monkeypatch.setattr(scope_module, "compute_entitlements", fake_entitlements)
    monkeypatch.setattr(scope_module, "permission_codes_for_user", fake_permissions)
    monkeypatch.setattr("app.services.farm_plan_guard.compute_entitlements", fake_entitlements, raising=False)
    yield w


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def client(world, monkeypatch):
    from app.api.mobile.router import router

    sent_codes: list[tuple[str, str]] = []
    monkeypatch.setattr("app.api.mobile.router.send_access_code_email", lambda email, code: sent_codes.append((email, code)))

    def db_dependency():
        with world.sessions() as db:
            yield db

    app = FastAPI()
    app.dependency_overrides[get_db] = db_dependency
    app.include_router(router)
    c = LocalTestClient(app)
    c.sent_codes = sent_codes
    return c


def device(installation_id: str = "aparelho-teste-0001", **extra) -> dict:
    return {"installation_id": installation_id, "name": "Moto G", "platform": "android", "os_version": "14",
            "app_version": "0.1.0", **extra}


def login(client, email="ana@um.test", installation_id="aparelho-teste-0001") -> dict:
    response = client.post("/api/m1/auth/login", json={"email": email, "password": PASSWORD, "device": device(installation_id)})
    assert response.status_code == 200, response.text
    body = response.json()
    if body["status"] == "challenge":
        code = client.sent_codes[-1][1]
        response = client.post("/api/m1/auth/verify", json={"email": email, "challenge_token": body["challenge_token"],
                                                             "code": code, "device": device(installation_id)})
        assert response.status_code == 200, response.text
        body = response.json()
    assert body["status"] == "authenticated"
    return body


def auth(session: dict) -> dict:
    return {"Authorization": f"Bearer {session['access_token']}"}
