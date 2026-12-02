"""Liberação gradual do app por conta: decidida no servidor em cada acesso; produção sem lista = fechado."""

from __future__ import annotations

import pytest

from app.core.config import get_settings
from tests.mobile.conftest import PASSWORD, auth, device, login


@pytest.fixture
def config(monkeypatch):
    settings = get_settings()

    def apply(emails: str, environment: str = "production"):
        monkeypatch.setattr(settings, "mobile_allowed_emails", emails)
        monkeypatch.setattr(settings, "environment", environment)

    monkeypatch.delenv("RENDER", raising=False)
    return apply


def _try_login(client, email, password=PASSWORD):
    return client.post("/api/m1/auth/login", json={"email": email, "password": password, "device": device()})


def test_production_without_list_is_closed_and_does_not_reveal_accounts(client, world, config, monkeypatch):
    config("")
    r = _try_login(client, "ana@um.test")
    assert r.status_code == 403 and r.json()["detail"]["code"] == "app_not_enabled"
    assert _try_login(client, "ana@um.test", "senha-errada").json()["detail"]["code"] == "invalid_credentials"
    config("", "development")
    monkeypatch.setenv("RENDER", "true")  # no Render fecha mesmo se ENVIRONMENT estiver errado
    assert _try_login(client, "ana@um.test").status_code == 403


def test_only_listed_accounts_enter(client, world, config):
    config(" Ana@um.test , outra@x.test")
    assert _try_login(client, "ana@um.test").status_code == 200
    assert _try_login(client, "bia@dois.test").status_code == 403
    config("*")
    assert _try_login(client, "bia@dois.test").status_code == 200


def test_removing_from_list_cuts_open_session_and_readding_restores_it(client, world, config):
    config("ana@um.test")
    session = login(client)
    assert client.get("/api/m1/me", headers=auth(session)).status_code == 200
    config("outra@x.test")
    for path in ("/api/m1/me", "/api/m1/reference"):
        assert client.get(path, headers=auth(session)).status_code == 403
    assert client.post("/api/m1/sync/push", json={"ops": []}, headers=auth(session)).status_code == 403
    refresh = {"refresh_token": session["refresh_token"]}
    assert client.post("/api/m1/auth/refresh", json=refresh).status_code == 403
    config("ana@um.test")
    assert client.post("/api/m1/auth/refresh", json=refresh).status_code == 200
