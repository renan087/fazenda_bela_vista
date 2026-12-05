"""Conta de demonstração da Google Play: entra sem lista e sem código de aparelho novo, só na organização de demonstração."""

from __future__ import annotations

import pytest

from app.core.config import get_settings
from app.models import Organization
from app.services.mobile.auth import REVIEW_ORGANIZATION_SLUG
from tests.mobile.conftest import PASSWORD, device


@pytest.fixture
def production(monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "environment", "production")
    monkeypatch.setattr(settings, "mobile_allowed_emails", "")
    monkeypatch.setattr(settings, "smtp_host", "smtp.example.test")
    monkeypatch.setattr(settings, "smtp_from_email", "nao-responda@example.test")
    monkeypatch.delenv("RENDER", raising=False)
    return settings


def _login(client, email, installation="aparelho-revisao-0001"):
    return client.post("/api/m1/auth/login", json={"email": email, "password": PASSWORD, "device": device(installation)})


def _make_review_org(world, key="org2"):
    with world.sessions() as db:
        db.get(Organization, world.ids[key]).slug = REVIEW_ORGANIZATION_SLUG
        db.commit()


def test_review_account_enters_on_several_devices_without_email_code(client, world, production, monkeypatch):
    monkeypatch.setattr(production, "mobile_review_emails", "BIA@dois.test")
    assert _login(client, "bia@dois.test").status_code == 403  # organização comum: a lista sozinha não basta
    _make_review_org(world)
    for installation in ("aparelho-revisao-0001", "aparelho-revisao-0002"):
        body = _login(client, "bia@dois.test", installation).json()
        assert body["status"] == "authenticated"
    assert _login(client, "ana@um.test").status_code == 403  # contas reais continuam fechadas


def test_review_list_never_skips_checks_of_real_accounts(client, world, production, monkeypatch):
    monkeypatch.setattr(production, "mobile_review_emails", "ana@um.test")
    monkeypatch.setattr(production, "mobile_allowed_emails", "ana@um.test")
    body = _login(client, "ana@um.test").json()
    assert body["status"] == "challenge" and body["stage"] == "email"
