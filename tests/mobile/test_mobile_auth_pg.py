"""Login do app (2FA, aparelho novo), refresh rotativo, revogação, cofre e autorização offline."""

from __future__ import annotations

import base64
import json

import pyotp
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.fernet import Fernet

from app.core.config import get_settings
from app.core.security import create_access_token as create_v1_token, get_password_hash
from app.models import MobileDevice, User
from app.services import authenticator as mfa
from tests.mobile.conftest import PASSWORD, auth, device, login


def _b64d(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


@pytest.fixture
def smtp(monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "smtp_host", "smtp.example.test")
    monkeypatch.setattr(settings, "smtp_from_email", "nao-responda@example.test")
    return settings


def test_wrong_password_is_refused_and_throttled(client, world):
    for _ in range(3):
        r = client.post("/api/m1/auth/login", json={"email": "ana@um.test", "password": "errada", "device": device()})
        assert r.status_code == 401 and r.json()["detail"]["code"] == "invalid_credentials"


def test_new_device_confirms_by_email_then_is_trusted(client, world, smtp):
    first = client.post("/api/m1/auth/login", json={"email": "ana@um.test", "password": PASSWORD, "device": device()}).json()
    assert first["status"] == "challenge" and first["stage"] == "email" and first["email_hint"].startswith("an")
    bad = client.post("/api/m1/auth/verify", json={"email": "ana@um.test", "challenge_token": first["challenge_token"],
                                                   "code": "000000", "device": device()})
    assert bad.status_code == 400
    session = client.post("/api/m1/auth/verify", json={"email": "ana@um.test", "challenge_token": first["challenge_token"],
                                                       "code": client.sent_codes[-1][1], "device": device()}).json()
    assert session["status"] == "authenticated"
    assert session["vault_key"] and session["refresh_token"]
    again = client.post("/api/m1/auth/login", json={"email": "ana@um.test", "password": PASSWORD, "device": device()}).json()
    assert again["status"] == "authenticated"
    assert again["vault_key"] == session["vault_key"]  # mesmo usuário no mesmo aparelho recupera o cofre
    other = client.post("/api/m1/auth/login", json={"email": "ana@um.test", "password": PASSWORD,
                                                    "device": device("outro-aparelho-0009")}).json()
    assert other["status"] == "challenge"


def test_authenticator_user_needs_totp(client, world, monkeypatch):
    monkeypatch.setattr(get_settings(), "totp_encryption_key", Fernet.generate_key().decode())
    with world.session() as db:
        user = db.get(User, world.ids["u1"])
        user.totp_secret_encrypted = mfa.new_encrypted_secret()
        user.totp_email_first = False
        db.commit()
        secret = mfa.decrypt_secret(user.totp_secret_encrypted)
    start = client.post("/api/m1/auth/login", json={"email": "ana@um.test", "password": PASSWORD, "device": device()}).json()
    assert start["status"] == "challenge" and start["stage"] == "totp"
    done = client.post("/api/m1/auth/verify", json={"email": "ana@um.test", "challenge_token": start["challenge_token"],
                                                    "code": pyotp.TOTP(secret).now(), "method": "totp", "device": device()})
    assert done.status_code == 200 and done.json()["status"] == "authenticated"


def test_refresh_rotates_and_reuse_revokes_the_family(client, world):
    s = login(client)
    r1 = client.post("/api/m1/auth/refresh", json={"refresh_token": s["refresh_token"]})
    assert r1.status_code == 200
    new = r1.json()
    assert new["refresh_token"] != s["refresh_token"] and new["grant"]
    reuse = client.post("/api/m1/auth/refresh", json={"refresh_token": s["refresh_token"]})
    assert reuse.status_code == 401 and reuse.json()["detail"]["code"] == "refresh_reused"
    after = client.post("/api/m1/auth/refresh", json={"refresh_token": new["refresh_token"]})
    assert after.status_code == 401  # a família toda caiu


def test_password_change_invalidates_refresh(client, world):
    s = login(client)
    with world.session() as db:
        db.get(User, world.ids["u1"]).hashed_password = get_password_hash("Outra-senha-456")
        db.commit()
    r = client.post("/api/m1/auth/refresh", json={"refresh_token": s["refresh_token"]})
    assert r.status_code == 401 and r.json()["detail"]["code"] == "credentials_changed"


def test_revoked_device_loses_access_and_vault_key(client, world):
    s = login(client)
    r = client.post(f"/api/m1/devices/{s['device_id']}/revoke", headers=auth(s))
    assert r.status_code == 200
    assert client.get("/api/m1/me", headers=auth(s)).json()["detail"]["code"] == "device_revoked"
    assert client.post("/api/m1/auth/refresh", json={"refresh_token": s["refresh_token"]}).status_code == 401
    again = login(client)
    assert again["vault_key"] != s["vault_key"]  # dados antigos do aparelho ficaram ilegíveis


def test_logout_keeps_vault_for_same_user(client, world):
    s = login(client)
    assert client.post("/api/m1/auth/logout", headers=auth(s)).status_code == 200
    assert client.post("/api/m1/auth/refresh", json={"refresh_token": s["refresh_token"]}).status_code == 401
    assert login(client)["vault_key"] == s["vault_key"]


def test_tokens_do_not_cross_between_api_versions(client, world):
    s = login(client)
    v1 = create_v1_token("ana@um.test")
    assert client.get("/api/m1/me", headers={"Authorization": f"Bearer {v1}"}).status_code == 401
    from app.core.deps import decode_token

    assert decode_token(s["access_token"]).get("sub") == str(world.ids["u1"])  # sub não é e-mail: v1 não acha usuário


def test_inactive_user_is_blocked(client, world):
    s = login(client)
    with world.session() as db:
        db.get(User, world.ids["u1"]).is_active = False
        db.commit()
    assert client.get("/api/m1/me", headers=auth(s)).status_code == 401


def test_offline_grant_is_signed_and_respects_org_limit(client, world):
    from app.models import MobileOrganizationSettings

    with world.session() as db:
        db.add(MobileOrganizationSettings(organization_id=world.ids["org1"], offline_days=30))
        db.commit()
    s = login(client)
    body, signature = s["grant"].split(".")
    public = Ed25519PublicKey.from_public_bytes(_b64d(s["grant_public_key"]))
    public.verify(_b64d(signature), _b64d(body))
    grant = json.loads(_b64d(body))
    assert grant["offline_days"] == 30 and grant["exp"] - grant["iat"] == 30 * 86400
    assert grant["farms"] == sorted([world.ids["f1"], world.ids["f1b"]])
    assert grant["modules"]["rainfall"] == {"read": True, "write": True}
    tampered = json.dumps({**grant, "farms": [world.ids["f2"]]}, sort_keys=True, separators=(",", ":")).encode()
    with pytest.raises(Exception):
        public.verify(_b64d(signature), tampered)


def test_reference_data_is_scoped_to_organization(client, world):
    s = login(client)
    data = client.get("/api/m1/reference", headers=auth(s)).json()
    assert {f["id"] for f in data["farms"]} == {world.ids["f1"], world.ids["f1b"]}
    assert {p["id"] for p in data["plots"]} == {world.ids["p1"]}


def test_device_rows_are_unique_per_installation(client, world):
    login(client)
    login(client)
    with world.session() as db:
        assert db.query(MobileDevice).count() == 1


def test_profile_photo_is_shared_with_the_web_and_private_to_the_user(client, world):
    s = login(client)
    assert client.get("/api/m1/me", headers=auth(s)).json()["user"]["avatar"] is None
    assert client.get("/api/m1/me/avatar", headers=auth(s)).status_code == 404
    assert client.put("/api/m1/me/avatar", content=b"x", headers={**auth(s), "Content-Type": "text/plain"}).status_code == 415
    assert client.put("/api/m1/me/avatar", content=b"", headers={**auth(s), "Content-Type": "image/jpeg"}).status_code == 422
    big = b"0" * (2 * 1024 * 1024 + 1)
    assert client.put("/api/m1/me/avatar", content=big, headers={**auth(s), "Content-Type": "image/jpeg"}).status_code == 413
    r = client.put("/api/m1/me/avatar", content=b"\xff\xd8foto", headers={**auth(s), "Content-Type": "image/jpeg"})
    assert r.status_code == 200 and r.json()["avatar"]
    assert client.get("/api/m1/me", headers=auth(s)).json()["user"]["avatar"] == r.json()["avatar"]
    got = client.get("/api/m1/me/avatar", headers=auth(s))
    assert got.content == b"\xff\xd8foto" and got.headers["content-type"] == "image/jpeg"
    assert got.headers["x-avatar-tag"] == r.json()["avatar"]
    assert client.get(f"/api/m1/me/avatar?known={r.json()['avatar']}", headers=auth(s)).status_code == 204
    with world.session() as db:
        assert db.get(User, world.ids["u1"]).avatar_data == b"\xff\xd8foto"  # a mesma coluna que o web usa
    assert client.put("/api/m1/me/avatar", content=b"x", headers={"Content-Type": "image/jpeg"}).status_code == 401
    assert client.delete("/api/m1/me/avatar", headers=auth(s)).json() == {"avatar": None}
    assert client.get("/api/m1/me/avatar", headers=auth(s)).status_code == 404
