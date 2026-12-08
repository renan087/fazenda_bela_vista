"""Login do app com verificação em duas etapas, reaproveitando o mecanismo de desafios do web.

Regras:
- Quem usa aplicativo autenticador passa pelas mesmas etapas do web (e-mail antes, se escolheu).
- Quem tem 2FA por e-mail, e o super admin, recebem código por e-mail.
- Todo aparelho novo também confirma por e-mail no primeiro acesso: o app guarda sessão longa e
  dados offline, então um aparelho desconhecido nunca entra só com a senha.
- O desafio usa ``purpose="mobile_login"``: não interfere em um login web em andamento.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from sqlalchemy.orm import Session

from app.core.admin_access import is_super_admin_email
from app.core.config import get_settings
from app.core.security import hash_persistent_token
from app.core.session import authenticator_session_version
from app.core.timezone import utc_now
from app.models import MobileDevice, User
from app.services import authenticator as mfa
from app.services.mobile import tokens
from app.services.mobile.scope import compute_scope

MOBILE_CHALLENGE = "mobile_login"


@dataclass(frozen=True)
class DeviceInfo:
    installation_id: str
    name: str = ""
    platform: str = "android"
    os_version: str = ""
    app_version: str = ""


REVIEW_ORGANIZATION_SLUG = "demonstracao-google-play"


def _email_list(raw: str) -> set[str]:
    return {e.strip().lower() for e in (raw or "").split(",") if e.strip()}


def is_review_account(user: User) -> bool:
    """Conta de demonstração da Google Play (``MOBILE_REVIEW_EMAILS``).

    Só vale para a organização de demonstração, sem dados reais: um e-mail real posto na lista por engano
    não perde a confirmação de aparelho novo. Super admin nunca é conta de demonstração.
    """
    email = (user.email or "").strip().lower()
    if not email or email not in _email_list(get_settings().mobile_review_emails) or is_super_admin_email(email):
        return False
    organization = user.organization
    return organization is not None and organization.slug == REVIEW_ORGANIZATION_SLUG


def access_allowed(user: User) -> bool:
    """Liberação gradual do app, decidida no servidor a cada acesso (``MOBILE_ALLOWED_EMAILS``).

    Produção sem lista = fechado para todos; fora dela (desenvolvimento e testes), sem lista = aberto.
    A conta de demonstração da Google Play entra sempre (``is_review_account``).
    """
    if is_review_account(user):
        return True
    settings = get_settings()
    allowed = {e.strip().lower() for e in settings.mobile_allowed_emails.split(",") if e.strip()}
    if not allowed:
        return not (settings.is_production or os.environ.get("RENDER"))
    return "*" in allowed or (user.email or "").strip().lower() in allowed


def credential_stamp(user: User) -> str:
    return hash_persistent_token(f"mobile-cred:{user.id}:{user.hashed_password}:{authenticator_session_version(user)}")


def known_device(db: Session, user: User, installation_id: str) -> MobileDevice | None:
    return (
        db.query(MobileDevice)
        .filter(MobileDevice.user_id == user.id, MobileDevice.installation_id == installation_id)
        .first()
    )


def first_stage(db: Session, user: User, device: DeviceInfo) -> str | None:
    """Etapa inicial do desafio, ou None quando a senha basta (aparelho já confirmado, sem 2FA)."""
    if mfa.authenticator_login_required(user):
        return "email" if mfa.authenticator_preference(user) == "email_then_totp" else "totp"
    if user.is_two_factor_enabled or is_super_admin_email(user.email):
        return "email"
    existing = known_device(db, user, device.installation_id)
    trusted = existing is not None and existing.revoked_at is None and existing.vault_key_encrypted is not None
    if not trusted and new_device_check_enabled() and not is_review_account(user):
        return "email"
    return None


def new_device_check_enabled() -> bool:
    """Confirmação por e-mail de aparelho novo (precisa do envio de e-mail de segurança configurado)."""
    from app.services import email_delivery

    return bool(get_settings().mobile_new_device_email_check and email_delivery.ready("seguranca"))


def start_challenge(db: Session, user: User, stage: str) -> tuple[str, str | None]:
    """Cria o desafio e devolve (token, código por e-mail a enviar)."""
    _, token, email_code = mfa.start_challenge(db, user, MOBILE_CHALLENGE, stage=stage)
    return token, email_code


def read_challenge(db: Session, user: User, token: str):
    return mfa.read_challenge(db, user, MOBILE_CHALLENGE, token)


def needs_second_stage(user: User) -> bool:
    return mfa.authenticator_login_required(user)


def mask_email(email: str) -> str:
    name, _, domain = email.partition("@")
    visible = name[:2] if len(name) > 2 else name[:1]
    return f"{visible}{'•' * max(1, len(name) - len(visible))}@{domain}"


@dataclass(frozen=True)
class Session_:
    device: MobileDevice
    access_token: str
    expires_in: int
    refresh_token: str
    vault_key: str
    grant_token: str


def complete_login(db: Session, user: User, info: DeviceInfo) -> Session_:
    """Registra/reativa o aparelho e emite as credenciais. Quem chama faz o commit."""
    scope = compute_scope(db, user)
    device = known_device(db, user, info.installation_id)
    now = utc_now()
    if device is None:
        device = MobileDevice(user_id=user.id, installation_id=info.installation_id)
        db.add(device)
    elif device.revoked_at is not None:
        # Aparelho revogado volta como novo: a chave antiga foi destruída, dados antigos ficam ilegíveis.
        device.revoked_at = None
        device.revoked_reason = None
        device.vault_key_encrypted = None
    device.organization_id = scope.organization_id
    device.name = (info.name or "")[:120]
    device.platform = (info.platform or "android")[:16]
    device.os_version = (info.os_version or "")[:40]
    device.app_version = (info.app_version or "")[:40]
    device.last_seen_at = now
    device.credential_stamp = credential_stamp(user)
    db.flush()
    vault_key = tokens.ensure_vault_key(device)
    access, expires_in = tokens.create_access_token(user, device)
    refresh = tokens.issue_refresh_token(db, device)
    grant = tokens.issue_offline_grant(db, device, scope)
    return Session_(device, access, expires_in, refresh, vault_key, grant.token)
