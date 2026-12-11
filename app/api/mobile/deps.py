"""Dependências da API do app: usuário + aparelho autenticados e escopo atual."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import timedelta

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.orm import Session

from app.core.session import authenticator_session_version
from app.core.timezone import utc_now
from app.db.session import get_db
from app.models import MobileDevice, User
from app.services.mobile import auth as mobile_auth
from app.services.mobile import tokens
from app.services.mobile.scope import MobileScope, NoOrganization, compute_scope

bearer = HTTPBearer(auto_error=False)
NO_STORE = {"Cache-Control": "no-store"}


def api_error(status_code: int, code: str, message: str, **extra) -> HTTPException:
    return HTTPException(status_code=status_code, detail={"code": code, "message": message, **extra}, headers=NO_STORE)


def _unauthorized(code: str = "unauthorized", message: str = "Sessão expirada. Entre novamente.") -> HTTPException:
    exc = api_error(status.HTTP_401_UNAUTHORIZED, code, message)
    exc.headers = {**NO_STORE, "WWW-Authenticate": "Bearer"}
    return exc


def ensure_app_access(user: User) -> None:
    from app.services.sisgeo_access import is_sisgeo_only

    if is_sisgeo_only(user) or not mobile_auth.access_allowed(user):
        raise api_error(status.HTTP_403_FORBIDDEN, "app_not_enabled",
                        "O aplicativo ainda não está liberado para a sua conta. Use o SiSFarm pelo navegador.")


@dataclass
class MobileContext:
    user: User
    device: MobileDevice
    scope: MobileScope


def get_mobile_context(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: Session = Depends(get_db),
) -> MobileContext:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise _unauthorized()
    payload = tokens.decode_access_token(credentials.credentials)
    if not payload:
        raise _unauthorized()
    try:
        user_id = int(payload["sub"])
        device_id = uuid.UUID(payload["did"])
    except (KeyError, TypeError, ValueError):
        raise _unauthorized() from None
    user = db.get(User, user_id)
    if not user or not user.is_active:
        raise _unauthorized("user_inactive", "Usuário desativado. Fale com o administrador da fazenda.")
    ensure_app_access(user)
    if int(payload.get("mfa", 0)) != authenticator_session_version(user):
        raise _unauthorized("credentials_changed", "Suas credenciais mudaram. Entre novamente.")
    device = db.get(MobileDevice, device_id)
    if not device or device.user_id != user.id or device.revoked_at is not None:
        raise _unauthorized("device_revoked", "Este aparelho foi desconectado da sua conta.")
    try:
        scope = compute_scope(db, user)
    except NoOrganization:
        raise api_error(status.HTTP_403_FORBIDDEN, "no_organization", "Seu usuário não está vinculado a uma organização.") from None
    now = utc_now()
    if device.last_seen_at is None or now - tokens._aware(device.last_seen_at) > timedelta(minutes=5):
        device.last_seen_at = now
        db.commit()
    return MobileContext(user=user, device=device, scope=scope)
