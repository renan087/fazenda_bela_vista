from fastapi import Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.orm import Session

from app.core.admin_access import is_super_admin_email
from app.core.csrf import ensure_csrf_token
from app.core.support_session import apply_support_organization
from app.core.session import authenticator_session_matches, authenticator_session_version, clear_expired_session, touch_session_activity
from app.core.user_context import sync_user_context_from_preferences
from app.core.security import decode_token
from app.db.session import get_db
from app.models.user import User
from app.services.farm_plan_guard import bind_farm_plan_actor
from app.services.sisgeo_access import (
    ENTRY as SISGEO_ENTRY,
    HOME as SISGEO_HOME,
    NEW_PASSWORD_PATH,
    is_sisgeo_only,
    needs_new_password,
    path_allowed as sisgeo_path_allowed,
)

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token")


def get_current_user_api(
    token: str = Depends(oauth2_scheme),
    db: Session = Depends(get_db),
) -> User:
    payload = decode_token(token)
    email = payload.get("sub") if payload else None
    if not email:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token invalido",
            headers={"WWW-Authenticate": "Bearer"},
        )

    user = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Usuario nao encontrado ou inativo",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if (
        user.is_two_factor_enabled
        or (getattr(user, "totp_secret_encrypted", None) and not getattr(user, "totp_suspended", False))
        or is_super_admin_email(user.email)
    ):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Use o acesso web com verificação em duas etapas.")
    if is_sisgeo_only(user):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Este acesso é só para o SiSGeo, pelo navegador.")
    if payload.get("mfa_version", 0) != authenticator_session_version(user):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token revogado", headers={"WWW-Authenticate": "Bearer"})
    bind_farm_plan_actor(db, user)
    return user


def get_current_user_web(
    request: Request,
    db: Session = Depends(get_db),
) -> User:
    path = request.url.path
    entry = SISGEO_ENTRY if path == SISGEO_HOME or path.startswith(SISGEO_HOME + "/") else "/login"  # o SiSGeo tem a sua tela de entrada
    if clear_expired_session(request):
        raise HTTPException(status_code=status.HTTP_303_SEE_OTHER, headers={"Location": entry})

    email = request.session.get("user_email")
    if not email:
        raise HTTPException(status_code=status.HTTP_303_SEE_OTHER, headers={"Location": entry})

    user = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
    if not user or not authenticator_session_matches(request, user):
        request.session.clear()
        raise HTTPException(status_code=status.HTTP_303_SEE_OTHER, headers={"Location": entry})
    if is_sisgeo_only(user) and not sisgeo_path_allowed(path):
        raise HTTPException(status_code=status.HTTP_303_SEE_OTHER, headers={"Location": SISGEO_HOME})
    if needs_new_password(user) and path != NEW_PASSWORD_PATH:
        raise HTTPException(status_code=status.HTTP_303_SEE_OTHER, headers={"Location": NEW_PASSWORD_PATH})
    apply_support_organization(request, db, user)  # super admin em modo suporte: outra organização só nesta sessão
    sync_user_context_from_preferences(request, db, user)
    touch_session_activity(request)
    bind_farm_plan_actor(db, user)
    return user


def get_csrf_token(request: Request) -> str:
    return ensure_csrf_token(request)
