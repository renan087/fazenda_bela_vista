"""Quem pode usar o SiSGeo (Análise de área): liberação geral e acesso provisório.

A liberação geral é a variável SISGEO_RELEASE. Com "todos", valem as regras comuns do SiSFarm: o módulo no plano da conta
e a página liberada para o usuário (conferidos nos middlewares, como em qualquer outra página).

O usuário marcado com ``sisgeo_only`` nas preferências entra direto em /analise-area e não
abre nenhuma outra página do SiSFarm (nem a API nem o app). Quem cria e gerencia esses
acessos é o super admin, pela página Acessos do SiSGeo; a senha é gerada pelo sistema
(curta e fácil de digitar) e mostrada uma vez.
"""

from __future__ import annotations

import json
import re
import secrets
from typing import Any

from sqlalchemy.orm import Session

from app.core.security import get_password_hash
from app.models.user import User

FLAG = "sisgeo_only"
HOME = "/analise-area"
ALLOWED_PREFIXES = (HOME, "/logout", "/login", "/static", "/favicon")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class SisgeoAccessError(ValueError):
    pass


def released() -> bool:
    """O SiSGeo está aberto a todos os clientes? Qualquer valor diferente de "todos" mantém fechado."""
    from app.core.config import get_settings

    return (get_settings().sisgeo_release or "").strip().lower() == "todos"


def is_sisgeo_only(user: Any) -> bool:
    raw = getattr(user, "preferences_json", None) if user is not None else None
    if not raw:
        return False
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return False
    return isinstance(data, dict) and data.get(FLAG) is True


def path_allowed(path: str) -> bool:
    path = path or "/"
    return any(path == p or path.startswith(p + "/") or path.startswith(p + "?") for p in ALLOWED_PREFIXES)


def new_password() -> str:
    """Senha curta e fácil de digitar: 'geo' + 4 números (ex.: geo4827)."""
    return "geo" + "".join(secrets.choice("23456789") for _ in range(4))


def _set_flag(user: User) -> None:
    try:
        data = json.loads(user.preferences_json or "{}")
    except (TypeError, ValueError):
        data = {}
    if not isinstance(data, dict):
        data = {}
    data[FLAG] = True
    user.preferences_json = json.dumps(data, ensure_ascii=False, separators=(",", ":"))


def list_users(db: Session, organization_id: int | None) -> list[User]:
    rows = db.query(User).filter(User.organization_id == organization_id, User.preferences_json.isnot(None)).order_by(User.created_at.desc(), User.id.desc()).all()
    return [u for u in rows if is_sisgeo_only(u)]


def get_user(db: Session, organization_id: int | None, user_id: Any) -> User | None:
    try:
        uid = int(user_id)
    except (TypeError, ValueError):
        return None
    row = db.query(User).filter(User.id == uid, User.organization_id == organization_id).first()
    return row if row is not None and is_sisgeo_only(row) else None


def create_user(db: Session, creator: User, name: str, email: str) -> tuple[User, str]:
    name = (name or "").strip()
    email = (email or "").strip().lower()
    if len(name) < 2:
        raise SisgeoAccessError("Informe o nome de quem vai usar o acesso.")
    if not _EMAIL.match(email) or len(email) > 120:
        raise SisgeoAccessError("Informe um e-mail válido. Ele é o login do acesso.")
    if db.query(User).filter(User.email == email).first() is not None:
        raise SisgeoAccessError("Esse e-mail já tem acesso ao SiSFarm. Use outro e-mail para o acesso provisório.")
    password = new_password()
    user = User(name=name[:120], email=email, hashed_password=get_password_hash(password), is_active=True, is_admin=False,
                organization_id=creator.organization_id, job_title="Acesso provisório ao SiSGeo")
    _set_flag(user)
    db.add(user)
    db.flush()
    return user, password


def reset_password(db: Session, user: User) -> str:
    password = new_password()
    user.hashed_password = get_password_hash(password)
    db.flush()
    return password


def set_active(db: Session, user: User, active: bool) -> None:
    user.is_active = bool(active)
    db.flush()


def user_dict(user: User) -> dict[str, Any]:
    last = user.last_login_at
    created = user.created_at
    return {
        "id": user.id,
        "name": user.name,
        "email": user.email,
        "active": bool(user.is_active),
        "last_login": last.strftime("%d/%m/%Y %H:%M") if last else "",
        "created": created.strftime("%d/%m/%Y") if created else "",
    }
