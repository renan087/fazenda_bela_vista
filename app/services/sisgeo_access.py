"""Quem pode usar o SiSGeo (Análise de área): liberação geral e acesso provisório.

A liberação geral é a variável SISGEO_RELEASE. Com "todos", valem as regras comuns do SiSFarm: o módulo no plano da conta
e a página liberada para o usuário (conferidos nos middlewares, como em qualquer outra página).

O usuário marcado com ``sisgeo_only`` nas preferências entra direto em /sisgeo e não
abre nenhuma outra página do SiSFarm (nem a API nem o app). Quem cria e gerencia esses
acessos é o super admin, pela página Acessos do SiSGeo; a senha é gerada pelo sistema
(curta e fácil de digitar) e mostrada uma vez. Ela é provisória: no primeiro acesso a pessoa
cria a própria senha antes de abrir qualquer página.

O SiSGeo tem a sua porta de entrada (ENTRY), com as mesmas contas do SiSFarm. Quem entra por ela
vai para o SiSGeo; a sessão lembra a porta em DOOR para as telas seguintes (código, senha, aviso).
"""

from __future__ import annotations

import json
import re
import secrets
from datetime import date
from typing import Any

from sqlalchemy import inspect
from sqlalchemy.orm import Session

from app.core.security import get_password_hash
from app.models.user import User

FLAG = "sisgeo_only"
NEW_PASSWORD_FLAG = "sisgeo_new_password"
UPGRADED_FLAG = "sisgeo_upgraded"  # data em que o acesso virou conta própria do SiSFarm (sisgeo_upgrade.py)
HOME = "/sisgeo"
ENTRY = "/sisgeo/entrar"
NEW_PASSWORD_PATH = "/login/criar-senha"
NO_ACCESS_PATH = "/login/sem-sisgeo"
DOOR = "sisgeo_door"
MIN_PASSWORD = 8
ALLOWED_PREFIXES = (HOME, "/logout", "/login", "/static", "/favicon", "/api/scanner")  # scanner serve aos dois
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class SisgeoAccessError(ValueError):
    pass


def released() -> bool:
    """O SiSGeo está aberto a todos os clientes? Qualquer valor diferente de "todos" mantém fechado."""
    from app.core.config import get_settings

    return (get_settings().sisgeo_release or "").strip().lower() == "todos"


def _prefs(user: Any) -> dict:
    raw = getattr(user, "preferences_json", None) if user is not None else None
    try:
        data = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _save_prefs(user: User, data: dict) -> None:
    user.preferences_json = json.dumps(data, ensure_ascii=False, separators=(",", ":"))


def is_sisgeo_only(user: Any) -> bool:
    return _prefs(user).get(FLAG) is True


def needs_new_password(user: Any) -> bool:
    """Acesso do SiSGeo (mesmo já ampliado) que ainda usa a senha provisória gerada pelo sistema."""
    data = _prefs(user)
    return (data.get(FLAG) is True or bool(data.get(UPGRADED_FLAG))) and data.get(NEW_PASSWORD_FLAG) is True


def upgraded_on(user: Any) -> str:
    """Data (AAAA-MM-DD) em que o acesso do SiSGeo foi ampliado para o SiSFarm, ou vazio."""
    return str(_prefs(user).get(UPGRADED_FLAG) or "")


def mark_upgraded(user: User, on: date) -> None:
    data = _prefs(user)
    data.pop(FLAG, None)
    data[UPGRADED_FLAG] = on.isoformat()
    _save_prefs(user, data)


def open_to(user: Any) -> bool:
    """Aberto para esta pessoa? Antes da liberação geral, só para quem veio do SiSGeo e para as contas liberadas em Acessos."""
    return released() or bool(upgraded_on(user)) or in_released_account(user)


def account_released(db: Session, organization_id: int | None) -> bool:
    """A conta recebeu o SiSGeo pela página Acessos (sisgeo_accounts.py), fora do plano?"""
    from app.models.sisgeo_release import SisgeoRelease

    if not organization_id:
        return False
    return db.query(SisgeoRelease.id).filter(SisgeoRelease.organization_id == organization_id, SisgeoRelease.ended_at.is_(None)).first() is not None


def in_released_account(user: Any) -> bool:
    state = inspect(user, raiseerr=False)
    db = getattr(state, "session", None)
    return db is not None and not is_sisgeo_only(user) and account_released(db, user.organization_id)


def is_client(user: Any) -> bool:
    """Usa o SiSGeo como cliente: com as cotas e pela fila. O super admin é conferido por quem chama."""
    return released() or in_released_account(user)


def password_created(user: User) -> None:
    """A pessoa já tem a senha dela (criada no primeiro acesso ou pelo link do e-mail)."""
    data = _prefs(user)
    if data.pop(NEW_PASSWORD_FLAG, None) is not None:
        _save_prefs(user, data)


def can_open(db: Session, user: User) -> bool:
    """A conta abre o SiSGeo? As mesmas regras dos middlewares, para avisar com clareza antes de mandar para lá."""
    from app.core.admin_access import is_super_admin_email
    from app.core.path_access import required_access_for_web_path, required_permission_for_web_path
    from app.core.timezone import today_in_app_timezone
    from app.services.entitlements import compute_entitlements, plan_module_for_web_path
    from app.services.rbac_service import permission_codes_for_user

    if is_sisgeo_only(user) or is_super_admin_email(user.email):
        return True
    if not open_to(user):
        return False
    codes = permission_codes_for_user(db, user)
    if not all(code in codes for code in required_access_for_web_path(HOME, "GET", {}) or ()):
        return False
    plan = compute_entitlements(db, user.organization_id, today_in_app_timezone())
    return plan.module_allowed(required_permission_for_web_path(HOME)) and plan.module_allowed(plan_module_for_web_path(HOME))


def landing(db: Session, user: User) -> str:
    """Para onde vai quem entrou pela porta do SiSGeo."""
    if needs_new_password(user):
        return NEW_PASSWORD_PATH
    return HOME if can_open(db, user) else NO_ACCESS_PATH


def path_allowed(path: str) -> bool:
    path = path or "/"
    return any(path == p or path.startswith(p + "/") or path.startswith(p + "?") for p in ALLOWED_PREFIXES)


def new_password() -> str:
    """Senha curta e fácil de digitar: 'geo' + 4 números (ex.: geo4827)."""
    return "geo" + "".join(secrets.choice("23456789") for _ in range(4))


def _set_flag(user: User) -> None:
    data = _prefs(user)
    data[FLAG] = data[NEW_PASSWORD_FLAG] = True
    _save_prefs(user, data)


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
    _set_flag(user)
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
