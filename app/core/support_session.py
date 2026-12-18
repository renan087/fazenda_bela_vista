"""Modo suporte: o super admin entra em outra organização sem trocar o próprio cadastro.

A organização visitada fica só na sessão do navegador. A cada requisição o usuário carregado
recebe essa organização *em memória* (``set_committed_value``), então nada é gravado no banco
e um ``commit``/``refresh`` no meio da requisição não devolve a organização original.
"""

from __future__ import annotations

import time

from fastapi import Request
from sqlalchemy import event
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value

from app.core.admin_access import is_super_admin_email
from app.models.organization import Organization
from app.models.user import User

SESSION_ORG_KEY = "support_organization_id"
SESSION_STARTED_KEY = "support_started_at"
SESSION_REASON_KEY = "support_reason"
MAX_DURATION_SECONDS = 8 * 60 * 60  # depois de 8 horas o suporte termina sozinho

_ORG_ATTR = "_support_organization"
_REAL_ORG_ATTR = "_support_real_organization_id"


def _reapply(target: User, *_args) -> None:
    org = target.__dict__.get(_ORG_ATTR)
    if org is None:
        return
    set_committed_value(target, "organization_id", org.id)
    set_committed_value(target, "organization", org)


_listeners_installed = False


def _install_listeners() -> None:
    global _listeners_installed
    if _listeners_installed:
        return
    # refresh/expire recarregam as colunas do banco: reaplica a organização do suporte.
    event.listen(User, "refresh", _reapply)
    event.listen(User, "refresh_flush", _reapply)
    _listeners_installed = True


def support_organization_id(request: Request) -> int | None:
    try:
        raw = request.session.get(SESSION_ORG_KEY)
    except AssertionError:
        return None
    try:
        return int(raw) if raw not in (None, "") else None
    except (TypeError, ValueError):
        return None


def start_support(request: Request, organization: Organization, reason: str = "") -> None:
    request.session[SESSION_ORG_KEY] = organization.id
    request.session[SESSION_STARTED_KEY] = int(time.time())
    request.session[SESSION_REASON_KEY] = (reason or "").strip()[:200]
    # fazenda e safra escolhidas são da conta anterior
    request.session.pop("active_farm_id", None)
    request.session.pop("active_season_id", None)


def stop_support(request: Request) -> None:
    for key in (SESSION_ORG_KEY, SESSION_STARTED_KEY, SESSION_REASON_KEY, "active_farm_id", "active_season_id"):
        request.session.pop(key, None)


def support_expired(request: Request, now: float | None = None) -> bool:
    started = request.session.get(SESSION_STARTED_KEY)
    try:
        started = float(started)
    except (TypeError, ValueError):
        return True
    return (now or time.time()) - started > MAX_DURATION_SECONDS


def apply_support_organization(request: Request, db: Session, user: User) -> Organization | None:
    """Troca, só nesta requisição e só em memória, a organização do super admin em suporte."""
    org_id = support_organization_id(request)
    if not org_id:
        return None
    if not is_super_admin_email(user.email) or support_expired(request):
        stop_support(request)
        return None
    org = db.get(Organization, org_id)
    if org is None or getattr(org, "archived_at", None) is not None:
        stop_support(request)
        return None
    _install_listeners()
    if _REAL_ORG_ATTR not in user.__dict__:
        user.__dict__[_REAL_ORG_ATTR] = user.organization_id
    user.__dict__[_ORG_ATTR] = org
    _reapply(user)
    return org


def in_support(user: User | None) -> bool:
    return bool(user is not None and user.__dict__.get(_ORG_ATTR) is not None)


def real_organization_id(user: User | None) -> int | None:
    if user is None:
        return None
    if _REAL_ORG_ATTR in user.__dict__:
        return user.__dict__[_REAL_ORG_ATTR]
    return user.organization_id
