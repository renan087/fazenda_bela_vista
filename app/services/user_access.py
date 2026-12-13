"""Acessos de cada usuário por página do menu (tela de Usuários).

Cada pessoa que não é administradora ganha um papel próprio (``acesso-usuario-<id>``) com os
códigos ``pg.*``, ``del.*`` e o dinheiro da Equipe. O nome do papel guarda o perfil pronto de
partida, só para mostrar na lista.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from app.core.access_pages import (
    ACCESS_GROUPS,
    ACCESS_PROFILES,
    EDIT,
    GROUP_KEYS,
    GROUP_LABEL,
    NONE,
    PAGE_GROUP,
    PAGE_KEYS,
    PROFILE_BY_KEY,
    PROFILE_BY_LABEL,
    SOON_PAGES,
    UNCOUNTED_PAGES,
    TEAM_MONEY,
    VIEW,
    access_from_codes,
    closest_profile,
    codes_from_access,
)
from app.core.admin_access import is_super_admin_email
from app.models import User
from app.models.rbac import Role
from app.services.rbac_service import (
    _sync_role_permissions,
    ensure_organization_roles,
    permission_codes_for_user,
    set_user_roles_for_organization,
    sync_roles_from_admin_flag,
)

PERSONAL_ROLE_PREFIX = "acesso-usuario-"


def personal_role_slug(user_id: int) -> str:
    return f"{PERSONAL_ROLE_PREFIX}{user_id}"


def is_admin_user(user: User) -> bool:
    return bool(user.is_admin or is_super_admin_email(user.email))


def _personal_role(db: Session, user: User) -> Role | None:
    return (
        db.query(Role)
        .filter(Role.organization_id == user.organization_id, Role.slug == personal_role_slug(user.id))
        .first()
    )


def parse_access_form(form) -> dict:
    """Lê o formulário da aba Acessos: lv_<página>=0|1|2, team=<código>, del=<grupo>, profile=<chave>."""
    levels: dict[str, int] = {}
    for key in PAGE_KEYS:
        try:
            levels[key] = max(NONE, min(EDIT, int(form.get(f"lv_{key}") or 0)))
        except (TypeError, ValueError):
            levels[key] = NONE
    return {
        "levels": levels,
        "team": [code for code in form.getlist("team") if code],
        "deletes": [group for group in form.getlist("del") if group in GROUP_LABEL],
        "profile": (form.get("profile") or "").strip(),
    }


def save_user_access(db: Session, user: User, access: dict) -> None:
    """Grava os acessos de quem não é administrador no papel pessoal (substitui os papéis antigos)."""
    if not user.organization_id:
        return
    if is_admin_user(user):
        sync_roles_from_admin_flag(db, user)
        return
    ensure_organization_roles(db, user.organization_id)
    codes = codes_from_access(access["levels"], access.get("team") or (), access.get("deletes") or ())
    profile = PROFILE_BY_KEY.get(access.get("profile") or "")
    if not profile:
        profile, _ = closest_profile(access["levels"], access.get("team") or ())
    role = _personal_role(db, user)
    if not role:
        role = Role(organization_id=user.organization_id, slug=personal_role_slug(user.id), name=profile["label"], is_system=False)
        db.add(role)
        db.flush()
    else:
        role.name = profile["label"]
    _sync_role_permissions(db, role, codes)
    db.commit()
    set_user_roles_for_organization(db, user, [role.id])


def default_access(profile_key: str = "encarregado") -> dict:
    profile = PROFILE_BY_KEY.get(profile_key) or ACCESS_PROFILES[1]
    return {"levels": dict(profile["levels"]), "team": list(profile["team"]), "deletes": [], "profile": profile["key"]}


def user_access_state(db: Session, user: User) -> dict:
    """Estado da aba Acessos para um usuário (níveis, dinheiro da equipe, exclusões e perfil)."""
    if is_admin_user(user):
        state = default_access("gerente")
        state["deletes"] = list(GROUP_KEYS)
        return state
    state = access_from_codes(permission_codes_for_user(db, user))
    role = _personal_role(db, user)
    profile = PROFILE_BY_LABEL.get(role.name) if role else None
    if not profile:
        profile, _ = closest_profile(state["levels"], state["team"])
    state["profile"] = profile["key"]
    return state


def soon_pages(viewer: User | None = None) -> frozenset[str]:
    """Páginas que aparecem com “Em breve”: as fixas e o SiSGeo enquanto não é liberado para todos ou para a conta de quem vê."""
    from app.services.sisgeo_access import open_to

    return SOON_PAGES if open_to(viewer) else SOON_PAGES | {"sisgeo"}


def access_summary(state: dict, *, admin: bool = False, viewer: User | None = None) -> dict:
    """Resumo curto para a lista e o painel lateral."""
    levels = state["levels"]
    soon = soon_pages(viewer)
    pages = [key for key in PAGE_KEYS if key not in soon]
    seen = sum(1 for key in pages if levels.get(key, 0) >= VIEW)
    edits = sum(1 for key in pages if levels.get(key, 0) >= EDIT)
    if admin:
        return {"label": "Administrador", "sub": "Acesso total", "pages": len(pages), "edits": len(pages), "rows": [
            {"a": "Todas as páginas", "b": "Ver, editar e excluir"}], "note": "Administrador vê e edita tudo, inclusive usuários e a assinatura."}
    profile = PROFILE_BY_KEY.get(state.get("profile") or "") or closest_profile(levels, state["team"])[0]
    diff = _profile_diff(profile, state)
    label = profile["label"]
    sub = f"{seen} páginas · " + (f"edita {edits}" if edits else "só ver") if seen else "Sem acesso"
    rows = []
    none_groups = []
    for group, group_label, items in ACCESS_GROUPS:
        keys = [key for key, *_ in items if key not in soon]
        v = sum(1 for key in keys if levels.get(key, 0) >= VIEW)
        e = sum(1 for key in keys if levels.get(key, 0) >= EDIT)
        if not v:
            none_groups.append(group_label)
            continue
        if e == len(keys):
            text = "Ver e editar"
        elif e:
            text = f"Vê {v} · edita {e}"
        elif v == len(keys):
            text = "Só ver"
        else:
            text = f"Vê {v} de {len(keys)}"
        if group in state.get("deletes", []):
            text += " · exclui"
        rows.append({"a": group_label, "b": text})
    if none_groups:
        rows.append({"a": ", ".join(none_groups), "b": "Sem acesso"})
    note = ""
    if levels.get("equipe", 0) >= VIEW:
        money = [label for code, label, _ in TEAM_MONEY if code in state["team"]]
        note = "Equipe e diárias: " + (", ".join(m.lower() for m in money) if money else
                                       ("aponta o dia, sem ver valores" if levels["equipe"] >= EDIT else "só consulta, sem ver valores")) + "."
    return {"label": label, "adjusted": diff > 0, "sub": sub, "pages": seen, "edits": edits, "rows": rows, "note": note}


def _profile_diff(profile: dict, state: dict) -> int:
    team = set(state["team"])
    return sum(1 for key in PAGE_KEYS if key not in UNCOUNTED_PAGES and state["levels"].get(key, 0) != profile["levels"][key]) + sum(
        1 for code, _, _ in TEAM_MONEY if (code in team) != (code in profile["team"])
    )


def access_catalog_for_ui(viewer: User | None = None) -> dict:
    """Catálogo enviado à tela (grupos, páginas, perfis e dinheiro da equipe)."""
    soon = soon_pages(viewer)
    return {
        "groups": [
            {"key": group, "label": label, "pages": [
                {"key": key, "label": page_label, "soon": key in soon} for key, page_label, _, _ in pages]}
            for group, label, pages in ACCESS_GROUPS
        ],
        "profiles": [
            {"key": p["key"], "label": p["label"], "desc": p["desc"], "levels": p["levels"], "team": list(p["team"])}
            for p in ACCESS_PROFILES
        ],
        "team": [{"code": code, "label": label, "sub": sub} for code, label, sub in TEAM_MONEY],
    }


def delete_personal_role(db: Session, organization_id: int, user_id: int) -> None:
    role = db.query(Role).filter(Role.organization_id == organization_id, Role.slug == personal_role_slug(user_id)).first()
    if role:
        db.delete(role)
        db.commit()


__all__ = [
    "PAGE_GROUP",
    "access_catalog_for_ui",
    "access_summary",
    "default_access",
    "delete_personal_role",
    "is_admin_user",
    "parse_access_form",
    "save_user_access",
    "user_access_state",
]
