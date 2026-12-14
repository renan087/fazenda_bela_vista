"""Ampliar para o SiSFarm: um acesso só do SiSGeo vira a conta própria do cliente, com o mesmo e-mail e senha.

Os acessos do SiSGeo nascem dentro da organização do super admin. Por isso não basta tirar a marca ``sisgeo_only``:
a pessoa passaria a enxergar a fazenda dele. Aqui nasce uma organização nova, a pessoa vira a administradora dela e leva
os imóveis, clientes e laudos que ela mesma criou. Tudo em uma transação só: ou muda tudo, ou não muda nada.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models import Organization, OrganizationAccessGrant, SubscriptionPlan
from app.models.area_record import AreaClient, AreaClientDocument, AreaGleba, AreaProperty, AreaPropertyDocument, AreaSavedReport
from app.models.sisgeo_job import SisgeoJob
from app.models.user import User
from app.services import area_company, area_livestock, sisgeo_access
from app.services.access_grants import MAX_GRANT_DAYS, TRIAL_GRANT_REASON, GrantValidationError, create_grant
from app.services.commercial_audit import record_commercial_event
from app.services.sisgeo_access import SisgeoAccessError
from app.services.subscription_plans import SISGEO_MODULE, active_plans, plan_modules

TRIAL, UNTIL = "teste", "data"
_RECORDS = {"imoveis": AreaProperty, "clientes": AreaClient, "laudos": AreaSavedReport}


def _owned(query, model, organization_id: int | None, email: str):
    """O mesmo recorte de area_records.Scope: a organização e quem criou."""
    org = model.organization_id.is_(None) if organization_id is None else model.organization_id == organization_id
    return query.filter(org, func.lower(model.created_by) == (email or "").strip().lower())


def record_counts(db: Session, user: User) -> dict[str, int]:
    return {key: _owned(db.query(func.count(model.id)), model, user.organization_id, user.email).scalar() or 0 for key, model in _RECORDS.items()}


def options(db: Session, today: date) -> dict[str, Any]:
    """O que a tela oferece: planos ativos e os prazos possíveis."""
    from app.services.self_signup import TRIAL_DAYS

    plans = [{"id": p.id, "name": p.name, "text": p.description or "", "sisgeo": SISGEO_MODULE in plan_modules(p)} for p in active_plans(db)]
    return {"plans": plans, "trial_days": TRIAL_DAYS, "trial_until": (today + timedelta(days=TRIAL_DAYS)).isoformat(),
            "min_date": (today + timedelta(days=1)).isoformat(), "max_date": (today + timedelta(days=MAX_GRANT_DAYS)).isoformat(), "max_days": MAX_GRANT_DAYS}


def list_upgraded(db: Session) -> list[dict[str, Any]]:
    """Quem já foi ampliado, do mais recente para o mais antigo."""
    rows = db.query(User).filter(User.preferences_json.like(f"%{sisgeo_access.UPGRADED_FLAG}%")).all()
    out = []
    for user in rows:
        on = sisgeo_access.upgraded_on(user)
        if not on:
            continue
        org = db.get(Organization, user.organization_id) if user.organization_id else None
        out.append({"id": user.id, "name": user.name, "email": user.email, "farm": org.name if org else "", "on": on, "active": bool(user.is_active)})
    return sorted(out, key=lambda r: (r["on"], r["id"]), reverse=True)


def _ends_on(start: str, until: str, today: date) -> tuple[str, date]:
    from app.services.self_signup import TRIAL_DAYS

    if start == TRIAL:
        return TRIAL_GRANT_REASON, today + timedelta(days=TRIAL_DAYS)
    if start != UNTIL:
        raise SisgeoAccessError("Escolha como a conta começa.")
    try:
        end = date.fromisoformat((until or "").strip())
    except ValueError:
        raise SisgeoAccessError("Informe até quando o SiSFarm fica liberado.") from None
    if end <= today:
        raise SisgeoAccessError("A data precisa ser depois de hoje.")
    if (end - today).days > MAX_GRANT_DAYS:
        raise SisgeoAccessError(f"Dá para liberar por até {MAX_GRANT_DAYS} dias. Escolha uma data até {(today + timedelta(days=MAX_GRANT_DAYS)).strftime('%d/%m/%Y')}.")
    return "implantacao", end


def upgrade(db: Session, admin: User, user_id: int, *, farm: str, plan_id: Any, start: str, until: str, today: date) -> dict[str, Any]:
    from app.services.rbac_service import _clear_user_roles_in_organization, sync_roles_from_admin_flag
    from app.services.self_signup import _slugify, _unique

    user = db.query(User).filter(User.id == user_id, User.organization_id == admin.organization_id).with_for_update().first()
    if user is None or not sisgeo_access.is_sisgeo_only(user):
        raise SisgeoAccessError("Esse acesso não está mais na lista. Atualize a página.")
    if not user.is_active:
        raise SisgeoAccessError("Esse acesso está bloqueado. Libere antes de ampliar.")
    farm = " ".join((farm or "").split())
    if not 2 <= len(farm) <= 140:
        raise SisgeoAccessError("Informe o nome da fazenda ou empresa.")
    try:
        plan = db.get(SubscriptionPlan, int(plan_id))
    except (TypeError, ValueError):
        plan = None
    if plan is None or plan.status != "ativo":
        raise SisgeoAccessError("Escolha um plano ativo.")
    reason, ends_on = _ends_on(start, until, today)

    old_org = user.organization_id
    counts = record_counts(db, user)
    organization = Organization(name=farm, slug=_unique(db, Organization.slug, _slugify(farm), "-"), is_active=True)
    db.add(organization)
    db.flush()
    # Os PDFs do imóvel (CCIR, certidão do ITR) não têm dono próprio: vão com o imóvel.
    own_properties = _owned(db.query(AreaProperty.id), AreaProperty, old_org, user.email)
    db.query(AreaPropertyDocument).filter(AreaPropertyDocument.property_id.in_(own_properties)).update(
        {AreaPropertyDocument.organization_id: organization.id}, synchronize_session=False)
    for model in (*_RECORDS.values(), AreaGleba, AreaClientDocument, *area_livestock.MODELS, *area_company.MODELS):
        _owned(db.query(model), model, old_org, user.email).update({model.organization_id: organization.id}, synchronize_session=False)
    db.query(SisgeoJob).filter(SisgeoJob.user_id == user.id).update({SisgeoJob.organization_id: organization.id}, synchronize_session=False)

    if old_org:
        _clear_user_roles_in_organization(db, user.id, old_org)
    user.organization_id = organization.id
    user.is_admin = True
    user.job_title = None
    sisgeo_access.mark_upgraded(user, today)
    organization.primary_user_id = user.id
    try:
        grant: OrganizationAccessGrant = create_grant(
            db, organization_id=organization.id, reason=reason, justification="Acesso do SiSGeo ampliado para o SiSFarm.",
            ends_on=ends_on, today=today, plan_id=plan.id, user=admin,
        )
    except GrantValidationError as exc:
        raise SisgeoAccessError(str(exc)) from exc
    record_commercial_event(
        db, user=admin, organization_id=organization.id, resource="organizacao", resource_id=organization.id, action="ampliar_sisgeo", outcome="success",
        details={"usuario": {"id": user.id, "email": user.email}, "organizacao_anterior": old_org, "plano_id": plan.id, "liberacao_id": grant.id, "fim": ends_on, "levou": counts},
    )
    db.flush()
    # Grava tudo junto: o primeiro commit dos papéis leva a mudança inteira.
    sync_roles_from_admin_flag(db, user)
    db.commit()
    return {"id": user.id, "farm": farm, "plan": plan.name, "until": ends_on.isoformat(), "counts": counts}
