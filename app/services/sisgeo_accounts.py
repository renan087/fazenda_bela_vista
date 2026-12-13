"""Liberar o SiSGeo para uma conta que já usa o SiSFarm, sem criar versão de plano nem mexer na cobrança.

A liberação vale para a conta inteira e abre as duas travas que dependem de nós: a geral (SISGEO_RELEASE) e o módulo do plano.
O resto continua igual: a situação da assinatura, a permissão da página para cada usuário e as cotas de análises.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, joinedload

from app.core.timezone import format_app_datetime
from app.models import Organization, SisgeoRelease, User
from app.services import sisgeo_access
from app.services.commercial_audit import record_commercial_event
from app.services.entitlements import compute_entitlements
from app.services.sisgeo_access import SisgeoAccessError
from app.services.subscription_plans import SISGEO_MODULE


def _owner(org: Organization, users: list[User]) -> User | None:
    """Quem responde pela conta: o responsável marcado ou o primeiro administrador ativo."""
    active = [u for u in users if u.is_active and not sisgeo_access.is_sisgeo_only(u)]
    return next((u for u in active if u.id == org.primary_user_id), None) or next((u for u in active if u.is_admin), None) or next(iter(active), None)


def lists(db: Session, today: date) -> dict[str, list[dict[str, Any]]]:
    """Contas com o SiSGeo liberado e contas que ainda podem receber."""
    orgs = db.query(Organization).filter(Organization.archived_at.is_(None), Organization.is_active.is_(True)).order_by(Organization.name, Organization.id).all()
    users: dict[int, list[User]] = {}
    for row in db.query(User).filter(User.organization_id.in_([o.id for o in orgs])).order_by(User.id):
        users.setdefault(row.organization_id, []).append(row)
    open_rows = {r.organization_id: r for r in db.query(SisgeoRelease).filter(SisgeoRelease.ended_at.is_(None))}
    released, options = [], []
    for org in orgs:
        owner = _owner(org, users.get(org.id, []))
        release = open_rows.get(org.id)
        if owner is None and release is None:
            continue  # conta sem ninguém para usar
        plan = compute_entitlements(db, org.id, today)
        item = {"id": org.id, "name": org.name, "owner": owner.name if owner else "", "email": owner.email if owner else "",
                "plan": "Conta interna" if plan.exempt else plan.plan_name or ("Teste grátis" if plan.billing_state == "teste" else "Sem plano"),
                "stopped": plan.read_only}
        if release is not None:
            released.append({**item, "on": format_app_datetime(release.created_at, "%d/%m/%Y")})
        elif not (sisgeo_access.released() and plan.module_allowed(SISGEO_MODULE)):  # quem já tem pelo plano não precisa
            options.append(item)
    return {"accounts": released, "account_options": options}


def release(db: Session, admin: User, organization_id: int, today: date) -> dict[str, Any]:
    org = db.query(Organization).filter(Organization.id == organization_id, Organization.archived_at.is_(None), Organization.is_active.is_(True)).first()
    if org is None:
        raise SisgeoAccessError("Essa conta não foi encontrada. Atualize a página.")
    if sisgeo_access.account_released(db, org.id):
        raise SisgeoAccessError("Essa conta já está com o SiSGeo liberado.")
    if sisgeo_access.released() and compute_entitlements(db, org.id, today).module_allowed(SISGEO_MODULE):
        raise SisgeoAccessError("Essa conta já tem o SiSGeo pelo plano.")
    row = SisgeoRelease(organization_id=org.id, created_by_email=admin.email)
    db.add(row)
    try:
        db.flush()
    except IntegrityError:  # dois cliques ao mesmo tempo
        db.rollback()
        raise SisgeoAccessError("Essa conta já está com o SiSGeo liberado.") from None
    _audit(db, admin, row, "liberar_sisgeo")
    return {"id": org.id, "name": org.name}


def end(db: Session, admin: User, organization_id: int) -> None:
    row = db.query(SisgeoRelease).options(joinedload(SisgeoRelease.organization)).filter(
        SisgeoRelease.organization_id == organization_id, SisgeoRelease.ended_at.is_(None)).first()
    if row is None:
        raise SisgeoAccessError("Essa liberação já foi encerrada. Atualize a página.")
    row.ended_at = datetime.now(timezone.utc)
    row.ended_by_email = admin.email
    db.flush()
    _audit(db, admin, row, "encerrar_sisgeo")


def _audit(db: Session, admin: User, row: SisgeoRelease, action: str) -> None:
    record_commercial_event(db, user=admin, organization_id=row.organization_id, resource="organizacao", resource_id=row.organization_id,
                            action=action, outcome="success", details={"liberacao_sisgeo_id": row.id})
