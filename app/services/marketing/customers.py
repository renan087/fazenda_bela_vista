"""Liga os leads às organizações do SiSFarm e acerta a etapa: teste, assinante, em risco ou cancelou."""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.admin_access import is_super_admin_email
from app.models import (
    AssistantThread, Farm, FertilizationRecord, FinanceTransaction, HarvestRecord, NfeDraft, Organization,
    OrganizationAccessGrant, OrganizationSubscription, Plot, RainfallRecord, TeamWorker, User,
)
from app.models.marketing import MarketingLead
from app.models.organization_subscription_payment import OrganizationSubscriptionPayment
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import aware, now

RISK_DAYS = 10
TRIAL_REASON = "teste_gratis"


def _by_farm(model, column=None):
    """Organizações com algum registro em `model` (ligado à fazenda direto ou pelo talhão)."""
    if column is None:
        return lambda: select(Farm.organization_id).join(model, model.farm_id == Farm.id).distinct()
    return lambda: (select(Farm.organization_id).join(Plot, Plot.farm_id == Farm.id)
                    .join(model, column == Plot.id).distinct())


_USE_QUERIES = {
    "talhao": lambda: select(Farm.organization_id).join(Plot, Plot.farm_id == Farm.id).distinct(),
    "colheita": _by_farm(HarvestRecord, HarvestRecord.plot_id),
    "adubacao": _by_farm(FertilizationRecord, FertilizationRecord.plot_id),
    "chuva": _by_farm(RainfallRecord),
    "financeiro": _by_farm(FinanceTransaction),
    "equipe": lambda: select(TeamWorker.organization_id).distinct(),
    "nfe": lambda: select(NfeDraft.organization_id).distinct(),
    "pezinho": lambda: select(AssistantThread.organization_id).where(AssistantThread.organization_id.is_not(None)).distinct(),
}


class Facts:
    """Fatos das organizações que as réguas consultam (com cache durante uma rodada)."""

    def __init__(self, db: Session):
        self.db = db
        self._plots: dict[int, bool] = {}
        self._overdue: set[int] | None = None
        self._uses: dict[str, set[int]] = {}
        self._created: dict | None = None
        self._trials: dict | None = None

    def has_plot(self, lead: MarketingLead) -> bool:
        org_id = lead.organization_id
        if org_id is None:
            return False
        if org_id not in self._plots:
            self._plots[org_id] = bool(self.db.scalar(
                select(Plot.id).join(Farm, Farm.id == Plot.farm_id).where(Farm.organization_id == org_id).limit(1)))
        return self._plots[org_id]

    def overdue(self, lead: MarketingLead) -> bool:
        if lead.organization_id is None:
            return False
        if self._overdue is None:
            rows = self.db.execute(
                select(OrganizationSubscription.organization_id)
                .join(OrganizationSubscriptionPayment, OrganizationSubscriptionPayment.subscription_id == OrganizationSubscription.id)
                .where(OrganizationSubscription.is_current.is_(True), OrganizationSubscriptionPayment.status == "OVERDUE")
            ).all()
            self._overdue = {row[0] for row in rows}
        return lead.organization_id in self._overdue

    def uses(self, what: str) -> set[int]:
        """Organizações que já fizeram `what` no SiSFarm (chaves de USES em flows.py)."""
        if what not in self._uses:
            query = _USE_QUERIES.get(what)
            self._uses[what] = set(self.db.scalars(query()).all()) if query else set()
        return self._uses[what]

    def used(self, lead: MarketingLead, what: str) -> bool:
        return lead.organization_id is not None and lead.organization_id in self.uses(what)

    def trial_end(self, lead: MarketingLead):
        """Último dia do teste grátis em andamento da conta (None se não está em teste)."""
        if lead.organization_id is None:
            return None
        if self._trials is None:
            today = now().date()
            self._trials = {}
            for org_id, ends in self.db.execute(select(OrganizationAccessGrant.organization_id, OrganizationAccessGrant.ends_on).where(
                    OrganizationAccessGrant.reason == TRIAL_REASON, OrganizationAccessGrant.revoked_at.is_(None),
                    OrganizationAccessGrant.starts_on <= today, OrganizationAccessGrant.ends_on >= today)).all():
                self._trials[org_id] = max(ends, self._trials.get(org_id, ends))
        return self._trials.get(lead.organization_id)

    def account_created(self, lead: MarketingLead):
        if lead.organization_id is None:
            return None
        self.account_days(lead)
        return self._created.get(lead.organization_id)

    def account_days(self, lead: MarketingLead) -> int | None:
        """Dias desde que a conta (organização) da pessoa foi criada; None para quem não tem conta."""
        if lead.organization_id is None:
            return None
        if self._created is None:
            self._created = {oid: aware(at) for oid, at in self.db.execute(
                select(Organization.id, Organization.created_at)).all()}
        created = self._created.get(lead.organization_id)
        return None if created is None else (now() - created).days


def stage_for(db: Session, organization: Organization, user: User | None) -> tuple[str, str]:
    """Etapa da organização e o motivo, em linguagem simples."""
    today = now().date()
    if organization.archived_at is not None or not organization.is_active:
        return "cancelou", "Organização desativada"
    subscription = db.scalar(select(OrganizationSubscription).where(
        OrganizationSubscription.organization_id == organization.id, OrganizationSubscription.is_current.is_(True)))
    status = subscription.billing_status if subscription else None
    if status == "ACTIVE":
        last = aware(user.last_login_at) if user else None
        if last is not None and now() - last > timedelta(days=RISK_DAYS):
            return "risco", f"{(now() - last).days} dias sem entrar no SiSFarm"
        return "assinante", "Assinatura em dia"
    if status in ("INACTIVE", "DELETED"):
        return "cancelou", "Assinatura encerrada"
    grant = db.scalar(select(OrganizationAccessGrant).where(
        OrganizationAccessGrant.organization_id == organization.id,
        OrganizationAccessGrant.starts_on <= today, OrganizationAccessGrant.ends_on >= today,
    ).order_by(OrganizationAccessGrant.ends_on.desc()).limit(1))
    if grant is not None:
        return ("teste", "Teste grátis em andamento") if grant.reason == TRIAL_REASON else ("assinante", "Acesso liberado")
    return "lead", "Teste acabou sem assinatura"


def sync(db: Session) -> dict:
    """Cria ou atualiza um lead para cada organização (pelo responsável) e acerta a etapa."""
    summary = {"novos": 0, "mudaram": 0}
    organizations = db.scalars(select(Organization)).all()
    for organization in organizations:
        user = db.get(User, organization.primary_user_id) if organization.primary_user_id else None
        if user is None or not user.email or is_super_admin_email(user.email):
            continue
        lead = db.scalar(select(MarketingLead).where(MarketingLead.organization_id == organization.id))
        if lead is None:
            lead = lead_svc.by_email(db, user.email)
            if lead is not None and lead.organization_id is None:
                lead.organization_id = organization.id
        stage, reason = stage_for(db, organization, user)
        if lead is None:
            farm = db.scalar(select(Farm).where(Farm.organization_id == organization.id).order_by(Farm.id).limit(1))
            area = db.scalar(select(func.sum(Farm.total_area)).where(Farm.organization_id == organization.id))
            lead = MarketingLead(
                name=(user.name or user.email)[:120], email=user.email.strip().lower(), phone=user.phone,
                farm_name=(farm.name if farm else organization.name)[:160], source="cadastro", stage=stage,
                stage_changed_at=aware(organization.created_at) or now(), organization_id=organization.id,
                area_ha=round(float(area), 2) if area else None, created_at=aware(organization.created_at) or now(),
            )
            db.add(lead)
            db.flush()
            lead_svc.record(db, lead, "cadastro", "Conta criada no SiSFarm", organization.name, signal=False)
            summary["novos"] += 1
            continue
        if lead.stage != stage and lead_svc.set_stage(db, lead, stage, reason=reason):
            summary["mudaram"] += 1
    db.flush()
    return summary


def on_signup(db: Session, user: User, *, link_slug: str | None = None) -> MarketingLead:
    """Chamado logo depois do autocadastro: o lead passa a 'Em teste', com a origem do link (se houver)."""
    from app.services.marketing import links

    link = links.from_cookie(db, link_slug)
    lead = lead_svc.by_email(db, user.email) or db.scalar(
        select(MarketingLead).where(MarketingLead.organization_id == user.organization_id))
    if lead is None:
        lead = MarketingLead(name=(user.name or user.email)[:120], email=(user.email or "").strip().lower() or None,
                             phone=user.phone, source=link.source if link else "cadastro",
                             source_link_id=link.id if link else None, stage="lead", stage_changed_at=now(),
                             created_at=now())
        db.add(lead)
        db.flush()
    lead.organization_id = user.organization_id
    lead.farm_name = lead.farm_name or (user.organization.name if user.organization else None)
    lead.phone = lead.phone or user.phone
    if link is not None and lead.source in ("cadastro", "direto", "manual"):
        lead.source, lead.source_link_id = link.source, link.id
    lead_svc.set_stage(db, lead, "teste", reason="Fez o cadastro no site")
    lead_svc.record(db, lead, "teste", "Começou o teste grátis",
                    f"Veio pelo link /l/{link.slug}" if link else "Cadastro no site")
    return lead
