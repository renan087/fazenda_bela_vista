"""Catalogo de planos comerciais do SiSFarm.

Regras:
- um plano e uma familia (``code``) com versoes numeradas;
- versao com assinaturas nao muda condicoes comerciais (precos, limites, modulos, teste gratis);
  para mudar, cria-se nova versao e os assinantes atuais mantem o que contrataram;
- ao ativar uma versao, a versao ativa anterior da mesma familia e arquivada;
- planos usados por assinaturas nunca sao excluidos, apenas arquivados.
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.core import permissions_catalog as perms
from app.models import OrganizationSubscription, SubscriptionPlan

# Ciclo Asaas -> (rotulo, meses, coluna de preco)
SUBSCRIPTION_CYCLES: dict[str, tuple[str, int, str]] = {
    "MONTHLY": ("Mensal", 1, "price_monthly"),
    "QUARTERLY": ("Trimestral", 3, "price_quarterly"),
    "SEMIANNUALLY": ("Semestral", 6, "price_semiannual"),
    "YEARLY": ("Anual", 12, "price_yearly"),
}
CYCLE_UNIT_LABELS = {"MONTHLY": "mês", "QUARTERLY": "trimestre", "SEMIANNUALLY": "semestre", "YEARLY": "ano"}

PLAN_STATUSES = {"rascunho": "Rascunho", "ativo": "Ativo", "arquivado": "Arquivado"}

# Modulos comercializaveis (o dashboard e o perfil sempre fazem parte).
PLAN_MODULES: tuple[tuple[str, str], ...] = (
    (perms.PAGE_PRODUCTIVE_UNIT, "Fazendas, safras e setores"),
    (perms.PAGE_MAP, "Mapa da fazenda"),
    (perms.PAGE_OPERATIONS, "Fertilização e recomendações"),
    (perms.PAGE_AGENDA, "Agenda de fertilização"),
    (perms.PAGE_INPUTS, "Insumos e estoque"),
    (perms.PAGE_ASSETS, "Patrimônio e manutenção"),
    (perms.PAGE_FINANCE, "Gestão financeira"),
    (perms.PAGE_PRODUCTION, "Colheita e comercialização"),
    (perms.PAGE_VARIETIES, "Variedades"),
    (perms.PAGE_IRRIGATION, "Irrigação"),
    (perms.PAGE_RAINFALL, "Pluviometria"),
    (perms.PAGE_PESTS, "Pragas e doenças"),
    (perms.PAGE_SOIL, "Análise de solo"),
    (perms.PAGE_AGRONOMIC, "Perfil agronômico"),
    (perms.PAGE_MOBILE, "Campo mobile"),
    (perms.PAGE_TEAM, "Equipe e diárias"),
    ("plan.nfe", "Notas fiscais (NF-e)"),
    ("plan.documents", "Assinatura de documentos"),
    ("plan.certificates", "Central de certificados"),
    ("plan.assistant", "Assistente Pezinho (web)"),
    ("plan.whatsapp", "Pezinho no WhatsApp"),
    ("plan.livestock", "Pecuária (rebanho e pastos)"),
    ("plan.sisgeo", "SiSGeo (análise de área)"),
)
PLAN_MODULE_CODES = frozenset(code for code, _ in PLAN_MODULES)
# Modulos que so existem no plano (a permissao do usuario vem do modulo da pagina, ex.: NF-e usa Colheita).
# Planos gravados antes deles (sem o marcador de recursos) continuam com eles liberados.
PLAN_ONLY_MODULES = ("plan.nfe", "plan.documents", "plan.certificates", "plan.assistant", "plan.whatsapp")
SISGEO_MODULE = "plan.sisgeo"
SISGEO_MARKER = "sisgeo:v1"  # planos gravados antes do SiSGeo (sem o marcador) ja vem com ele, para atender todos os clientes
# Grupos do formulario de planos, na ordem do menu lateral.
PLAN_MODULE_GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Propriedade", (perms.PAGE_PRODUCTIVE_UNIT, perms.PAGE_MAP, perms.PAGE_VARIETIES, perms.PAGE_AGRONOMIC, perms.PAGE_TEAM, "plan.sisgeo")),
    ("Lavoura", (perms.PAGE_OPERATIONS, perms.PAGE_AGENDA, perms.PAGE_SOIL, perms.PAGE_PESTS)),
    ("Clima e água", (perms.PAGE_RAINFALL, perms.PAGE_IRRIGATION)),
    ("Colheita e venda", (perms.PAGE_PRODUCTION, "plan.nfe")),
    ("Insumos e máquinas", (perms.PAGE_INPUTS, perms.PAGE_ASSETS)),
    ("Financeiro", (perms.PAGE_FINANCE,)),
    ("Documentos", ("plan.documents", "plan.certificates")),
    ("Campo e Pezinho", (perms.PAGE_MOBILE, "plan.assistant", "plan.whatsapp")),
    ("Pecuária", ("plan.livestock",)),
)

# Recursos avancados dentro de um modulo: o plano pode ter o modulo e nao ter o recurso.
# (codigo, rotulo, modulo ao qual pertence). Planos gravados antes desta lista (sem o marcador)
# liberam todos os recursos dos modulos que ja tinham, para ninguem perder o que contratou.
PLAN_FEATURES: tuple[tuple[str, str, str], ...] = (
    ("soil_ai_import", "Leitura de laudo de solo por IA", perms.PAGE_SOIL),
    ("cupping_full", "Prova de xícara (análise sensorial)", perms.PAGE_PRODUCTION),
    ("pest_rounds", "Rondas de monitoramento de pragas", perms.PAGE_PESTS),
    ("preventive_maintenance", "Manutenção preventiva de máquinas", perms.PAGE_ASSETS),
)
PLAN_FEATURE_CODES = frozenset(code for code, _, _ in PLAN_FEATURES)
PLAN_FEATURE_LABELS = {code: label for code, label, _ in PLAN_FEATURES}
FEATURES_MARKER = "recursos:v1"
FEATURE_PITCH = {
    "soil_ai_import": "Mande a foto ou o PDF do laudo e o SiSFarm preenche os números para você só conferir.",
    "cupping_full": "Registre a prova de xícara com nota, atributos e sabores, e use a qualidade para negociar melhor.",
    "pest_rounds": "Planeje rondas no escritório e faça o monitoramento de pragas pelo celular, talhão por talhão.",
    "preventive_maintenance": "Controle horímetro e revisões das máquinas e receba aviso antes da manutenção vencer.",
}

# Icones do plano (traco SVG 24x24, stroke=currentColor). Codigo -> (rotulo, conteudo do SVG).
PLAN_ICONS: dict[str, tuple[str, str]] = {
    "sprout": ("Broto", '<path d="M12 21v-9"/><path d="M12 12c0-4 3-7 8-7 0 4-3 7-8 7Z"/><path d="M12 14c0-3-2.5-5.5-7-5.5 0 3 2.5 5.5 7 5.5Z"/>'),
    "leaf": ("Folha", '<path d="M5 19c8 0 14-6 14-14-8 0-14 6-14 14Z"/><path d="M5 19 13 11"/>'),
    "coffee": ("Grão de café", '<ellipse cx="12" cy="12" rx="6.5" ry="8.5" transform="rotate(35 12 12)"/><path d="M8.5 6.5c3 2.5 4 7.5 7 11"/>'),
    "tree": ("Árvore", '<path d="M12 22v-6"/><path d="M12 16c-4 0-7-2.5-7-6a7 7 0 0 1 14 0c0 3.5-3 6-7 6Z"/>'),
    "tractor": ("Trator", '<circle cx="7" cy="16" r="4"/><circle cx="18" cy="17" r="3"/><path d="M3 12V6h7l2 6h6l2 3"/><path d="M10 6v6"/>'),
    "star": ("Estrela", '<path d="m12 3 2.7 5.6 6.1.9-4.4 4.3 1 6.1L12 17l-5.4 2.9 1-6.1-4.4-4.3 6.1-.9L12 3Z"/>'),
    "crown": ("Coroa", '<path d="m3 7 4.5 4L12 5l4.5 6L21 7l-2 11H5L3 7Z"/>'),
    "diamond": ("Diamante", '<path d="M6 3h12l3 6-9 12L3 9l3-6Z"/><path d="M3 9h18"/><path d="m9 3 3 6 3-6"/>'),
    "sun": ("Sol", '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>'),
    "shield": ("Escudo", '<path d="M12 3 4 6v6c0 5 3.5 8 8 9 4.5-1 8-4 8-9V6l-8-3Z"/><path d="m9 12 2 2 4-4"/>'),
}
DEFAULT_PLAN_ICON = "crown"


def plan_icon_svg(code: str | None, css_class: str = "h-5 w-5") -> str:
    """SVG do icone do plano (seguro para Markup: conteudo fixo do catalogo)."""
    _, body = PLAN_ICONS.get(code or "", PLAN_ICONS[DEFAULT_PLAN_ICON])
    return f'<svg class="{css_class}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">{body}</svg>'
_MAX_PRICE = Decimal("10000000000")


class PlanValidationError(ValueError):
    pass


@dataclass
class PlanForm:
    name: str
    description: str | None
    prices: dict[str, Decimal | None]
    max_farms: int | None
    max_users: int | None
    max_hectares: Decimal | None
    modules: list[str]
    trial_days: int
    display_order: int
    is_featured: bool
    icon: str = DEFAULT_PLAN_ICON
    features: list[str] = field(default_factory=list)
    max_assistant_messages: int | None = None
    max_nfe_per_month: int | None = None
    max_documents_per_month: int | None = None
    max_sisgeo_per_month: int | None = None


def cycle_months(cycle: str) -> int:
    return SUBSCRIPTION_CYCLES.get(cycle, ("", 1, ""))[1]


def plan_price(plan: SubscriptionPlan, cycle: str) -> Decimal | None:
    entry = SUBSCRIPTION_CYCLES.get(cycle)
    return getattr(plan, entry[2]) if entry else None


def plan_prices(plan: SubscriptionPlan) -> dict[str, Decimal]:
    return {cycle: price for cycle in SUBSCRIPTION_CYCLES if (price := plan_price(plan, cycle)) is not None}


def plan_modules(plan: SubscriptionPlan) -> list[str]:
    try:
        values = json.loads(plan.modules_json or "[]")
    except ValueError:
        return []
    legacy = FEATURES_MARKER not in values
    return [code for code, _ in PLAN_MODULES if code in values or (legacy and code in PLAN_ONLY_MODULES)
            or (code == SISGEO_MODULE and SISGEO_MARKER not in values)]


def public_plan_modules() -> tuple[tuple[str, str], ...]:
    """Modulos mostrados aos clientes: o SiSGeo so aparece depois de liberado (SISGEO_RELEASE)."""
    from app.services.sisgeo_access import released

    return tuple(module for module in PLAN_MODULES if module[0] != SISGEO_MODULE or released())


def public_modules_of(plan: SubscriptionPlan) -> list[str]:
    shown = {code for code, _ in public_plan_modules()}
    return [code for code in plan_modules(plan) if code in shown]


def plan_features(plan: SubscriptionPlan) -> list[str]:
    """Recursos avancados liberados pelo plano (so contam os de modulos incluidos)."""
    try:
        values = json.loads(plan.modules_json or "[]")
    except ValueError:
        return []
    modules = set(plan_modules(plan))
    legacy = FEATURES_MARKER not in values
    return [code for code, _, parent in PLAN_FEATURES if parent in modules and (legacy or code in values)]


def _money(value: str | None) -> Decimal | None:
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        amount = Decimal(raw.replace(".", "").replace(",", "."))
    except InvalidOperation:
        raise PlanValidationError("Informe preços em reais, com até duas casas decimais.")
    if not amount.is_finite() or amount <= 0 or amount >= _MAX_PRICE or amount.as_tuple().exponent < -2:
        raise PlanValidationError("Informe preços em reais, com até duas casas decimais.")
    return amount.quantize(Decimal("0.01"))


def _positive_int(value: str | None, label: str, *, allow_zero: bool = False, maximum: int = 1_000_000) -> int | None:
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        number = int(raw)
    except ValueError:
        raise PlanValidationError(f"{label}: informe um número inteiro.")
    if number < (0 if allow_zero else 1) or number > maximum:
        raise PlanValidationError(f"{label}: valor fora do permitido.")
    return number


def parse_plan_form(*, name, description, price_monthly, price_quarterly, price_semiannual, price_yearly,
                    max_farms, max_users, max_hectares, modules, trial_days, display_order, is_featured, icon=None,
                    features=None, max_assistant_messages=None, max_nfe_per_month=None,
                    max_documents_per_month=None, max_sisgeo_per_month=None) -> PlanForm:
    clean_name = (name or "").strip()
    if not clean_name or len(clean_name) > 120:
        raise PlanValidationError("Informe o nome do plano (até 120 caracteres).")
    clean_description = (description or "").strip() or None
    if clean_description and len(clean_description) > 500:
        raise PlanValidationError("A descrição deve ter até 500 caracteres.")
    prices = {
        "MONTHLY": _money(price_monthly),
        "QUARTERLY": _money(price_quarterly),
        "SEMIANNUALLY": _money(price_semiannual),
        "YEARLY": _money(price_yearly),
    }
    if not any(prices.values()):
        raise PlanValidationError("Informe o preço de pelo menos uma periodicidade.")
    hectares = None
    if (max_hectares or "").strip():
        try:
            hectares = Decimal(max_hectares.strip().replace(".", "").replace(",", "."))
        except InvalidOperation:
            raise PlanValidationError("Limite de hectares inválido.")
        if not hectares.is_finite() or hectares <= 0 or hectares >= Decimal("10000000000"):
            raise PlanValidationError("Limite de hectares inválido.")
        hectares = hectares.quantize(Decimal("0.01"))
    selected = [code for code in (modules or []) if code in PLAN_MODULE_CODES]
    if len(selected) != len(set(modules or [])):
        raise PlanValidationError("Módulo inválido selecionado.")
    if any(code not in PLAN_FEATURE_CODES for code in (features or [])):
        raise PlanValidationError("Recurso inválido selecionado.")
    chosen_features = [code for code, _, parent in PLAN_FEATURES if code in (features or []) and parent in selected]
    return PlanForm(
        name=clean_name,
        description=clean_description,
        prices=prices,
        max_farms=_positive_int(max_farms, "Limite de fazendas"),
        max_users=_positive_int(max_users, "Limite de usuários"),
        max_hectares=hectares,
        modules=[code for code, _ in PLAN_MODULES if code in selected],
        trial_days=_positive_int(trial_days, "Dias de teste grátis", allow_zero=True, maximum=365) or 0,
        display_order=_positive_int(display_order, "Ordem de exibição", allow_zero=True, maximum=9999) or 0,
        is_featured=bool(is_featured),
        icon=icon if icon in PLAN_ICONS else DEFAULT_PLAN_ICON,
        features=chosen_features,
        max_assistant_messages=_positive_int((max_assistant_messages or "").replace(".", ""), "Mensagens do Pezinho por mês"),
        max_nfe_per_month=_positive_int((max_nfe_per_month or "").replace(".", ""), "NF-e por mês"),
        max_documents_per_month=_positive_int((max_documents_per_month or "").replace(".", ""), "Documentos para assinatura por mês"),
        max_sisgeo_per_month=_positive_int((max_sisgeo_per_month or "").replace(".", ""), "Análises do SiSGeo por mês"),
    )


def _slugify(value: str) -> str:
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode()
    slug = re.sub(r"[^a-z0-9]+", "-", normalized.lower()).strip("-")
    return slug[:50] or "plano"


def _unique_code(db: Session, name: str) -> str:
    base = _slugify(name)
    code, suffix = base, 2
    while db.query(SubscriptionPlan.id).filter(SubscriptionPlan.code == code).first():
        code = f"{base}-{suffix}"
        suffix += 1
    return code


def plan_subscription_count(db: Session, plan_id: int) -> int:
    return db.query(func.count(OrganizationSubscription.id)).filter(OrganizationSubscription.plan_id == plan_id).scalar() or 0


def plan_is_locked(db: Session, plan: SubscriptionPlan) -> bool:
    """Condicoes comerciais ficam travadas quando alguma assinatura (atual ou historica) usa a versao."""
    return plan_subscription_count(db, plan.id) > 0


def _apply_commercial_terms(plan: SubscriptionPlan, form: PlanForm) -> None:
    plan.name = form.name
    plan.price_monthly = form.prices["MONTHLY"]
    plan.price_quarterly = form.prices["QUARTERLY"]
    plan.price_semiannual = form.prices["SEMIANNUALLY"]
    plan.price_yearly = form.prices["YEARLY"]
    plan.max_farms = form.max_farms
    plan.max_users = form.max_users
    plan.max_hectares = form.max_hectares
    plan.max_assistant_messages = form.max_assistant_messages
    plan.max_nfe_per_month = form.max_nfe_per_month
    plan.max_documents_per_month = form.max_documents_per_month
    plan.max_sisgeo_per_month = form.max_sisgeo_per_month
    plan.modules_json = json.dumps([*form.modules, *form.features, FEATURES_MARKER, SISGEO_MARKER])
    plan.trial_days = form.trial_days


def _apply_presentation(plan: SubscriptionPlan, form: PlanForm) -> None:
    plan.description = form.description
    plan.display_order = form.display_order
    plan.is_featured = form.is_featured
    plan.icon = form.icon


def create_plan(db: Session, form: PlanForm) -> SubscriptionPlan:
    plan = SubscriptionPlan(code=_unique_code(db, form.name), version=1, status="rascunho")
    _apply_commercial_terms(plan, form)
    _apply_presentation(plan, form)
    db.add(plan)
    db.flush()
    return plan


def _same_terms(plan: SubscriptionPlan, form: PlanForm) -> bool:
    return (
        plan.name == form.name
        and all(plan_price(plan, cycle) == form.prices[cycle] for cycle in SUBSCRIPTION_CYCLES)
        and plan.max_farms == form.max_farms
        and plan.max_users == form.max_users
        and (plan.max_hectares == form.max_hectares)
        and plan.max_assistant_messages == form.max_assistant_messages
        and plan.max_nfe_per_month == form.max_nfe_per_month
        and plan.max_documents_per_month == form.max_documents_per_month
        and plan.max_sisgeo_per_month == form.max_sisgeo_per_month
        and plan_modules(plan) == form.modules
        and plan_features(plan) == form.features
        and plan.trial_days == form.trial_days
    )


def update_plan(db: Session, plan: SubscriptionPlan, form: PlanForm) -> None:
    if plan.status == "arquivado":
        raise PlanValidationError("Planos arquivados não podem ser editados. Crie uma nova versão.")
    if plan_is_locked(db, plan):
        if not _same_terms(plan, form):
            raise PlanValidationError("Esta versão já tem assinaturas. Para mudar nome, preços, limites, módulos ou teste grátis, crie uma nova versão.")
    else:
        _apply_commercial_terms(plan, form)
    _apply_presentation(plan, form)


def create_new_version(db: Session, plan: SubscriptionPlan) -> SubscriptionPlan:
    if db.query(SubscriptionPlan.id).filter(SubscriptionPlan.code == plan.code, SubscriptionPlan.status == "rascunho").first():
        raise PlanValidationError("Já existe uma versão em rascunho deste plano. Edite-a ou exclua-a antes de criar outra.")
    latest = db.query(func.max(SubscriptionPlan.version)).filter(SubscriptionPlan.code == plan.code).scalar() or plan.version
    clone = SubscriptionPlan(
        code=plan.code, version=latest + 1, status="rascunho", name=plan.name, description=plan.description,
        price_monthly=plan.price_monthly, price_quarterly=plan.price_quarterly, price_semiannual=plan.price_semiannual,
        price_yearly=plan.price_yearly, max_farms=plan.max_farms, max_users=plan.max_users, max_hectares=plan.max_hectares,
        max_assistant_messages=plan.max_assistant_messages, max_nfe_per_month=plan.max_nfe_per_month,
        max_documents_per_month=plan.max_documents_per_month, max_sisgeo_per_month=plan.max_sisgeo_per_month, modules_json=plan.modules_json, trial_days=plan.trial_days, display_order=plan.display_order, is_featured=plan.is_featured, icon=plan.icon,
    )
    db.add(clone)
    db.flush()
    return clone


def activate_plan(db: Session, plan: SubscriptionPlan) -> list[SubscriptionPlan]:
    """Ativa a versao e arquiva a versao ativa anterior da mesma familia. Retorna as versoes arquivadas."""
    if plan.status == "ativo":
        return []
    if not plan_prices(plan):
        raise PlanValidationError("Defina ao menos um preço antes de ativar o plano.")
    archived = db.query(SubscriptionPlan).filter(
        SubscriptionPlan.code == plan.code, SubscriptionPlan.status == "ativo", SubscriptionPlan.id != plan.id
    ).all()
    for item in archived:
        item.status = "arquivado"
    plan.status = "ativo"
    return archived


def archive_plan(plan: SubscriptionPlan) -> None:
    if plan.status != "ativo":
        raise PlanValidationError("Somente planos ativos podem ser arquivados.")
    plan.status = "arquivado"


def delete_plan(db: Session, plan: SubscriptionPlan) -> None:
    if plan.status != "rascunho" or plan_is_locked(db, plan):
        raise PlanValidationError("Somente rascunhos sem assinaturas podem ser excluídos. Arquive o plano.")
    db.delete(plan)


def active_plans(db: Session) -> list[SubscriptionPlan]:
    return db.query(SubscriptionPlan).filter(SubscriptionPlan.status == "ativo").order_by(
        SubscriptionPlan.display_order, SubscriptionPlan.name
    ).all()


def resolve_plan_selection(db: Session, plan_id: int, cycle: str) -> tuple[SubscriptionPlan, Decimal]:
    """Plano e preco para uma nova assinatura; o preco vem sempre do catalogo, nunca do formulario."""
    plan = db.get(SubscriptionPlan, plan_id)
    if not plan or plan.status != "ativo":
        raise PlanValidationError("Plano indisponível para novas assinaturas.")
    price = plan_price(plan, cycle)
    if price is None:
        raise PlanValidationError("O plano não tem preço para a periodicidade escolhida.")
    return plan, price
