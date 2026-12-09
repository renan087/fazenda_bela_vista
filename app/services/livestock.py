"""SiSFarm Pecuária — base: atividades da fazenda e o lado do sistema (Agricultura ou Pecuária).

O produtor escolhe o lado no menu do perfil; cada usuário guarda a própria escolha nas preferências.
O alternador só aparece quando alguma fazenda da conta tem a Pecuária marcada nas atividades e o
usuário pode ver as páginas da Pecuária.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from app.models.farm import Farm

AGRO = "agricultura"
LIVESTOCK = "pecuaria"
# (código, rótulo) na ordem do formulário da fazenda.
FARM_ACTIVITIES: tuple[tuple[str, str], ...] = ((AGRO, "Café e lavoura"), (LIVESTOCK, "Pecuária de corte"))
ACTIVITY_CODES = tuple(code for code, _ in FARM_ACTIVITIES)
ACTIVITY_LABELS = dict(FARM_ACTIVITIES)
SYSTEM_AREAS = (AGRO, LIVESTOCK)
PLAN_MODULE = "plan.livestock"
HOME_PATH = "/pecuaria"
LIVESTOCK_PAGE_KEY = "pecuaria"


def parse_activities(raw: str | None) -> list[str]:
    """Atividades gravadas na fazenda; vazio ou antigo vale Café e lavoura."""
    found = [code for code in ACTIVITY_CODES if code in {(part or "").strip() for part in (raw or "").split(",")}]
    return found or [AGRO]


def serialize_activities(values) -> str | None:
    """Normaliza o que veio do formulário. None quando nenhuma atividade foi marcada."""
    chosen = {str(v or "").strip() for v in (values or [])}
    found = [code for code in ACTIVITY_CODES if code in chosen]
    return ",".join(found) if found else None


def farm_has_livestock(farm) -> bool:
    return LIVESTOCK in parse_activities(getattr(farm, "activities", None))


def activities_label(farm) -> str:
    return " · ".join(ACTIVITY_LABELS[code] for code in parse_activities(getattr(farm, "activities", None)))


def livestock_farms(db: Session, organization_id: int | None) -> list[Farm]:
    if not organization_id:
        return []
    rows = db.query(Farm).filter(Farm.organization_id == organization_id, Farm.activities.like(f"%{LIVESTOCK}%")).order_by(Farm.name).all()
    return [farm for farm in rows if farm_has_livestock(farm)]


def org_has_livestock(db: Session, organization_id: int | None) -> bool:
    if not organization_id:
        return False
    return db.query(Farm.id).filter(Farm.organization_id == organization_id, Farm.activities.like(f"%{LIVESTOCK}%")).first() is not None


def effective_area(preferred: str | None, switcher_available: bool) -> str:
    """Lado em uso: Pecuária só quando o alternador existe e o usuário escolheu esse lado."""
    return LIVESTOCK if switcher_available and preferred == LIVESTOCK else AGRO
