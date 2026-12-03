"""O que o usuário do app pode ver e fazer agora: organização, fazendas, permissões e plano.

É a mesma regra do web (RBAC + módulos do plano + modo somente leitura), calculada em um só lugar
para a API mobile, a autorização offline e a revalidação de cada operação sincronizada.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy.orm import Session

from app.core import permissions_catalog as perms
from app.core.timezone import today_in_app_timezone
from app.models import Farm, User
from app.services.entitlements import Entitlements, compute_entitlements
from app.services.plan_usage import user_exceeds_plan
from app.services.rbac_service import permission_codes_for_user

# Módulos do app e as permissões que cada um exige (leitura, escrita).
MOBILE_MODULES: dict[str, tuple[str, str]] = {
    "rainfall": (perms.PAGE_RAINFALL, perms.WRITE_RAINFALL),
    "productive_unit": (perms.PAGE_PRODUCTIVE_UNIT, perms.WRITE_PRODUCTIVE_UNIT),
    "pests": (perms.PAGE_PESTS, perms.WRITE_PESTS),
    "irrigation": (perms.PAGE_IRRIGATION, perms.WRITE_IRRIGATION),
    # Agenda de fertilização: consultar o programado, confirmar a aplicação feita e adiar.
    "agenda": (perms.PAGE_AGENDA, perms.WRITE_AGENDA),
    # Operações (Fertilização): histórico de aplicações e aplicação sem agendamento.
    "operations": (perms.PAGE_OPERATIONS, perms.WRITE_OPERATIONS),
    # Estoque: saldo, uso de insumos e contagem do galpão.
    "inputs": (perms.PAGE_INPUTS, perms.WRITE_INPUTS),
    # Máquinas: abastecer, leitura, defeito e manutenção feita.
    "assets": (perms.PAGE_ASSETS, perms.WRITE_ASSETS),
    # Colheita: apontamento do dia e total da safra.
    "production": (perms.PAGE_PRODUCTION, perms.WRITE_PRODUCTION),
}


@dataclass(frozen=True)
class MobileScope:
    user_id: int
    organization_id: int
    farm_ids: frozenset[int]
    permissions: frozenset[str]
    entitlements: Entitlements
    user_over_plan_limit: bool

    @property
    def read_only(self) -> bool:
        return self.entitlements.read_only or self.user_over_plan_limit

    def can_read(self, module: str) -> bool:
        page, _ = MOBILE_MODULES[module]
        return page in self.permissions and self.entitlements.module_allowed(page)

    def can_write(self, module: str) -> bool:
        _, write = MOBILE_MODULES[module]
        return self.can_read(module) and write in self.permissions

    def modules(self) -> dict[str, dict[str, bool]]:
        return {name: {"read": self.can_read(name), "write": self.can_write(name)} for name in MOBILE_MODULES}


class NoOrganization(Exception):
    pass


def compute_scope(db: Session, user: User) -> MobileScope:
    if user.organization_id is None:
        raise NoOrganization()
    entitlements = compute_entitlements(db, user.organization_id, today_in_app_timezone())
    farm_ids = frozenset(fid for (fid,) in db.query(Farm.id).filter(Farm.organization_id == user.organization_id))
    over_limit = bool(entitlements.max_users is not None and user_exceeds_plan(db, entitlements, user.id))
    return MobileScope(
        user_id=user.id,
        organization_id=user.organization_id,
        farm_ids=farm_ids,
        permissions=frozenset(permission_codes_for_user(db, user)),
        entitlements=entitlements,
        user_over_plan_limit=over_limit,
    )
