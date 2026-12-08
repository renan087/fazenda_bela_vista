"""Permissões do módulo. Toda função de regra recebe um TeamAccess e recusa o que não pode."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from app.core import permissions_catalog as perms


class TeamPermissionError(PermissionError):
    pass


@dataclass(frozen=True)
class TeamAccess:
    view: bool = False
    write: bool = False  # cadastrar pessoas e apontar o dia
    values: bool = False  # ver e mudar valores em R$
    personal: bool = False  # CPF, telefone, Pix
    advances: bool = False  # lançar vale
    settle: bool = False  # fazer acerto
    pay: bool = False  # confirmar pagamento
    delete: bool = False  # excluir pessoa sem lançamentos (cadastro + permissão geral de excluir)

    @classmethod
    def from_codes(cls, codes: Iterable[str]) -> "TeamAccess":
        c = frozenset(codes)
        return cls(
            view=perms.PAGE_TEAM in c,
            write=perms.WRITE_TEAM in c,
            values=perms.TEAM_VALUES in c,
            personal=perms.TEAM_PERSONAL in c,
            advances=perms.TEAM_ADVANCES in c and perms.TEAM_VALUES in c,
            settle=perms.TEAM_SETTLE in c and perms.TEAM_VALUES in c,
            pay=perms.TEAM_PAY in c and perms.TEAM_VALUES in c,
            delete=perms.WRITE_TEAM in c and perms.DATA_DELETE in c,
        )

    @classmethod
    def full(cls) -> "TeamAccess":
        return cls(True, True, True, True, True, True, True, True)


MESSAGES = {
    "view": "Você não tem acesso a Equipe e diárias.",
    "delete": "Você não tem permissão para excluir cadastros.",
    "write": "Você não tem permissão para cadastrar pessoas ou registrar trabalho.",
    "values": "Você não tem permissão para ver ou mudar valores.",
    "personal": "Você não tem permissão para ver dados pessoais.",
    "advances": "Você não tem permissão para lançar vales.",
    "settle": "Você não tem permissão para fazer acertos.",
    "pay": "Você não tem permissão para confirmar pagamentos.",
}


def require(access: TeamAccess, *needs: str) -> None:
    for need in needs:
        if not getattr(access, need):
            raise TeamPermissionError(MESSAGES[need])


def money_or_none(access: TeamAccess, value) -> float | None:
    """Valor em R$ só para quem pode ver; os outros recebem None (nem o número sai do servidor)."""
    if not access.values or value is None:
        return None
    return round(float(value), 2)
