"""Custo do dia dos fixos: apropriação gerencial do salário aos setores. Não é folha de pagamento.

Padrão: salário ÷ dias úteis previstos no mês (segunda a sexta, sem feriados nacionais).
Outros critérios: 22 dias, 30 dias, horas (salário ÷ horas no mês × horas do dia) ou personalizado.
O critério tem vigência; o valor do dia fica gravado no apontamento, então mudar o critério não
altera o passado. No acerto do mês, a diferença entre o salário e o apropriado vira um ajuste em
"Geral da fazenda", para que o custo total feche exatamente no salário (nunca duas vezes).
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models.team import TeamFixedCostRule
from app.services.team.access import TeamAccess, require

CRITERIA = {
    "uteis": "Dias úteis do mês",
    "d22": "22 dias",
    "d30": "30 dias",
    "horas": "Horas no mês",
    "custom": "Personalizado",
}
DEFAULT_MONTH_HOURS = 220
DEFAULT_DAY_HOURS = 8


def _easter(year: int) -> date:
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = (h + l - 7 * m + 114) % 31 + 1
    return date(year, month, day)


def national_holidays(year: int) -> set[date]:
    fixed = {(1, 1), (4, 21), (5, 1), (9, 7), (10, 12), (11, 2), (11, 15), (11, 20), (12, 25)}
    days = {date(year, m, d) for m, d in fixed}
    days.add(_easter(year) - timedelta(days=2))  # Sexta-feira da Paixão
    return days


def business_days(year: int, month: int) -> int:
    holidays = national_holidays(year)
    last = calendar.monthrange(year, month)[1]
    return sum(
        1 for d in range(1, last + 1)
        if date(year, month, d).weekday() < 5 and date(year, month, d) not in holidays
    )


@dataclass(frozen=True)
class Rule:
    criterion: str = "uteis"
    divisor: float | None = None
    valid_from: date | None = None


def rule_for(db: Session, organization_id: int, day: date) -> Rule:
    row = (
        db.query(TeamFixedCostRule)
        .filter(TeamFixedCostRule.organization_id == organization_id, TeamFixedCostRule.valid_from <= day)
        .order_by(TeamFixedCostRule.valid_from.desc(), TeamFixedCostRule.id.desc())
        .first()
    )
    if not row:
        return Rule()
    return Rule(row.criterion, float(row.divisor) if row.divisor is not None else None, row.valid_from)


def next_rule(db: Session, organization_id: int, day: date) -> Rule | None:
    """Forma já agendada para depois de `day` (a primeira), para a tela avisar a troca."""
    row = (
        db.query(TeamFixedCostRule)
        .filter(TeamFixedCostRule.organization_id == organization_id, TeamFixedCostRule.valid_from > day)
        .order_by(TeamFixedCostRule.valid_from.asc())
        .first()
    )
    return Rule(row.criterion, float(row.divisor) if row.divisor is not None else None, row.valid_from) if row else None


def day_cost(salary: float, rule: Rule, day: date, hours: float | None = None) -> float:
    """Custo de um dia (ou das horas informadas, no critério por horas). Sem arredondar: quem grava arredonda."""
    salary = float(salary or 0)
    if salary <= 0:
        return 0.0
    c = rule.criterion
    if c == "horas":
        month_hours = rule.divisor or DEFAULT_MONTH_HOURS
        return salary / month_hours * (hours if hours else DEFAULT_DAY_HOURS)
    divisor = {"d22": 22, "d30": 30}.get(c) or (rule.divisor if c == "custom" else business_days(day.year, day.month))
    return salary / float(divisor or 22)


def set_rule(
    db: Session, access: TeamAccess, *, organization_id: int, criterion: str, valid_from: date,
    divisor: float | None = None, user_id: int | None = None, today: date | None = None,
) -> TeamFixedCostRule:
    """Grava a forma a partir de `valid_from`. Só existe uma mudança agendada por vez: a nova substitui a que
    ainda não começou. Trocar de novo no mesmo dia em que a forma atual começou corrige essa forma."""
    require(access, "values")
    if criterion not in CRITERIA:
        raise ValueError("Escolha como calcular o custo do dia.")
    if criterion == "custom" and not (divisor and 1 <= float(divisor) <= 31):
        raise ValueError("Use um número de dias entre 1 e 31.")
    if criterion == "horas" and divisor is not None and not 1 <= float(divisor) <= 400:
        raise ValueError("Use um número de horas no mês entre 1 e 400.")
    today = today or app_now().date()
    _drop_scheduled(db, organization_id, today)
    last = (
        db.query(TeamFixedCostRule)
        .filter(TeamFixedCostRule.organization_id == organization_id)
        .order_by(TeamFixedCostRule.valid_from.desc(), TeamFixedCostRule.id.desc())
        .first()
    )
    if last and last.valid_from > valid_from:
        raise ValueError(f"A forma atual vale desde {last.valid_from:%d/%m/%Y}. Use essa data ou uma depois.")
    if last and last.valid_from == valid_from:  # mesma data: corrige a forma em vez de criar outra
        last.criterion = criterion
        last.divisor = float(divisor) if divisor is not None and criterion in {"custom", "horas"} else None
        last.created_by_user_id = user_id
        db.flush()
        return last
    row = TeamFixedCostRule(
        organization_id=organization_id, criterion=criterion,
        divisor=float(divisor) if divisor is not None and criterion in {"custom", "horas"} else None,
        valid_from=valid_from, created_by_user_id=user_id, created_at=app_now(),
    )
    db.add(row)
    db.flush()
    return row


def _drop_scheduled(db: Session, organization_id: int, today: date) -> int:
    return (
        db.query(TeamFixedCostRule)
        .filter(TeamFixedCostRule.organization_id == organization_id, TeamFixedCostRule.valid_from > today)
        .delete(synchronize_session=False)
    )


def cancel_scheduled(db: Session, access: TeamAccess, *, organization_id: int, today: date | None = None) -> int:
    """Desfaz a mudança agendada (a que ainda não começou). A forma de hoje continua valendo."""
    require(access, "values")
    n = _drop_scheduled(db, organization_id, today or app_now().date())
    if not n:
        raise ValueError("Não há mudança agendada para desfazer.")
    db.flush()
    return n
