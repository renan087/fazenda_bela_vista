"""Regras do registro de irrigação, usadas pelo web (``/irrigacao``) e pelo app (``/api/m1``).

Duas formas de informar, como no web:
- **pelo tempo**: minutos ligados; o volume sai da vazão do sistema cadastrado no setor (gotejo ou
  aspersão). Sem vazão cadastrada, o volume em litros precisa ser informado à mão.
- **pelo hidrômetro**: volume em m³; o tempo sai da vazão do setor (sem vazão, fica o informado ou 0).

Lançamentos gerados pela fertirrigação (``origin == "fertilizacao"``) só mudam no módulo de origem.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation

from app.services.forms import calculate_irrigation_volume

ORIGIN_MANUAL = "manual"
ORIGIN_FERTIGATION = "fertilizacao"
NOTES_MAX = 1000
MAX_MINUTES = 24 * 60
MAX_LITERS = 50_000_000  # 50 mil m³: acima disso é erro de digitação

MSG_PLOT = "Escolha o setor irrigado."
MSG_DATE = "Informe a data da irrigação."
MSG_FUTURE = "A data da irrigação não pode ser no futuro."
MSG_MINUTES = "Informe quanto tempo a irrigação ficou ligada (até 24 horas)."
MSG_METER = "Informe o volume do hidrômetro, em m³."
MSG_LOCKED = (
    "Este lançamento foi gerado pela fertirrigação. A alteração deve ser feita no módulo de origem "
    "(Agendamentos/Fertilização)."
)


class IrrigationValidationError(ValueError):
    def __init__(self, field: str, message: str):
        super().__init__(message)
        self.field = field
        self.message = message


@dataclass(frozen=True)
class Amount:
    liters: float
    minutes: int


def no_flow_message(plot_names: list[str]) -> str:
    return (
        "Sem vazão cadastrada em: " + ", ".join(plot_names)
        + ". Informe pelo hidrômetro (m³) ou cadastre o sistema de irrigação em Setores."
    )


def _decimal(value) -> Decimal | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value).strip().replace(",", "."))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _minutes(value) -> int | None:
    number = _decimal(value)
    if number is None or number != number.to_integral_value():
        return None
    return int(number)


def liters_per_hour(plot) -> float | None:
    """Vazão do sistema do setor (L/h), ou None se o setor não tem os dados do sistema."""
    return calculate_irrigation_volume(plot, 60)


def by_time(plot, duration_minutes, manual_liters=None) -> Amount:
    """Irrigação informada pelo tempo ligado."""
    minutes = _minutes(duration_minutes)
    if not minutes or minutes <= 0 or minutes > MAX_MINUTES:
        raise IrrigationValidationError("duration_minutes", MSG_MINUTES)
    calculated = calculate_irrigation_volume(plot, minutes)
    if calculated is not None:
        return Amount(float(calculated), minutes)
    manual = _decimal(manual_liters)
    if manual is None or manual <= 0 or manual > MAX_LITERS:
        raise IrrigationValidationError("volume_liters", no_flow_message([plot.name]))
    return Amount(round(float(manual), 2), minutes)


def by_meter(plot, volume_m3, duration_minutes=None) -> Amount:
    """Irrigação informada pelo hidrômetro (m³)."""
    m3 = _decimal(volume_m3)
    if m3 is None or m3 <= 0 or m3 * 1000 > MAX_LITERS:
        raise IrrigationValidationError("volume_m3", MSG_METER)
    liters = round(float(m3) * 1000, 2)
    per_hour = liters_per_hour(plot)
    if per_hour:
        minutes = int(round(liters / float(per_hour) * 60))
    else:
        minutes = _minutes(duration_minutes) or 0
    return Amount(liters, max(0, min(minutes, MAX_MINUTES)))


DIST_AUTO = "auto"
DIST_MANUAL = "manual"
MSG_DIST_AUTO = (
    "Para dividir automaticamente, todos os setores precisam de vazão cadastrada. "
    "Informe o volume de cada setor (divisão manual)."
)
MSG_DIST_SUM = "A soma dos setores precisa ser igual ao total do hidrômetro ({total}): {diff}."
MSG_DIST_PLOT = "Informe o volume de cada setor escolhido."


def _cents(liters) -> int:
    """Litros → centésimos de litro (inteiro): somas exatas, sem erro de arredondamento."""
    return int((Decimal(str(liters)) * 100).quantize(Decimal("1")))


def _br(value: float, digits: int) -> str:
    return f"{value:,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _volume_br(cents: int) -> str:
    """Volume legível: m³ quando a diferença é grande, litros quando é pequena."""
    liters = cents / 100
    if liters >= 1000 and cents % 100_000 == 0:
        return f"{_br(liters / 1000, 0)} m³"
    if liters >= 1000:
        return f"{_br(liters / 1000, 3)} m³"
    return f"{_br(liters, 2)} L"


def can_distribute_automatically(plots) -> bool:
    return bool(plots) and all(liters_per_hour(p) for p in plots)


def distribute_meter(plots, volume_m3, distribution: str = DIST_AUTO, manual_liters: dict | None = None,
                     duration_minutes=None) -> list[tuple[object, Amount]]:
    """Divide o volume total do hidrômetro entre os setores; a soma é sempre exatamente o total.

    - Um setor: recebe o total (como antes).
    - Automática: proporcional à vazão de cada setor, como se todos ficassem ligados o mesmo tempo
      (tempo = total ÷ soma das vazões). Sem vazão em algum setor, não dá: use a manual.
    - Manual: litros de cada setor (``manual_liters[plot.id]``); a soma tem de bater com o total.
    """
    if not plots:
        raise IrrigationValidationError("plot_id", MSG_PLOT)
    m3 = _decimal(volume_m3)
    if m3 is None or m3 <= 0 or m3 * 1000 > MAX_LITERS:
        raise IrrigationValidationError("volume_m3", MSG_METER)
    total = _cents(m3 * 1000)
    if len(plots) == 1:
        return [(plots[0], by_meter(plots[0], m3, duration_minutes))]

    if distribution == DIST_AUTO:
        if not can_distribute_automatically(plots):
            raise IrrigationValidationError("distribution", MSG_DIST_AUTO)
        flows = [Decimal(str(liters_per_hour(p))) for p in plots]
        flow_sum = sum(flows)
        raw = [Decimal(total) * f / flow_sum for f in flows]
        parts = [int(r) for r in raw]  # piso
        # maior resto: os centésimos que sobraram vão para quem ficou mais perto do próximo
        for i in sorted(range(len(raw)), key=lambda k: (raw[k] - parts[k], -k), reverse=True)[: total - sum(parts)]:
            parts[i] += 1
        minutes = max(0, min(MAX_MINUTES, int(round(float(Decimal(total) / 100 / flow_sum * 60)))))
        return [(p, Amount(c / 100, minutes)) for p, c in zip(plots, parts)]

    manual_liters = manual_liters or {}
    parts = []
    for p in plots:
        value = _decimal(manual_liters.get(p.id, manual_liters.get(str(p.id))))
        if value is None or value <= 0:
            raise IrrigationValidationError("plot_liters", MSG_DIST_PLOT)
        parts.append(_cents(value))
    if sum(parts) != total:
        gap = total - sum(parts)
        diff = f"faltam {_volume_br(gap)}" if gap > 0 else f"sobram {_volume_br(-gap)}"
        raise IrrigationValidationError("plot_liters", MSG_DIST_SUM.format(total=_volume_br(total), diff=diff))
    result = []
    for p, c in zip(plots, parts):
        per_hour = liters_per_hour(p)
        minutes = int(round(c / 100 / float(per_hour) * 60)) if per_hour else (_minutes(duration_minutes) or 0)
        result.append((p, Amount(c / 100, max(0, min(minutes, MAX_MINUTES)))))
    return result


def validate_date(value, today: date) -> date:
    if isinstance(value, date):
        day = value
    else:
        try:
            day = date.fromisoformat(str(value or "").strip())
        except ValueError:
            raise IrrigationValidationError("irrigation_date", MSG_DATE) from None
    if day > today:
        raise IrrigationValidationError("irrigation_date", MSG_FUTURE)
    return day


def clean_notes(value) -> str | None:
    text = str(value).strip() if value is not None else ""
    return text[:NOTES_MAX] or None


def is_locked(record) -> bool:
    """Lançamento de outro módulo (fertirrigação): não se edita nem se exclui pela irrigação."""
    return (record.origin or ORIGIN_MANUAL) == ORIGIN_FERTIGATION
