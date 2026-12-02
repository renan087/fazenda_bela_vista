"""Motor de cálculo de crédito rural no padrão MCR (Banco Central) e Banco do Brasil.

Regras implementadas:
- Contagem exata de dias corridos no ano civil (365 dias ou 366 em ano bissexto),
  excluindo o dia inicial e incluindo o dia final (pro rata die).
- Taxa efetiva composta para contratos pós-fixados: (1 + índice) * (1 + taxa) - 1.
- Detecção automática de carência entre a data-base (contratação/liberação) e o 1º vencimento do principal.
- Linhas de carência sempre presentes no cronograma: com juros calculados quando exigidos na carência,
  ou com R$ 0,00 (sem cobrança) quando os juros são acumulados/capitalizados.
- Modalidades de cobrança de juros:
  - `integral`: juros sobre todo o saldo devedor remanescente (padrão SAC/Price anual).
  - `proporcional`: juros proporcionais à parcela de capital (modalidade Banco do Brasil).
"""

from __future__ import annotations

import calendar
from datetime import date
from typing import Any


FREQ_STEP_MONTHS: dict[str, int] = {
    "mensal": 1,
    "trimestral": 3,
    "semestral": 6,
    "anual": 12,
    "unica": 12,
}

FREQ_LABELS: dict[str, str] = {
    "mensal": "Mensal",
    "trimestral": "Trimestral",
    "semestral": "Semestral",
    "anual": "Anual",
    "unica": "Parcela única",
}

AMORT_LABELS: dict[str, str] = {
    "sac": "SAC (parcelas diminuem)",
    "price": "Tabela Price (parcelas fixas)",
    "bullet": "No vencimento (Bullet)",
    "personalizado": "Personalizado (Fluxo de Safra)",
}


def round2(value: float) -> float:
    return round(float(value or 0.0) + 1e-12, 2)


def is_leap_year(year: int) -> bool:
    return (year % 4 == 0 and year % 100 != 0) or (year % 400 == 0)


def add_months(base: date, months: int) -> date:
    month_idx = (base.month - 1) + months
    year = base.year + month_idx // 12
    month = (month_idx % 12) + 1
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, min(base.day, last_day))


def freq_step_months(frequency: str | None) -> int:
    return FREQ_STEP_MONTHS.get((frequency or "anual").strip().lower(), 12)


def freq_label(frequency: str | None) -> str:
    return FREQ_LABELS.get((frequency or "anual").strip().lower(), "Anual")


def amort_label(amortization: str | None) -> str:
    return AMORT_LABELS.get((amortization or "sac").strip().lower(), "SAC")


def effective_annual_rate(contract_rate_annual: float, indexer_rate_annual: float) -> float:
    r_contract = max(0.0, float(contract_rate_annual or 0.0)) / 100.0
    r_index = max(0.0, float(indexer_rate_annual or 0.0)) / 100.0
    if r_index <= 0.0:
        return round(r_contract * 100.0, 4)
    return round((((1.0 + r_index) * (1.0 + r_contract)) - 1.0) * 100.0, 4)


def mcr_pro_rata_factor(start_date: date, end_date: date, rate_annual_pct: float) -> tuple[int, float]:
    """Calcula (dias_corridos, fator_juros) pela fração exata do ano civil (365/366 dias)."""
    if not start_date or not end_date or end_date <= start_date:
        return 0, 0.0
    r = max(0.0, float(rate_annual_pct or 0.0)) / 100.0
    total_days = max(0, (end_date - start_date).days)
    if r <= 0.0 or total_days <= 0:
        return total_days, 0.0

    year_fraction = 0.0
    cursor = start_date
    while cursor < end_date:
        y = cursor.year
        next_year_start = date(y + 1, 1, 1)
        seg_end = next_year_start if next_year_start < end_date else end_date
        seg_days = (seg_end - cursor).days
        year_fraction += seg_days / (366.0 if is_leap_year(y) else 365.0)
        cursor = seg_end

    factor = ((1.0 + r) ** year_fraction) - 1.0
    return total_days, factor


def detect_grace_dates(base_date: date, first_due_date: date, frequency: str) -> list[date]:
    """Detecta datas intermediárias de carência entre base_date e first_due_date."""
    if not base_date or not first_due_date or first_due_date <= base_date:
        return []
    freq = (frequency or "anual").strip().lower()
    if freq == "unica":
        return []
    step = freq_step_months(freq)
    # Exige ao menos meio período entre a contratação/liberação e o 1º vencimento de carência
    # (mensal: 25d, trimestral: 45d, semestral: 90d, anual: 180d), evitando contar o próprio
    # mês/ano da contratação como um período inteiro de carência (ex.: 01/12/2026 -> 30/12/2029 = 2 anos).
    min_days = max(25, step * 15)
    dates: list[date] = []
    k = 1
    while k <= 60:
        candidate = add_months(first_due_date, -k * step)
        if candidate <= base_date:
            break
        if (candidate - base_date).days >= min_days:
            dates.insert(0, candidate)
        k += 1
    return dates


def format_duration_months(months: int) -> str:
    m = max(0, int(round(months or 0)))
    if m == 0:
        return "Sem carência"
    if m % 12 == 0:
        yrs = m // 12
        return f"{yrs} ano{'s' if yrs > 1 else ''}"
    if m > 12:
        yrs = m // 12
        rem = m % 12
        return f"{yrs} ano{'s' if yrs > 1 else ''} e {rem} m"
    return f"{m} {'mês' if m == 1 else 'meses'}"


def compute_financing_terms(
    base_date: date,
    first_due_date: date,
    frequency: str,
    capital_installments_count: int,
) -> dict[str, Any]:
    freq = (frequency or "anual").strip().lower()
    grace_dates = detect_grace_dates(base_date, first_due_date, freq)
    step = freq_step_months(freq)
    capital_parcels = 1 if freq == "unica" else max(1, min(120, int(capital_installments_count or 1)))
    grace_months = len(grace_dates) * step
    total_months = grace_months + (capital_parcels * step)
    return {
        "grace_dates": grace_dates,
        "capital_parcels": capital_parcels,
        "grace_months": grace_months,
        "total_months": total_months,
        "grace_label": format_duration_months(grace_months) if grace_months > 0 else "Sem carência",
        "total_label": format_duration_months(total_months),
    }


def generate_financing_schedule(
    *,
    principal: float,
    rate_annual: float,
    frequency: str,
    count: int,
    first_due_date: date,
    amortization: str = "sac",
    base_date: date,
    interest_during_grace: bool = True,
    interest_calc_mode: str = "integral",
    custom_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Gera o cronograma completo de parcelas (carência + amortização) no padrão MCR."""
    p_total = max(0.0, float(principal or 0.0))
    freq = (frequency or "anual").strip().lower()
    amort = (amortization or "sac").strip().lower()
    mode = (interest_calc_mode or "integral").strip().lower()
    n = 1 if freq == "unica" else max(1, min(120, int(count or 1)))
    step = freq_step_months(freq)
    r_annual = max(0.0, float(rate_annual or 0.0)) / 100.0
    rows: list[dict[str, Any]] = []

    if p_total <= 0.0 or not first_due_date:
        return rows

    grace_dates = detect_grace_dates(base_date, first_due_date, freq)
    cursor_date = base_date
    last_interest_reset = base_date
    balance = p_total
    seq = 0

    if grace_dates and interest_during_grace:
        for gi, g_date in enumerate(grace_dates, start=1):
            days, factor = mcr_pro_rata_factor(cursor_date, g_date, rate_annual)
            intr = round2(balance * factor)
            rows.append(
                {
                    "sequence_number": (seq := seq + 1),
                    "amort_index": 0,
                    "is_grace": True,
                    "grace_index": gi,
                    "due_date": g_date,
                    "days_count": days,
                    "principal_amount": 0.0,
                    "interest_amount": intr,
                    "total_amount": intr,
                    "status": "pendente",
                }
            )
            cursor_date = g_date
            last_interest_reset = g_date
    elif grace_dates and not interest_during_grace:
        for gi, g_date in enumerate(grace_dates, start=1):
            days, _ = mcr_pro_rata_factor(cursor_date, g_date, rate_annual)
            rows.append(
                {
                    "sequence_number": (seq := seq + 1),
                    "amort_index": 0,
                    "is_grace": True,
                    "grace_index": gi,
                    "due_date": g_date,
                    "days_count": days,
                    "principal_amount": 0.0,
                    "interest_amount": 0.0,
                    "total_amount": 0.0,
                    "status": "sem_cobranca",
                }
            )
            cursor_date = g_date
        if mode == "integral":
            last_grace = grace_dates[-1]
            _, factor = mcr_pro_rata_factor(base_date, last_grace, rate_annual)
            balance = round2(balance * (1.0 + factor))
            cursor_date = last_grace
        else:
            cursor_date = base_date

    # Parcela única / Bullet
    if amort == "bullet" or freq == "unica":
        days, factor = mcr_pro_rata_factor(cursor_date, first_due_date, rate_annual)
        intr = round2(balance * factor)
        rows.append(
            {
                "sequence_number": (seq := seq + 1),
                "amort_index": 1,
                "is_grace": False,
                "due_date": first_due_date,
                "days_count": days,
                "principal_amount": round2(balance),
                "interest_amount": intr,
                "total_amount": round2(balance + intr),
                "status": "pendente",
            }
        )
        return rows

    base_principal = balance / n
    r_period = ((1.0 + r_annual) ** (step / 12.0)) - 1.0
    pmt_price = (
        balance * (r_period / (1.0 - ((1.0 + r_period) ** (-n))))
        if r_period > 0.0
        else balance / n
    )
    rem = balance

    for i in range(n):
        due_date = add_months(first_due_date, i * step)
        days, factor = mcr_pro_rata_factor(cursor_date, due_date, rate_annual)

        if mode == "proporcional":
            prin = round2(rem) if i == n - 1 else round2(base_principal)
            prop_base = last_interest_reset if interest_during_grace else base_date
            prop_days, prop_factor = mcr_pro_rata_factor(prop_base, due_date, rate_annual)
            intr = round2(prin * prop_factor)
            row_days = prop_days
        elif amort == "price":
            intr = round2(rem * factor)
            prin = round2(rem) if i == n - 1 else round2(max(0.0, pmt_price - intr))
            row_days = days
        else:
            prin = round2(rem) if i == n - 1 else round2(base_principal)
            intr = round2(rem * factor)
            row_days = days

        total_amt = round2(prin + intr)

        # Se o usuário editou parcelas personalizadas no wizard, aplica a data/valor informado
        if amort == "personalizado" and custom_rows and i < len(custom_rows):
            c_row = custom_rows[i]
            if c_row.get("due_date"):
                due_date = c_row["due_date"]
            if c_row.get("amount") is not None:
                total_amt = round2(max(0.0, float(c_row["amount"])))
                prin = round2(max(0.0, total_amt - intr))

        rows.append(
            {
                "sequence_number": (seq := seq + 1),
                "amort_index": i + 1,
                "is_grace": False,
                "due_date": due_date,
                "days_count": row_days,
                "principal_amount": prin,
                "interest_amount": intr,
                "total_amount": total_amt,
                "status": "pendente",
            }
        )
        rem = max(0.0, round2(rem - prin))
        cursor_date = due_date

    return rows
