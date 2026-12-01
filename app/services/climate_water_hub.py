"""Clima e Água (remodelado): dados do Painel, Chuva, Irrigação e Histórico.

Tudo em milímetros (mm) de água no solo. Chuva de um registro sem talhão vale para a fazenda
inteira; registro com talhão vale só para ele. A chuva "da fazenda" em um dia é a soma dos
registros gerais do dia ou, se só houver leituras por talhão, a maior delas (evita somar a
mesma chuva várias vezes quando o produtor lança talhão a talhão).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from typing import Any

from app.services.climate_water import MONTHS_LONG, MONTHS_SHORT, get_forecast_days_safe, irrigation_mm
from app.services.forms import calculate_irrigation_volume

DEFAULT_NEED_MM_DAY = 3.5
BALANCE_DAYS = 15
USEFUL_RAIN_MM = 5.0
DRY_SPELL_DAYS = 10
WEEKDAYS_SHORT = ("Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom")
WEEKDAYS_LONG = ("segunda", "terça", "quarta", "quinta", "sexta", "sábado", "domingo")
IRRIGATION_TYPE_LABELS = {"gotejo": "Gotejamento", "aspersor": "Aspersão", "none": "Sequeiro"}
KIND_LABELS = {"sun": "sol", "cloud": "nublado", "rain": "chuva", "storm": "chuva forte"}

PERIOD_PRESETS = (
    ("7", "Últimos 7 dias"),
    ("30", "Últimos 30 dias"),
    ("mes", "Este mês"),
    ("mesant", "Mês passado"),
    ("safra", "Safra atual"),
    ("12", "Últimos 12 meses"),
    ("tudo", "Todo o período"),
)


# ----------------------------------------------------------------- utilidades

def fmt_br(value: float | None, digits: int = 1) -> str:
    if value is None:
        return "—"
    text = f"{float(value):,.{digits}f}"
    return text.replace(",", "§").replace(".", ",").replace("§", ".")


def fmt_hm(minutes: float | int | None) -> str:
    total = int(round(float(minutes or 0)))
    return f"{total // 60}h{total % 60:02d}"


def safra_start(day: date) -> date:
    """Safra do café: julho a junho."""
    return date(day.year if day.month >= 7 else day.year - 1, 7, 1)


def safra_label(start: date) -> str:
    return f"{start.year}/{str(start.year + 1)[2:]}"


def ago_label(day: date | None, today: date) -> str:
    if not day:
        return ""
    diff = (today - day).days
    if diff == 0:
        return "Hoje"
    if diff == 1:
        return "Ontem"
    if diff < 0:
        return f"Daqui a {-diff} dias"
    return f"Há {diff} dias"


def _month_shift(year: int, month: int, delta: int) -> tuple[int, int]:
    index = year * 12 + (month - 1) + delta
    return index // 12, index % 12 + 1


def resolve_period(key: str | None, raw_start: str | None, raw_end: str | None, today: date) -> dict[str, Any]:
    """Período escolhido no botão "Período" (opções prontas ou personalizado)."""
    start: date | None
    end: date | None = today
    key = (key or "").strip()
    if raw_start or raw_end:
        try:
            start = date.fromisoformat(raw_start) if raw_start else None
            end = date.fromisoformat(raw_end) if raw_end else today
        except ValueError:
            start, end, key = today - timedelta(days=29), today, "30"
        else:
            if start and end and start > end:
                start, end = end, start
            key = "custom"
    if key == "custom":
        pass
    elif key == "7":
        start = today - timedelta(days=6)
    elif key == "mes":
        start = today.replace(day=1)
    elif key == "mesant":
        end = today.replace(day=1) - timedelta(days=1)
        start = end.replace(day=1)
    elif key == "safra":
        start = safra_start(today)
    elif key == "12":
        y, m = _month_shift(today.year, today.month, -11)
        start = date(y, m, 1)
    elif key == "tudo":
        start, end = None, None
    else:
        key, start = "30", today - timedelta(days=29)
    if key == "custom":
        label = f"{start.strftime('%d/%m') if start else '…'} a {end.strftime('%d/%m') if end else '…'}"
    else:
        label = dict(PERIOD_PRESETS)[key]
    return {"key": key, "start": start, "end": end, "label": label, "is_default": key == "30"}


def period_options(today: date) -> list[dict[str, str]]:
    out = []
    for key, label in PERIOD_PRESETS:
        p = resolve_period(key, None, None, today)
        if p["start"] and p["end"]:
            rng = f"{p['start'].strftime('%d/%m')} a {p['end'].strftime('%d/%m')}"
        else:
            rng = "Desde o primeiro registro"
        out.append({"key": key, "label": label, "range": rng})
    return out


def _in_period(day: date | None, period: dict[str, Any]) -> bool:
    if not day:
        return False
    if period.get("start") and day < period["start"]:
        return False
    if period.get("end") and day > period["end"]:
        return False
    return True


def plot_flow_lph(plot) -> float | None:
    vol = calculate_irrigation_volume(plot, 60)
    return float(vol) if vol else None


def is_irrigated(plot) -> bool:
    return (getattr(plot, "irrigation_type", None) or "none") in {"gotejo", "aspersor"}


def water_status(total: float, need: float, irrigated: bool) -> dict[str, str]:
    pct = total / need if need > 0 else 1.0
    if pct >= 0.9:
        return {"key": "ok", "label": "Em dia", "cls": "is-ok"}
    if not irrigated:
        return {"key": "dry", "label": "Depende da chuva", "cls": "is-neutral"}
    if pct >= 0.6:
        return {"key": "warn", "label": "Atenção", "cls": "is-err"}
    return {"key": "crit", "label": "Precisa de água", "cls": "is-crit"}


def farm_daily_rain(rainfalls: list) -> dict[date, float]:
    general: dict[date, float] = defaultdict(float)
    by_plot: dict[date, float] = defaultdict(float)
    for r in rainfalls:
        if not r.rainfall_date:
            continue
        mm = float(r.millimeters or 0)
        if r.plot_id is None:
            general[r.rainfall_date] += mm
        else:
            by_plot[r.rainfall_date] = max(by_plot[r.rainfall_date], mm)
    days = set(general) | set(by_plot)
    return {d: round(general[d] if d in general else by_plot[d], 2) for d in days}


def _sum_range(daily: dict[date, float], start: date, end: date) -> float:
    return round(sum(v for d, v in daily.items() if start <= d <= end), 1)


# ----------------------------------------------------------------- previsão

def _day_kind(d: dict[str, Any]) -> str:
    mm = float(d.get("precip_mm") or 0)
    prob = int(d.get("prob") or 0)
    if mm >= 15:
        return "storm"
    if mm >= 3 or (prob >= 60 and mm >= 1):
        return "rain"
    if prob >= 30 or mm > 0:
        return "cloud"
    return "sun"


DAY_TEXT = {
    "storm": "Chuva forte: evite adubar e pulverizar — o produto pode ser lavado. Não precisa irrigar.",
    "rain": "Chuva boa para o café. Não precisa irrigar; deixe a pulverização para outro dia.",
    "cloud": "Tempo instável. Pulverize de manhã e acompanhe a previsão.",
    "sun": "Tempo firme. Bom para pulverizar e adubar; confira a água dos talhões.",
}


def build_forecast(forecast_raw: list[dict[str, Any]], today: date) -> list[dict[str, Any]]:
    out = []
    for index, d in enumerate(forecast_raw[:7]):
        try:
            day = date.fromisoformat(d.get("date") or "")
        except ValueError:
            day = today + timedelta(days=index)
        kind = _day_kind(d)
        mm = float(d.get("precip_mm") or 0)
        name = "Hoje" if day == today else ("Amanhã" if day == today + timedelta(days=1) else WEEKDAYS_SHORT[day.weekday()])
        long_name = "Hoje" if day == today else WEEKDAYS_LONG[day.weekday()].capitalize()
        out.append(
            {
                "index": index,
                "iso": day.isoformat(),
                "wk": name,
                "dt": day.strftime("%d/%m"),
                "weekday_long": WEEKDAYS_LONG[day.weekday()],
                "kind": kind,
                "tmax": round(d["tmax"]) if d.get("tmax") is not None else None,
                "tmin": round(d["tmin"]) if d.get("tmin") is not None else None,
                "mm": round(mm, 1),
                "prob": int(d.get("prob") or 0),
                "bar_pct": 0 if mm <= 0 else max(8, min(100, round(mm / 32 * 100))),
                "title": f"{long_name}, {day.strftime('%d/%m')} · {KIND_LABELS[kind]}",
                "text": DAY_TEXT[kind],
            }
        )
    return out


def on_day(d: dict[str, Any]) -> str:
    if d["index"] == 0:
        return "hoje"
    if d["index"] == 1:
        return "amanhã"
    wd = d["weekday_long"]
    return ("no " if wd in {"sábado", "domingo"} else "na ") + wd


def build_decisions(days: list[dict[str, Any]], plots_rows: list[dict[str, Any]], need_day: float) -> list[dict[str, str]]:
    if not days:
        return []
    today_d = days[0]
    nxt = days[1:3]
    decisions = []

    # Pulverizar
    if today_d["mm"] >= 2 or today_d["prob"] >= 60:
        decisions.append({"name": "Pulverizar", "tone": "is-err", "tag": "Evite hoje",
                          "lead": f"Chuva prevista hoje ({fmt_br(today_d['mm'], 0)} mm).",
                          "text": "O produto pode ser lavado. Procure o próximo dia firme."})
    elif nxt and nxt[0]["mm"] >= 5:
        decisions.append({"name": "Pulverizar", "tone": "is-ok", "tag": "Bom hoje",
                          "lead": "Aplique hoje.",
                          "text": f"{nxt[0]['wk']} tem {fmt_br(nxt[0]['mm'], 0)} mm previstos. Prefira o começo da manhã."})
    else:
        decisions.append({"name": "Pulverizar", "tone": "is-ok", "tag": "Bom",
                          "lead": "Sem chuva prevista hoje e amanhã.",
                          "text": "Prefira o começo da manhã, com menos vento e calor."})

    # Irrigar
    rain3 = sum(d["mm"] for d in days[:3])
    needy = [p for p in plots_rows if p["irrigated"] and p["status"]["key"] in {"warn", "crit"}]
    names = " e ".join(p["short"] for p in needy[:3])
    if rain3 >= need_day * 3 * 1.5:
        decisions.append({"name": "Irrigar", "tone": "is-warn", "tag": "Pode esperar",
                          "lead": f"{fmt_br(rain3, 0)} mm previstos em 3 dias.",
                          "text": f"Se precisar, só uma lâmina curta em {names}." if names else "A chuva deve cobrir o consumo do café."})
    elif needy:
        decisions.append({"name": "Irrigar", "tone": "is-crit", "tag": "Irrigar",
                          "lead": "Talhões com pouca água.",
                          "text": f"Comece por {names}."})
    else:
        decisions.append({"name": "Irrigar", "tone": "is-ok", "tag": "Em dia",
                          "lead": "Os talhões irrigados estão com água.",
                          "text": "Acompanhe o balanço nos próximos dias."})

    # Adubar no solo
    heavy = next((d for d in days[:3] if d["mm"] >= 20), None)
    light = next((d for d in days[1:3] if 3 <= d["mm"] < 20), None)
    if heavy:
        decisions.append({"name": "Adubar no solo", "tone": "is-err", "tag": "Evite",
                          "lead": f"{fmt_br(heavy['mm'], 0)} mm previstos {on_day(heavy)}.",
                          "text": "Chuva forte pode lavar o adubo. Espere o tempo firmar."})
    elif light:
        decisions.append({"name": "Adubar no solo", "tone": "is-ok", "tag": "Bom momento",
                          "lead": f"Chuva leve {on_day(light)}.",
                          "text": "Ela ajuda a incorporar o adubo ao solo."})
    else:
        decisions.append({"name": "Adubar no solo", "tone": "is-neutral", "tag": "Com cuidado",
                          "lead": "Sem chuva nos próximos dias.",
                          "text": "Adube onde houver irrigação para o adubo entrar no solo."})
    return decisions


# ----------------------------------------------------------------- talhões

def build_plot_rows(*, plots: list, rainfalls: list, irrigations: list, today: date, need_day: float) -> list[dict[str, Any]]:
    start = today - timedelta(days=BALANCE_DAYS - 1)
    need = round(need_day * BALANCE_DAYS, 1)
    rain_by_plot: dict[int | None, dict[date, float]] = defaultdict(lambda: defaultdict(float))
    for r in rainfalls:
        if r.rainfall_date and start <= r.rainfall_date <= today:
            rain_by_plot[r.plot_id][r.rainfall_date] += float(r.millimeters or 0)
    general = rain_by_plot.get(None, {})
    irr_by_plot: dict[int, list] = defaultdict(list)
    for i in irrigations:
        irr_by_plot[i.plot_id].append(i)

    rows = []
    for p in sorted(plots, key=lambda x: (x.group_name or "", (x.name or "").lower())):
        area = float(p.area_hectares or 0)
        daily_rain = defaultdict(float)
        for d, v in general.items():
            daily_rain[d] += v
        for d, v in rain_by_plot.get(p.id, {}).items():
            daily_rain[d] += v
        daily_irr: dict[date, float] = defaultdict(float)
        last_irr = None
        for i in irr_by_plot.get(p.id, []):
            if not i.irrigation_date:
                continue
            if last_irr is None or i.irrigation_date > last_irr:
                last_irr = i.irrigation_date
            if start <= i.irrigation_date <= today:
                daily_irr[i.irrigation_date] += irrigation_mm(i.volume_liters, area)
        rain = round(sum(daily_rain.values()), 1)
        irr = round(sum(daily_irr.values()), 1)
        total = round(rain + irr, 1)
        irrigated = is_irrigated(p)
        status = water_status(total, need, irrigated)
        flow = plot_flow_lph(p) if irrigated else None
        rain_w = min(100.0, rain / need * 100) if need else 0
        irr_w = max(0.0, min(100.0 - rain_w, irr / need * 100)) if need else 0
        series = []
        scale = 20.0
        for k in range(BALANCE_DAYS):
            day = start + timedelta(days=k)
            rv, iv = daily_rain.get(day, 0.0), daily_irr.get(day, 0.0)
            rh = min(100.0, rv / scale * 100)
            series.append({
                "rh": round(rh, 1),
                "ih": round(min(100.0 - rh, iv / scale * 100), 1),
                "tip": f"{day.strftime('%d/%m')}: chuva {fmt_br(rv)} mm, irrigação {fmt_br(iv)} mm",
            })
        gap = max(0.0, need - total)
        if not irrigated:
            advice = "Talhão de sequeiro: só recebe água da chuva."
        elif gap <= 0:
            advice = "Recebeu a água que o café precisa nos últimos 15 dias."
        elif flow:
            dose = min(gap, 6.0)
            minutes = dose * area * 10000 / flow * 60
            advice = f"Faltam {fmt_br(gap)} mm. {fmt_hm(minutes)} de irrigação dão {fmt_br(dose)} mm."
        else:
            advice = f"Faltam {fmt_br(gap)} mm. Cadastre a vazão do sistema em Setores para o SiSFarm calcular o tempo."
        variety = getattr(getattr(p, "variety", None), "name", None)
        rows.append(
            {
                "id": p.id,
                "name": p.name,
                "short": p.name,
                "variety": variety or "",
                "setor": p.group_name or "",
                "area": round(area, 2),
                "irrigated": irrigated,
                "type": p.irrigation_type or "none",
                "type_label": IRRIGATION_TYPE_LABELS.get(p.irrigation_type or "none", "Sequeiro"),
                "flow_lph": flow,
                "rain": rain,
                "irr": irr,
                "total": total,
                "need": need,
                "gap": round(gap, 1),
                "pct": round(total / need * 100) if need else 100,
                "rain_w": round(rain_w, 1),
                "irr_w": round(irr_w, 1),
                "status": status,
                "last_irr": last_irr.strftime("%d/%m/%Y") if last_irr else "",
                "advice": advice,
                "series": series,
            }
        )
    return rows


# ----------------------------------------------------------------- painel

def build_todos(*, plot_rows, forecast, schedules, irrigations, rainfalls, today: date, plot_names: dict[int, str]) -> list[dict[str, Any]]:
    todos: list[dict[str, Any]] = []
    needy = sorted(
        (p for p in plot_rows if p["irrigated"] and p["status"]["key"] in {"warn", "crit"}),
        key=lambda p: p["pct"],
    )
    rain2 = sum(d["mm"] for d in forecast[:3]) if forecast else 0
    for p in needy[:2]:
        text = p["advice"]
        if rain2 >= 10:
            text += f" Vem chuva: {fmt_br(rain2, 0)} mm nos próximos 3 dias."
        todos.append({"tone": "is-crit" if p["status"]["key"] == "crit" else "is-err", "icon": "drop", "module": "Irrigação",
                      "title": f"{p['name']} está com {p['pct']}% da água",
                      "text": text, "action": "irrigar", "plot_id": p["id"]})
    heavy_days = {d["iso"]: d for d in forecast[:4] if d["mm"] >= 20}
    for s in schedules:
        d = heavy_days.get(s.scheduled_date.isoformat())
        if not d:
            continue
        todos.append({"tone": "is-info", "icon": "cal", "module": "Agendamentos · Adubação",
                      "title": f"Adubação do {plot_names.get(s.plot_id, 'talhão')} marcada para {on_day(d)}, {d['dt']}",
                      "text": f"Previsão de {fmt_br(d['mm'], 0)} mm ({d['prob']}%). Vale remarcar para um dia firme.",
                      "href": "/fertilizacao/agendamentos", "href_label": "Ver agendamento"})
        if len(todos) >= 4:
            break
    recent_fert = [i for i in irrigations if (i.origin or "") == "fertilizacao" and i.irrigation_date and (today - i.irrigation_date).days <= 1]
    if recent_fert:
        i = recent_fert[0]
        todos.append({"tone": "is-ok", "icon": "check", "module": "Fertirrigação",
                      "title": "Fertirrigação já entrou como irrigação",
                      "text": f"{plot_names.get(i.plot_id, 'Talhão')}: {fmt_br(float(i.volume_liters or 0) / 1000, 0)} m³ em {i.irrigation_date.strftime('%d/%m')}. Nada a fazer aqui.",
                      "href": "/fertilizacao", "href_label": "Ver na Adubação"})
    last_rain = max((r.rainfall_date for r in rainfalls if r.rainfall_date), default=None)
    rainy_season = today.month in (10, 11, 12, 1, 2, 3)
    if rainy_season and (last_rain is None or (today - last_rain).days >= 7):
        days_txt = f"há {(today - last_rain).days} dias" if last_rain else "ainda"
        todos.append({"tone": "is-warn", "icon": "alert", "module": "Chuva",
                      "title": f"Nenhuma chuva registrada {days_txt}",
                      "text": "Época de chuvas: confira o pluviômetro e registre a leitura.",
                      "action": "chuva"})
    return todos[:4]


def build_panel_kpis(*, daily: dict[date, float], rainfalls: list, irrigations: list, plot_rows: list, today: date, since_year: int | None) -> dict[str, Any]:
    month_start = today.replace(day=1)
    month_rain = _sum_range(daily, month_start, today)
    month_totals: dict[int, float] = defaultdict(float)
    for d, v in daily.items():
        if d.month == today.month and d.year < today.year and (not since_year or d.year >= since_year):
            month_totals[d.year] += v
    month_avg = round(sum(month_totals.values()) / len(month_totals), 1) if month_totals else None
    s_start = safra_start(today)
    safra_rain = _sum_range(daily, s_start, today)
    prev_safras = []
    for back in range(1, 11):
        st = date(s_start.year - back, 7, 1)
        if since_year and st.year < since_year:
            break
        en = date(today.year - back, today.month, min(today.day, 28))
        values = [v for d, v in daily.items() if st <= d <= en]
        if values:
            prev_safras.append(sum(values))
    safra_avg = round(sum(prev_safras) / len(prev_safras), 1) if prev_safras else None
    start_30 = today - timedelta(days=29)
    irr_30 = [i for i in irrigations if i.irrigation_date and start_30 <= i.irrigation_date <= today]
    month_diff = round((month_rain - month_avg) / month_avg * 100) if month_avg else None
    safra_diff = round((safra_rain - safra_avg) / safra_avg * 100) if safra_avg else None
    return {
        "month_label": MONTHS_LONG[today.month].lower(),
        "month_rain": month_rain,
        "month_avg": month_avg,
        "month_diff": month_diff,
        "safra_label": safra_label(s_start),
        "safra_rain": safra_rain,
        "safra_avg": safra_avg,
        "safra_diff": safra_diff,
        "irr_30_m3": round(sum(float(i.volume_liters or 0) for i in irr_30) / 1000, 1),
        "irr_30_count": len(irr_30),
        "irr_30_fert": sum(1 for i in irr_30 if (i.origin or "") == "fertilizacao"),
        "low_count": sum(1 for p in plot_rows if p["irrigated"] and p["status"]["key"] in {"warn", "crit"}),
        "irrigated_count": sum(1 for p in plot_rows if p["irrigated"]),
        "plot_count": len(plot_rows),
    }


# ----------------------------------------------------------------- chuva

def build_rain_page(*, daily: dict[date, float], rainfalls: list, irrigations: list, plots: list, today: date,
                    rain_settings: dict[str, Any], period: dict[str, Any], local: str, search: str) -> dict[str, Any]:
    rainy_day_mm = float(rain_settings.get("rainy_day_mm") or 1.0)
    heavy_mm = float(rain_settings.get("heavy_rain_mm") or 30.0)
    since_year = rain_settings.get("average_since_year")
    plot_by_id = {p.id: p for p in plots}

    s_start = safra_start(today)
    safra_days = {d: v for d, v in daily.items() if s_start <= d <= today}
    biggest = max(safra_days.items(), key=lambda kv: kv[1], default=None)
    rainy_30 = sum(1 for d, v in daily.items() if today - timedelta(days=29) <= d <= today and v >= rainy_day_mm)
    last = max(((d, v) for d, v in daily.items() if d <= today and v >= rainy_day_mm), default=None)

    # gráfico 12 meses: chuva, média dos anos anteriores e irrigação média dos talhões irrigados
    by_ym: dict[tuple[int, int], float] = defaultdict(float)
    for d, v in daily.items():
        by_ym[(d.year, d.month)] += v
    irrigated_ids = {p.id for p in plots if is_irrigated(p)}
    irr_ym: dict[tuple[int, int], float] = defaultdict(float)
    for i in irrigations:
        p = plot_by_id.get(i.plot_id)
        if p and i.irrigation_date:
            irr_ym[(i.irrigation_date.year, i.irrigation_date.month)] += irrigation_mm(i.volume_liters, p.area_hectares)
    months = []
    for k in range(-11, 1):
        y, m = _month_shift(today.year, today.month, k)
        prev = [val for (yy, mm_), val in by_ym.items() if mm_ == m and yy < y and (not since_year or yy >= since_year)]
        avg = sum(prev) / len(prev) if prev else None
        irr_avg = irr_ym.get((y, m), 0.0) / len(irrigated_ids) if irrigated_ids else 0.0
        months.append({"label": MONTHS_SHORT[m].capitalize(), "year": y, "rain": round(by_ym.get((y, m), 0.0), 1),
                       "avg": round(avg, 1) if avg is not None else None, "irr": round(irr_avg, 1)})
    top = max([m["rain"] for m in months] + [m["avg"] or 0 for m in months] + [m["irr"] for m in months] + [10])
    for m in months:
        m["rain_h"] = round(m["rain"] / top * 100, 1)
        m["irr_h"] = round(m["irr"] / top * 100, 1)
        m["avg_h"] = round(m["avg"] / top * 100, 1) if m["avg"] is not None else None
        m["tip"] = f"{m['label']}/{str(m['year'])[2:]}: chuva {fmt_br(m['rain'])} mm" + (f", média {fmt_br(m['avg'])} mm" if m["avg"] is not None else "") + (f", irrigação {fmt_br(m['irr'])} mm" if m["irr"] else "")
    has_avg = any(m["avg"] is not None for m in months)

    # lista
    q = (search or "").strip().lower()
    items = []
    for r in sorted(rainfalls, key=lambda x: (x.rainfall_date or date.min, x.id), reverse=True):
        if not _in_period(r.rainfall_date, period):
            continue
        if local == "fazenda" and r.plot_id is not None:
            continue
        if local.isdigit() and r.plot_id != int(local):
            continue
        plot = plot_by_id.get(r.plot_id) if r.plot_id else None
        where = plot.name if plot else "Fazenda inteira"
        area = (plot.group_name or "Talhão") if plot else "Todos os talhões"
        if q and q not in f"{where} {area} {r.source or ''} {r.notes or ''}".lower():
            continue
        mm = float(r.millimeters or 0)
        items.append({
            "id": r.id, "date": r.rainfall_date.strftime("%d/%m/%Y"), "date_short": r.rainfall_date.strftime("%d/%m"),
            "iso": r.rainfall_date.isoformat(), "ago": ago_label(r.rainfall_date, today), "mm": round(mm, 2),
            "bar": max(4, min(56, round(mm * 1.2))), "where": where, "area": area, "plot_id": r.plot_id,
            "source": r.source or "—", "notes": r.notes or "", "strong": mm >= heavy_mm,
        })
    total_mm = round(sum(i["mm"] for i in items), 1)
    return {
        "stats": {
            "safra_label": safra_label(s_start),
            "rainy_30": rainy_30,
            "last_label": (ago_label(last[0], today).lower() + f", {fmt_br(last[1], 0)} mm") if last else "nenhuma registrada",
            "biggest_mm": biggest[1] if biggest else None,
            "biggest_date": biggest[0].strftime("%d/%m") if biggest else "",
        },
        "months": months,
        "has_avg": has_avg,
        "rows": items,
        "total_mm": total_mm,
        "heavy_mm": heavy_mm,
    }


# ----------------------------------------------------------------- irrigação

def build_irrigation_page(*, irrigations: list, plots: list, today: date, period: dict[str, Any], origin: str,
                          plot_filter: int | None, search: str) -> dict[str, Any]:
    plot_by_id = {p.id: p for p in plots}
    q = (search or "").strip().lower()
    items = []
    for i in sorted(irrigations, key=lambda x: (x.irrigation_date or date.min, x.id), reverse=True):
        p = plot_by_id.get(i.plot_id)
        if not p or not _in_period(i.irrigation_date, period):
            continue
        is_fert = (i.origin or "") == "fertilizacao"
        if origin == "manual" and is_fert:
            continue
        if origin == "fert" and not is_fert:
            continue
        if plot_filter and i.plot_id != plot_filter:
            continue
        if q and q not in f"{p.name} {p.group_name or ''} {i.notes or ''}".lower():
            continue
        vol = float(i.volume_liters or 0)
        items.append({
            "id": i.id, "date": i.irrigation_date.strftime("%d/%m/%Y"), "date_short": i.irrigation_date.strftime("%d/%m"),
            "iso": i.irrigation_date.isoformat(), "ago": ago_label(i.irrigation_date, today),
            "plot_id": p.id, "plot": p.name, "type_label": IRRIGATION_TYPE_LABELS.get(p.irrigation_type or "none", "Sequeiro"),
            "minutes": int(i.duration_minutes or 0), "time": fmt_hm(i.duration_minutes), "m3": round(vol / 1000, 2),
            "mm": irrigation_mm(vol, p.area_hectares), "fert": is_fert,
            "origin_label": "Fertirrigação" if is_fert else "Manual", "origin_cls": "is-ok" if is_fert else "is-neutral",
            "notes": i.notes or "",
        })
    count = len(items)
    return {
        "rows": items,
        "stats": {
            "m3": round(sum(x["m3"] for x in items), 1),
            "hours": fmt_hm(sum(x["minutes"] for x in items)),
            "avg_mm": round(sum(x["mm"] for x in items) / count, 1) if count else 0.0,
            "count": count,
            "manual": sum(1 for x in items if not x["fert"]),
            "fert": sum(1 for x in items if x["fert"]),
        },
    }


# ----------------------------------------------------------------- histórico

def build_history(*, daily: dict[date, float], today: date, rainy_day_mm: float, since_year: int | None) -> dict[str, Any]:
    current = safra_start(today)
    starts = [date(current.year - 2, 7, 1), date(current.year - 1, 7, 1), current]
    colors = ("c1", "c2", "c3")
    safras = []
    for idx, st in enumerate(starts):
        en = min(date(st.year + 1, 6, 30), today)
        vals = [0.0] * 12
        rainy = 0
        biggest = 0.0
        for d, v in daily.items():
            if st <= d <= en:
                vals[(d.month - 7) % 12] += v
                if v >= rainy_day_mm:
                    rainy += 1
                biggest = max(biggest, v)
        has_data = any(st <= d <= en for d in daily)
        safras.append({
            "label": safra_label(st) + (" (até hoje)" if st == current else ""), "cls": colors[idx],
            "months": [round(v, 1) for v in vals], "total": round(sum(vals), 1), "has_data": has_data,
            "note": f"{rainy} dias de chuva · maior: {fmt_br(biggest, 0)} mm" if has_data else "Sem leituras registradas",
            "current": st == current,
        })
    top = max([v for s in safras for v in s["months"]] + [10])
    labels = ["Jul", "Ago", "Set", "Out", "Nov", "Dez", "Jan", "Fev", "Mar", "Abr", "Mai", "Jun"]
    month_cols = []
    for k, lbl in enumerate(labels):
        month_cols.append({"label": lbl, "bars": [
            {"cls": s["cls"], "h": round(s["months"][k] / top * 100, 1), "tip": f"{lbl} · safra {s['label']}: {fmt_br(s['months'][k])} mm"}
            for s in safras
        ]})

    # comparação com a safra passada no mesmo ponto
    cur, prev = safras[2], safras[1]
    upto = (today.month - 7) % 12 + 1
    cur_sum = round(sum(cur["months"][:upto]), 1)
    prev_sum = round(sum(prev["months"][:upto]), 1)
    insight = None
    if prev["has_data"] and prev_sum > 0:
        diff = round((cur_sum - prev_sum) / prev_sum * 100)
        if diff <= -15:
            insight = {"tone": "is-warn", "title": "As chuvas desta safra estão atrasadas.",
                       "text": f"Até {MONTHS_LONG[today.month].lower()} choveu {fmt_br(cur_sum, 0)} mm, contra {fmt_br(prev_sum, 0)} mm na safra passada. Os talhões de sequeiro sentem mais."}
        elif diff >= 15:
            insight = {"tone": "is-info", "title": "Esta safra está mais chuvosa.",
                       "text": f"Até {MONTHS_LONG[today.month].lower()} choveu {fmt_br(cur_sum, 0)} mm, contra {fmt_br(prev_sum, 0)} mm na safra passada."}
        else:
            insight = {"tone": "is-ok", "title": "Chuvas parecidas com a safra passada.",
                       "text": f"Até {MONTHS_LONG[today.month].lower()}: {fmt_br(cur_sum, 0)} mm nesta safra e {fmt_br(prev_sum, 0)} mm na passada."}

    # veranicos: 10+ dias seguidos sem chuva útil entre outubro e março, só onde há leituras
    spells = []
    if daily:
        first = max(min(daily), starts[0])
        run_start = None
        day = first
        while day <= today:
            wet_season = day.month in (10, 11, 12, 1, 2, 3)
            useful = daily.get(day, 0.0) >= USEFUL_RAIN_MM
            if wet_season and not useful:
                run_start = run_start or day
            else:
                if run_start and (day - run_start).days >= DRY_SPELL_DAYS:
                    spells.append((run_start, day - timedelta(days=1)))
                run_start = None
            day += timedelta(days=1)
        if run_start and (today - run_start).days + 1 >= DRY_SPELL_DAYS:
            spells.append((run_start, today))
    veranicos = []
    for st, en in sorted(spells, reverse=True)[:4]:
        n = (en - st).days + 1
        veranicos.append({
            "days": n, "range": f"{st.strftime('%d/%m/%Y')} a {en.strftime('%d/%m/%Y')}" + (" (em andamento)" if en == today else ""),
            "safra": safra_label(safra_start(st)), "cls": "is-crit" if n >= 20 else "is-warn",
        })
    return {"safras": safras, "months": month_cols, "insight": insight, "veranicos": veranicos,
            "since_year": since_year}


# ----------------------------------------------------------------- formulários

def build_form_data(*, plot_rows: list[dict[str, Any]], launch_ids: set[int], forecast: list[dict[str, Any]],
                    today: date, rain_settings: dict[str, Any], need_day: float) -> dict[str, Any]:
    groups: dict[str, list[int]] = defaultdict(list)
    for p in plot_rows:
        if p["setor"]:
            groups[p["setor"]].append(p["id"])
    soon = [d for d in forecast[:3] if d["mm"] >= 10]
    rain_soon = ""
    if soon:
        rain_soon = " e ".join(f"{fmt_br(d['mm'], 0)} mm {on_day(d)}" for d in soon)
    return {
        "today": today.isoformat(),
        "yesterday": (today - timedelta(days=1)).isoformat(),
        "heavy_mm": float(rain_settings.get("heavy_rain_mm") or 30),
        "need_day": need_day,
        "rain_soon": rain_soon,
        "groups": [{"name": k, "ids": v} for k, v in sorted(groups.items())],
        "plots": [
            {
                "id": p["id"], "name": p["name"], "setor": p["setor"], "variety": p["variety"], "area": p["area"],
                "irrigated": p["irrigated"], "type_label": p["type_label"], "flow_lph": p["flow_lph"],
                "total": p["total"], "need": p["need"], "status": p["status"]["label"], "status_cls": p["status"]["cls"],
                "can_irrigate": p["irrigated"] and p["id"] in launch_ids,
            }
            for p in plot_rows
        ],
    }
