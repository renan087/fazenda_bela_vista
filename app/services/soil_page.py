"""Dados da página Análise de solo: situação de cada talhão, leitura do laudo e o que fazer.

A leitura dos números usa o mesmo motor agronômico da recomendação (Manual do Café / 5ª Aproximação).
Quando o laudo já tem recomendação v3, usamos os indicadores e prioridades gravados nela.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from app.services.agronomy import references as R
from app.services.agronomy.soil import interpret, read_soil, texture_for
from app.services.openai_service import read_soil_recommendation
from app.services.soil_measurements import parse_metadata

STALE_MONTHS = 24
MONTHS = ("jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez")
CANEPHORA_WORDS = ("conilon", "robusta", "canephora")

STATUS = {
    "corrigir": {"label": "Corrigir o solo", "fg": "#8A5A00", "bg": "#FFF6E5", "dot": "#D18A00", "sub": "calagem ou gessagem"},
    "vencido": {"label": "Laudo vencido", "fg": "#1F5FA8", "bg": "#E8F1FB", "dot": "#1F5FA8", "sub": "mais de 2 anos"},
    "sem": {"label": "Sem laudo", "fg": "#5B6660", "bg": "#EEF1ED", "dot": "#7A857E", "sub": "coletar amostra"},
    "ok": {"label": "Em dia", "fg": "#1F7A3A", "bg": "#E6F4E2", "dot": "#1F7A3A", "sub": "só adubar"},
}
ORDER = {"corrigir": 0, "vencido": 1, "sem": 2, "ok": 3}

# Situação do motor → tom de cor na tela.
TONE_BY_STATUS = {"critico": "err", "baixo": "err", "atencao": "warn", "adequado": "ok", "alto": "info", "neutro": "muted"}
TONES = {
    "err": {"fg": "#B42318", "bg": "#FDECEA", "zone": "#EDA098"},
    "warn": {"fg": "#8A5A00", "bg": "#FFF6E5", "zone": "#EDC772"},
    "ok": {"fg": "#1F7A3A", "bg": "#E6F4E2", "zone": "#9ACD92"},
    "info": {"fg": "#1F5FA8", "bg": "#E8F1FB", "zone": "#99BEE8"},
    "muted": {"fg": "#5B6660", "bg": "#EEF1ED", "zone": "#D5DBD3"},
}
STD5 = ("err", "err", "warn", "ok", "info")      # muito baixo | baixo | médio | bom | muito bom
ACID5 = ("ok", "ok", "warn", "err", "err")       # Al, H+Al, m: quanto menos, melhor

# Ordem e nome curto dos indicadores principais exibidos na tela.
MAIN = (
    ("ph", "Acidez (pH)", "pH"),
    ("base_saturation", "Saturação por bases", "V%"),
    ("phosphorus", "Fósforo", "P"),
    ("potassium", "Potássio", "K"),
    ("calcium", "Cálcio", "Ca"),
    ("magnesium", "Magnésio", "Mg"),
    ("organic_matter", "Matéria orgânica", "MO"),
    ("aluminum", "Alumínio", "Al"),
)
SHORT = {key: short for key, _, short in MAIN}
NAMES = {key: name for key, name, _ in MAIN}
UNIT_LABEL = {"ph": "em água", "base_saturation": "%", "organic_matter": "dag/kg"}
EXTRA = (("h_al", "H + Al"), ("ctc", "CTC"), ("sb", "Soma de bases"), ("m", "Saturação por alumínio"),
         ("sulfur", "Enxofre (S)"), ("boron", "Boro (B)"), ("zinc", "Zinco (Zn)"), ("copper", "Cobre (Cu)"),
         ("manganese", "Manganês (Mn)"), ("iron", "Ferro (Fe)"), ("clay", "Argila"), ("p_rem", "P remanescente"))
EXTRA_META_DISPLAY = (
    ("silt", "Silte"),
    ("sand_total", "Areia total"),
    ("sand_coarse", "Areia grossa"),
    ("sand_fine", "Areia fina"),
    ("sodium", "Sódio (Na)"),
    ("organic_carbon", "Carbono orgânico (C.O.)"),
    ("smp", "Índice SMP"),
    ("pst", "Sódio trocável (PST)"),
)
DECIMALS = {"ph": 1, "base_saturation": 0, "phosphorus": 1, "potassium": 0, "calcium": 1, "magnesium": 1,
            "organic_matter": 1, "aluminum": 1, "h_al": 1, "ctc": 1, "sb": 1, "m": 0, "clay": 0}
HISTORY_KEYS = ("base_saturation", "ph", "phosphorus", "potassium")


def fmt(value: float | None, places: int = 1) -> str:
    if value is None:
        return "—"
    text = f"{float(value):,.{places}f}"
    return text.replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_value(key: str, value: float | None) -> str:
    if value is None:
        return "—"
    text = fmt(value, DECIMALS.get(key, 2))
    return text + "%" if key in ("base_saturation", "m") else text


def month_label(day: date | None, full_year: bool = False) -> str:
    if not day:
        return "—"
    return f"{MONTHS[day.month - 1]}/{day.year if full_year else str(day.year)[2:]}"


def months_between(start: date, end: date) -> int:
    return max(0, (end.year - start.year) * 12 + end.month - start.month - (1 if end.day < start.day else 0))


def _species(plot) -> str:
    variety = getattr(plot, "variety", None)
    text = " ".join(str(getattr(variety, attr, "") or "") for attr in ("species", "name")).lower()
    return "canephora" if any(word in text for word in CANEPHORA_WORDS) else "arabica"


def phosphorus_limits(texture) -> tuple | None:
    if texture.prem is not None:
        for low, high, limits in R.P_CLASSES_BY_PREM:
            if low <= texture.prem <= high:
                return limits
    span = texture.clay_range()
    if span:
        for low, high, limits in R.P_CLASSES_BY_CLAY:
            if (low, high) == span:
                return limits
    return None


def scale_for(key: str, texture=None, species: str = "arabica") -> dict | None:
    """Faixas da régua de cada indicador: limites superiores das classes e o tom de cada classe."""
    if key == "ph":
        return {"limits": R.PH_WATER_LIMITS, "tones": ("err", "err", "ok", "info", "info"), "min": 4.0}
    if key == "base_saturation":
        return {"limits": R.SOIL_CLASSES_MG["base_saturation"], "tones": STD5}
    if key == "organic_matter":
        return {"limits": R.SOIL_CLASSES_MG["organic_matter_dag"], "tones": STD5}
    if key in ("calcium", "magnesium", "ctc", "sb"):
        return {"limits": R.SOIL_CLASSES_MG[key], "tones": STD5}
    if key in ("aluminum", "h_al", "m"):
        return {"limits": R.SOIL_CLASSES_MG[key], "tones": ACID5}
    if key == "potassium":
        return {"limits": R.K_COFFEE_LIMITS, "tones": ("err", "warn", "ok", "ok")}
    if key == "phosphorus" and texture is not None and species != "canephora":
        limits = phosphorus_limits(texture)
        return {"limits": limits, "tones": STD5} if limits else None
    return None


def bar_for(key: str, value: float | None, texture=None, species: str = "arabica") -> dict | None:
    scale = scale_for(key, texture, species)
    if value is None or not scale:
        return None
    limits = scale["limits"]
    low = scale.get("min", 0.0)
    high = limits[-1] + (limits[-1] - limits[-2])
    span = high - low
    points = [low, *limits, high]
    zones = []
    for index, tone in enumerate(scale["tones"]):
        width = (min(points[index + 1], high) - max(points[index], low)) / span * 100
        if width > 0.5:
            zones.append({"w": round(width, 2), "bg": TONES[tone]["zone"]})
    marker = max(1.0, min(99.0, (value - low) / span * 100))
    return {"zones": zones, "mk": round(marker, 1)}


def _trend_tone(key: str, before: float, after: float, texture=None, species: str = "arabica") -> str:
    """Verde quando o valor chegou mais perto da faixa boa; vermelho quando se afastou."""
    scale = scale_for(key, texture, species)
    if not scale:
        return "muted"
    low = scale.get("min", 0.0)
    points = [low, *scale["limits"], float("inf")]
    good = [(points[i], points[i + 1]) for i, tone in enumerate(scale["tones"]) if tone == "ok"]
    if not good:
        return "muted"
    start, end = good[0][0], good[-1][1]
    distance = lambda v: 0.0 if start <= v <= end else min(abs(v - start), abs(v - end))  # noqa: E731
    if distance(after) < distance(before) or (distance(after) == 0 and distance(before) == 0):
        return "ok"
    return "err" if distance(after) > distance(before) else "muted"


PH_WORDS = {"Muito baixo": "Muito ácido", "Baixo": "Ácido", "Alto": "Pouco ácido", "Muito alto": "Alcalino"}
WORDS = {
    "std": ("Muito baixo", "Baixo", "Médio", "Bom", "Muito bom"),
    "ph": ("Muito ácido", "Ácido", "Bom", "Pouco ácido", "Alcalino"),
    "acid": ("Muito baixo", "Baixo", "Médio", "Alto", "Muito alto"),
    "k": ("Baixo", "Médio", "Bom", "Muito bom"),
}


def _word(key: str, klass: str | None) -> str:
    if not klass:
        return "Sem classe"
    return PH_WORDS.get(klass, klass) if key == "ph" else klass


def form_scales() -> dict:
    """Faixas usadas no formulário para mostrar, enquanto digita, se o número está bom."""
    out = {}
    for key in ("ph", "base_saturation", "organic_matter", "calcium", "magnesium", "ctc", "aluminum", "h_al", "potassium"):
        scale = scale_for(key)
        words = WORDS["ph"] if key == "ph" else WORDS["acid"] if key in ("aluminum", "h_al") else WORDS["k"] if key == "potassium" else WORDS["std"]
        out[key] = {"limits": list(scale["limits"]), "tones": list(scale["tones"]), "min": scale.get("min", 0.0), "words": list(words)}
    out["phosphorus"] = {"limits": None, "tones": list(STD5), "min": 0.0, "words": list(WORDS["std"])}
    return out


def _plan(analysis) -> dict | None:
    plan = read_soil_recommendation(analysis.ai_recommendation)
    return plan if plan and plan.get("versao") == 3 else None


def _indicators(analysis, plot, reading, plan) -> tuple[list[dict], Any, str]:
    texture = texture_for(reading, getattr(plot, "soil_texture", None))
    species = _species(plot)
    rows = (plan or {}).get("indicadores") or interpret(reading, texture, species)
    return rows, texture, species


def _depth(metadata: dict) -> tuple[str, bool]:
    low, high = metadata.get("depth_from_cm"), metadata.get("depth_to_cm")
    if low is None or high is None:
        return "0–20 cm", False
    clean = lambda v: int(v) if float(v).is_integer() else v  # noqa: E731
    return f"{clean(float(low))}–{clean(float(high))} cm", float(low) >= 15


def _needs_correction(plan: dict | None, reading) -> bool:
    if plan:
        return any(c.get("necessario") for c in plan.get("corretivos") or [])
    v = reading.get("base_saturation")
    return v is not None and v < 50


def _timeline(plan: dict | None, area: float) -> list[dict]:
    if not plan:
        return []
    out = []
    for event in plan.get("cronograma") or []:
        try:
            day = date.fromisoformat(str(event.get("data")))
        except ValueError:
            continue
        items = event.get("itens") or []
        qty = ""
        if items:
            first = items[0]
            total = first.get("total_kg")
            if total is None and first.get("kg_ha") is not None and area:
                total = float(first["kg_ha"]) * area
            if total is not None:
                qty = f"{fmt(total / 1000, 1)} t" if total >= 1000 else f"{fmt(total, 0)} kg"
            name = str(first.get("produto") or "").split(" (")[0]
            qty = " · ".join(part for part in (qty, name) if part)
        out.append({
            "date": day.isoformat(), "day": f"{day.day:02d}", "mon": MONTHS[day.month - 1],
            "op": str(event.get("operacao") or "Aplicação"), "qty": qty,
            "fix": str(event.get("chave") or "") in ("calagem", "gessagem"),
        })
    out.sort(key=lambda e: e["date"])
    return out


def build_soil_page(*, analyses: list, plots: list, today: date, allowed_pages: set[str],
                    agenda_counts: dict[int, int] | None = None, can_write: bool = True) -> dict[str, Any]:
    """Monta a lista de talhões, a aba de laudos e os dados do painel/ficha de cada talhão."""
    agenda_counts = agenda_counts or {}
    by_plot: dict[int, list] = {}
    for item in sorted(analyses, key=lambda a: (a.analysis_date or date.min, a.id), reverse=True):
        by_plot.setdefault(item.plot_id, []).append(item)

    laudo_rows: list[dict] = []
    plot_rows: list[dict] = []
    details: dict[str, dict] = {}
    labs: dict[str, int] = {}
    v_values: list[float] = []

    for plot in sorted(plots, key=lambda p: (p.name or "").lower()):
        area = float(plot.area_hectares or 0)
        variety = getattr(getattr(plot, "variety", None), "name", None) or ""
        items = by_plot.get(plot.id, [])
        readings = {}
        surface, subsoil = [], []
        for item in items:
            metadata = parse_metadata(item.laboratory_metadata)
            depth_label, is_sub = _depth(metadata)
            reading = read_soil(item)
            readings[item.id] = (reading, metadata, depth_label, is_sub)
            (subsoil if is_sub else surface).append(item)
            if item.laboratory:
                labs[item.laboratory] = labs.get(item.laboratory, 0) + 1
        latest = surface[0] if surface else (items[0] if items else None)
        detail: dict[str, Any] = {
            "id": plot.id, "name": plot.name, "variety": variety, "area": round(area, 2),
            "sub": " · ".join(part for part in (variety, f"{fmt(area, 1)} ha") if part),
            "pLimits": None,
        }
        if not latest:
            status = "sem"
            detail.update({"hasLaudo": False})
            todo = "Registrar o primeiro laudo"
            chips: list[dict] = []
            when, age_txt, age_months = "Sem laudo", "Nunca analisado", None
        else:
            reading, metadata, depth_label, _ = readings[latest.id]
            plan = _plan(latest)
            plan_allowed = bool(plan) and set(plan.get("modulos_utilizados", [])) <= allowed_pages
            sample_day = reading.sample_date or latest.analysis_date
            age_months = months_between(sample_day, today) if sample_day else 0
            rows, texture, species = _indicators(latest, plot, reading, plan)
            p_limits = phosphorus_limits(texture) if species != "canephora" else None
            detail["pLimits"] = list(p_limits) if p_limits else None
            by_key = {row["id"]: row for row in rows}
            if age_months > STALE_MONTHS:
                status = "vencido"
            elif _needs_correction(plan, reading):
                status = "corrigir"
            else:
                status = "ok"
            previous = surface[1] if len(surface) > 1 else None
            prev_reading = readings[previous.id][0] if previous else None

            indicators = []
            for key, name, short in MAIN:
                row = by_key.get(key)
                value = row["valor"] if row else reading.get(key)
                if value is None:
                    continue
                tone = TONE_BY_STATUS.get(row["status"], "muted") if row else "muted"
                delta, delta_tone = "", "muted"
                if prev_reading and prev_reading.get(key) is not None:
                    diff = value - prev_reading.get(key)
                    places = DECIMALS.get(key, 1)
                    if abs(diff) >= (0.5 if places == 0 else 0.05):
                        word = "subiu" if diff > 0 else "caiu"
                        unit = " pontos" if key == "base_saturation" else ""
                        delta = f"{'↑' if diff > 0 else '↓'} {word} {fmt(abs(diff), places)}{unit} desde {month_label(previous.analysis_date)}"
                        delta_tone = _trend_tone(key, prev_reading.get(key), value, texture, species)
                    else:
                        delta = f"igual a {month_label(previous.analysis_date)}"
                indicators.append({
                    "key": key, "label": name, "short": short,
                    "unit": UNIT_LABEL.get(key, (row or {}).get("unidade") or ""),
                    "value": fmt_value(key, value), "word": _word(key, (row or {}).get("classe")),
                    "tone": tone, "good": (row or {}).get("faixa_ideal") or "",
                    "bar": bar_for(key, value, texture, species), "delta": delta, "deltaTone": delta_tone,
                })
            chips = [{"l": i["short"], "v": i["value"], "tone": i["tone"]}
                     for i in indicators if i["key"] in ("ph", "base_saturation", "phosphorus", "potassium")]
            if status != "vencido" and reading.get("base_saturation") is not None:
                v_values.append(reading.get("base_saturation"))
            extra = []
            for key, name in EXTRA:
                value = reading.get(key)
                if value is None:
                    continue
                row = by_key.get(key)
                unit = (row or {}).get("unidade") or ("%" if key in ("m", "clay") else "cmolc/dm³" if key in ("h_al", "ctc", "sb") else "mg/dm³")
                word = f" · {row['classe']}" if row and row.get("classe") and row["classe"] != "Sem classe" else ""
                extra.append({"l": name, "v": f"{fmt_value(key, value)} {unit if key not in ('m',) else ''}".strip() + word})
            meta_extras = metadata.get("extra_values") or {}
            meta_units = metadata.get("units") or {}
            for key, name in EXTRA_META_DISPLAY:
                val = meta_extras.get(key)
                if val is None:
                    continue
                unit = meta_units.get(key) or ""
                places = 0 if key in ("silt", "sand_total", "sand_coarse", "sand_fine") and unit == "g/kg" else 2
                extra.append({"l": name, "v": f"{fmt(val, places)} {unit}".strip()})
            if metadata.get("textural_class"):
                extra.append({"l": "Classe textural", "v": str(metadata["textural_class"])})
            if metadata.get("sample_code"):
                extra.append({"l": "Código da amostra", "v": str(metadata["sample_code"])})
            for ld_key, ld_text in (metadata.get("below_detection_limits") or {}).items():
                ld_label = NAMES.get(ld_key) or dict(EXTRA).get(ld_key) or dict(EXTRA_META_DISPLAY).get(ld_key) or ld_key
                extra.append({"l": f"{ld_label} (limite detecção)", "v": str(ld_text)})

            history = []
            for item in reversed(surface):
                r = readings[item.id][0]
                point = {"d": month_label(item.analysis_date), "id": item.id}
                for key in HISTORY_KEYS:
                    point[key] = round(r.get(key), 2) if r.get(key) is not None else None
                history.append(point)
            sub_info = None
            recent_sub = next((s for s in subsoil if (today - s.analysis_date).days <= 730), None)
            if recent_sub:
                rs = readings[recent_sub.id][0]
                parts = []
                if rs.get("aluminum") is not None:
                    parts.append(f"alumínio {fmt(rs.get('aluminum'), 1)}")
                if rs.get("calcium") is not None:
                    parts.append(f"cálcio {fmt(rs.get('calcium'), 1)}")
                if rs.get("base_saturation") is not None:
                    parts.append(f"V% {fmt(rs.get('base_saturation'), 0)}%")
                sub_info = {"date": recent_sub.analysis_date.strftime("%d/%m/%Y"), "text": ", ".join(parts)}

            priorities = []
            if plan and plan_allowed:
                for index, row in enumerate(plan.get("prioridades") or [], start=1):
                    priorities.append({"i": index, "t": row.get("titulo") or "", "d": row.get("detalhe") or "",
                                       "q": f"Quando: {row['quando']}" if row.get("quando") else ""})
            events = len(plan.get("cronograma") or []) if plan else 0
            agenda = agenda_counts.get(latest.id, 0)
            if status == "vencido":
                todo = "Coletar nova amostra"
            elif agenda:
                todo = f"{agenda} aplicaç{'ões' if agenda > 1 else 'ão'} na agenda"
            elif priorities:
                todo = priorities[0]["t"]
            elif not plan:
                todo = "Calcular a recomendação"
            else:
                todo = "Agendar a adubação"
            when = f"Laudo {month_label(sample_day, full_year=True)}"
            age_txt = "Registrado este mês" if age_months < 1 else f"há {age_months} {'mês' if age_months == 1 else 'meses'}"
            detail.update({
                "hasLaudo": True,
                "latest": {
                    "id": latest.id, "date": (sample_day or latest.analysis_date).strftime("%d/%m/%Y"),
                    "lab": latest.laboratory or "", "depth": depth_label, "hasPdf": bool(latest.pdf_filename),
                    "months": age_months,
                },
                "indicators": indicators, "extra": extra, "history": history, "subsoil": sub_info,
                "rec": {
                    "has": bool(plan), "allowed": plan_allowed, "outdated": latest.ai_status == "outdated",
                    "error": bool(latest.ai_error) and not plan, "priorities": priorities,
                    "timeline": _timeline(plan, area) if plan_allowed and status != "vencido" else [],
                    "alerts": (plan.get("alertas") or [])[:3] if plan_allowed else [],
                },
                "canSchedule": bool(events) and plan_allowed and status != "vencido" and not agenda and can_write,
                "agenda": agenda,
                "issues": reading.issues[:3],
                "edit": _edit_payload(latest, metadata),
            })
            detail["laudos"] = []
            for item in items:
                r, md, dl, is_sub = readings[item.id]
                info = " · ".join(part for part in (
                    item.laboratory or "",
                    f"pH {fmt(r.get('ph'), 1)}" if r.get("ph") is not None else "",
                    f"V% {fmt(r.get('base_saturation'), 0)}%" if r.get("base_saturation") is not None else "",
                ) if part)
                detail["laudos"].append({"id": item.id, "when": item.analysis_date.strftime("%d/%m/%Y"),
                                         "depth": dl, "sub": is_sub, "info": info, "hasPdf": bool(item.pdf_filename)})
        st = STATUS[status]
        detail["status"] = {"key": status, **st}
        detail["todo"] = todo
        details[str(plot.id)] = detail
        plot_rows.append({
            "id": plot.id, "name": plot.name, "sub": detail["sub"], "status": status, "st": st,
            "when": when, "age": age_txt, "ageStale": age_months is None or age_months > STALE_MONTHS,
            "ageMonths": -1 if age_months is None else age_months,
            "chips": [dict(c, fg=TONES[c["tone"]]["fg"]) for c in chips], "todo": todo,
            "search": f"{plot.name} {variety}".lower(), "order": ORDER[status],
        })
        for item in items:
            reading, metadata, depth_label, is_sub = readings[item.id]
            is_latest = latest is not None and item.id == latest.id
            if is_sub:
                badge = {"label": "Subsolo", "fg": "#5B6660", "bg": "#EEF1ED"}
            elif not is_latest:
                badge = {"label": "Histórico", "fg": "#5B6660", "bg": "#EEF1ED"}
            elif status == "vencido":
                badge = {"label": "Vencido", "fg": STATUS["vencido"]["fg"], "bg": STATUS["vencido"]["bg"]}
            elif agenda_counts.get(item.id):
                badge = {"label": "Na agenda", "fg": "#1F5FA8", "bg": "#E8F1FB"}
            elif _plan(item):
                badge = {"label": "Recomendação pronta", "fg": "#1F7A3A", "bg": "#E6F4E2"}
            else:
                badge = {"label": "Sem recomendação", "fg": "#5B6660", "bg": "#EEF1ED"}
            row_chips = []
            for key in ("ph", "base_saturation"):
                value = reading.get(key)
                if value is None:
                    continue
                bar_tone = "muted"
                scale = scale_for(key)
                if scale:
                    index = sum(1 for limit in scale["limits"] if value > limit)
                    bar_tone = scale["tones"][min(index, len(scale["tones"]) - 1)]
                row_chips.append({"l": SHORT[key], "v": fmt_value(key, value), "fg": TONES[bar_tone]["fg"]})
            laudo_rows.append({
                "id": item.id, "plotId": plot.id, "plot": plot.name, "lab": item.laboratory or "",
                "date": item.analysis_date.strftime("%d/%m/%Y"), "sort": item.analysis_date.isoformat(),
                "depth": depth_label, "sub": is_sub, "chips": row_chips, "badge": badge,
                "hasPdf": bool(item.pdf_filename), "search": f"{plot.name} {item.laboratory or ''}".lower(),
            })

    plot_rows.sort(key=lambda r: (r["order"], r["name"].lower()))
    laudo_rows.sort(key=lambda r: (r["sort"], r["id"]), reverse=True)
    counts = {key: sum(1 for r in plot_rows if r["status"] == key) for key in STATUS}
    avg_v = round(sum(v_values) / len(v_values)) if v_values else None
    return {
        "segments": [{"key": key, "label": STATUS[key]["label"], "sub": STATUS[key]["sub"], "dot": STATUS[key]["dot"],
                      "count": counts[key]} for key in ("corrigir", "vencido", "sem", "ok")],
        "avg_v": avg_v,
        "avg_bar": bar_for("base_saturation", avg_v) if avg_v is not None else None,
        "plots": plot_rows,
        "laudos": laudo_rows,
        "details": details,
        "labs": [{"name": name, "count": count} for name, count in sorted(labs.items(), key=lambda kv: -kv[1])][:4],
        "total_area": round(sum(float(p.area_hectares or 0) for p in plots), 1),
    }


def _edit_payload(analysis, metadata: dict) -> dict:
    """Valores do laudo como foram digitados, para abrir o formulário de correção."""
    values = {}
    for key in ("ph", "organic_matter", "phosphorus", "potassium", "calcium", "magnesium", "aluminum", "h_al",
                "ctc", "base_saturation"):
        raw = getattr(analysis, key, None)
        values[key] = None if raw is None else float(raw)
    for key, raw in (metadata.get("extra_values") or {}).items():
        values[key] = raw
    return {
        "id": analysis.id, "plotId": analysis.plot_id, "date": analysis.analysis_date.isoformat(),
        "collected": metadata.get("collected") or analysis.analysis_date.isoformat(),
        "lab": analysis.laboratory or "", "values": values,
        "units": metadata.get("units") or {}, "methods": metadata.get("methods") or {},
        "depthFrom": metadata.get("depth_from_cm"), "depthTo": metadata.get("depth_to_cm"),
        "pdf": analysis.pdf_filename or "", "notes": analysis.observations or "",
    }
