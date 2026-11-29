"""Normalização determinística de unidades/métodos, cálculos agronômicos e validações de consistência.

Toda conversão de unidade, cálculo derivado (ex.: H+Al = H + Al, Areia total = grossa + fina)
e validação cruzada (SB, t, T, V%, m%, soma granulométrica, plausibilidade) acontece aqui no
backend, nunca na IA.
"""
from __future__ import annotations

import re
import unicodedata
from datetime import date
from math import isfinite
from typing import Any

from app.services.agronomy.soil import K_MG_PER_CMOLC, PLAUSIBLE, to_canonical
from app.services.soil_import.schema import ExtractedMeasurement, ExtractedReport, ExtractedSample
from app.services.soil_measurements import EXTRA_FIELDS, FIELDS, METHODS

BASE_FORM_FIELDS = (
    "ph", "organic_matter", "phosphorus", "potassium", "calcium",
    "magnesium", "aluminum", "h_al", "ctc", "base_saturation",
)
ALL_FIELD_SPECS = {**FIELDS, **EXTRA_FIELDS}
FIELD_LABELS = {
    "ph": "pH",
    **{k: v[0] for k, v in ALL_FIELD_SPECS.items()},
}

# Mapeamento de parâmetro da IA -> campo do SiSFarm
PARAM_TO_FIELD = {
    "ph_water": "ph",
    "ph_cacl2": "ph",
    "ph_kcl": "ph",
    "ph_unknown": "ph",
    "smp": "smp",
    "organic_matter": "organic_matter",
    "organic_carbon": "organic_carbon",
    "phosphorus": "phosphorus",
    "potassium": "potassium",
    "calcium": "calcium",
    "magnesium": "magnesium",
    "aluminum": "aluminum",
    "h_al": "h_al",
    "sodium": "sodium",
    "sb": "sb",
    "t_effective": "t_effective",
    "ctc": "ctc",
    "base_saturation": "base_saturation",
    "m_saturation": "m_saturation",
    "pst": "pst",
    "sulfur": "sulfur",
    "boron": "boron",
    "zinc": "zinc",
    "copper": "copper",
    "manganese": "manganese",
    "iron": "iron",
    "p_rem": "p_rem",
    "clay": "clay",
    "silt": "silt",
    "sand_total": "sand_total",
    "sand_coarse": "sand_coarse",
    "sand_fine": "sand_fine",
}

_EMPTY_TOKENS = {"", "-", "--", "---", "—", "–", "nd", "n.d.", "n/d", "n/a", "na", "ni", "n.i.", "ausente", "*"}
_BELOW_LD_RE = re.compile(r"^\s*(?:<|<=|≤|abaixo\s+de|menor\s+que|ld\b|lq\b|tr\.?$|tra[çc]os?$)", re.IGNORECASE)
_NUM_RE = re.compile(r"[-+]?\d+(?:[.,]\d+)?")
_DEPTH_RE = re.compile(r"(\d+(?:[.,]\d+)?)\s*(?:a|-|–|—|/)\s*(\d+(?:[.,]\d+)?)\s*(?:cm)?", re.IGNORECASE)


def _norm(text: str | None) -> str:
    decomposed = unicodedata.normalize("NFKD", str(text or "").casefold())
    return " ".join("".join(c for c in decomposed if not unicodedata.combining(c)).split())


def _code_key(code: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", _norm(code))


def _parse_iso_date(raw: str | None) -> str | None:
    if not raw:
        return None
    s = str(raw).strip()
    m_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", s)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))).isoformat()
        except ValueError:
            return None
    m_br = re.match(r"^(\d{1,2})[/.-](\d{1,2})[/.-](\d{2,4})$", s)
    if m_br:
        day, mon, yr = int(m_br.group(1)), int(m_br.group(2)), int(m_br.group(3))
        if yr < 100:
            yr += 2000
        try:
            return date(yr, mon, day).isoformat()
        except ValueError:
            return None
    return None


def _parse_depth(depth_from: float | None, depth_to: float | None, raw_depth: str | None) -> tuple[float | None, float | None]:
    if depth_from is not None and depth_to is not None and isfinite(depth_from) and isfinite(depth_to):
        if 0 <= depth_from < depth_to <= 1000:
            return float(depth_from), float(depth_to)
    if raw_depth:
        m = _DEPTH_RE.search(raw_depth)
        if m:
            lo = float(m.group(1).replace(",", "."))
            hi = float(m.group(2).replace(",", "."))
            if 0 <= lo < hi <= 1000:
                return lo, hi
    return None, None


def normalize_unit(field: str, raw_unit: str | None) -> tuple[str, bool, str | None]:
    """Normaliza a unidade do laudo para uma das unidades suportadas pelo SiSFarm.

    Retorna ``(unidade_normalizada, reconhecida, observacao_conversao)``.
    """
    if field == "ph":
        return "", True, None
    spec = ALL_FIELD_SPECS.get(field)
    if not spec:
        return "", True, None
    allowed = spec[1]
    u_raw = (raw_unit or "").strip()
    if not u_raw:
        return allowed[0], False, None

    u = _norm(u_raw).replace(" ", "").replace("³", "3").replace("⁻", "-").replace("\u2212", "-").replace("·", "").replace(".", "")
    u = u.replace("(", "").replace(")", "")
    u = u.replace("dm-3", "/dm3").replace("kg-1", "/kg").replace("l-1", "/l").replace("cm-3", "/cm3")
    u = re.sub(r"/{2,}", "/", u)

    # Aliases padrão brasileiros
    alias: str | None = None
    note: str | None = None
    if u in {"%", "pct", "porcento", "dag/kg", "dagkg", "g/100g", "g/100cm3"}:
        alias = "%"
        if "dag" in u:
            note = "dag/kg equivale numericamente a %."
    elif u in {"g/dm3", "gdm3"}:
        alias = "g/dm³"
    elif u in {"g/kg", "gkg", "g/kgdetfsa", "g/kgtfsa"} or u.startswith("g/kg") or u.startswith("gkg"):
        alias = "g/kg"
    elif u in {"mg/dm3", "mgdm3", "ppm", "ug/ml", "µg/ml"}:
        alias = "mg/dm³"
        if u == "ppm":
            note = "ppm equivale numericamente a mg/dm³."
    elif u in {"mg/kg", "mgkg"}:
        alias = "mg/kg"
    elif u in {"mg/l", "mgl"}:
        alias = "mg/L"
    elif u in {"cmolc/dm3", "cmolcdm3", "cmol/dm3", "cmolc/dm3desolo", "meq/100cm3", "meq/100ml", "meq/100g", "meq%"} or u.startswith("cmolc/dm3"):
        alias = "cmolc/dm³"
        if "meq" in u:
            note = "meq/100 cm³ equivale numericamente a cmolc/dm³."
    elif u in {"mmolc/dm3", "mmolcdm3", "mmol/dm3"} or u.startswith("mmolc/dm3"):
        alias = "mmolc/dm³"

    if alias and alias in allowed:
        return alias, True, note
    # Caso especial: g/dm³ para campos que só aceitam g/kg ou % (ex.: argila)
    if field in {"clay", "silt", "sand_total", "sand_coarse", "sand_fine"} and alias == "g/dm³":
        return "g/kg", True, "Unidade g/dm³ tratada como g/kg na granulometria."
    return allowed[0], False, f"Unidade original “{u_raw}” não corresponde diretamente às opções de {spec[0]} — confira."


def normalize_method(method_key: str, raw_method: str | None) -> str:
    """Mapeia o texto do método do laudo para uma das opções oficiais em SOIL_METHODS."""
    spec = METHODS.get(method_key)
    if not spec:
        return "Não informado"
    options = spec[1]
    t = _norm(raw_method)
    if not t or t in {"nao informado", "n/i", "-"}:
        return options[0]

    if method_key == "ph":
        if "cacl" in t or "cloreto de calcio" in t:
            return "CaCl₂"
        if "kcl" in t:
            return "KCl"
        if "agua" in t or "h2o" in t:
            return "Água"
    elif method_key in ("phosphorus", "potassium"):
        if "mehlich-3" in t or "mehlich 3" in t or "m-3" in t or "m3" in t:
            return "Mehlich-3"
        if "mehlich" in t or "m-1" in t or "m1" in t:
            return "Mehlich-1"
        if "resina" in t:
            return "Resina"
        if "olsen" in t and "Olsen" in options:
            return "Olsen"
    elif method_key == "cations":
        if "resina" in t:
            return "Resina"
        if "kcl" in t:
            return "KCl"
    elif method_key == "acidity":
        if "cacl" in t and "smp" in t and "CaCl₂ / SMP" in options:
            return "CaCl₂ / SMP"
        if "smp" in t:
            return "SMP"
        if "acetato" in t:
            return "Acetato de cálcio"
    elif method_key == "organic_matter":
        if "walkley" in t or "dicromato" in t or "colorim" in t or "umida" in t:
            return "Walkley-Black"
        if "combust" in t or "seca" in t:
            return "Combustão seca"
    elif method_key == "sulfur":
        if "monocalc" in t:
            return "Fosfato monocálcico"
        if "fosfato" in t:
            return "Fosfato de cálcio"
        if "mehlich" in t:
            return "Mehlich-1"
    elif method_key == "boron":
        if "bário" in t or "bario" in t or "bacl" in t:
            return "Cloreto de bário quente"
        if "agua quente" in t or "quente" in t or "microondas" in t:
            return "Água quente"
    elif method_key == "micronutrients":
        if "dtpa" in t:
            return "DTPA"
        if "mehlich-3" in t or "mehlich 3" in t:
            return "Mehlich-3"
        if "mehlich" in t:
            return "Mehlich-1"
    elif method_key == "granulometry":
        if "pipeta" in t:
            return "Pipeta"
        if "densim" in t or "bouyoucos" in t or "hidrom" in t:
            return "Densímetro (Bouyoucos)"
    return options[0]


def _extract_numeric(m: ExtractedMeasurement) -> tuple[float | None, bool]:
    """Retorna ``(valor_numerico, abaixo_limite_deteccao)``.

    Nunca converte traços, vazios ou '< 0,1' em 0. Preserva 0 explícito ('0,00').
    """
    raw = (m.raw_value or "").strip()
    low = _norm(raw)
    if m.below_detection_limit or _BELOW_LD_RE.match(raw):
        return None, True
    if low in _EMPTY_TOKENS:
        return None, False
    if m.numeric_value is not None and isfinite(m.numeric_value):
        if m.numeric_value < 0:
            return None, False
        return float(m.numeric_value), False
    match = _NUM_RE.search(raw)
    if not match:
        return None, False
    val = float(match.group(0).replace(",", "."))
    if not isfinite(val) or val < 0:
        return None, False
    return val, False


def _to_cmolc(value: float | None, unit: str | None) -> float | None:
    if value is None:
        return None
    if unit == "mmolc/dm³":
        return value / 10.0
    if unit in ("cmolc/dm³", "", None):
        return value
    return None


def _to_pct_granulometry(value: float | None, unit: str | None) -> float | None:
    if value is None:
        return None
    if unit == "g/kg":
        return value / 10.0
    if unit in ("%", "", None):
        return value
    return None


def _rank_confidence(level: str) -> int:
    return {"high": 3, "medium": 2, "low": 1}.get(level, 1)


def _set_field_alert(field_meta: dict[str, dict], field: str, level: str, message: str) -> None:
    """Escala o nível de alerta visual de um campo ('ok' -> 'warn' -> 'error')."""
    entry = field_meta.setdefault(
        field,
        {"confidence": "high", "alert_level": "ok", "messages": [], "derived": False},
    )
    order = {"ok": 0, "warn": 1, "error": 2}
    if order.get(level, 0) > order.get(entry["alert_level"], 0):
        entry["alert_level"] = level
    if message and message not in entry["messages"]:
        entry["messages"].append(message)


def normalize_sample(
    sample: ExtractedSample,
    *,
    report: ExtractedReport,
    source_import_id: int,
    source_filename: str,
    sample_index: int,
    plots: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Converte uma amostra extraída pela IA em payload normalizado, auditável e validado pelo backend."""
    values: dict[str, float | None] = {}
    units: dict[str, str] = {}
    methods: dict[str, str] = {}
    below_ld: dict[str, str] = {}
    field_meta: dict[str, dict[str, Any]] = {}
    issues: list[dict[str, Any]] = []
    extra_notes: list[str] = []

    ph_candidates: list[tuple[str, ExtractedMeasurement, float]] = []
    h_only_entry: tuple[float, str, ExtractedMeasurement] | None = None

    for m in sample.measurements:
        num_val, is_ld = _extract_numeric(m)
        param = m.parameter

        if param in ("calhaus", "cascalho", "terra_fina"):
            if num_val is not None:
                extra_notes.append(f"{m.raw_label or param}: {m.raw_value} {m.raw_unit}".strip())
            continue

        if param == "h_only":
            if num_val is not None:
                unit_norm, _, _ = normalize_unit("h_al", m.raw_unit)
                h_only_entry = (num_val, unit_norm, m)
                if m.extraction_method:
                    methods.setdefault("acidity", normalize_method("acidity", m.extraction_method))
            continue

        field = PARAM_TO_FIELD.get(param)
        if not field:
            continue

        # pH tem prioridade: Água > CaCl2 > KCl > não informado
        if field == "ph":
            if is_ld:
                below_ld["ph"] = m.raw_value or "LD"
                continue
            if num_val is not None:
                ph_candidates.append((param, m, num_val))
            continue

        if is_ld:
            below_ld[field] = m.raw_value or "< LD"
            unit_norm, _, _ = normalize_unit(field, m.raw_unit)
            if field in ALL_FIELD_SPECS:
                units[field] = unit_norm
            field_meta[field] = {
                "confidence": "medium",
                "alert_level": "warn",
                "derived": False,
                "below_detection_limit": True,
                "raw_label": m.raw_label,
                "raw_value": m.raw_value,
                "raw_unit": m.raw_unit,
                "extraction_method": m.extraction_method,
                "source_reference": m.source_reference,
                "source_import_id": source_import_id,
                "source_filename": source_filename,
                "messages": [
                    f"Abaixo do limite de detecção ({m.raw_value}). Mantido em branco para não confundir com zero."
                ],
            }
            issues.append({
                "level": "warn",
                "field": field,
                "message": f"{FIELD_LABELS.get(field, field)}: resultado abaixo do limite de detecção ({m.raw_value}); não foi preenchido como zero.",
            })
            continue

        if num_val is None:
            continue

        # Evita sobrescrever medição de maior confiança se a IA duplicou a mesma coluna
        if field in values and field in field_meta:
            if _rank_confidence(m.confidence) <= _rank_confidence(field_meta[field]["confidence"]):
                continue

        unit_norm, unit_ok, unit_note = normalize_unit(field, m.raw_unit)
        values[field] = round(num_val, 4)
        if field in ALL_FIELD_SPECS:
            units[field] = unit_norm

        # Método de extração
        _assign_method(methods, field, m.extraction_method)

        alert = "ok" if m.confidence == "high" else ("warn" if m.confidence == "medium" else "error")
        msgs: list[str] = []
        if m.confidence_reason:
            msgs.append(m.confidence_reason)
        if not unit_ok and m.raw_unit:
            alert = "warn" if alert == "ok" else alert
            if unit_note:
                msgs.append(unit_note)
        elif unit_note:
            msgs.append(unit_note)

        field_meta[field] = {
            "confidence": m.confidence,
            "alert_level": alert,
            "derived": False,
            "below_detection_limit": False,
            "raw_label": m.raw_label,
            "raw_value": m.raw_value,
            "raw_unit": m.raw_unit,
            "extraction_method": m.extraction_method,
            "source_reference": m.source_reference,
            "source_import_id": source_import_id,
            "source_filename": source_filename,
            "messages": msgs,
        }

    # Resolver candidatos de pH sem misturar meios
    if ph_candidates:
        priority = {"ph_water": 0, "ph_unknown": 1, "ph_cacl2": 2, "ph_kcl": 3}
        ph_candidates.sort(key=lambda item: priority.get(item[0], 9))
        best_param, best_m, best_val = ph_candidates[0]
        values["ph"] = round(best_val, 2)
        ph_method_map = {"ph_water": "Água", "ph_cacl2": "CaCl₂", "ph_kcl": "KCl", "ph_unknown": "Não informado"}
        detected_ph_method = ph_method_map[best_param]
        if detected_ph_method == "Não informado" and best_m.extraction_method:
            detected_ph_method = normalize_method("ph", best_m.extraction_method)
        methods["ph"] = detected_ph_method

        ph_msgs = [best_m.confidence_reason] if best_m.confidence_reason else []
        ph_alert = "ok" if best_m.confidence == "high" else ("warn" if best_m.confidence == "medium" else "error")
        if detected_ph_method in ("CaCl₂", "KCl"):
            ph_alert = "warn" if ph_alert == "ok" else ph_alert
            ph_msgs.append(f"pH medido em {detected_ph_method}. As faixas de referência padrão do SiSFarm são em água.")
            issues.append({
                "level": "warn",
                "field": "ph",
                "message": f"pH do laudo está em {detected_ph_method} (não em água). Método preservado.",
            })
        for other_param, _om, other_val in ph_candidates[1:]:
            other_lbl = ph_method_map.get(other_param, other_param)
            extra_notes.append(f"pH ({other_lbl}): {other_val:g}")
        field_meta["ph"] = {
            "confidence": best_m.confidence,
            "alert_level": ph_alert,
            "derived": False,
            "below_detection_limit": False,
            "raw_label": best_m.raw_label,
            "raw_value": best_m.raw_value,
            "raw_unit": best_m.raw_unit,
            "extraction_method": detected_ph_method,
            "source_reference": best_m.source_reference,
            "source_import_id": source_import_id,
            "source_filename": source_filename,
            "messages": ph_msgs,
        }

    # Regra agronômica: H separado de Al -> backend calcula H+Al = H + Al (sem nunca confundir H com H+Al!)
    if "h_al" not in values and h_only_entry is not None:
        h_val, h_unit, h_meas = h_only_entry
        al_val = values.get("aluminum")
        al_unit = units.get("aluminum", h_unit)
        if al_val is not None:
            h_cmolc = _to_cmolc(h_val, h_unit)
            al_cmolc = _to_cmolc(al_val, al_unit)
            if h_cmolc is not None and al_cmolc is not None:
                target_unit = h_unit if h_unit in ("cmolc/dm³", "mmolc/dm³") else "cmolc/dm³"
                hal_cmolc = h_cmolc + al_cmolc
                hal_out = round(hal_cmolc * 10.0, 4) if target_unit == "mmolc/dm³" else round(hal_cmolc, 4)
                values["h_al"] = hal_out
                units["h_al"] = target_unit
                msg = (
                    f"Calculado pelo SiSFarm a partir de H+ ({h_meas.raw_value}) + Al ({al_val:g}) = "
                    f"{hal_out:g} {target_unit}."
                )
                field_meta["h_al"] = {
                    "confidence": "medium",
                    "alert_level": "warn",
                    "derived": True,
                    "below_detection_limit": False,
                    "raw_label": f"{h_meas.raw_label or 'H+'} + Al",
                    "raw_value": f"{h_meas.raw_value} + {al_val:g}",
                    "raw_unit": target_unit,
                    "extraction_method": h_meas.extraction_method,
                    "source_reference": h_meas.source_reference,
                    "source_import_id": source_import_id,
                    "source_filename": source_filename,
                    "messages": [msg],
                }
                issues.append({"level": "warn", "field": "h_al", "message": f"H + Al: {msg}"})
        else:
            issues.append({
                "level": "warn",
                "field": "h_al",
                "message": (
                    f"O laudo informou apenas H+ ({h_meas.raw_value} {h_unit}) sem Al³⁺; "
                    "não assumimos Al = 0 nem colocamos H+ no campo H + Al. Confira antes de salvar."
                ),
            })

    # Granulometria com unidade não reconhecida (ex.: "-1" do g kg⁻¹ perdido na extração):
    # deduz pela soma Areia + Silte + Argila (~1000 = g/kg; ~100 = %), nunca alterando os números.
    gran_fields = ("clay", "silt", "sand_total", "sand_coarse", "sand_fine")
    unsure = [
        f for f in gran_fields
        if f in values and f in field_meta and not normalize_unit(f, field_meta[f].get("raw_unit"))[1]
    ]
    if unsure:
        sand_part = values.get("sand_total")
        if sand_part is None and values.get("sand_coarse") is not None and values.get("sand_fine") is not None:
            sand_part = float(values["sand_coarse"]) + float(values["sand_fine"])
        parts = [values.get("clay"), values.get("silt"), sand_part]
        inferred: str | None = None
        if all(p is not None for p in parts):
            total = sum(float(p) for p in parts)
            if 900 <= total <= 1100:
                inferred = "g/kg"
            elif 90 <= total <= 110:
                inferred = "%"
        if inferred:
            note = f"Unidade deduzida pela soma da granulometria (Areia + Silte + Argila): {inferred}."
            for f in unsure:
                units[f] = inferred
                fm = field_meta[f]
                fm["messages"] = [m for m in fm.get("messages", []) if "não corresponde diretamente" not in m] + [note]
                if fm.get("alert_level") == "warn" and fm.get("confidence") == "high":
                    fm["alert_level"] = "ok"

    # Regra granulométrica: Areia total = Areia grossa + Areia fina quando só as frações vierem
    if "sand_total" not in values and values.get("sand_coarse") is not None and values.get("sand_fine") is not None:
        u_c = units.get("sand_coarse", "g/kg")
        u_f = units.get("sand_fine", u_c)
        if u_c == u_f:
            sand_sum = round(float(values["sand_coarse"]) + float(values["sand_fine"]), 2)
            values["sand_total"] = sand_sum
            units["sand_total"] = u_c
            msg = f"Calculado pelo SiSFarm: Areia grossa ({values['sand_coarse']:g}) + Areia fina ({values['sand_fine']:g}) = {sand_sum:g} {u_c}."
            field_meta["sand_total"] = {
                "confidence": "high",
                "alert_level": "ok",
                "derived": True,
                "below_detection_limit": False,
                "raw_label": "Areia grossa + fina",
                "raw_value": f"{sand_sum:g}",
                "raw_unit": u_c,
                "extraction_method": sample.granulometry_method,
                "source_reference": "Cálculo determinístico da granulometria",
                "source_import_id": source_import_id,
                "source_filename": source_filename,
                "messages": [msg],
            }

    if sample.granulometry_method:
        methods["granulometry"] = normalize_method("granulometry", sample.granulometry_method)

    # Validações de consistência agronômica e plausibilidade (100% backend)
    _run_consistency_checks(values, units, field_meta, issues)

    # Datas e profundidade
    collected = _parse_iso_date(sample.collection_date) or _parse_iso_date(report.collection_date)
    delivered = _parse_iso_date(sample.delivery_date) or _parse_iso_date(report.delivery_date)
    issued = _parse_iso_date(sample.report_date) or _parse_iso_date(report.report_date)
    # Se o laudo não trouxe data de coleta mas trouxe data de entrega (como no LabSoloS químico!), usa entrega como referência com aviso
    effective_date = collected or delivered or issued
    if not collected and delivered:
        issues.append({
            "level": "info",
            "field": "collection_date",
            "message": f"Data de coleta em branco no laudo; usada a data de entrega ({delivered}) para conferência.",
        })
    if collected and issued and issued < collected:
        issues.append({
            "level": "warn",
            "field": "report_date",
            "message": "A data de emissão lida parece anterior à data de coleta. Confira as datas.",
        })

    depth_from, depth_to = _parse_depth(sample.depth_from_cm, sample.depth_to_cm, sample.raw_depth)

    # Sugestão de talhão
    suggested_plot_id, suggested_plot_reason = suggest_plot_for_sample(
        sample.sample_label, sample.sample_code, plots or []
    )

    notes_parts = [p for p in [sample.notes, *extra_notes] if p]

    # Confiança agregada da amostra
    low_count = sum(1 for fm in field_meta.values() if fm.get("alert_level") == "error" or fm.get("confidence") == "low")
    warn_count = sum(1 for fm in field_meta.values() if fm.get("alert_level") == "warn" or fm.get("confidence") == "medium")
    sample_confidence = "low" if low_count > 0 else ("medium" if warn_count > 0 else "high")

    return {
        "uid": f"imp-{source_import_id}-s{sample_index}",
        "source_import_ids": [source_import_id],
        "source_filenames": [source_filename],
        "sample_code": (sample.sample_code or "").strip(),
        "cross_reference_codes": [c.strip() for c in (sample.cross_reference_codes or []) if c and c.strip()],
        "sample_label": (sample.sample_label or "").strip(),
        "analysis_type": sample.analysis_type,
        "laboratory": (report.laboratory_name or "").strip(),
        "property_name": (report.property_name or "").strip(),
        "municipality": (report.municipality or "").strip(),
        "collection_date": collected,
        "delivery_date": delivered,
        "report_date": issued,
        "effective_date": effective_date,
        "depth_from_cm": depth_from,
        "depth_to_cm": depth_to,
        "raw_depth": sample.raw_depth,
        "textural_class": (sample.textural_class or "").strip() or None,
        "values": values,
        "units": units,
        "methods": methods,
        "below_detection_limits": below_ld,
        "field_meta": field_meta,
        "issues": issues,
        "notes": " · ".join(notes_parts)[:1500] if notes_parts else "",
        "suggested_plot_id": suggested_plot_id,
        "suggested_plot_reason": suggested_plot_reason,
        "confidence": sample_confidence,
        "low_count": low_count,
        "warn_count": warn_count,
        "field_count": len(values),
    }


def _assign_method(methods: dict[str, str], field: str, raw_method: str | None) -> None:
    if not raw_method:
        return
    mapping = {
        "phosphorus": "phosphorus",
        "potassium": "potassium",
        "calcium": "cations",
        "magnesium": "cations",
        "aluminum": "cations",
        "h_al": "acidity",
        "organic_matter": "organic_matter",
        "sulfur": "sulfur",
        "boron": "boron",
        "zinc": "micronutrients",
        "copper": "micronutrients",
        "manganese": "micronutrients",
        "iron": "micronutrients",
        "clay": "granulometry",
        "silt": "granulometry",
        "sand_total": "granulometry",
        "sand_coarse": "granulometry",
        "sand_fine": "granulometry",
    }
    mkey = mapping.get(field)
    if not mkey:
        return
    normalized = normalize_method(mkey, raw_method)
    if normalized != "Não informado" and mkey not in methods:
        methods[mkey] = normalized


def _run_consistency_checks(
    values: dict[str, float | None],
    units: dict[str, str],
    field_meta: dict[str, dict[str, Any]],
    issues: list[dict[str, Any]],
) -> None:
    """Validações matemáticas e de plausibilidade 100% determinísticas."""
    canonical: dict[str, float] = {}
    for field, val in values.items():
        if val is None:
            continue
        unit = units.get(field)
        conv = val if field in ("ph", "base_saturation") else to_canonical(field, val, unit)
        if conv is not None:
            canonical[field] = conv

        # Plausibilidade agronômica (faixas físicas canônicas do motor)
        if field in PLAUSIBLE and conv is not None:
            lo, hi = PLAUSIBLE[field]
            # P = 0,00 explícito é válido em solos muito pobres (como o laudo LabSoloS!)
            effective_lo = 0.0 if field in ("phosphorus", "potassium", "organic_matter") else lo
            if not (effective_lo <= conv <= hi):
                hint = ""
                if field == "potassium" and conv < lo and unit == "mg/dm³":
                    hint = " O valor parece estar em cmolc/dm³ — confira a unidade."
                elif field in {"calcium", "magnesium", "ctc", "h_al"} and conv > hi and unit == "cmolc/dm³":
                    hint = " O valor parece estar em mmolc/dm³ — confira a unidade."
                msg = f"{FIELD_LABELS.get(field, field)} = {val:g} ({unit or 'padrão'}) fora da faixa agronômica usual.{hint}"
                _set_field_alert(field_meta, field, "error", msg)
                issues.append({"level": "error", "field": field, "message": msg})

    # Conversão auxiliar de cátions para cmolc/dm³
    ca = canonical.get("calcium")
    mg = canonical.get("magnesium")
    k_mg = canonical.get("potassium")
    k_cmolc = (k_mg / K_MG_PER_CMOLC) if k_mg is not None else None
    al = canonical.get("aluminum")
    hal = canonical.get("h_al")
    ctc = canonical.get("ctc")
    v_pct = canonical.get("base_saturation")

    na_val = values.get("sodium")
    na_unit = units.get("sodium")
    na_cmolc = None
    if na_val is not None:
        if na_unit == "mmolc/dm³":
            na_cmolc = na_val / 10.0
        elif na_unit == "mg/dm³":
            na_cmolc = na_val / 230.0
        else:
            na_cmolc = na_val

    sb_calc = (ca + mg + k_cmolc + (na_cmolc or 0.0)) if None not in (ca, mg, k_cmolc) else None
    sb_reported = _to_cmolc(values.get("sb"), units.get("sb"))
    t_reported = _to_cmolc(values.get("t_effective"), units.get("t_effective"))
    m_reported = values.get("m_saturation")

    # Checar SB
    if sb_calc is not None and sb_reported is not None:
        tol = max(0.25, 0.15 * max(sb_calc, sb_reported))
        if abs(sb_calc - sb_reported) > tol:
            msg = f"Soma de bases do laudo ({sb_reported:.2f}) difere de Ca+Mg+K ({sb_calc:.2f} cmolc/dm³). Confira valores e unidades."
            _set_field_alert(field_meta, "sb", "warn", msg)
            issues.append({"level": "warn", "field": "sb", "message": msg})

    sb_ref = sb_calc if sb_calc is not None else sb_reported

    # Checar CTC efetiva (t) vs CTC potencial (T)
    if t_reported is not None and ctc is not None and t_reported > ctc + 0.25:
        msg = f"CTC efetiva (t = {t_reported:.2f}) está maior que a CTC a pH 7,0 (T = {ctc:.2f}). Verifique se t e T não foram invertidos."
        _set_field_alert(field_meta, "ctc", "error", msg)
        _set_field_alert(field_meta, "t_effective", "error", msg)
        issues.append({"level": "error", "field": "ctc", "message": msg})

    # Checar T = SB + (H + Al)
    if sb_ref is not None and hal is not None and ctc is not None:
        t_calc = sb_ref + hal
        tol = max(0.35, 0.15 * max(t_calc, ctc))
        if abs(t_calc - ctc) > tol:
            msg = f"CTC a pH 7,0 do laudo ({ctc:.2f}) difere de SB + H+Al ({t_calc:.2f} cmolc/dm³). Confira unidades de K, Ca, Mg e H+Al."
            _set_field_alert(field_meta, "ctc", "error", msg)
            issues.append({"level": "error", "field": "ctc", "message": msg})

    # Checar V% = 100 * SB / T
    if sb_ref is not None and ctc and v_pct is not None:
        v_calc = 100.0 * sb_ref / ctc
        if abs(v_calc - v_pct) > 6.0:
            msg = f"Saturação por bases (V% = {v_pct:.0f}%) difere do calculado ({v_calc:.0f}%). Confira os números."
            _set_field_alert(field_meta, "base_saturation", "error", msg)
            issues.append({"level": "error", "field": "base_saturation", "message": msg})

    # Checar m% = 100 * Al / t
    if al is not None and sb_ref is not None and m_reported is not None:
        t_eff = sb_ref + al
        if t_eff > 0:
            m_calc = 100.0 * al / t_eff
            if abs(m_calc - m_reported) > 6.0:
                msg = f"Saturação por alumínio (m% = {m_reported:.0f}%) difere do calculado ({m_calc:.0f}%)."
                _set_field_alert(field_meta, "m_saturation", "warn", msg)
                issues.append({"level": "warn", "field": "m_saturation", "message": msg})

    # Checar soma granulométrica: Areia + Silte + Argila ≈ 100%
    clay_pct = _to_pct_granulometry(values.get("clay"), units.get("clay"))
    silt_pct = _to_pct_granulometry(values.get("silt"), units.get("silt"))
    sand_pct = _to_pct_granulometry(values.get("sand_total"), units.get("sand_total"))
    if sand_pct is None and values.get("sand_coarse") is not None and values.get("sand_fine") is not None:
        c_p = _to_pct_granulometry(values.get("sand_coarse"), units.get("sand_coarse"))
        f_p = _to_pct_granulometry(values.get("sand_fine"), units.get("sand_fine"))
        if c_p is not None and f_p is not None:
            sand_pct = c_p + f_p
    if None not in (clay_pct, silt_pct, sand_pct):
        total_pct = clay_pct + silt_pct + sand_pct
        if not (94.0 <= total_pct <= 106.0):
            msg = f"Soma granulométrica (Areia + Silte + Argila = {total_pct:.1f}%) está longe de 100%. Confira os teores e unidades (% vs g/kg)."
            for gfield in ("clay", "silt", "sand_total", "sand_coarse", "sand_fine"):
                if gfield in values:
                    _set_field_alert(field_meta, gfield, "error", msg)
            issues.append({"level": "error", "field": "clay", "message": msg})


def suggest_plot_for_sample(
    sample_label: str,
    sample_code: str,
    plots: list[dict[str, Any]],
) -> tuple[int | None, str]:
    """Sugere o talhão da fazenda que melhor corresponde à identificação da amostra."""
    if not plots:
        return None, ""
    if len(plots) == 1:
        return plots[0]["id"], "Único talhão cadastrado na fazenda"

    candidates_text = [_norm(sample_label), _norm(sample_code)]
    candidates_text = [c for c in candidates_text if c]
    if not candidates_text:
        return None, ""

    # 1. Match exato por nome normalizado
    for p in plots:
        pname = _norm(p.get("name"))
        if pname and any(pname == c or pname in c for c in candidates_text):
            return p["id"], f"Nome correspondente a “{p['name']}”"

    # 2. Match por número do talhão (ex.: "T01", "Talhão 1", "Setor 02")
    num_re = re.compile(r"\b(?:talhao|setor|gleba|quadra|lote|t|s)[\s._-]*0*(\d+)\b")
    sample_nums: set[str] = set()
    for c in candidates_text:
        sample_nums.update(num_re.findall(c))
    if sample_nums:
        matched = []
        for p in plots:
            pnums = set(num_re.findall(_norm(p.get("name"))))
            if sample_nums & pnums:
                matched.append(p)
        if len(matched) == 1:
            return matched[0]["id"], f"Número correspondente a “{matched[0]['name']}”"

    return None, ""


# ------------------------------------------------------------------ Associação Químico + Físico

def _is_physical_only(sample: dict[str, Any]) -> bool:
    gran_keys = {"clay", "silt", "sand_total", "sand_coarse", "sand_fine"}
    vals = set(sample.get("values") or {})
    if sample.get("analysis_type") in ("physical", "granulometric"):
        return True
    return bool(vals) and vals <= gran_keys


def _is_chemical_only(sample: dict[str, Any]) -> bool:
    chem_keys = {"ph", "phosphorus", "potassium", "calcium", "magnesium", "aluminum", "h_al", "ctc", "base_saturation"}
    gran_keys = {"silt", "sand_total", "sand_coarse", "sand_fine"}
    vals = set(sample.get("values") or {})
    if sample.get("analysis_type") == "chemical" and not (vals & gran_keys):
        return True
    return bool(vals & chem_keys) and not (vals & gran_keys)


def detect_merge_suggestions(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Detecta pares de amostras (química + física/granulométrica) que podem pertencer à mesma amostra.

    A união nunca é automática sem confirmação: esta função gera sugestões com motivo e score
    para o usuário confirmar na tela de conferência.
    """
    chemicals = [s for s in samples if _is_chemical_only(s)]
    physicals = [s for s in samples if _is_physical_only(s)]
    if not chemicals or not physicals:
        return []

    suggestions: list[dict[str, Any]] = []
    used_phys: set[str] = set()

    for chem in chemicals:
        c_code = _code_key(chem.get("sample_code"))
        c_refs = {_code_key(r) for r in (chem.get("cross_reference_codes") or []) if _code_key(r)}
        c_label = _norm(chem.get("sample_label"))
        c_dates = {d for d in (chem.get("collection_date"), chem.get("delivery_date"), chem.get("report_date")) if d}

        best: tuple[float, dict[str, Any], str] | None = None
        for phys in physicals:
            if phys["uid"] in used_phys:
                continue
            p_code = _code_key(phys.get("sample_code"))
            p_refs = {_code_key(r) for r in (phys.get("cross_reference_codes") or []) if _code_key(r)}
            p_label = _norm(phys.get("sample_label"))
            p_dates = {d for d in (phys.get("collection_date"), phys.get("delivery_date"), phys.get("report_date")) if d}

            score = 0.0
            reasons: list[str] = []

            # Referência cruzada bidirecional ou unidirecional (ex.: 468-E (1626-F) <-> 1626-F (468-E))
            mutual_cross = (c_code and c_code in p_refs) and (p_code and p_code in c_refs)
            one_way_cross = (c_code and c_code in p_refs) or (p_code and p_code in c_refs)
            if mutual_cross:
                score = 0.98
                reasons.append(f"Referência cruzada nos laudos ({chem.get('sample_code')} ↔ {phys.get('sample_code')})")
            elif one_way_cross:
                score = 0.92
                reasons.append(f"Código referenciado entre os laudos ({chem.get('sample_code')} / {phys.get('sample_code')})")
            elif c_code and p_code and c_code == p_code:
                score = 0.90
                reasons.append(f"Mesmo código de amostra ({chem.get('sample_code')})")
            elif c_label and p_label and c_label == p_label:
                score = 0.85
                reasons.append(f"Mesma identificação de amostra (“{chem.get('sample_label')}”)")

            if c_dates and p_dates and (c_dates & p_dates):
                if score == 0.0 and len(chemicals) == 1 and len(physicals) == 1:
                    score = 0.78
                else:
                    score = min(0.99, score + 0.04)
                reasons.append("Mesma data de coleta/emissão")

            # Mesmo lote 1:1 (um laudo químico + um físico enviados juntos)
            if score == 0.0 and len(chemicals) == 1 and len(physicals) == 1:
                same_lab = _norm(chem.get("laboratory")) and _norm(chem.get("laboratory")) == _norm(phys.get("laboratory"))
                score = 0.74 if same_lab else 0.65
                reasons.append("Enviados juntos no mesmo lote" + (" (mesmo laboratório)" if same_lab else ""))

            # Se ambos têm profundidade explícita diferente, penaliza forte
            if (
                chem.get("depth_from_cm") is not None
                and phys.get("depth_from_cm") is not None
                and (chem["depth_from_cm"] != phys["depth_from_cm"] or chem["depth_to_cm"] != phys["depth_to_cm"])
            ):
                score *= 0.4

            if score >= 0.60 and (best is None or score > best[0]):
                best = (score, phys, " · ".join(reasons))

        if best is not None:
            score, phys, reason = best
            used_phys.add(phys["uid"])
            suggestions.append({
                "chemical_uid": chem["uid"],
                "physical_uid": phys["uid"],
                "chemical_code": chem.get("sample_code") or chem.get("sample_label") or "Químico",
                "physical_code": phys.get("sample_code") or phys.get("sample_label") or "Físico/Granulométrico",
                "confidence": "high" if score >= 0.85 else "medium",
                "score": round(score, 2),
                "reason": reason,
            })

    return suggestions


def merge_chemical_and_physical(chem: dict[str, Any], phys: dict[str, Any]) -> dict[str, Any]:
    """Mescla uma amostra física/granulométrica em uma amostra química preservando metadados e origens."""
    merged = {
        **chem,
        "analysis_type": "mixed",
        "source_import_ids": list(dict.fromkeys([*(chem.get("source_import_ids") or []), *(phys.get("source_import_ids") or [])])),
        "source_filenames": list(dict.fromkeys([*(chem.get("source_filenames") or []), *(phys.get("source_filenames") or [])])),
        "values": {**(chem.get("values") or {})},
        "units": {**(chem.get("units") or {})},
        "methods": {**(chem.get("methods") or {})},
        "below_detection_limits": {**(chem.get("below_detection_limits") or {}), **(phys.get("below_detection_limits") or {})},
        "field_meta": {**(chem.get("field_meta") or {})},
        "issues": list(chem.get("issues") or []),
    }
    for k, v in (phys.get("values") or {}).items():
        if v is not None and (k not in merged["values"] or merged["values"][k] is None):
            merged["values"][k] = v
            if k in (phys.get("units") or {}):
                merged["units"][k] = phys["units"][k]
            if k in (phys.get("field_meta") or {}):
                merged["field_meta"][k] = phys["field_meta"][k]
    for k, v in (phys.get("methods") or {}).items():
        if v and v != "Não informado" and not merged["methods"].get(k):
            merged["methods"][k] = v
    if not merged.get("collection_date") and phys.get("collection_date"):
        merged["collection_date"] = phys["collection_date"]
        merged["effective_date"] = phys["collection_date"]
    if not merged.get("textural_class") and phys.get("textural_class"):
        merged["textural_class"] = phys["textural_class"]
    if not merged.get("sample_label") and phys.get("sample_label"):
        merged["sample_label"] = phys["sample_label"]
    if phys.get("sample_code") and phys["sample_code"] != merged.get("sample_code"):
        merged["sample_code"] = f"{merged.get('sample_code') or ''} + {phys['sample_code']}".strip(" +")
    if phys.get("notes"):
        merged["notes"] = " · ".join(p for p in (merged.get("notes"), phys["notes"]) if p)[:1500]
    existing_msgs = {i["message"] for i in merged["issues"]}
    for iss in phys.get("issues") or []:
        if iss["message"] not in existing_msgs:
            merged["issues"].append(iss)
    merged["field_count"] = len(merged["values"])
    merged["low_count"] = sum(1 for fm in merged["field_meta"].values() if fm.get("alert_level") == "error" or fm.get("confidence") == "low")
    merged["warn_count"] = sum(1 for fm in merged["field_meta"].values() if fm.get("alert_level") == "warn" or fm.get("confidence") == "medium")
    merged["confidence"] = "low" if merged["low_count"] > 0 else ("medium" if merged["warn_count"] > 0 else "high")
    return merged
