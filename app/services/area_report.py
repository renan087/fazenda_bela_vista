"""Laudo em PDF da Análise de área (uso do solo e relevo), no padrão de relatório técnico.

O laudo usa só o que a análise já calculou (nada é reprocessado): perímetro, classes de uso,
camadas coloridas e, se o usuário incluir, o relevo. A imagem de satélite de fundo vem do
Esri World Imagery (sem chave nem custo); se não responder, o mapa sai em fundo neutro.
"""

from __future__ import annotations

import base64
import io
import math
import os
import re
import secrets
import tempfile
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

import httpx
import qrcode
from PIL import Image, ImageDraw
from reportlab.lib.utils import ImageReader, simpleSplit
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas as pdfcanvas

from app.services import area_analysis, area_restrictions, sigef_lookup
from app.services.property_names import format_name

ESRI_TILE = "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"
IMAGERY_CREDIT = "Imagem Esri World Imagery (Esri, Maxar, Earthstar Geographics)"
MAX_TILES = 72
# Imagens de satélite guardadas em disco: o laudo seguinte da mesma região não baixa de novo, e o PDF embute o JPEG como veio.
TILE_CACHE_DIR = Path(os.getenv("SISGEO_TILE_CACHE") or Path(tempfile.gettempdir()) / "sisfarm-tiles")
TILE_CACHE_DAYS = 7
MAX_LOGO_BYTES = 1_500_000

# Página em "pixels de desenho" (794 × 1123, como no canvas aprovado) convertida para pontos do A4.
PAGE_W, PAGE_H = 794.0, 1123.0
K = 595.2756 / PAGE_W
MARGIN = 56.0

INK, MUTED, FAINT = "#16201A", "#5B6660", "#7A857E"
LINE, LINE_SOFT, SOFT = "#E3E8E2", "#EEF1ED", "#F6F8F5"
GOLD, GOLD_LIGHT = "#B8925A", "#D9C29B"
OK, OK_BG, WARN, WARN_BG, ERR = "#1F7A3A", "#E6F4E2", "#D18A00", "#FFF6E5", "#B42318"
PERIMETER = (255, 122, 26)

BF_COLOR = "#E4572E"
NATIVE_KEYS = ("vegetacao", "campo_nativo")
NOT_OPEN_KEYS = NATIVE_KEYS + ("agua",)
AMAZONIA_LEGAL = {"AC", "AM", "AP", "PA", "RO", "RR", "MT", "TO", "MA"}
CAR_STATUS = {"AT": "Ativo", "PE": "Pendente", "SU": "Suspenso", "CA": "Cancelado"}
MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"]

_FONT_DIR = Path(__file__).resolve().parent.parent / "static" / "fonts" / "inter"
_FONTS = {400: "Inter_400Regular", 500: "Inter_500Medium", 600: "Inter_600SemiBold", 700: "Inter_700Bold", 800: "Inter_800ExtraBold"}
_fonts_ready = False


class AreaReportError(ValueError):
    pass


def _register_fonts() -> None:
    global _fonts_ready
    if _fonts_ready:
        return
    for weight, name in _FONTS.items():
        pdfmetrics.registerFont(TTFont(f"Inter-{weight}", str(_FONT_DIR / f"{name}.ttf")))
    _fonts_ready = True


def _fmt(value: float, digits: int = 2) -> str:
    return area_analysis._fmt(value, digits)


def _clean(value: Any, limit: int = 160) -> str:
    return " ".join(str(value or "").split())[:limit]


def new_code() -> str:
    alphabet = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"
    raw = "".join(secrets.choice(alphabet) for _ in range(8))
    return f"{raw[:4]}-{raw[4:]}"


def date_long(when: datetime) -> str:
    return f"{when.day} de {MONTHS[when.month - 1]} de {when.year}"


def split_location(location: str) -> tuple[str, str]:
    text = _clean(location)
    for sep in (",", "/", " - "):
        if sep in text:
            city, uf = text.rsplit(sep, 1)
            return city.strip(), uf.strip().upper()[:2]
    return text, ""


def car_uf(car_number: str) -> str:
    head = _clean(car_number)[:2].upper()
    return head if head.isalpha() else ""


def car_status_label(status: str) -> str:
    text = _clean(status)
    return CAR_STATUS.get(text.upper(), text.capitalize() if text else "")


def _centroid(geometry: dict[str, Any]) -> tuple[float, float]:
    west, south, east, north = area_analysis.geometry_bounds(geometry)
    return (west + east) / 2, (south + north) / 2


def dms(lon: float, lat: float) -> str:
    def part(value: float, pos: str, neg: str) -> str:
        sign = pos if value >= 0 else neg
        value = abs(value)
        deg = int(value)
        minutes = int(round((value - deg) * 60))
        if minutes == 60:
            deg, minutes = deg + 1, 0
        return f"{deg}°{minutes:02d}′{sign}"
    return f"{part(lat, 'N', 'S')} · {part(lon, 'L', 'O')}"


# --------------------------------------------------------------------------- dados do laudo

def build_summary(payload: dict[str, Any]) -> dict[str, Any]:
    """Junta o que a tela mandou num resumo validado (é o que vai no PDF e na página de verificação)."""
    form = payload.get("form") or {}
    perimeter = payload.get("perimeter") or {}
    uso = payload.get("uso") or {}
    relevo = payload.get("relevo") if form.get("incluir_relevo", True) else None
    restricoes = payload.get("restricoes") if form.get("incluir_restricoes", True) else None
    try:
        geometry = area_analysis.normalize_geometry(perimeter.get("geometry"))
    except area_analysis.AreaAnalysisError as exc:
        raise AreaReportError("Faça a análise da área antes de gerar o laudo.") from exc
    area = area_analysis.geometry_area_ha(geometry)
    classes = [c for c in (uso.get("classes") or []) if isinstance(c, dict) and c.get("name")]
    if not classes:
        raise AreaReportError("Faça a análise da área antes de gerar o laudo.")
    if not _clean(form.get("imovel")):
        raise AreaReportError("Informe o nome do imóvel.")

    location = _clean(perimeter.get("location"))
    city, uf = split_location(location)
    car_number = _clean(perimeter.get("car_number"), 80)
    uf = uf or car_uf(car_number)
    cadastro = _cadastro_summary(form.get("cadastro"))
    if cadastro is not None and not cadastro["car_number"]:
        car_number = ""  # a pessoa desligou o número do CAR neste laudo
    native = sum(float(c.get("hectares") or 0) for c in classes if c.get("key") in NATIVE_KEYS)
    opened = sum(float(c.get("hectares") or 0) for c in classes if c.get("key") not in NOT_OPEN_KEYS)
    lon, lat = _centroid(geometry)
    modulo = 0.0
    try:
        modulo = float(str(form.get("modulo_fiscal") or "0").replace(".", "").replace(",", "."))
    except ValueError:
        modulo = 0.0
    summary = {
        "imovel": format_name(form.get("imovel"), 120),
        "proprietario": _clean(form.get("proprietario"), 120),
        "finalidade": _clean(form.get("finalidade"), 80) or "Crédito rural",
        "tecnico": _clean(form.get("tecnico"), 120),
        "registro": _clean(form.get("registro"), 60),
        "observacoes": " ".join(str(form.get("observacoes") or "").split("\n"))[:1500].strip(),
        "city": city,
        "uf": uf,
        "location": f"{city} · {uf}" if city and uf else (city or uf or "—"),
        "car_number": car_number,
        "cadastro": cadastro,
        "car_status": car_status_label(perimeter.get("car_status") or ""),
        "perimeter_source": _clean(perimeter.get("source"), 120) or "Perímetro informado",
        "area_ha": round(area, 2),
        "modulo_fiscal": modulo if modulo > 0 else None,
        "coordinate": dms(lon, lat),
        "classes": [
            {"key": _clean(c.get("key"), 30), "name": _clean(c.get("name"), 60), "detail": _clean(c.get("detail"), 120),
             "color": _color(c.get("color")), "hectares": float(c.get("hectares") or 0), "share": float(c.get("share") or 0)}
            for c in classes
        ],
        "native_ha": round(native, 2),
        "native_share": round(100 * native / area, 1) if area else 0.0,
        "open_ha": round(opened, 2),
        "open_share": round(100 * opened / area, 1) if area else 0.0,
        "uso_source": _clean(uso.get("source"), 200),
        "uso_source_key": _clean(uso.get("source_key"), 30),
        "image_year": uso.get("image_year"),
        "relevo": _relief_summary(relevo) if isinstance(relevo, dict) and relevo.get("aptitude") else None,
        "restricoes": _restr_summary(restricoes) if isinstance(restricoes, dict) and restricoes.get("checks") else None,
        "incra": _incra_summary(payload.get("incra")),
        "correcoes": _corr_summary(uso.get("corrections")),
        "revisao_source": _clean(uso.get("revisao_source"), 900),
        "benfeitorias": _bf_summary(payload.get("benfeitorias") if form.get("incluir_benfeitorias", True) else None),
    }
    return summary


def _cadastro_summary(data: Any) -> dict[str, Any] | None:
    """Dados do cadastro que a pessoa deixou ligados neste laudo (None = laudo sem essa escolha)."""
    if not isinstance(data, dict):
        return None
    from app.services.area_records import fmt_document

    def hectares(value: Any) -> float | None:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return round(number, 2) if 0 < number < 10_000_000 else None

    out = {key: _clean(data.get(key), limit) for key, limit in
           (("cliente", 160), ("car_number", 80), ("ccir", 80), ("itr", 100), ("matricula", 120), ("cartorio", 180))}
    out["documento"] = fmt_document(str(data.get("documento") or ""))[:20]
    out["reserva_legal_ha"] = hectares(data.get("reserva_legal_ha"))
    out["app_ha"] = hectares(data.get("app_ha"))
    return out


def _identification(s: dict[str, Any], bioma: str) -> list[list[tuple[str, str, int]]]:
    """Linhas do quadro de identificação: (rótulo, valor, colunas), quatro colunas por linha."""
    data = s.get("cadastro") or {}
    area = f"{_fmt(s['area_ha'])} ha"
    car = data.get("car_number") or s["car_number"]
    tail = [("Coordenada central", s["coordinate"], 1), ("Bioma", bioma, 1) if bioma else ("Ano da imagem", str(s["image_year"] or "—"), 1),
            ("Responsável técnico", _tech(s) or "—", 2)]
    if not any(data.values()):
        return [
            [("Imóvel", s["imovel"], 1), ("Município / UF", s["location"], 1), ("Proprietário", s["proprietario"] or "—", 1), ("Finalidade", s["finalidade"], 1)],
            [("Cadastro Ambiental Rural" if car else "Origem do perímetro", car or s["perimeter_source"], 3),
             ("Situação do CAR" if car else "Área", (s["car_status"] or "Consultado") if car else area, 1)],
            tail,
        ]
    client = " · ".join(v for v in (data["cliente"], data["documento"]) if v)
    purpose = ("Finalidade", s["finalidade"], 1)
    status = ("Situação do CAR", s["car_status"] if car and car == s["car_number"] else "", 1)
    items = [("Imóvel", s["imovel"], 2), ("Município / UF", s["location"], 1), ("Área total", area, 1)]
    items += [("Cliente", client, 2), ("Proprietário", s["proprietario"] or "—", 2)] if client else [("Proprietário", s["proprietario"] or "—", 2), purpose]
    items += [("Número do CAR", car, 3), status] if car else [("Origem do perímetro", s["perimeter_source"], 2)]
    items += [purpose] if client else []
    from app.services.area_records import fmt_ccir

    items += [("CCIR", fmt_ccir(data["ccir"]), 1), ("ITR / NIRF / CIB", data["itr"], 1), ("Matrícula", data["matricula"], 1),
              ("Reserva legal", f"{_fmt(data['reserva_legal_ha'])} ha" if data["reserva_legal_ha"] else "", 1),
              ("APP", f"{_fmt(data['app_ha'])} ha" if data["app_ha"] else "", 1), ("Cartório de registro", data["cartorio"], 2)]
    rows: list[list[tuple[str, str, int]]] = [[]]
    for item in items:
        if not item[1]:
            continue
        if sum(cell[2] for cell in rows[-1]) + item[2] > 4:
            rows.append([])
        rows[-1].append(item)
    return [*rows, tail]


def _incra_summary(data: Any) -> dict[str, Any] | None:
    """Registro no INCRA (None = a pessoa deixou de fora deste laudo)."""
    if not isinstance(data, dict):
        return None
    if not data.get("available"):
        return {"status": "sem_resposta"}
    groups = sigef_lookup.group_parcels(data.get("parcelas") or [])
    return {**groups, "status": "encontrado" if groups["dono"] or groups["imoveis"] else "nenhum", "incompleto": bool(data.get("incompleto")),
            "covered_pct": float(data.get("area_certificada_coberta_pct") or 0), "consulted_at": _clean(data.get("consulted_at"), 40)}


def _bf_summary(data: Any) -> dict[str, Any] | None:
    if not isinstance(data, dict) or data.get("count") is None:
        return None
    try:
        count = int(data.get("count") or 0)
        area_m2 = float(data.get("area_m2") or 0)
    except (TypeError, ValueError):
        return None
    return {
        "count": count,
        "count_label": _clean(data.get("count_label"), 40) or f"{count} construções",
        "area_m2": round(area_m2, 1),
        "area_label": _clean(data.get("area_label"), 30),
        "altura": _bf_height(data),
        "fonte_25d": "2.5D" in str(data.get("source") or ""),
        "sizes": [{"name": _clean(z.get("name"), 60), "count": int(z.get("count") or 0), "area_label": _clean(z.get("area_label"), 30)}
                  for z in data.get("sizes") or [] if isinstance(z, dict) and z.get("count")],
    }


def _bf_height(data: dict[str, Any]) -> str:
    """Altura estimada das construções (Open Buildings 2.5D), quando a análise trouxe."""
    heights = data.get("height_summary")
    if not isinstance(heights, dict) or not heights.get("measured_count"):
        return ""
    try:
        text = f"Altura estimada: média {_fmt(float(heights['mean_m']), 1)} m, máxima {_fmt(float(heights['max_m']), 1)} m"
    except (KeyError, TypeError, ValueError):
        return ""
    year = _clean(data.get("reference_year"), 4)
    return f"{text} (referência {year})" if year.isdigit() else text


def _corr_summary(items: Any) -> list[dict[str, Any]]:
    """Correções do técnico no uso do solo (só as confirmadas, com classe de destino)."""
    out = []
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict) or not item.get("to_name"):
            continue
        before = [b for b in item.get("before") or [] if isinstance(b, dict) and b.get("name")]
        out.append({
            "hectares": float(item.get("hectares") or 0),
            "from": ", ".join(_clean(b.get("name"), 40) for b in before[:3]) or "—",
            "to": _clean(item.get("to_name"), 40),
            "reason": _clean(item.get("reason"), 200),
        })
    return out[:50]


def corrections_text(s: dict[str, Any]) -> str:
    parts = [f"{_fmt(c['hectares'])} ha de {c['from'].lower()} para {c['to'].lower()}" + (f" ({c['reason']})" if c["reason"] else "")
             for c in s.get("correcoes") or []]
    return "; ".join(parts)


def _relief_summary(relevo: dict[str, Any]) -> dict[str, Any]:
    by_key = {c.get("key"): c for c in relevo.get("classes") or [] if isinstance(c, dict)}
    classes = []
    for group in area_analysis.RELIEF_CLASSES:
        item = by_key.get(group["key"]) or {}
        classes.append({"key": group["key"], "name": group["name"], "detail": group["detail"].split(" · ")[0], "color": group["color"],
                        "hectares": float(item.get("hectares") or 0), "share": float(item.get("share") or 0)})
    summary = relevo.get("summary") or {}
    legal = relevo.get("legal") or {}
    return {
        "classes": classes,
        "aptitude": [{"key": _clean(a.get("key"), 20), "name": _clean(a.get("name"), 60), "detail": _clean(a.get("detail"), 40),
                      "hectares": float(a.get("hectares") or 0), "share": float(a.get("share") or 0)} for a in relevo.get("aptitude") or []],
        "elevation_min": summary.get("elevation_min"), "elevation_max": summary.get("elevation_max"),
        "elevation_mean": summary.get("elevation_mean"), "mean_slope": float(summary.get("mean_slope") or 0),
        "restricted_ha": float(legal.get("restricted_ha") or 0), "app_ha": float(legal.get("app_ha") or 0),
        "source": _clean(relevo.get("source"), 200),
    }


RESTR_STATUS = ("ok", "warn", "block", "error")


def _num(value: Any) -> float:
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) else 0.0


def _credit_summary(data: dict[str, Any]) -> dict[str, Any] | None:
    """Página do desmatamento: PRODES separado em 31/07/2019 e alertas do MapBiomas. None se não houver o que mostrar."""
    by_key = {c.get("key"): c for c in data.get("checks") or [] if isinstance(c, dict)}
    prodes, alerts = by_key.get("prodes") or {}, by_key.get("mapbiomas") or {}
    if "credit_ha" not in prodes and alerts.get("status") != "warn":
        return None  # consulta antiga, sem a separação por data
    if prodes.get("status") != "warn" and alerts.get("status") != "warn":
        return None
    years = sorted(({"year": int(_num(i.get("year"))), "hectares": _num(i.get("hectares")), "color": _color(i.get("color"))}
                    for i in prodes.get("items") or [] if isinstance(i, dict)), key=lambda i: i["year"])
    codes = lambda items: [c for c in (re.sub(r"\D", "", str(i.get("code") or ""))[:12] for i in items or [] if isinstance(i, dict)) if c]  # noqa: E731
    return {
        "prodes": prodes.get("status") in ("ok", "warn"), "credit_ha": _num(prodes.get("credit_ha")), "mid_ha": _num(prodes.get("mid_ha")),
        "before_ha": _num(prodes.get("before_ha")), "note": _clean(prodes.get("credit_note"), 320), "years": years,
        "asked_alerts": alerts.get("status") in ("ok", "warn"), "alerts_ha": _num(alerts.get("hectares")), "alerts_note": _clean(alerts.get("note"), 200),
        "alerts_at": _clean(alerts.get("consulted_at"), 40), "outside": codes(alerts.get("outside"))[:5],
        "alerts": [{"code": re.sub(r"\D", "", str(i.get("code") or ""))[:12], "detected": _clean(i.get("detected"), 12), "authorized": _clean(i.get("authorized_label"), 20),
                    "total": _clean(i.get("total_label"), 20), "hectares": _num(i.get("hectares"))}
                   for i in alerts.get("items") or [] if isinstance(i, dict)],
    }


def _restr_summary(data: dict[str, Any]) -> dict[str, Any]:
    checks = []
    for c in data.get("checks") or []:
        if not isinstance(c, dict):
            continue
        status = c.get("status") if c.get("status") in RESTR_STATUS else "error"
        checks.append({
            "key": _clean(c.get("key"), 30), "name": _clean(c.get("name"), 80), "detail": _clean(c.get("detail"), 120),
            "status": status, "tag": _clean(c.get("tag"), 40), "summary": _clean(c.get("summary"), 300),
            "hectares": float(c.get("hectares") or 0),
            "items": [{"title": _clean(i.get("title"), 120), "subtitle": _clean(i.get("subtitle"), 120), "hectares": float(i.get("hectares") or 0)}
                      for i in (c.get("items") or [])[:12] if isinstance(i, dict)],
        })
    counts = {k: sum(1 for c in checks if c["status"] == k) for k in RESTR_STATUS}
    return {"checks": checks, "counts": counts, "bioma": _clean(data.get("bioma"), 60), "consulted_at": _clean(data.get("consulted_at"), 40),
            "source": _clean(data.get("source"), 300), "credito": _credit_summary(data)}


def _color(value: Any) -> str:
    text = str(value or "")
    if len(text) == 7 and text.startswith("#"):
        try:
            int(text[1:], 16)
            return text
        except ValueError:
            pass
    return "#9AA39C"


def conclusions(s: dict[str, Any]) -> list[tuple[str, str, str]]:
    """(estado, título, detalhe) — estado ok/warn."""
    items = []
    if s["car_number"]:
        status = s["car_status"] or "consultado"
        state = "ok" if status in ("Ativo", "consultado") else "warn"
        items.append((state, f"CAR {status.lower()} no SICAR" if s["car_status"] else "Perímetro do CAR (SICAR)",
                      f"Perímetro de {_fmt(s['area_ha'])} ha conferido com o cadastro público."))
    else:
        items.append(("ok", "Perímetro informado", f"{s['perimeter_source']} · {_fmt(s['area_ha'])} ha."))
    if s["uf"] in AMAZONIA_LEGAL:
        items.append(("warn", "Reserva Legal: imóvel na Amazônia Legal",
                      f"{_fmt(s['native_share'], 1)}% de vegetação nativa. Na Amazônia Legal o mínimo vai de 20% a 80% conforme a vegetação."))
    elif s["native_share"] >= 20:
        items.append(("ok", "Vegetação nativa acima da Reserva Legal mínima",
                      f"{_fmt(s['native_share'], 1)}% de vegetação nativa, acima dos 20% exigidos fora da Amazônia Legal."))
    else:
        items.append(("warn", "Vegetação nativa abaixo da Reserva Legal mínima",
                      f"{_fmt(s['native_share'], 1)}% de vegetação nativa; o mínimo fora da Amazônia Legal é 20%."))
    bfs = s.get("benfeitorias")
    if bfs:
        items.append(("ok", "Benfeitorias vistas no satélite",
                      f"{bfs['count_label']} somando {bfs['area_label']}; confira em campo." if bfs["count"]
                      else "Nenhuma construção encontrada nas imagens; confira em campo."))
    fixes = s.get("correcoes") or []
    if fixes:
        total = sum(c["hectares"] for c in fixes)
        items.append(("ok", "Uso do solo conferido pelo técnico",
                      f"{len(fixes)} {'correção' if len(fixes) == 1 else 'correções'} sobre a classificação do satélite, somando {_fmt(total)} ha."))
    r = s["relevo"]
    if r:
        if r["restricted_ha"] <= 0 and r["app_ha"] <= 0:
            items.append(("ok", "Sem restrição de encosta", "Nenhuma área acima de 25° de declividade (art. 11 e art. 4º do Código Florestal)."))
        else:
            items.append(("warn", "Há área com restrição de encosta",
                          f"{_fmt(r['restricted_ha'])} ha de uso restrito (25° a 45°) e {_fmt(r['app_ha'])} ha de APP de encosta (acima de 45°)."))
    rs = s["restricoes"]
    if not rs:
        items.append(("warn", "Restrições ambientais não incluídas", "Embargos, áreas protegidas e PRODES não foram consultados neste laudo."))
    else:
        blocks = [c for c in rs["checks"] if c["status"] == "block"]
        warns = [c for c in rs["checks"] if c["status"] == "warn"]
        errors = [c for c in rs["checks"] if c["status"] == "error"]
        if blocks:
            items.append(("block", "Restrição ambiental que impede",
                          "; ".join(f"{c['name']}: {_fmt(c['hectares'])} ha" for c in blocks) + "."))
        if warns:
            items.append(("warn", "Pontos ambientais para verificar", "; ".join(f"{c['name']}: {_fmt(c['hectares'])} ha" for c in warns) + "."))
        clear = [c for c in rs["checks"] if c["status"] == "ok"]
        if clear and not blocks and not warns:  # só as bases que responderam entram no "nada consta"
            title = (f"Nada consta em {len(clear)} de {len(rs['checks'])} bases ambientais" if errors
                     else "Nada consta nas bases ambientais consultadas")
            items.append(("ok", title, ", ".join(c["name"] for c in clear) + "."))
        if errors:
            items.append(("warn", "Bases sem resposta na consulta", ", ".join(c["name"] for c in errors) + ": refazer a consulta."))
    return items


def synthesis(s: dict[str, Any]) -> str:
    top = max(s["classes"], key=lambda c: c["hectares"])
    text = f"Imóvel com predominância de {top['name'].lower()}"
    r = s["relevo"]
    if r:
        ranked = [c for c in sorted(r["classes"], key=lambda c: c["hectares"], reverse=True) if c["hectares"] > 0]
        order = [c["key"] for c in area_analysis.RELIEF_CLASSES]
        if ranked:
            first = ranked[0]
            if len(ranked) > 1 and ranked[1]["share"] >= 15:
                pair = sorted(ranked[:2], key=lambda c: order.index(c["key"]))
                text += f" em relevo {pair[0]['name'].lower()} a {pair[1]['name'].lower()}"
            else:
                text += f" em relevo {first['name'].lower()}"
        apt = next((a for a in r["aptitude"] if a["key"] == "apta"), None)
        if apt and apt["share"] >= 80:
            text += ", apto à mecanização"
    if s["uf"] not in AMAZONIA_LEGAL:
        text += ", e vegetação nativa " + ("acima do mínimo legal" if s["native_share"] >= 20 else "abaixo do mínimo de Reserva Legal")
    text += "."
    rs = s["restricoes"]
    if rs:
        if rs["counts"]["block"]:
            text += " Há restrição ambiental que impede o uso de parte da área."
        elif rs["counts"]["warn"]:
            text += " Há pontos ambientais a verificar antes do projeto."
        elif rs["counts"]["ok"]:
            text += " Nada consta nas bases ambientais que responderam." if rs["counts"]["error"] else " Nada consta nas bases ambientais consultadas."
        missing = rs["counts"]["error"]
        if missing and missing == len(rs["checks"]):
            text += " As bases ambientais não responderam: refazer a consulta."
        elif missing:
            text += f" {missing} {'base ficou' if missing == 1 else 'bases ficaram'} sem resposta: refazer a consulta."
    return text


# --------------------------------------------------------------------------- mapas

def _merc(lon: float, lat: float) -> tuple[float, float]:
    """Coordenadas em pixels do mapa mundial no zoom 0 (256 px)."""
    lat = max(min(lat, 85.0), -85.0)
    x = (lon + 180.0) / 360.0 * 256.0
    s = math.sin(math.radians(lat))
    y = (0.5 - math.log((1 + s) / (1 - s)) / (4 * math.pi)) * 256.0
    return x, y


def _tile_path(z: int, x: int, y: int) -> Path:
    return TILE_CACHE_DIR / str(z) / str(x) / f"{y}.jpg"


def _fetch_tile(client: httpx.Client, z: int, x: int, y: int) -> Path | None:
    """Arquivo JPEG da imagem: do disco se for recente, senão baixa da Esri e guarda."""
    path = _tile_path(z, x % 2 ** z, y)
    try:
        if path.stat().st_mtime > time.time() - TILE_CACHE_DAYS * 86400:
            return path
    except OSError:
        pass
    try:
        response = client.get(ESRI_TILE.format(z=z, x=x % 2 ** z, y=y))
        if response.status_code != 200 or not response.content:
            return None
        data = response.content
        if not data.startswith(b"\xff\xd8"):  # não é JPEG: converte uma vez, para o PDF poder embutir sem reabrir
            buffer = io.BytesIO()
            Image.open(io.BytesIO(data)).convert("RGB").save(buffer, format="JPEG", quality=85)
            data = buffer.getvalue()
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f"{path.name}.{secrets.token_hex(4)}.tmp")
        temp.write_bytes(data)
        os.replace(temp, path)
        return path
    except Exception:
        return None


_last_prune = 0.0


def _prune_tile_cache() -> None:
    """Apaga do disco as imagens vencidas; roda no máximo a cada 6 horas."""
    global _last_prune
    now = time.time()
    if now - _last_prune < 6 * 3600:
        return
    _last_prune = now
    limit = now - TILE_CACHE_DAYS * 86400
    for root, _, files in os.walk(TILE_CACHE_DIR):
        for name in files:
            try:
                path = os.path.join(root, name)
                if os.stat(path).st_mtime < limit:
                    os.remove(path)
            except OSError:
                pass


TileFetcher = Callable[[int, list[tuple[int, int]]], dict[tuple[int, int], Any]]  # valor: arquivo JPEG (Path) ou imagem PIL


def esri_fetcher(z: int, tiles: list[tuple[int, int]]) -> dict[tuple[int, int], Path]:
    _prune_tile_cache()
    with httpx.Client(timeout=httpx.Timeout(8.0, connect=4.0), headers={"User-Agent": "SiSFarm-laudo"}) as client:
        with ThreadPoolExecutor(max_workers=8) as pool:
            files = list(pool.map(lambda t: _fetch_tile(client, z, t[0], t[1]), tiles))
    return {t: f for t, f in zip(tiles, files) if f is not None}


def _tile_image(tile: Any) -> Image.Image | None:
    if isinstance(tile, Image.Image):
        return tile
    try:
        return Image.open(tile).convert("RGB")
    except Exception:
        return None


def _tile_grid(ox: float, oy: float, span_w: float, span_h: float, px_per_unit: float) -> tuple[int, int, int, int, int, list[tuple[int, int]]]:
    """Zoom e imagens que cobrem a janela (em px do zoom 0), com no máximo MAX_TILES imagens."""
    z = max(0, min(18, int(math.ceil(math.log2(max(px_per_unit, 1e-9))))))
    while True:
        tx0, tx1 = int(math.floor(ox * 2 ** z / 256)), int(math.floor((ox + span_w) * 2 ** z / 256))
        ty0, ty1 = int(math.floor(oy * 2 ** z / 256)), int(math.floor((oy + span_h) * 2 ** z / 256))
        if z == 0 or (tx1 - tx0 + 1) * (ty1 - ty0 + 1) <= MAX_TILES:
            break
        z -= 1
    tiles = [(tx, ty) for ty in range(max(ty0, 0), min(ty1, 2 ** z - 1) + 1) for tx in range(tx0, tx1 + 1)]
    return z, tx0, ty0, tx1, ty1, tiles


def render_map(
    geometry: dict[str, Any],
    width: int,
    height: int,
    *,
    overlays: list[dict[str, Any]] | None = None,
    overlay_bounds: Any = None,
    fit: tuple[float, float, float, float] = (0.08, 0.08, 0.92, 0.92),
    fetcher: TileFetcher | None = None,
    overlay_alpha: float = 0.78,
    perimeter_width: float = 3.0,
    extra: list[tuple[Any, Any]] | None = None,
) -> tuple[Image.Image, float, bool]:
    """Desenha o mapa (satélite + camadas + perímetro). Devolve imagem, metros por pixel e se teve satélite."""
    west, south, east, north = area_analysis.geometry_bounds(geometry)
    x0, y1 = _merc(west, south)
    x1, y0 = _merc(east, north)
    bw, bh = max(x1 - x0, 1e-9), max(y1 - y0, 1e-9)
    fx0, fy0, fx1, fy1 = fit
    scale = min(width * (fx1 - fx0) / bw, height * (fy1 - fy0) / bh)  # px de saída por px do zoom 0
    cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
    ox = cx - (width * (fx0 + fx1) / 2) / scale
    oy = cy - (height * (fy0 + fy1) / 2) / scale

    def to_px(lon: float, lat: float) -> tuple[float, float]:
        mx, my = _merc(lon, lat)
        return (mx - ox) * scale, (my - oy) * scale

    lat_c = (south + north) / 2
    meters_per_px = (40075016.686 * math.cos(math.radians(lat_c)) / 256.0) / scale

    base = Image.new("RGB", (width, height), (226, 230, 223))
    has_imagery = False
    z, tx0, ty0, tx1, ty1, tiles = _tile_grid(ox, oy, width / scale, height / scale, scale)
    try:
        got = (fetcher or esri_fetcher)(z, tiles) if tiles else {}
    except Exception:
        got = {}
    if got and len(got) >= len(tiles) * 0.6:
        mosaic = Image.new("RGB", ((tx1 - tx0 + 1) * 256, (ty1 - ty0 + 1) * 256), (226, 230, 223))
        for (tx, ty), tile in got.items():
            img = _tile_image(tile)
            if img is not None:
                mosaic.paste(img.resize((256, 256)), ((tx - tx0) * 256, (ty - ty0) * 256))
        f = 2 ** z / 256 * 256  # px do mosaico por px do zoom 0
        left = ox * f - tx0 * 256
        top = oy * f - ty0 * 256
        crop = mosaic.crop((round(left), round(top), round(left + width / scale * f), round(top + height / scale * f)))
        base = crop.resize((width, height), Image.LANCZOS)
        has_imagery = True

    canvas = base.convert("RGBA")

    def paint(images: list[Any], bounds: Any, opacity: float) -> None:
        nonlocal canvas
        try:
            (o_south, o_west), (o_north, o_east) = bounds
            ax, ay = to_px(float(o_west), float(o_north))
            bx, by = to_px(float(o_east), float(o_south))
            box = (round(ax), round(ay), round(bx), round(by))
            size = (max(box[2] - box[0], 1), max(box[3] - box[1], 1))
            for data in images:
                layer = _decode_png(data)
                if layer is None:
                    continue
                layer = layer.resize(size, Image.NEAREST)
                alpha = layer.getchannel("A").point(lambda v: int(v * opacity))
                layer.putalpha(alpha)
                sheet = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
                sheet.paste(layer, box[:2])
                canvas = Image.alpha_composite(canvas, sheet)
        except (TypeError, ValueError):
            pass

    if overlays and overlay_bounds:
        paint([item.get("image") for item in overlays], overlay_bounds, overlay_alpha)
    for image, bounds in extra or []:
        if image and bounds:
            paint([image], bounds, 1.0)

    # Perímetro desenhado em 2× e reduzido, para a linha sair lisa.
    ss = 2
    line = Image.new("RGBA", (width * ss, height * ss), (0, 0, 0, 0))
    draw = ImageDraw.Draw(line)
    halo, stroke = max(1, round((perimeter_width + 2.4) * ss)), max(1, round(perimeter_width * ss))
    for polygon in geometry["coordinates"]:
        for ring in polygon:
            pts = [(px * ss, py * ss) for px, py in (to_px(p[0], p[1]) for p in ring)]
            if len(pts) > 1:
                draw.line(pts + [pts[0]], fill=(255, 255, 255, 230), width=halo, joint="curve")
    for polygon in geometry["coordinates"]:
        for ring in polygon:
            pts = [(px * ss, py * ss) for px, py in (to_px(p[0], p[1]) for p in ring)]
            if len(pts) > 1:
                draw.line(pts + [pts[0]], fill=PERIMETER + (255,), width=stroke, joint="curve")
    canvas = Image.alpha_composite(canvas, line.resize((width, height), Image.LANCZOS))
    return canvas.convert("RGB"), meters_per_px, has_imagery


def draw_map(
    p: "_Page",
    geometry: dict[str, Any],
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    overlays: list[dict[str, Any]] | None = None,
    overlay_bounds: Any = None,
    extra: list[tuple[Any, Any]] | None = None,
    fit: tuple[float, float, float, float] = (0.08, 0.08, 0.92, 0.92),
    fetcher: TileFetcher | None = None,
    overlay_alpha: float = 0.78,
    line: float = 1.5,
    halo: float = 1.0,
    res: float = 2.4,
) -> tuple[float, bool]:
    """Desenha o mapa direto no PDF, sem montar a imagem inteira na memória: satélite (JPEG embutido como veio),
    camadas por cima com transparência e perímetro em linha. Medidas em px de desenho; res = px de imagem por px de
    desenho, só para escolher o zoom do satélite. Devolve metros por px de desenho e se teve satélite."""
    west, south, east, north = area_analysis.geometry_bounds(geometry)
    x0, y1 = _merc(west, south)
    x1, y0 = _merc(east, north)
    bw, bh = max(x1 - x0, 1e-9), max(y1 - y0, 1e-9)
    fx0, fy0, fx1, fy1 = fit
    scale = min(w * (fx1 - fx0) / bw, h * (fy1 - fy0) / bh)  # px de desenho por px do zoom 0
    ox = (x0 + x1) / 2 - (w * (fx0 + fx1) / 2) / scale
    oy = (y0 + y1) / 2 - (h * (fy0 + fy1) / 2) / scale

    def to_px(lon: float, lat: float) -> tuple[float, float]:
        mx, my = _merc(lon, lat)
        return x + (mx - ox) * scale, y + (my - oy) * scale

    meters_per_px = (40075016.686 * math.cos(math.radians((south + north) / 2)) / 256.0) / scale
    c = p.c
    c.saveState()
    clip = c.beginPath()
    clip.rect(x * K, (PAGE_H - y - h) * K, w * K, h * K)
    c.clipPath(clip, stroke=0, fill=0)
    p.rect(x, y, w, h, "#E2E6DF")

    z, _, _, _, _, tiles = _tile_grid(ox, oy, w / scale, h / scale, scale * res)
    try:
        got = (fetcher or esri_fetcher)(z, tiles) if tiles else {}
    except Exception:
        got = {}
    has_imagery = bool(got) and len(got) >= len(tiles) * 0.6
    if has_imagery:
        span = 256 / 2 ** z * scale
        for (tx, ty), tile in got.items():
            tx_px, ty_px = x + (tx * 256 / 2 ** z - ox) * scale, y + (ty * 256 / 2 ** z - oy) * scale
            size = span + 0.3  # sobra mínima para não aparecer fresta entre as imagens
            source = str(tile) if isinstance(tile, (str, Path)) else ImageReader(tile)
            try:
                c.drawImage(source, tx_px * K, (PAGE_H - ty_px - size) * K, size * K, size * K)
            except Exception:
                pass

    def paint(data: Any, bounds: Any, alpha: float) -> None:
        try:
            (o_south, o_west), (o_north, o_east) = bounds
            ax, ay = to_px(float(o_west), float(o_north))
            bx, by = to_px(float(o_east), float(o_south))
        except (TypeError, ValueError):
            return
        layer = _decode_png(data)
        if layer is None:
            return
        c.saveState()
        c.setFillAlpha(alpha)
        c.drawImage(ImageReader(layer), ax * K, (PAGE_H - by) * K, (bx - ax) * K, (by - ay) * K, mask="auto")
        c.restoreState()

    if overlays and overlay_bounds:
        for item in overlays:
            if isinstance(item, dict):
                paint(item.get("image"), overlay_bounds, overlay_alpha)
    for image, bounds in extra or []:
        if image and bounds:
            paint(image, bounds, 1.0)

    outline = c.beginPath()
    for polygon in geometry["coordinates"]:
        for ring in polygon:
            pts = [to_px(pt[0], pt[1]) for pt in ring]
            if len(pts) > 1:
                outline.moveTo(pts[0][0] * K, (PAGE_H - pts[0][1]) * K)
                for px, py in pts[1:]:
                    outline.lineTo(px * K, (PAGE_H - py) * K)
                outline.close()
    c.setLineJoin(1)
    c.setLineCap(1)
    c.setStrokeColorRGB(1, 1, 1)
    c.setStrokeAlpha(230 / 255)
    c.setLineWidth((line + halo) * K)
    c.drawPath(outline, stroke=1, fill=0)
    c.setStrokeColorRGB(*(v / 255 for v in PERIMETER))
    c.setStrokeAlpha(1)
    c.setLineWidth(line * K)
    c.drawPath(outline, stroke=1, fill=0)
    c.restoreState()
    return meters_per_px, has_imagery


def release_memory() -> None:
    """Devolve ao sistema a memória que o laudo já soltou; sem isso, no Linux, o processo fica com o pico para sempre."""
    import ctypes
    import gc

    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        pass  # fora do Linux (glibc) não há o que fazer


def _decode_png(data: Any) -> Image.Image | None:
    text = str(data or "")
    if not text.startswith("data:image/png;base64,"):
        return None
    try:
        return Image.open(io.BytesIO(base64.b64decode(text.split(",", 1)[1]))).convert("RGBA")
    except Exception:
        return None


def decode_logo(data: Any) -> Image.Image | None:
    text = str(data or "")
    if not text.startswith("data:image/") or "," not in text:
        return None
    try:
        raw = base64.b64decode(text.split(",", 1)[1])
        if len(raw) > MAX_LOGO_BYTES:
            return None
        image = Image.open(io.BytesIO(raw))
        image.load()
        return image.convert("RGBA")
    except Exception:
        return None


def _dark_cutout(logo: Image.Image) -> bool:
    """Logotipo sem fundo e de cores escuras: precisa de uma base branca na capa."""
    from PIL import ImageStat

    alpha = logo.getchannel("A")
    if alpha.getextrema()[0] > 250:
        return False
    mask = alpha.point(lambda a: 255 if a > 128 else 0)
    return bool(mask.getbbox()) and ImageStat.Stat(logo.convert("L"), mask).mean[0] < 150


def _draw_cover_shade(p: "_Page") -> None:
    """Escurece a capa de cima para baixo com uma faixa fina esticada na página, em vez de reprocessar a foto."""
    h = 512
    stops = [(0.0, 0.82), (0.34, 0.18), (0.55, 0.12), (0.80, 0.93), (1.0, 0.96)]
    column = Image.new("RGBA", (1, h))
    for row in range(h):
        t = row / (h - 1)
        for (a, va), (b, vb) in zip(stops, stops[1:]):
            if a <= t <= b:
                v = va + (vb - va) * (t - a) / (b - a)
                break
        column.putpixel((0, row), (9, 14, 11, int(255 * v)))
    p.c.drawImage(ImageReader(column), 0, 0, PAGE_W * K, PAGE_H * K, mask="auto")


def _scale_bar(meters_per_px: float, max_px: float) -> tuple[float, str]:
    """Barra em dois trechos iguais; devolve o tamanho de um trecho (px) e o rótulo do total."""
    target = meters_per_px * max_px
    best = 25
    for step in (25, 50, 100, 200, 250, 500, 1000, 2000, 2500, 5000, 10000, 20000, 25000, 50000):
        if step * 2 <= target:
            best = step
    total = best * 2
    label = f"{_fmt(total / 1000, 0 if total % 1000 == 0 else 1)} km" if total >= 1000 else f"{total} m"
    return best / meters_per_px, label


# --------------------------------------------------------------------------- PDF

def _hex(color: str) -> tuple[float, float, float]:
    return tuple(int(color[i:i + 2], 16) / 255 for i in (1, 3, 5))  # type: ignore[return-value]


class _Page:
    """Desenha em coordenadas do canvas aprovado (794 × 1123, origem no alto à esquerda)."""

    def __init__(self, c: pdfcanvas.Canvas):
        self.c = c

    def color(self, fill: str | None = None, stroke: str | None = None, alpha: float = 1.0) -> None:
        if fill:
            self.c.setFillColorRGB(*_hex(fill), alpha=alpha)
        if stroke:
            self.c.setStrokeColorRGB(*_hex(stroke), alpha=alpha)

    def rect(self, x: float, y: float, w: float, h: float, fill: str, radius: float = 0, alpha: float = 1.0) -> None:
        self.color(fill=fill, alpha=alpha)
        if radius:
            self.c.roundRect(x * K, (PAGE_H - y - h) * K, w * K, h * K, radius * K, stroke=0, fill=1)
        else:
            self.c.rect(x * K, (PAGE_H - y - h) * K, w * K, h * K, stroke=0, fill=1)

    def line(self, x0: float, y0: float, x1: float, y1: float, color: str = LINE, width: float = 1.0) -> None:
        self.color(stroke=color)
        self.c.setLineWidth(width * K)
        self.c.line(x0 * K, (PAGE_H - y0) * K, x1 * K, (PAGE_H - y1) * K)

    def text(self, x: float, y: float, text: str, size: float = 10.5, weight: int = 400, color: str = INK,
             align: str = "left", spacing: float = 0.0, upper: bool = False, alpha: float = 1.0) -> float:
        """y é a linha de base. Devolve a largura em px."""
        text = text.upper() if upper else text
        font = f"Inter-{weight}"
        width = pdfmetrics.stringWidth(text, font, size) + spacing * max(len(text) - 1, 0)
        if align == "right":
            x -= width
        elif align == "center":
            x -= width / 2
        t = self.c.beginText()
        t.setTextOrigin(x * K, (PAGE_H - y) * K)
        t.setFont(font, size * K)
        t.setCharSpace(spacing * K)
        self.c.setFillColorRGB(*_hex(color), alpha=alpha)
        t.textOut(text)
        self.c.drawText(t)
        return width

    def para(self, x: float, y: float, text: str, width: float, size: float = 10.5, weight: int = 400, color: str = INK,
             leading: float | None = None, max_lines: int = 0) -> float:
        """Texto quebrado em linhas; y é a base da primeira linha. Devolve o y da linha seguinte."""
        leading = leading or size * 1.5
        lines = simpleSplit(text, f"Inter-{weight}", size, width)
        if max_lines and len(lines) > max_lines:
            lines = lines[:max_lines]
            lines[-1] = lines[-1].rstrip(" .,") + "…"
        for line in lines:
            self.text(x, y, line, size, weight, color)
            y += leading
        return y

    def image(self, img: Image.Image, x: float, y: float, w: float, h: float, quality: int = 86) -> None:
        buffer = io.BytesIO()
        img.convert("RGB").save(buffer, format="JPEG", quality=quality, optimize=True)
        buffer.seek(0)
        self.c.drawImage(ImageReader(buffer), x * K, (PAGE_H - y - h) * K, w * K, h * K)

    def png(self, img: Image.Image, x: float, y: float, w: float, h: float) -> None:
        buffer = io.BytesIO()
        img.save(buffer, format="PNG")
        buffer.seek(0)
        self.c.drawImage(ImageReader(buffer), x * K, (PAGE_H - y - h) * K, w * K, h * K, mask="auto")

    def circle(self, x: float, y: float, r: float, fill: str) -> None:
        self.color(fill=fill)
        self.c.circle(x * K, (PAGE_H - y) * K, r * K, stroke=0, fill=1)


def _width(text: str, size: float, weight: int, spacing: float = 0.0) -> float:
    return pdfmetrics.stringWidth(text, f"Inter-{weight}", size) + spacing * max(len(text) - 1, 0)


def _fit_text(text: str, size: float, weight: int, width: float) -> str:
    if _width(text, size, weight) <= width:
        return text
    while text and _width(text + "…", size, weight) > width:
        text = text[:-1]
    return text.rstrip() + "…"


def _map_chrome(p: _Page, x: float, y: float, w: float, h: float, meters_per_px_out: float, scale_px: float) -> None:
    """Seta do norte e barra de escala sobre o mapa (meters_per_px_out em metros por px de desenho)."""
    p.circle(x + w - 26, y + 26, 13, "#FFFFFF")
    c = p.c
    p.color(fill=INK)
    cx, cy = (x + w - 26) * K, (PAGE_H - y - 26) * K
    path = c.beginPath()
    path.moveTo(cx, cy + 8.5 * K)
    path.lineTo(cx + 5 * K, cy - 5.5 * K)
    path.lineTo(cx, cy - 2.5 * K)
    path.lineTo(cx - 5 * K, cy - 5.5 * K)
    path.close()
    c.drawPath(path, stroke=0, fill=1)
    seg, label = _scale_bar(meters_per_px_out, scale_px)
    bw = seg * 2 + 22 + _width(label, 6.5, 600)
    p.rect(x + 12, y + h - 30, bw, 18, "#FFFFFF", radius=3, alpha=0.94)
    p.rect(x + 20, y + h - 18, seg, 3, INK)
    p.rect(x + 20 + seg, y + h - 18, seg, 3, "#FFFFFF")
    p.color(stroke=INK)
    c.setLineWidth(0.5 * K)
    c.rect((x + 20 + seg) * K, (PAGE_H - y - h + 15) * K, seg * K, 3 * K, stroke=1, fill=0)
    p.text(x + 20, y + h - 21, "0", 6.5, 600)
    p.text(x + 26 + seg * 2, y + h - 14, label, 6.5, 600)


def _top(p: _Page, s: dict[str, Any], section: str) -> None:
    w = p.text(MARGIN, 40, _fit_text(s["imovel"].upper(), 8, 700, 260), 8, 700, INK, spacing=1.2)
    p.text(MARGIN + w + 4, 40, " · LAUDO DE USO E OCUPAÇÃO DO SOLO", 8, 500, FAINT, spacing=1.2)
    p.text(PAGE_W - MARGIN, 40, section, 8, 500, FAINT, align="right", spacing=1.2, upper=True)
    p.line(MARGIN, 50, PAGE_W - MARGIN, 50, LINE)


def _bottom(p: _Page, meta: dict[str, Any], n: int, total: int) -> None:
    p.text(MARGIN, PAGE_H - 26, f"Laudo nº {meta['number']} · Emitido em {meta['issued']} · Verificação {meta['code']}", 7.5, 400, FAINT, spacing=0.3)
    w = p.text(PAGE_W - MARGIN, PAGE_H - 26, f" / {total:02d}", 9, 500, "#B8B8B0", align="right", spacing=0.9)
    p.text(PAGE_W - MARGIN - w, PAGE_H - 26, f"{n:02d}", 9, 700, INK, align="right", spacing=0.9)


def _section(p: _Page, y: float, number: int, title: str) -> None:
    w = p.text(MARGIN, y, f"{number:02d}", 26, 800, GOLD, spacing=-0.5)
    p.text(MARGIN + w + 12, y, title, 20, 700, INK, spacing=-0.3)


def _eyebrow(p: _Page, x: float, y: float, text: str, color: str = FAINT, size: float = 7.5) -> None:
    p.text(x, y, text, size, 700, color, spacing=size * 0.18, upper=True)


def _callout(p: _Page, x: float, y: float, text: str, width: float, size: float = 12) -> float:
    end = p.para(x + 14, y + size, text, width - 14, size, 600, INK, leading=size * 1.5)
    p.rect(x, y - 2, 2, end - y - size * 0.2, GOLD)
    return end


def _check(p: _Page, x: float, y: float, state: str, title: str, detail: str, width: float) -> float:
    color = {"ok": OK, "block": ERR}.get(state, WARN)
    p.circle(x + 10, y + 14, 10, color)
    p.text(x + 10, y + 18, {"ok": "✓", "block": "✕"}.get(state, "!"), 11, 700, "#FFFFFF", align="center")
    p.text(x + 32, y + 13, title, 11, 700, INK)
    end = p.para(x + 32, y + 27, detail, width - 32, 9.5, 400, MUTED, leading=13)
    bottom = end + 2
    p.line(x, bottom, x + width, bottom, LINE_SOFT)
    return bottom + 8


def _kpi_row(p: _Page, y: float, items: list[tuple[str, str, str, str]], x: float = MARGIN, width: float = PAGE_W - 2 * MARGIN,
             value_size: float = 24) -> float:
    p.rect(x, y, width, 2, INK)
    cell = width / len(items)
    for i, (label, value, unit, sub) in enumerate(items):
        cx = x + i * cell + (14 if i else 0)
        if i:
            p.line(x + i * cell, y + 2, x + i * cell, y + 84, LINE)
        _eyebrow(p, cx, y + 20, label)
        w = p.text(cx, y + 20 + value_size + 6, value, value_size, 700, INK, spacing=-0.4)
        if unit:
            p.text(cx + w + 3, y + 20 + value_size + 6, unit, 11, 600, MUTED)
        if sub:
            p.text(cx, y + 20 + value_size + 22, _fit_text(sub, 9, 400, cell - 18), 9, 400, MUTED)
    p.line(x, y + 86, x + width, y + 86, LINE)
    return y + 86


def _donut(p: _Page, cx: float, cy: float, r: float, items: list[dict[str, Any]], big: str, small: str) -> None:
    c = p.c
    start = 90.0
    total = sum(max(i["share"], 0) for i in items) or 1
    for item in items:
        extent = -360.0 * max(item["share"], 0) / total
        if abs(extent) < 0.05:
            continue
        p.color(fill=item["color"])
        c.wedge((cx - r) * K, (PAGE_H - cy - r) * K, (cx + r) * K, (PAGE_H - cy + r) * K, start, extent, stroke=0, fill=1)
        start += extent
    p.circle(cx, cy, r * 0.66, "#FFFFFF")
    p.text(cx, cy + 4, big, 20, 700, INK, align="center", spacing=-0.4)
    p.text(cx, cy + 18, small, 7, 600, MUTED, align="center", spacing=1, upper=True)


def _qr(url: str) -> Image.Image:
    qr = qrcode.QRCode(border=0, box_size=10, error_correction=qrcode.constants.ERROR_CORRECT_M)
    qr.add_data(url)
    qr.make(fit=True)
    return qr.make_image(fill_color="#16201A", back_color="white").convert("RGB")


def build_pdf(summary: dict[str, Any], meta: dict[str, Any], *, uso: dict[str, Any], relevo: dict[str, Any] | None,
              geometry: Any, logo: Image.Image | None = None, fetcher: TileFetcher | None = None,
              restricoes: dict[str, Any] | None = None, benfeitorias: dict[str, Any] | None = None,
              progress: Callable[[str, int], None] | None = None) -> bytes:
    """meta: number, code, issued (dd/mm/aaaa), issued_long, month_label, verify_url. progress(etapa, %) acompanha a montagem."""

    def advance(stage: str, percent: int) -> None:
        if progress is not None:
            progress(stage, percent)

    advance("Preparando os dados", 5)
    _register_fonts()
    geometry = area_analysis.normalize_geometry(geometry)
    s = summary
    r = s["relevo"]
    rs = s["restricoes"]
    incra = s.get("incra") or {}
    total = 4 + (1 if incra.get("status") == "encontrado" else 0) + (1 if r else 0) + (1 if rs else 0) + (1 if rs and rs.get("credito") else 0)
    buffer = io.BytesIO()
    c = pdfcanvas.Canvas(buffer, pagesize=(PAGE_W * K, PAGE_H * K))
    c.setTitle(f"Laudo {meta['number']} · {s['imovel']}")
    c.setAuthor(s["tecnico"] or "SiSFarm")
    c.setSubject("Laudo técnico de uso e ocupação do solo")
    c.setCreator("SiSFarm · Análise de área")
    p = _Page(c)
    dpi = 2.4  # px de imagem por px de desenho

    # ------------------------------------------------------------- 01 capa
    advance("Juntando as imagens de satélite", 15)
    draw_map(p, geometry, 0, 0, PAGE_W, PAGE_H, fit=(0.14, 0.09, 0.86, 0.52), fetcher=fetcher, line=3.4 / 1.6, halo=2.4 / 1.6, res=1.6)
    _draw_cover_shade(p)
    if logo is not None:
        lw, lh = logo.size
        box_w, box_h = 150.0, 48.0
        ratio = min(box_w / lw, box_h / lh)
        if _dark_cutout(logo):  # letras escuras sem fundo sumiriam sobre a foto da capa
            p.rect(MARGIN - 10, 34, lw * ratio + 20, lh * ratio + 20, "#FFFFFF", radius=8)
        p.png(logo, MARGIN, 44, lw * ratio, lh * ratio)
    p.text(PAGE_W - MARGIN, 52, f"LAUDO Nº {meta['number']}", 8, 500, "#FFFFFF", align="right", spacing=1.3, alpha=0.75)
    p.text(PAGE_W - MARGIN, 64, meta["month_label"].upper(), 8, 700, "#FFFFFF", align="right", spacing=1.3)
    base = PAGE_H - 150
    p.text(MARGIN, base - 200, f"LAUDO TÉCNICO · {s['finalidade'].upper()}", 8.5, 600, GOLD_LIGHT, spacing=1.9)
    p.text(MARGIN, base - 160, "Uso e ocupação", 44, 800, "#FFFFFF", spacing=-1.3)
    p.text(MARGIN, base - 114, "do solo", 44, 800, "#FFFFFF", spacing=-1.3)
    p.rect(MARGIN, base - 92, 56, 2, GOLD)
    p.text(MARGIN, base - 52, _fit_text(s["imovel"], 22, 700, PAGE_W - 2 * MARGIN), 22, 700, "#FFFFFF", spacing=-0.2)
    where = s["city"] + (f", {s['uf']}" if s["uf"] else "")
    p.text(MARGIN, base - 32, f"{where + ' · ' if where else ''}{_fmt(s['area_ha'])} hectares", 12, 400, "#FFFFFF", alpha=0.78)
    p.c.setStrokeColorRGB(1, 1, 1, alpha=0.22)
    p.c.setLineWidth(K)
    p.c.line(MARGIN * K, 125 * K, (PAGE_W - MARGIN) * K, 125 * K)
    cols = [("Cadastro Ambiental Rural", s["car_number"] or s["perimeter_source"], 2.2),
            ("Proprietário", s["proprietario"] or "—", 1), ("Responsável técnico", _tech(s) or "—", 1)]
    total_w = PAGE_W - 2 * MARGIN - 40
    x = MARGIN
    for label, value, frac in cols:
        w = total_w * frac / 4.2
        p.text(x, PAGE_H - 108 + 6, label.upper(), 7, 600, "#FFFFFF", spacing=1.1, alpha=0.55)
        p.para(x, PAGE_H - 92 + 6, value, w, 10, 600, "#FFFFFF", leading=13, max_lines=2)
        x += w + 20
    c.showPage()

    # ------------------------------------------------------------- 02 resumo executivo
    n = 2
    _top(p, s, "Resumo executivo")
    _section(p, 112, 1, "Resumo executivo")
    p.para(MARGIN, 140, "Leitura do perímetro por imagens de satélite: quanto da área está aberta para produção, quanto é vegetação nativa"
           + (" e o quanto o relevo permite mecanizar." if r else "."), 560, 11.5, 400, MUTED, leading=17)
    open_names = [cl["name"].lower() for cl in sorted(s["classes"], key=lambda i: -i["hectares"]) if cl["key"] not in NOT_OPEN_KEYS][:2]
    mf = s["modulo_fiscal"]
    kpis = [("Área do imóvel", _fmt(s["area_ha"]), "ha", f"{_fmt(s['area_ha'] / mf)} módulos fiscais" if mf else s["perimeter_source"]),
            ("Área aberta", _fmt(s["open_ha"]), "ha", _open_sub(s["open_share"], open_names)),
            ("Vegetação nativa", _fmt(s["native_ha"]), "ha", f"{_fmt(s['native_share'], 1)}% da área")]
    if r:
        apt = next((a for a in r["aptitude"] if a["key"] == "apta"), {"share": 0, "hectares": 0})
        kpis.append(("Mecanizável", _fmt(apt["share"], 1), "%", f"{_fmt(apt['hectares'])} ha até 8% de declive"))
    else:
        kpis.append(("Imagem", str(s["image_year"] or "—"), "", "ano da classificação"))
    y = _kpi_row(p, 186, kpis)
    y += 30
    _eyebrow(p, MARGIN, y, "Conclusões")
    cy = y + 6
    left_w = PAGE_W - 2 * MARGIN - 250 - 30
    for state, title, detail in conclusions(s):
        cy = _check(p, MARGIN, cy, state, title, detail, left_w)
    cy = _callout(p, MARGIN, cy + 12, synthesis(s), left_w, 12.5)
    bf_extra = [((benfeitorias or {}).get("overlay"), (benfeitorias or {}).get("overlay_bounds"))] if s.get("benfeitorias") else None
    draw_map(p, geometry, PAGE_W - MARGIN - 250, y - 8, 250, 330, overlays=uso.get("overlays"), overlay_bounds=uso.get("overlay_bounds"), extra=bf_extra,
             fetcher=fetcher, line=1.2, res=dpi)
    p.para(PAGE_W - MARGIN - 250, y + 336, "Perímetro sobre imagem de satélite e classificação do uso do solo.", 250, 8.5, 400, FAINT, leading=12)
    gy = max(cy + 20, y + 380)
    _eyebrow(p, MARGIN, gy, "Identificação do imóvel")
    grid = _identification(s, rs["bioma"] if rs else "")
    noted = any((s.get("cadastro") or {}).values())
    step = min(44.0, (PAGE_H - 52 - (24 if noted else 0) - gy - 8) / len(grid))  # com muitos dados, as linhas se juntam para caber na folha
    col = (PAGE_W - 2 * MARGIN - 3 * 18) / 4
    ry = gy + 8
    for row in grid:
        x = MARGIN
        for label, value, span in row:
            w = col * span + 18 * (span - 1)
            _eyebrow(p, x, ry + step - 28, label)
            color = OK if label == "Situação do CAR" and value == "Ativo" else INK
            p.text(x, ry + step - 13, _fit_text(value, 11, 600, w), 11, 600, color)
            p.line(x, ry + step - 2, x + w, ry + step - 2, LINE_SOFT)
            x += w + 18
        ry += step
    if noted:
        p.text(MARGIN, ry + 15, "Registros, reserva legal e APP informados no cadastro do imóvel. Uso do solo, relevo e demais resultados são estimativas.",
               8, 400, FAINT)
    _bottom(p, meta, n, total)
    c.showPage()
    advance("Desenhando os mapas", 45)

    # ------------------------------------------------------------- 03 uso do solo
    n += 1
    _top(p, s, "Uso do solo")
    _section(p, 112, 2, "Uso e cobertura do solo")
    year = f" ({s['image_year']})" if s["image_year"] else ""
    lead = (f"Classificação do MapBiomas{year}, feita para o Brasil, recortada no perímetro. Cada pixel corresponde a 30 × 30 m."
            if s["uso_source_key"] == "mapbiomas" else
            f"Classificação do ESA WorldCover{year}, recortada no perímetro. Cada pixel corresponde a 10 × 10 m.")
    p.para(MARGIN, 140, lead, 560, 11.5, 400, MUTED, leading=17)
    mw, mh = PAGE_W - 2 * MARGIN, 410.0
    my = 172
    mpp, imagery = draw_map(p, geometry, MARGIN, my, mw, mh, overlays=uso.get("overlays"), overlay_bounds=uso.get("overlay_bounds"), extra=bf_extra,
                            fetcher=fetcher, line=1.5, res=dpi)
    _map_chrome(p, MARGIN, my, mw, mh, mpp, 70)
    legend = [(cl["name"], cl["color"]) for cl in s["classes"]]
    if s.get("benfeitorias") and s["benfeitorias"]["count"]:
        legend.append(("Benfeitorias (construções)", BF_COLOR))
    lh = 24 + 15 * (len(legend) + 1)
    lw = max(_width(name, 9, 400) for name, _ in legend + [("Perímetro", "")]) + 34
    p.rect(MARGIN + 12, my + 12, lw, lh, "#FFFFFF", radius=4, alpha=0.95)
    _eyebrow(p, MARGIN + 24, my + 28, "Legenda", size=6.5)
    ly = my + 44
    for name, color in legend:
        p.rect(MARGIN + 24, ly - 8, 9, 9, color, radius=2)
        p.text(MARGIN + 40, ly, name, 9)
        ly += 15
    p.color(stroke="#FF7A1A")
    c.setLineWidth(2 * K)
    c.roundRect((MARGIN + 25) * K, (PAGE_H - ly) * K, 7 * K, 7 * K, 1.5 * K, stroke=1, fill=0)
    p.text(MARGIN + 40, ly, "Perímetro", 9)
    credit = (IMAGERY_CREDIT if imagery else "Sem imagem de satélite disponível") + " · Classificação " + ("MapBiomas" if s["uso_source_key"] == "mapbiomas" else "ESA WorldCover")
    p.text(MARGIN + mw - 10, my + mh - 8, credit, 6.5, 500, "#FFFFFF", align="right")

    ty = my + mh + 34
    table_w = mw - 160 - 34
    _eyebrow(p, MARGIN, ty, "Classe")
    _eyebrow(p, MARGIN + table_w - 130, ty, "Área", )
    p.text(MARGIN + table_w, ty, "PARTICIPAÇÃO", 7.5, 700, FAINT, align="right", spacing=1.35)
    p.line(MARGIN, ty + 8, MARGIN + table_w, ty + 8, INK)
    rows = sorted(s["classes"], key=lambda i: -i["hectares"])
    row_h = 34 if len(rows) <= 6 else 28
    yy = ty + 8
    for cl in rows:
        p.rect(MARGIN, yy + 11, 10, 10, cl["color"], radius=2)
        p.text(MARGIN + 19, yy + 20, _fit_text(cl["name"], 10.5, 600, table_w - 270), 10.5, 600)
        if row_h > 30:
            p.text(MARGIN + 19, yy + 31, _fit_text(cl["detail"], 9, 400, table_w - 270), 9, 400, FAINT)
        p.text(MARGIN + table_w - 130, yy + 20, f"{_fmt(cl['hectares'])} ha", 10.5, 400, INK, align="right")
        p.text(MARGIN + table_w, yy + 20, f"{_fmt(cl['share'], 1)}%", 10.5, 400, INK, align="right")
        p.rect(MARGIN + table_w - 110, yy + 25, 110, 4, LINE_SOFT, radius=2)
        p.rect(MARGIN + table_w - 110, yy + 25, max(110 * cl["share"] / 100, 1.5), 4, cl["color"], radius=2)
        yy += row_h
        p.line(MARGIN, yy, MARGIN + table_w, yy, LINE_SOFT)
    p.line(MARGIN, yy, MARGIN + table_w, yy, INK)
    p.text(MARGIN, yy + 20, "Total do perímetro", 10.5, 700)
    p.text(MARGIN + table_w - 130, yy + 20, f"{_fmt(s['area_ha'])} ha", 10.5, 700, align="right")
    p.text(MARGIN + table_w, yy + 20, "100,0%", 10.5, 700, align="right")
    _donut(p, PAGE_W - MARGIN - 80, ty + 82, 75, rows, f"{_fmt(s['open_share'], 1)}%", "área aberta")
    ny = max(yy + 44, ty + 190)
    half = (mw - 24) / 2
    if s["uf"] in AMAZONIA_LEGAL:
        rl = f"A vegetação nativa ocupa {_fmt(s['native_ha'])} ha ({_fmt(s['native_share'], 1)}%). Na Amazônia Legal a Reserva Legal vai de 20% a 80% conforme a vegetação."
    else:
        need = s["area_ha"] * 0.2
        diff = s["native_ha"] - need
        rl = (f"A vegetação nativa ({_fmt(s['native_ha'])} ha) supera em {_fmt(diff)} ha o mínimo de Reserva Legal de 20% ({_fmt(need)} ha)."
              if diff >= 0 else
              f"A vegetação nativa ({_fmt(s['native_ha'])} ha) fica {_fmt(-diff)} ha abaixo do mínimo de Reserva Legal de 20% ({_fmt(need)} ha).")
    _callout(p, MARGIN, ny, rl, half, 11.5)
    note = ("Pastagem e lavoura podem se confundir em imagens de satélite. “Mosaico de usos” indica pixels onde o MapBiomas não separa pasto de lavoura com segurança."
            if s["uso_source_key"] == "mapbiomas" else
            "Este mapa pode confundir pasto formado com lavoura. Confira em campo antes de usar no projeto.")
    bfs = s.get("benfeitorias")
    if bfs:
        note = (f"Benfeitorias vistas no satélite: {bfs['count_label']}, {bfs['area_label']} construídos. " if bfs["count"] else
                "Nenhuma construção encontrada no satélite. ") + note
    if s.get("correcoes"):
        note = _fit_para("Números corrigidos pelo técnico sobre a classificação do satélite: " + corrections_text(s) + ".", 420)
    p.para(MARGIN + half + 24, ny + 9, note, half, 8.5, 400, FAINT, leading=12.5)
    _bottom(p, meta, n, total)
    c.showPage()
    advance("Montando as páginas", 70)

    section_no = 3
    # ------------------------------------------------------------- 04 relevo
    if r:
        n += 1
        _top(p, s, "Relevo e aptidão")
        _section(p, 112, section_no, "Relevo e aptidão à mecanização")
        section_no += 1
        p.para(MARGIN, 140, "Declividade calculada do modelo de terreno NASADEM (30 m) pelo método de Horn e agrupada nas classes de relevo da Embrapa.",
               560, 11.5, 400, MUTED, leading=17)
        rw, rh = 300.0, 380.0
        my = 180
        mpp, _ = draw_map(p, geometry, MARGIN, my, rw, rh, overlays=(relevo or {}).get("overlays"),
                          overlay_bounds=(relevo or {}).get("overlay_bounds"), fetcher=fetcher, line=1.3, res=dpi)
        _map_chrome(p, MARGIN, my, rw, rh, mpp, 50)
        ky = my + rh + 14
        p.rect(MARGIN, ky, rw, 2, INK)
        third = rw / 3
        stats = [("Altitude", f"{r['elevation_min']}–{r['elevation_max']}", "m"), ("Média", f"{r['elevation_mean']}", "m"),
                 ("Declive", _fmt(r["mean_slope"], 1), "%")]
        for i, (label, value, unit) in enumerate(stats):
            x = MARGIN + i * third + (10 if i else 0)
            _eyebrow(p, x, ky + 20, label)
            w = p.text(x, ky + 40, value, 15, 700)
            p.text(x + w + 2, ky + 40, unit, 9, 600, MUTED)
        rx = MARGIN + rw + 28
        rwid = PAGE_W - MARGIN - rx
        _eyebrow(p, rx, my + 8, "Classes de relevo (Embrapa)")
        p.line(rx, my + 16, rx + rwid, my + 16, INK)
        yy = my + 16
        top_share = max((cl["share"] for cl in r["classes"]), default=1) or 1
        for cl in r["classes"]:
            yy += 30
            w = p.text(rx, yy - 11, cl["name"], 10, 600)
            p.text(rx + w + 6, yy - 11, cl["detail"], 8.5, 400, FAINT)
            bar_x, bar_w = rx + 150, rwid - 150 - 128
            p.rect(bar_x, yy - 20, bar_w, 10, "#F1F3EF", radius=2)
            if cl["hectares"] > 0:
                p.rect(bar_x, yy - 20, max(bar_w * cl["share"] / top_share, 1.5), 10, cl["color"], radius=2)
            wv = p.text(rx + rwid, yy - 11, f" · {_fmt(cl['share'], 1)}%", 10, 400, FAINT, align="right")
            p.text(rx + rwid - wv, yy - 11, f"{_fmt(cl['hectares'])} ha", 10, 400, INK, align="right")
            p.line(rx, yy, rx + rwid, yy, LINE_SOFT)
        yy += 30
        _eyebrow(p, rx, yy, "Aptidão à mecanização")
        colors = {"apta": OK, "restrita": WARN, "inapta": ERR}
        labels = {"apta": "Mecanizável", "restrita": "Com cuidado", "inapta": "Não mecanizável"}
        cw = (rwid - 20) / 3
        for i, a in enumerate(r["aptitude"][:3]):
            x = rx + i * (cw + 10)
            col_ = colors.get(a["key"], OK)
            p.rect(x, yy + 10, cw, 84, SOFT)
            p.rect(x, yy + 10, cw, 3, col_)
            _eyebrow(p, x + 10, yy + 30, labels.get(a["key"], a["name"]), col_)
            p.text(x + 10, yy + 43, a["detail"].lower(), 8.5, 400, FAINT)
            w = p.text(x + 10, yy + 66, _fmt(a["hectares"]), 17, 700)
            p.text(x + 12 + w, yy + 66, "ha", 9, 600, MUTED)
            p.text(x + 10, yy + 82, f"{_fmt(a['share'], 1)}% da área", 8.5, 400, MUTED)
        by = max(ky + 70, yy + 120)
        free = r["restricted_ha"] <= 0 and r["app_ha"] <= 0
        p.rect(MARGIN, by, PAGE_W - 2 * MARGIN, 58, OK_BG if free else WARN_BG, radius=4)
        p.circle(MARGIN + 28, by + 29, 12, OK if free else WARN)
        p.text(MARGIN + 28, by + 33, "✓" if free else "!", 11, 700, "#FFFFFF", align="center")
        if free:
            title = "Código Florestal · sem restrição de encosta"
            detail = "Nenhuma área entre 25° e 45° (uso restrito, art. 11) nem acima de 45° (APP de encosta, art. 4º, V)."
        else:
            title = "Código Florestal · há restrição de encosta"
            detail = (f"{_fmt(r['restricted_ha'])} ha entre 25° e 45° (uso restrito, art. 11) e "
                      f"{_fmt(r['app_ha'])} ha acima de 45° (APP de encosta, art. 4º, V).")
        p.text(MARGIN + 52, by + 25, title, 11, 700)
        p.para(MARGIN + 52, by + 40, detail, PAGE_W - 2 * MARGIN - 70, 9.5, 400, "#2A4A33" if free else "#6B4A00", leading=13)
        p.para(MARGIN, by + 82, "Terraços, curvas de nível e grotas estreitas, menores que 30 m, podem não aparecer no modelo de terreno.",
               PAGE_W - 2 * MARGIN, 8.5, 400, FAINT)
        _bottom(p, meta, n, total)
        c.showPage()

    # ------------------------------------------------------------- restrições ambientais
    if rs:
        n += 1
        _top(p, s, "Restrições ambientais")
        _section(p, 112, section_no, "Restrições ambientais")
        section_no += 1
        p.para(MARGIN, 140, "Cruzamento do perímetro com as bases públicas oficiais de embargos, áreas protegidas, terras indígenas, assentamentos, "
               "florestas públicas e desmatamento (PRODES). Consulta indicativa: não substitui certidão dos órgãos.", 600, 11.5, 400, MUTED, leading=17)
        mw, mh = PAGE_W - 2 * MARGIN, 250.0
        my = 188
        mpp, _ = draw_map(p, geometry, MARGIN, my, mw, mh, overlays=(restricoes or {}).get("overlays"),
                          overlay_bounds=(restricoes or {}).get("overlay_bounds"), fetcher=fetcher, line=1.5, overlay_alpha=0.62, res=dpi)
        _map_chrome(p, MARGIN, my, mw, mh, mpp, 70)
        legend = restr_legend(restricoes or {})
        if legend:
            lw = max(_width(name, 9, 400) for name, _ in legend + [("Perímetro", "")]) + 34
            p.rect(MARGIN + 12, my + 12, lw, 24 + 15 * (len(legend) + 1), "#FFFFFF", radius=4, alpha=0.95)
            _eyebrow(p, MARGIN + 24, my + 28, "Legenda", size=6.5)
            ly = my + 44
            for name, color in legend:
                p.rect(MARGIN + 24, ly - 8, 9, 9, color, radius=2)
                p.text(MARGIN + 40, ly, name, 9)
                ly += 15
            p.color(stroke="#FF7A1A")
            c.setLineWidth(2 * K)
            c.roundRect((MARGIN + 25) * K, (PAGE_H - ly) * K, 7 * K, 7 * K, 1.5 * K, stroke=1, fill=0)
            p.text(MARGIN + 40, ly, "Perímetro", 9)
        ty = my + mh + 30
        _eyebrow(p, MARGIN, ty, "Base consultada")
        p.text(PAGE_W - MARGIN, ty, "RESULTADO", 7.5, 700, FAINT, align="right", spacing=1.35)
        p.line(MARGIN, ty + 8, PAGE_W - MARGIN, ty + 8, INK)
        yy = ty + 8
        pill = {"ok": (OK_BG, OK), "warn": (WARN_BG, "#8A5A00"), "block": ("#FDECEA", ERR), "error": (LINE_SOFT, MUTED)}
        dot = {"ok": OK, "warn": WARN, "block": ERR, "error": "#9AA39C"}
        # O desmatamento e os alertas têm página própria; nas outras bases, menos linhas se faltar espaço (nenhuma base some da lista).
        detailed = ("prodes", "mapbiomas") if rs.get("credito") else ()
        text_w = PAGE_W - 2 * MARGIN - 18 - 150

        def height(chk: dict[str, Any], rows: int) -> float:
            found = 0 if chk["key"] in detailed else len(chk["items"])
            lines = min(2, len(simpleSplit(chk["summary"], "Inter-400", 9, text_w)))
            return 39 + 12 * lines + 13 * min(found, rows) + (13 if rows and found > rows else 0)

        rows = next((k for k in (3, 2, 1) if yy + sum(height(chk, k) for chk in rs["checks"]) <= PAGE_H - 90), 0)
        for chk in rs["checks"]:
            p.circle(MARGIN + 5, yy + 17, 4, dot[chk["status"]])
            p.text(MARGIN + 18, yy + 21, chk["name"], 10.5, 600)
            end = p.para(MARGIN + 18, yy + 35, chk["summary"], text_w, 9, 400, MUTED, leading=12, max_lines=2)
            tag = chk["tag"] or "—"
            tw = _width(tag, 8.5, 700) + 16
            bg, fg = pill[chk["status"]]
            p.rect(PAGE_W - MARGIN - tw, yy + 9, tw, 18, bg, radius=9)
            p.text(PAGE_W - MARGIN - tw / 2, yy + 21.5, tag, 8.5, 700, fg, align="center")
            items = [] if chk["key"] in detailed else chk["items"]
            for item in items[:rows]:
                label = item["title"] + (f" · {item['subtitle']}" if item["subtitle"] else "")
                p.text(MARGIN + 30, end + 1, _fit_text(label, 9, 400, text_w - 90), 9, 400, INK)
                p.text(MARGIN + 18 + text_w, end + 1, f"{_fmt(item['hectares'])} ha", 9, 600, INK, align="right")
                end += 13
            if rows and len(items) > rows:
                p.text(MARGIN + 30, end + 1, f"e mais {len(items) - rows}", 9, 400, FAINT)
                end += 13
            yy = end + 4
            p.line(MARGIN, yy, PAGE_W - MARGIN, yy, LINE_SOFT)
        when = rs["consulted_at"][:16].replace("T", " às ")
        try:
            when = datetime.fromisoformat(rs["consulted_at"]).astimezone(ZoneInfo("America/Sao_Paulo")).strftime("%d/%m/%Y às %H:%M")
        except ValueError:
            pass
        p.para(MARGIN, yy + 22, f"Consulta feita em {when}. PRODES: desmatamento a partir do ano PRODES 2009 (agosto de 2008), depois do marco de "
               "22/07/2008 do Código Florestal. Embargos do ICMBio pela base pública de 2022.", PAGE_W - 2 * MARGIN, 8.5, 400, FAINT, leading=12)
        _bottom(p, meta, n, total)
        c.showPage()

    if rs and rs.get("credito"):
        n += 1
        _credit_page(p, s, rs, meta, n, total, section_no, geometry, restricoes or {}, fetcher, dpi)
        section_no += 1
        c.showPage()

    if incra.get("status") == "encontrado":
        n += 1
        _incra_page(p, s, incra, meta, n, total, section_no)
        section_no += 1
        c.showPage()

    # ------------------------------------------------------------- método, ressalvas e assinatura
    n += 1
    _top(p, s, "Método e responsabilidade")
    _section(p, 112, section_no, "Fontes e método")
    sources = [("Perímetro", s["perimeter_source"], f"Consultado em {meta['issued']} · área calculada no elipsoide"),
               ("Uso do solo", (s["uso_source"].split(" · ")[0] or "Classificação por satélite"),
                (" · ".join(s["uso_source"].split(" · ")[1:]) or "Imagem de satélite")
                + (f" · {len(s['correcoes'])} {'correção' if len(s['correcoes']) == 1 else 'correções'} do técnico" if s.get("correcoes") else ""))]
    if s.get("revisao_source") and s.get("correcoes"):
        # Créditos obrigatórios das imagens (CC BY) usadas nas correções que o técnico confirmou.
        sources.append(("Revisão da imagem", "Motor SiSFarm e imagens de satélite", s["revisao_source"]))
    if r:
        sources.append(("Relevo", (r["source"].split(" · ")[0] or "Modelo de terreno"), "30 m · declividade pelo método de Horn · classes da Embrapa"))
    if s.get("benfeitorias"):
        bfs = s["benfeitorias"]
        sources.append(("Benfeitorias", "Google Open Buildings v3" + (" e 2.5D Temporal" if bfs.get("fonte_25d") else ""),
                        "Construções vistas por IA em imagens de 2016 a 2023 · confiança mínima de 70%" + (f" · {bfs['altura']}" if bfs.get("altura") else "")))
    if rs:
        sources.append(("Restrições", "IBAMA, ICMBio, FUNAI, INCRA, SFB e INPE", "Embargos, UCs, terras indígenas, assentamentos, florestas públicas e PRODES · bases públicas"))
        if any(chk["key"] == "mapbiomas" and chk["status"] != "error" for chk in rs["checks"]):
            sources.append(("Alertas", "MapBiomas Alerta", "Alertas de desmatamento validados · licença CC BY 4.0 · áreas medidas sobre o perímetro"))
    if incra:
        found = {"encontrado": "Parcelas certificadas que ficam dentro do perímetro · consulta indicativa",
                 "nenhum": "Nenhum imóvel com medição certificada foi encontrado neste perímetro",
                 "sem_resposta": "O sistema do INCRA não respondeu na emissão deste laudo"}[incra["status"]]
        sources.append(("Registro no INCRA", "SIGEF, do INCRA", found))
    sources.append(("Imagem de fundo", "Esri World Imagery", "Esri, Maxar, Earthstar Geographics · data da imagem varia por região"))
    ty = 150
    _eyebrow(p, MARGIN, ty, "Tema")
    _eyebrow(p, MARGIN + 120, ty, "Fonte")
    _eyebrow(p, MARGIN + 330, ty, "Detalhes")
    p.line(MARGIN, ty + 8, PAGE_W - MARGIN, ty + 8, INK)
    yy = ty + 8
    for theme, source, detail in sources:
        lines = simpleSplit(detail, "Inter-400", 9.5, PAGE_W - MARGIN - (MARGIN + 330))
        src_lines = simpleSplit(source, "Inter-600", 10, 200)
        height = max(len(lines), len(src_lines)) * 13 + 16
        p.text(MARGIN, yy + 21, theme, 10, 400, MUTED)
        for i, line in enumerate(src_lines):
            p.text(MARGIN + 120, yy + 21 + i * 13, line, 10, 600)
        for i, line in enumerate(lines):
            p.text(MARGIN + 330, yy + 21 + i * 13, line, 9.5, 400, MUTED)
        yy += height
        p.line(MARGIN, yy, PAGE_W - MARGIN, yy, LINE_SOFT)
    sy = yy + 56
    _section(p, sy, section_no + 1, "Ressalvas")
    bullets = ["Estimativa por sensoriamento remoto: não substitui vistoria de campo.",
               "Não substitui georreferenciamento certificado (SIGEF/INCRA) nem certidões ambientais.",
               "Os percentuais valem para o perímetro informado na data da consulta."]
    by = sy + 24
    for b in bullets:
        p.circle(MARGIN + 3, by - 3.5, 1.6, INK)
        by = p.para(MARGIN + 12, by, b, PAGE_W - 2 * MARGIN - 12, 10, 400, "#2A332E", leading=17)
    py = by + 38
    _section(p, py, section_no + 2, "Parecer do responsável técnico")
    text = s["observacoes"] or "Sem observações do responsável técnico."
    end = _callout(p, MARGIN, py + 22, text, PAGE_W - 2 * MARGIN, 12)
    sig = min(max(end + 70, py + 150), PAGE_H - 250)
    half = (PAGE_W - 2 * MARGIN - 40) / 2
    p.line(MARGIN, sig, MARGIN + half, sig, INK)
    p.text(MARGIN, sig + 18, s["tecnico"] or "Responsável técnico", 11, 700)
    p.text(MARGIN, sig + 31, s["registro"] or "Registro profissional", 9, 400, MUTED)
    p.line(MARGIN + half + 40, sig, PAGE_W - MARGIN, sig, INK)
    place = f"{s['city']} ({s['uf']}), " if s["city"] and s["uf"] else (f"{s['city']}, " if s["city"] else "")
    p.text(MARGIN + half + 40, sig + 18, place + meta["issued_long"], 11, 700)
    p.text(MARGIN + half + 40, sig + 31, "Local e data", 9, 400, MUTED)
    qy = PAGE_H - 64 - 100
    p.rect(MARGIN, qy, PAGE_W - 2 * MARGIN, 100, SOFT, radius=4)
    p.image(_qr(meta["verify_url"]), MARGIN + 18, qy + 16, 68, 68, quality=95)
    _eyebrow(p, MARGIN + 104, qy + 34, "Autenticidade")
    p.text(MARGIN + 104, qy + 52, f"Código de verificação {meta['code']}", 11, 600)
    p.para(MARGIN + 104, qy + 68, f"Aponte a câmera para o QR code ou acesse {meta['verify_url']} para conferir este laudo. Gerado no SiSFarm · Análise de área.",
           PAGE_W - 2 * MARGIN - 122, 8.5, 400, FAINT, leading=12)
    _bottom(p, meta, n, total)
    c.showPage()
    advance("Conferindo o PDF", 94)
    c.save()
    pdf = buffer.getvalue()
    del c, p, buffer
    release_memory()
    return pdf


def _fit_para(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1].rsplit(" ", 1)[0] + "…"


def restr_legend(restricoes: dict[str, Any]) -> list[tuple[str, str]]:
    """Legenda do mapa das restrições: Impede/Verificar e o PRODES por ano (ou numa cor só, se o técnico escolheu)."""
    overlays = [o for o in restricoes.get("overlays") or [] if isinstance(o, dict)]
    legend: list[tuple[str, str]] = []
    others = [o for o in overlays if not str(o.get("key", "")).startswith(("prodes", "mapbiomas"))]
    if any(_color(o.get("color")).upper() == "#B42318" for o in others):
        legend.append(("Impede", ERR))
    if any(_color(o.get("color")).upper() != "#B42318" for o in others):
        legend.append(("Verificar", WARN))
    years = sorted((o for o in overlays if str(o.get("key", "")).startswith("prodes:") and o.get("key") != "prodes:antigo"),
                   key=lambda o: str(o.get("key")))
    single = restricoes.get("prodes_color")
    if years and single:
        legend.append(("Desmatamento após 2008", _color(single)))
    elif years:
        shown = years[-7:] if len(years) > 8 else years
        if len(years) > 8:
            legend.append((f"PRODES {str(years[0]['key'])[7:]} a {str(years[-8]['key'])[7:]}", _color(years[0].get("color"))))
        legend += [(f"PRODES {str(o['key'])[7:]}", _color(o.get("color"))) for o in shown]
    if any(o.get("key") == "prodes:antigo" for o in overlays):
        legend.append(("Desmatamento até 2008", "#8C9690"))
    if any(str(o.get("key", "")).startswith("mapbiomas:") for o in overlays):
        legend.append(("Alerta MapBiomas", area_restrictions.ALERT_COLOR))
    return legend


def _table(p: _Page, y: float, cols: list[tuple[str, float, str]], rows: list[list[str]], total: list[str] | None = None,
           swatches: list[str] | None = None) -> float:
    """Tabela simples: (título, x da coluna, alinhamento). Devolve o y do fim."""
    for title, x, align in cols:
        p.text(x, y, title.upper(), 7, 700, FAINT, align=align, spacing=0.8)
    p.line(MARGIN, y + 7, PAGE_W - MARGIN, y + 7, INK)
    y += 7
    for i, row in enumerate(rows):
        if swatches:
            p.rect(MARGIN, y + 8, 9, 9, swatches[i], radius=2)
        for j, ((_, x, align), value) in enumerate(zip(cols, row)):
            p.text(x + (16 if swatches and j == 0 else 0), y + 16.5, value, 10, 600 if j in (0, len(cols) - 1) else 400, INK if j in (0, len(cols) - 1) else MUTED, align=align)
        y += 25
        p.line(MARGIN, y, PAGE_W - MARGIN, y, LINE_SOFT)
    if total:
        p.line(MARGIN, y, PAGE_W - MARGIN, y, INK)
        for (_, x, align), value in zip(cols, total):
            p.text(x, y + 16.5, value, 10, 700, align=align)
        y += 25
    return y


def _when(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).astimezone(ZoneInfo("America/Sao_Paulo")).strftime("%d/%m/%Y às %H:%M")
    except ValueError:
        return ""


def _day(iso: Any) -> str:
    parts = str(iso or "").split("-")
    return "/".join(reversed(parts)) if len(parts) == 3 else "—"


def _incra_page(p: _Page, s: dict[str, Any], incra: dict[str, Any], meta: dict[str, Any], n: int, total: int, section_no: int) -> None:
    """Registro do imóvel no INCRA (SIGEF): quem cobre a área, as glebas, os outros imóveis e os vizinhos de divisa."""
    owner, others, border = incra["dono"], incra["imoveis"], incra["divisa"]
    width = PAGE_W - 2 * MARGIN
    bottom = PAGE_H - 170  # sobra para os vizinhos e a nota
    _top(p, s, "Registro no INCRA")
    _section(p, 112, section_no, "Registro do imóvel no INCRA")
    p.para(MARGIN, 140, "Imóveis com medição certificada no SIGEF, o sistema de gestão fundiária do INCRA, que ficam dentro do perímetro analisado.",
           600, 11.5, 400, MUTED, leading=17)
    y = 200

    def table(y: float, title: str, cols: list[tuple[str, float, str]], widths: list[float], rows: list[list[str]], what: str) -> float:
        _eyebrow(p, MARGIN, y, title)
        fit = max(1, int((bottom - y - 45) // 25))
        shown = rows if len(rows) <= fit else rows[:fit]
        cells = [[_fit_text(v or "—", 10, 600, w) for v, w in zip(row, widths)] for row in shown]
        y = _table(p, y + 24, cols, cells)
        if len(rows) > len(shown):
            y += 17
            p.text(MARGIN, y, f"e mais {len(rows) - len(shown)} {what}", 9, 400, FAINT)
        return y + 36

    if owner:
        parcels = owner["parcelas"]
        p.text(MARGIN, y + 8, _fit_text(owner["nome"] or "Imóvel sem nome", 18, 700, width - 180), 18, 700, spacing=-0.2)
        if owner["situacao"]:
            tag = owner["situacao"]
            tw = _width(tag, 8.5, 700) + 18
            p.rect(PAGE_W - MARGIN - tw, y - 6, tw, 19, OK_BG, radius=9.5)
            p.text(PAGE_W - MARGIN - tw / 2, y + 7, tag, 8.5, 700, OK, align="center")
        cells = [("Código do imóvel no INCRA", owner["codigo"], 1), ("Matrícula", " · ".join(owner["matriculas"]), 1), ("Código do cartório (CNS)", " · ".join(owner["cns"]), 2),
                 ("Área certificada", f"{_fmt(owner['cert'])} ha", 1), ("Dentro do perímetro", f"{_fmt(owner['ha'])} ha ({_fmt(owner['pct'], 1)}%)", 1)]
        if len(parcels) == 1:
            cells += [("Certificada em", _day(parcels[0].get("data_aprovacao")), 1), ("Registrada em", _day(parcels[0].get("data_registro")), 1)]
        else:
            cells.append(("Partes certificadas", str(len(parcels)), 2))
        col = (width - 3 * 18) / 4
        y, x, used = y + 30, MARGIN, 0
        for label, value, span in cells:
            w = col * span + 18 * (span - 1)
            _eyebrow(p, x, y + 16, label)
            p.text(x, y + 32, _fit_text(value or "—", 11, 600, w), 11, 600)
            p.line(x, y + 43, x + w, y + 43, LINE_SOFT)
            x, used = x + w + 18, used + span
            if used == 4:
                y, x, used = y + 46, MARGIN, 0
        y += 14
        if owner["cert"] and owner["ha"] / owner["cert"] < 0.7:
            p.text(MARGIN, y + 4, "O imóvel registrado é maior que a área analisada.", 9.5, 400, MUTED)
            y += 18
        y += 22
        if len(parcels) > 1:
            y = table(y, "Partes deste imóvel", [("Parte", MARGIN, "left"), ("Matrícula", 220, "left"), ("Certificada em", 420, "left"), ("Registrada em", 530, "left"), ("Dentro da área", PAGE_W - MARGIN, "right")],
                      [220 - MARGIN - 12, 188, 100, 90, 110],
                      [[q["parte"] or f"Parte {i}", str(q.get("registro_matricula") or ""), _day(q.get("data_aprovacao")), _day(q.get("data_registro")), f"{_fmt(float(q['sobreposicao_ha']))} ha"]
                       for i, q in enumerate(parcels, 1)], "partes")
    else:
        many = len(others) > 1
        title = f"{len(others)} imóveis dentro desta área" if many else "1 imóvel dentro desta área"
        detail = ("Cada um tem o seu código e a sua matrícula. Nenhum deles cobre a maior parte do perímetro." if many
                  else "Ele cobre só uma parte do perímetro analisado.")
        y = _check(p, MARGIN, y - 12, "warn", title, detail, width) + 24
    if others:
        y = table(y, "Outros imóveis dentro da área" if owner else "Imóveis certificados",
                  [("Imóvel", MARGIN, "left"), ("Código no INCRA", 268, "left"), ("Matrícula", 392, "left"), ("Situação", 500, "left"), ("% da área", 650, "right"), ("Hectares", PAGE_W - MARGIN, "right")],
                  [268 - MARGIN - 12, 112, 98, 92, 50, 80],
                  [[g["nome"] or "Imóvel sem nome", g["codigo"], ", ".join(g["matriculas"]), "Em parte" if len(g["situacao"]) > 12 else g["situacao"], f"{_fmt(g['pct'], 1)}%", _fmt(g["ha"])]
                   for g in others], "imóveis")
    if border:
        names = "; ".join(f"{g['nome'] or 'Imóvel sem nome'} ({_fmt(g['ha'])} ha)" for g in border[:5]) + (f"; e mais {len(border) - 5}" if len(border) > 5 else "")
        _eyebrow(p, MARGIN, y, "Vizinhos que encostam na divisa")
        y = p.para(MARGIN, y + 19, f"{names}. Uma sobra pequena assim costuma ser diferença de medição na cerca.", width, 9.5, 400, MUTED, leading=14, max_lines=3) + 20
    when = _when(incra["consulted_at"])
    note = (f"Consulta feita em {when}. " if when else "") + (f"Os imóveis certificados cobrem {_fmt(incra['covered_pct'], 1)}% do perímetro. "
            "Consulta indicativa: confirme no CCIR e na matrícula do imóvel.")
    if incra["incompleto"]:
        note += " Há imóveis demais nesta área e a lista do INCRA não veio completa."
    p.para(MARGIN, y, note, width, 8.5, 400, FAINT, leading=12)
    _bottom(p, meta, n, total)


def _credit_page(p: _Page, s: dict[str, Any], rs: dict[str, Any], meta: dict[str, Any], n: int, total: int, section_no: int,
                 geometry: Any, restricoes: dict[str, Any], fetcher: TileFetcher | None, dpi: float) -> None:
    """Desmatamento separado pela data de corte do crédito rural, com os alertas do MapBiomas para conferência."""
    cr = rs["credito"]
    cut = area_restrictions.CREDIT_YEAR
    _top(p, s, "Desmatamento")
    _section(p, 112, section_no, "Desmatamento e crédito rural")
    intro = "Desmatamento do PRODES (INPE) separado por 31/07/2019, a data de corte do crédito rural"
    p.para(MARGIN, 140, intro + (", com os alertas do MapBiomas para conferência." if cr["asked_alerts"] else "."), 620, 11.5, 400, MUTED, leading=17)
    mw, mh, my = PAGE_W - 2 * MARGIN, 250.0, 180.0
    overlays = [o for o in restricoes.get("overlays") or [] if isinstance(o, dict) and str(o.get("key", "")).startswith(("prodes:", "mapbiomas:"))
                and o.get("key") != "prodes:antigo"]
    mpp, _ = draw_map(p, geometry, MARGIN, my, mw, mh, overlays=overlays, overlay_bounds=restricoes.get("overlay_bounds"),
                      fetcher=fetcher, line=1.5, overlay_alpha=0.8, res=dpi)
    _map_chrome(p, MARGIN, my, mw, mh, mpp, 70)
    y = my + mh + 16
    years = cr["years"]
    new, mid = [i for i in years if i["year"] >= cut], [i for i in years if i["year"] < cut]
    legend = []
    single = restricoes.get("prodes_color")
    if single and years:
        legend.append(("Desmatamento após 2008", _color(single)))
    else:
        if mid:
            legend.append(("PRODES de 2009 a jul/2019", mid[len(mid) // 2]["color"]))
        if new:
            legend.append(("PRODES após 31/07/2019", new[len(new) // 2]["color"]))
    if cr["alerts"]:
        legend.append(("Alerta MapBiomas", area_restrictions.ALERT_COLOR))
    x = MARGIN
    for name, color in legend:
        p.rect(x, y - 8, 9, 9, color, radius=2)
        x += 14 + p.text(x + 14, y, name, 9, 400, MUTED) + 18
    area = s["area_ha"] or 0
    kpis = []
    if cr["prodes"]:
        kpis = [("Após 31/07/2019", _fmt(cr["credit_ha"]), "ha", f"{_fmt(cr['credit_ha'] / area * 100, 1)}% do imóvel" if area else ""),
                ("2009 a jul/2019", _fmt(cr["mid_ha"]), "ha", "após o marco de 2008"), ("Até 2008", _fmt(cr["before_ha"]), "ha", "referência")]
    if cr["asked_alerts"]:
        kpis.append(("Alertas no imóvel", str(len(cr["alerts"])), "", f"{_fmt(cr['alerts_ha'])} ha · MapBiomas" if cr["alerts"] else "MapBiomas"))
    y = _kpi_row(p, y + 18, kpis) + 16
    if cr["prodes"] and cr["note"]:
        warn = cr["credit_ha"] > 0
        lines = simpleSplit(cr["note"], "Inter-500", 10, mw - 64)
        height = max(38, len(lines) * 14 + 20)
        p.rect(MARGIN, y, mw, height, WARN_BG if warn else OK_BG, radius=4)
        p.circle(MARGIN + 24, y + height / 2, 10, WARN if warn else OK)
        p.text(MARGIN + 24, y + height / 2 + 4, "!" if warn else "✓", 11, 700, "#FFFFFF", align="center")
        p.para(MARGIN + 46, y + (height - len(lines) * 14) / 2 + 10.5, cr["note"], mw - 64, 10, 500, "#6B4A00" if warn else "#1F5130", leading=14)
        y += height
    right = PAGE_W - MARGIN
    bottom = PAGE_H - 130
    if new:
        y += 26
        _eyebrow(p, MARGIN, y, "Desmatamento após 31/07/2019, por ano")
        y = _table(p, y + 20, [("Ano", MARGIN, "left"), ("Período", MARGIN + 250, "left"), ("Área no imóvel", right, "right")],
                   [[f"PRODES {i['year']}", f"ago/{i['year'] - 1} a jul/{i['year']}", f"{_fmt(i['hectares'])} ha"] for i in new],
                   ["Total", "", f"{_fmt(cr['credit_ha'])} ha"], [_color(single) if single else i["color"] for i in new])
    if cr["alerts"]:
        y += 26
        _eyebrow(p, MARGIN, y, "Alertas do MapBiomas")
        room = max(1, int((bottom - y - 27) // 25))
        shown = cr["alerts"][:room]
        y = _table(p, y + 20, [("Alerta", MARGIN, "left"), ("Detectado em", MARGIN + 130, "left"), ("Autorização na base", MARGIN + 270, "left"),
                               ("Área total", right - 120, "right"), ("No imóvel", right, "right")],
                   [[a["code"], a["detected"] or "—", a["authorized"] or "—", a["total"] or "—", f"{_fmt(a['hectares'])} ha"] for a in shown])
        notes = []
        if len(cr["alerts"]) > len(shown):
            notes.append(f"E mais {len(cr['alerts']) - len(shown)}, ver na análise.")
        notes.append("Laudo de cada alerta em plataforma.alerta.mapbiomas.org/alerta/ seguido do número.")
        if cr["outside"]:
            notes.append(f"Na divisa, fora deste imóvel: {', '.join(cr['outside'])}.")
        if cr["alerts_note"]:
            notes.append(cr["alerts_note"])
        y = p.para(MARGIN, y + 16, " ".join(notes), mw, 8.5, 400, FAINT, leading=12) - 12
    when = ""
    try:
        when = datetime.fromisoformat(cr["alerts_at"]).astimezone(ZoneInfo("America/Sao_Paulo")).strftime(" Alertas consultados em %d/%m/%Y.")
    except ValueError:
        pass
    p.para(MARGIN, y + 22, "Consulta indicativa: não substitui certidão dos órgãos nem a análise do banco. As bases mostram perda de vegetação, sem avaliar se ela foi "
           "autorizada." + (f"{when} Fonte dos alertas: MapBiomas Alerta, licença CC BY 4.0 (creativecommons.org/licenses/by/4.0)." if cr["alerts"] else ""),
           mw, 8.5, 400, FAINT, leading=12)
    _bottom(p, meta, n, total)


def _open_sub(share: float, names: list[str]) -> str:
    text = f"{_fmt(share, 1)}% · {' e '.join(names)}" if names else f"{_fmt(share, 1)}% da área"
    if len(names) > 1 and _width(text, 9, 400) > 150:
        text = f"{_fmt(share, 1)}% · {names[0]}"
    return text


def _tech(s: dict[str, Any]) -> str:
    return " · ".join(part for part in (s["tecnico"], s["registro"]) if part)


def file_slug(name: str) -> str:
    text = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    return "-".join("".join(ch if ch.isalnum() else " " for ch in text).split())[:60] or "imovel"
