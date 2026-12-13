"""Cruzamento geoespacial com parcelas certificadas do SIGEF / GeoPortal INCRA (WFS público).

A partir de qualquer perímetro (CAR, KML, GeoJSON ou desenho), consulta a camada oficial
`geonode:sigef_geo` em `https://geoportal.incra.gov.br/geoserver/wfs`, calcula a interseção
real sobre a grade do imóvel e devolve código do imóvel no INCRA (SNCR/CCIR), matrícula,
cartório (CNS), situação da certificação e percentual de sobreposição.

Consulta gratuita, sem chave e com degradação graciosa: indisponibilidade do INCRA nunca
interrompe a análise principal do SiSGeo.
"""

from __future__ import annotations

import logging
import math
import re
from datetime import datetime, timezone
from typing import Any

import httpx
from PIL import Image, ImageChops, ImageDraw

from app.services import area_analysis, cafir_lookup, cns_lookup
from app.services.property_names import format_name

logger = logging.getLogger(__name__)

SIGEF_WFS_URL = "https://geoportal.incra.gov.br/geoserver/wfs"
SIGEF_LAYER = "geonode:sigef_geo"
SIGEF_DETAIL_URL = "https://sigef.incra.gov.br/geo/parcela/detalhe/{code}/"
SIGEF_SOURCE = "SIGEF / GeoPortal INCRA (WFS público · consulta indicativa)"

MIN_OVERLAP_HA = 0.10
MIN_OVERLAP_PCT = 1.0
MAX_FEATURES = 2000  # 30 mil ha (o limite da análise) numa região de sítios pequenos dá cerca de 500 parcelas


def format_incra_code(raw: Any) -> str:
    """Formata código SNCR/INCRA (13 dígitos) como `000.000.000.000-0`."""
    digits = re.sub(r"\D+", "", str(raw or ""))
    if len(digits) == 13:
        return f"{digits[0:3]}.{digits[3:6]}.{digits[6:9]}.{digits[9:12]}-{digits[12]}"
    return digits or str(raw or "").strip()


def _clean_matricula(raw: Any) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    cleaned = re.sub(r"^(?:matr[ií]cula|mat\.?)\s*[:\-]?\s*", "", text, flags=re.IGNORECASE).strip()
    return cleaned or text


def _clean_date(raw: Any) -> str:
    text = str(raw or "").strip()
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    return ""


def _iter_polygons(geom: dict[str, Any] | None) -> list[list[list[list[float]]]]:
    if not isinstance(geom, dict):
        return []
    gtype = geom.get("type")
    coords = geom.get("coordinates") or []
    if gtype == "Polygon":
        return [coords]
    if gtype == "MultiPolygon":
        return list(coords)
    return []


class _OverlapGrid:
    """Grade leve (~3 m a ~15 m) para medir a interseção real entre o perímetro e parcelas SIGEF."""

    def __init__(self, geometry: dict[str, Any]) -> None:
        west, south, east, north = area_analysis.geometry_bounds(geometry)
        pad_x = (east - west) * 0.04 + 0.001
        pad_y = (north - south) * 0.04 + 0.001
        self.west = west - pad_x
        self.north = north + pad_y
        span = max(east - west + 2 * pad_x, north - south + 2 * pad_y)
        self.step = max(0.00003, span / 900.0)
        self.width = max(1, math.ceil((east - west + 2 * pad_x) / self.step))
        self.height = max(1, math.ceil((north - south + 2 * pad_y) / self.step))
        self.weights = [math.cos(math.radians(self.north - (y + 0.5) * self.step)) for y in range(self.height)]
        self.inside = self._rasterize(geometry)
        self.total_w = self._weight(self.inside)
        self.area_ha = area_analysis.geometry_area_ha(geometry)

    def _px(self, p: list[float]) -> tuple[float, float]:
        return (p[0] - self.west) / self.step, (self.north - p[1]) / self.step

    def _rasterize(self, geom: dict[str, Any]) -> Image.Image:
        img = Image.new("1", (self.width, self.height), 0)
        draw = ImageDraw.Draw(img)
        for poly in _iter_polygons(geom):
            if not poly:
                continue
            outer, *holes = poly
            if len(outer) >= 3:
                draw.polygon([self._px(p) for p in outer], fill=1)
            for hole in holes:
                if len(hole) >= 3:
                    draw.polygon([self._px(p) for p in hole], fill=0)
        return img

    def _weight(self, mask: Image.Image) -> float:
        data = mask.convert("L").tobytes()
        w = self.width
        total = 0.0
        for y, row_w in enumerate(self.weights):
            row = data[y * w:(y + 1) * w]
            cnt = row.count(255)
            if cnt:
                total += cnt * row_w
        return total

    def overlap(self, feature_geom: dict[str, Any] | None) -> tuple[float, Image.Image | None]:
        if not feature_geom or self.total_w <= 0:
            return 0.0, None
        pmask = self._rasterize(feature_geom)
        inter = ImageChops.logical_and(self.inside, pmask)
        if not inter.getbbox():
            return 0.0, None
        inter_w = self._weight(inter)
        if inter_w <= 0:
            return 0.0, None
        return self.area_ha * inter_w / self.total_w, inter


def _classify_relation(sobreposicao_pct: float, cobertura_parcela_pct: float) -> str:
    if sobreposicao_pct >= 70.0 and cobertura_parcela_pct >= 70.0:
        return "correspondente"
    if cobertura_parcela_pct >= 70.0:
        return "parte_do_imovel"
    if sobreposicao_pct >= 70.0:
        return "imovel_maior"
    return "sobreposicao_parcial"


def lookup_sigef(
    geometry: Any,
    *,
    client: httpx.Client | None = None,
    timeout_s: float = 12.0,
) -> dict[str, Any]:
    """Consulta parcelas certificadas do SIGEF/INCRA que realmente se sobrepõem ao perímetro informado."""
    consulted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    norm = area_analysis.normalize_geometry(geometry)
    west, south, east, north = area_analysis.geometry_bounds(norm)

    own = client is None
    http = client or httpx.Client(
        timeout=httpx.Timeout(timeout_s, connect=5.0),
        headers={"User-Agent": "SiSFarm-analise-area"},
        follow_redirects=True,
    )
    try:
        resp = http.get(
            SIGEF_WFS_URL,
            params={
                "service": "WFS",
                "version": "2.0.0",
                "request": "GetFeature",
                "typeNames": SIGEF_LAYER,
                "outputFormat": "application/json",
                "bbox": f"{west},{south},{east},{north},EPSG:4674",
                "count": str(MAX_FEATURES),
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        features = payload.get("features") or []
        try:
            incomplete = int(payload.get("numberMatched")) > len(features)
        except (TypeError, ValueError):  # o servidor pode responder "unknown"
            incomplete = len(features) >= MAX_FEATURES
    except Exception as exc:
        logger.warning("SIGEF/INCRA WFS indisponível: %s", exc)
        return {
            "available": False,
            "status": "indisponivel",
            "parcelas": [],
            "ccir_codigos": [],
            "matriculas": [],
            "area_certificada_coberta_ha": 0.0,
            "area_certificada_coberta_pct": 0.0,
            "summary": "O GeoPortal do INCRA (SIGEF) não respondeu agora. Tente novamente mais tarde.",
            "source": SIGEF_SOURCE,
            "consulted_at": consulted_at,
        }
    finally:
        if own:
            http.close()

    grid = _OverlapGrid(norm)
    union_mask = Image.new("1", (grid.width, grid.height), 0)
    parcelas: list[dict[str, Any]] = []

    for feat in features:
        props = feat.get("properties") or {}
        overlap_ha, inter_mask = grid.overlap(feat.get("geometry"))
        overlap_pct = (overlap_ha / grid.area_ha * 100.0) if grid.area_ha > 0 else 0.0
        if overlap_ha < MIN_OVERLAP_HA and overlap_pct < MIN_OVERLAP_PCT:
            continue
        if inter_mask is not None:
            union_mask = ImageChops.logical_or(union_mask, inter_mask)

        try:
            area_cert_ha = float(props.get("area_hectares") or 0.0)
        except (TypeError, ValueError):
            area_cert_ha = 0.0
        cobertura_parcela_pct = min(100.0, (overlap_ha / area_cert_ha * 100.0)) if area_cert_ha > 0 else 0.0

        code = str(props.get("parcela_codigo") or "").strip()
        incra_raw = re.sub(r"\D+", "", str(props.get("codigo_imovel") or ""))
        matricula = _clean_matricula(props.get("registro_matricula"))
        cns = str(props.get("registro_cns") or "").strip()

        parcelas.append({
            "parcela_codigo": code,
            "sigef_url": SIGEF_DETAIL_URL.format(code=code) if code else "",
            "codigo_imovel": incra_raw,
            "codigo_imovel_formatado": format_incra_code(incra_raw) if incra_raw else "",
            "registro_matricula": matricula,
            "registro_cns": cns,
            "status": str(props.get("status") or props.get("situacao_informada") or "").strip(),
            "natureza": str(props.get("natureza") or "").strip(),
            "nome_area": str(props.get("nome_area") or "").strip(),
            "data_aprovacao": _clean_date(props.get("data_aprovacao")),
            "data_registro": _clean_date(props.get("data_registro")),
            "area_certificada_ha": round(area_cert_ha, 2),
            "sobreposicao_ha": round(overlap_ha, 2),
            "sobreposicao_pct": round(min(100.0, overlap_pct), 1),
            "cobertura_parcela_pct": round(cobertura_parcela_pct, 1),
            "relacao": _classify_relation(overlap_pct, cobertura_parcela_pct),
        })

    parcelas.sort(key=lambda item: (-item["sobreposicao_ha"], -item["sobreposicao_pct"]))

    covered_w = grid._weight(union_mask) if parcelas else 0.0
    covered_ha = round(grid.area_ha * covered_w / grid.total_w, 2) if (parcelas and grid.total_w > 0) else 0.0
    covered_pct = round(min(100.0, (covered_ha / grid.area_ha * 100.0)), 1) if grid.area_ha > 0 else 0.0

    # Códigos INCRA/CCIR e matrículas com sobreposição relevante (>= 5% ou a principal parcela)
    relevant = [p for p in parcelas if p["sobreposicao_pct"] >= 5.0] or parcelas[:1]
    ccir_codigos = list(dict.fromkeys(p["codigo_imovel_formatado"] for p in relevant if p["codigo_imovel_formatado"]))
    matriculas = list(dict.fromkeys(p["registro_matricula"] for p in relevant if p["registro_matricula"]))

    if not parcelas:
        summary = "Nenhuma parcela georreferenciada e certificada no SIGEF/INCRA foi encontrada neste perímetro."
        status = "nao_certificado"
    else:
        n = len(parcelas)
        summary = (
            f"{n} {'parcela certificada' if n == 1 else 'parcelas certificadas'} no SIGEF/INCRA "
            f"cobrindo {area_analysis._fmt(covered_ha)} ha ({area_analysis._fmt(covered_pct)}%) do perímetro."
        )
        status = "encontrado"

    return cafir_lookup.enrich_sigef_result({
        "available": True,
        "status": status,
        "parcelas": parcelas,
        "incompleto": incomplete,  # há mais parcelas na região do que o limite da consulta
        "ccir_codigos": ccir_codigos,
        "matriculas": matriculas,
        "area_certificada_coberta_ha": covered_ha,
        "area_certificada_coberta_pct": covered_pct,
        "summary": summary,
        "source": SIGEF_SOURCE,
        "consulted_at": consulted_at,
    })


# --------------------------------------------------------------------------- parcelas -> imóveis

OWNER_PCT = 70.0  # a partir daqui o imóvel é tratado como o dono da área analisada
_PART = re.compile(r"^(.*\S)\s*[-–—_]\s*((?:parte|parcela|gleba|[áa]rea|lote|quinh[ãa]o)\b.*|\d{1,4})$", re.IGNORECASE)
_ONLY_PART = re.compile(r"^(?:parte|parcela|gleba|[áa]rea|lote|quinh[ãa]o|matr[íi]cula|\d)", re.IGNORECASE)
_STATUS = {"REGISTRADA": "Registrada", "CERTIFICADA": "Certificada"}


def split_area_name(raw: Any) -> tuple[str, str]:
    """"FAZENDA X - Gleba-02" vira ("Fazenda X", "Gleba 02"); "Sítio Y - Sítio Y" vira ("Sítio Y", "")."""
    name, part = str(raw or "").strip(), ""
    if m := _PART.match(name):
        name, part = m[1], re.sub(r"[_-]", " ", m[2])
        if part.isdigit():
            word = re.match(r"^(.*\S)\s*[-–—_]\s*(parte|parcela|gleba|lote)$", name, re.IGNORECASE)
            name, part = (word[1], f"{word[2]} {part}") if word else (name, f"Parte {part}")
    if (twice := re.match(r"^(.+?)\s+[-–—]\s+(.+)$", name)) and twice[1].lower() == twice[2].lower():
        name = twice[1]
    return format_name(re.sub(r"[\s\-–—_]+$", "", name)), format_name(part)


def _unique(values: Any) -> list[str]:
    return list(dict.fromkeys(v for v in (str(x or "").strip() for x in values) if v))


def _fits(values: list[str], limit: int) -> str:
    """Junta sem cortar um número ao meio quando não cabe tudo no campo do cadastro."""
    for n in range(len(values), 0, -1):
        text = ", ".join(values[:n]) + (f" e mais {len(values) - n}" if n < len(values) else "")
        if len(text) <= limit:
            return text
    return ""


def registry_fields(owner: dict[str, Any] | None) -> dict[str, str]:
    """CCIR, matrícula e cartório para preencher o cadastro.

    Um imóvel do INCRA pode ter glebas fora da área, que só encostam na divisa: a matrícula delas não entra. Vale a
    parcela que está pelo menos pela metade dentro da área, ou que ocupa um quarto dela."""
    if not owner:
        return {"ccir": "", "matricula": "", "cartorio": ""}
    inside = [p for p in owner["parcelas"] if float(p.get("cobertura_parcela_pct") or 0) >= 50 or float(p.get("sobreposicao_pct") or 0) >= 25]
    split = lambda key: _unique(code for p in inside for code in str(p.get(key) or "").split(";"))  # noqa: E731
    cns = split("registro_cns")
    out = {
        "ccir": owner["codigo"][:80],
        "matricula": _fits(split("registro_matricula"), 120),
        "cartorio": cns_lookup.format_registry_list(cns, limit=180) if cns else "",
    }
    if owner.get("cib"):
        out["itr"] = str(owner["cib"])[:40]
    return out


def group_parcels(parcels: list[dict[str, Any]]) -> dict[str, Any]:
    """O SIGEF devolve parcelas; um imóvel pode ter várias, todas com o mesmo código do INCRA.

    - `dono`: o imóvel que cobre pelo menos 70% da área analisada.
    - `imoveis`: os outros que estão dentro dela.
    - `divisa`: vizinhos que pegam pouco da área e têm quase todo o imóvel do lado de fora.
    - `nome`: nome do dono para sugerir no cadastro; vazio quando não dá para saber.
    - `cadastro`: CCIR, matrícula e cartório do dono, também para sugerir."""
    groups: dict[str, dict[str, Any]] = {}
    for i, parcel in enumerate(parcels or []):
        key = parcel.get("codigo_imovel") or parcel.get("parcela_codigo") or f"sem-{i}"
        name, part = split_area_name(parcel.get("nome_area"))
        g = groups.setdefault(key, {"k": key, "codigo": parcel.get("codigo_imovel_formatado") or parcel.get("codigo_imovel") or "",
                                    "nome": name, "parcelas": [], "ha": 0.0, "pct": 0.0, "cert": 0.0})
        g["nome"] = g["nome"] or name
        g["parcelas"].append({**parcel, "parte": part})
        g["ha"] += float(parcel.get("sobreposicao_ha") or 0)
        g["pct"] += float(parcel.get("sobreposicao_pct") or 0)
        g["cert"] += float(parcel.get("area_certificada_ha") or 0)
    ordered = sorted(groups.values(), key=lambda g: -g["ha"])
    for g in ordered:
        g["ha"], g["pct"], g["cert"] = round(g["ha"], 2), round(min(100.0, g["pct"]), 1), round(g["cert"], 2)
        status = _unique(str(p.get("status") or "").upper() for p in g["parcelas"])
        g["situacao"] = "Certificada e registrada em parte" if len(status) > 1 else _STATUS.get(status[0], status[0].capitalize()) if status else ""
        g["matriculas"] = _unique(code for p in g["parcelas"] for code in str(p.get("registro_matricula") or "").split(";"))
        g["cns"] = _unique(code for p in g["parcelas"] for code in str(p.get("registro_cns") or "").split(";"))
        cartorios = [info for code in g["cns"] if (info := cns_lookup.lookup_cns(code))]
        if cartorios:
            g["cartorios"] = cartorios
        cafir = next((p["cafir"] for p in g["parcelas"] if isinstance(p.get("cafir"), dict)), None)
        if cafir:
            g["cafir"] = cafir
            g["cib"] = cafir.get("cib_formatado") or ""
    border = [g for g in ordered if g["pct"] < 5 and g["cert"] > 0 and g["ha"] / g["cert"] < 0.25]
    inside = [g for g in ordered if g not in border]
    owner = inside[0] if inside and inside[0]["pct"] >= OWNER_PCT else None
    name = owner["nome"] if owner and not _ONLY_PART.match(owner["nome"]) else ""
    return {"dono": owner, "imoveis": inside[1:] if owner else inside, "divisa": border, "nome": name, "cadastro": registry_fields(owner)}


def with_groups(data: dict[str, Any]) -> dict[str, Any]:
    """Junta os grupos na hora de responder: o que fica guardado é só o dado recebido do INCRA."""
    groups = group_parcels(data.get("parcelas") or [])
    if data.get("cafir_indisponivel"):
        groups["receita_fora"] = True
    return {**data, "grupos": groups}
