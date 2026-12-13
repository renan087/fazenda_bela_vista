"""Restrições ambientais da Análise de área: cruza o perímetro com bases públicas oficiais.

Bases (todas públicas e gratuitas, sem chave):
- Mapa do IBAMA (ArcGIS): embargos do IBAMA e do ICMBio, unidades de conservação federais e
  estaduais, terras indígenas (FUNAI), assentamentos do INCRA, florestas públicas e biomas (IBGE);
- INPE TerraBrasilis: desmatamento anual do PRODES em cada bioma;
- MapBiomas Alerta (opcional, precisa de conta): alertas com laudo, para conferir com o PRODES.

A área sobreposta é medida numa grade de ~30 m sobre o perímetro, como no uso do solo.
Consulta indicativa: não substitui certidão dos órgãos.
"""

from __future__ import annotations

import json
import math
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

import httpx
from PIL import Image, ImageChops, ImageDraw, ImageFilter

from app.services import area_analysis, mapbiomas_alerts, sigef_lookup

PAMGIA = "https://pamgia.ibama.gov.br/server/rest/services/01_Publicacoes_Bases/{service}/FeatureServer/{layer}/query"
PRODES_WFS = "https://terrabrasilis.dpi.inpe.br/geoserver/{ws}/ows"
PRODES_WORKSPACES = ("prodes-legal-amz", "prodes-cerrado-nb", "prodes-caatinga-nb", "prodes-mata-atlantica-nb", "prodes-pampa-nb", "prodes-pantanal-nb")
NEARBY_KM = 10.0
MIN_HA = 0.01
CODE_YEAR = 2009  # PRODES 2009 = desmatamento de ago/2008 a jul/2009, já depois do marco de 22/07/2008 do Código Florestal
CREDIT_YEAR = 2020  # PRODES 2020 = ago/2019 a jul/2020: primeiro ano depois de 31/07/2019, a data de corte do crédito rural
CREDIT_CUT = "31/07/2019"
# Área de desmatamento, por bioma, acima da qual o imóvel entra na lista do MMA usada pelos bancos (MCR 2-9).
CREDIT_LIMITS = {"Amazônia": 6.25, "Cerrado": 5.0, "Pantanal": 5.0, "Caatinga": 2.0, "Mata Atlântica": 2.0, "Pampa": 2.0}
ALERT_MIN_HA = 0.1  # menos que isso dentro do imóvel é só diferença de traçado na divisa
ALERT_PAD = 0.002  # ~200 m em volta do retângulo do imóvel
ALERT_EDGE_M = 50.0  # alerta de fora só é "na divisa" até esta distância da cerca
SOURCE = "Consulta indicativa em bases públicas (IBAMA, ICMBio, FUNAI, INCRA, SFB, IBGE e INPE/PRODES) · não é certidão"

RED, AMBER = "#B42318", "#D18A00"

CHECKS: list[dict[str, Any]] = [
    {"key": "embargo_ibama", "name": "Embargo do IBAMA", "detail": "Áreas embargadas por dano ambiental", "service": "adm_embargos_ibama_a", "layer": 0,
     "fields": "num_tad,serie_tad,dat_embargo,tipo_area,municipio,uf,qtd_area_embargada", "hit": "block"},
    {"key": "embargo_icmbio", "name": "Embargo do ICMBio", "detail": "Embargos em unidades de conservação (base de 2022)", "service": "adm_embargo_icmbio_a",
     "layer": 0, "fields": "numero_ai,serie,data_auto,tipo_infra,nome_uc,municipio,uf", "hit": "block"},
    {"key": "terra_indigena", "name": "Terra indígena", "detail": "Limites oficiais da FUNAI", "service": "lim_terra_indigena_a", "layer": 12,
     "fields": "terrai_nom,etnia_nome,fase_ti,uf_sigla", "hit": "block", "nearby": True},
    {"key": "uc_federal", "name": "Unidade de conservação federal", "detail": "ICMBio · cadastro nacional (CNUC)", "service": "lim_unidade_conservacao_a",
     "layer": 13, "fields": "nome,sigla,siglagrupo,administra,anocriacao", "hit": "uc", "nearby": True},
    {"key": "uc_estadual", "name": "Unidade de conservação estadual", "detail": "Órgãos estaduais · cadastro nacional (CNUC)", "service": "lim_unidade_conservacao_est_a",
     "layer": 14, "fields": "*", "hit": "uc", "nearby": True},
    {"key": "assentamento", "name": "Assentamento do INCRA", "detail": "Projetos de assentamento da reforma agrária", "service": "assentamentos_incra", "layer": 1,
     "fields": "nome_proje,municipio,uf,data_de_cr,fase", "hit": "warn"},
    {"key": "floresta_publica", "name": "Floresta pública não destinada", "detail": "Terras públicas sem destinação · Serviço Florestal Brasileiro", "service": "lim_floresta_publica_a", "layer": 8,
     "fields": "nome,orgao,classe,protecao,categoria,governo", "hit": "warn"},
]
PRODES = {"key": "prodes", "name": "Desmatamento (PRODES)", "detail": "INPE · desmatamento anual por satélite", "hit": "warn"}
ALERTS = {"key": "mapbiomas", "name": "Alertas do MapBiomas", "detail": "Alertas de desmatamento com laudo", "hit": "warn"}


class RestrictionsError(ValueError):
    pass


def _client() -> httpx.Client:
    return httpx.Client(timeout=httpx.Timeout(25.0, connect=6.0), headers={"User-Agent": "SiSFarm-analise-area"}, follow_redirects=True)


def _rings(geometry: dict[str, Any]) -> list[list[list[float]]]:
    return [ring for polygon in geometry["coordinates"] for ring in polygon]


def _expand(bounds: tuple[float, float, float, float], km: float) -> tuple[float, float, float, float]:
    west, south, east, north = bounds
    lat = math.radians((south + north) / 2)
    dlat = km / 111.32
    dlon = km / (111.32 * max(math.cos(lat), 0.2))
    return west - dlon, south - dlat, east + dlon, north + dlat


def _arcgis(client: httpx.Client, check: dict[str, Any], geometry: dict[str, Any]) -> list[dict[str, Any]]:
    data = {
        "where": "1=1",
        "geometry": json.dumps({"rings": _rings(geometry), "spatialReference": {"wkid": 4326}}),
        "geometryType": "esriGeometryPolygon", "inSR": "4326", "outSR": "4326", "spatialRel": "esriSpatialRelIntersects",
        "outFields": check["fields"], "returnGeometry": "true", "maxAllowableOffset": "0.00005", "geometryPrecision": "6", "f": "geojson",
    }
    response = client.post(PAMGIA.format(service=check["service"], layer=check["layer"]), data=data)
    response.raise_for_status()
    payload = response.json()
    if "error" in payload:
        raise RestrictionsError(str(payload["error"]))
    return payload.get("features") or []


def _arcgis_nearby(client: httpx.Client, check: dict[str, Any], bounds: tuple[float, float, float, float]) -> list[dict[str, Any]]:
    west, south, east, north = _expand(bounds, NEARBY_KM)
    params = {
        "where": "1=1", "geometry": json.dumps({"xmin": west, "ymin": south, "xmax": east, "ymax": north, "spatialReference": {"wkid": 4326}}),
        "geometryType": "esriGeometryEnvelope", "inSR": "4326", "spatialRel": "esriSpatialRelIntersects", "outFields": check["fields"],
        "returnGeometry": "false", "f": "json",
    }
    response = client.get(PAMGIA.format(service=check["service"], layer=check["layer"]), params=params)
    response.raise_for_status()
    payload = response.json()
    if "error" in payload:
        raise RestrictionsError(str(payload["error"]))
    return [{"properties": f.get("attributes") or {}} for f in payload.get("features") or []]


def _prodes(client: httpx.Client, workspace: str, bounds: tuple[float, float, float, float]) -> list[dict[str, Any]]:
    west, south, east, north = bounds
    params = {
        "service": "WFS", "version": "1.0.0", "request": "GetFeature", "typeName": f"{workspace}:yearly_deforestation",
        "outputFormat": "application/json", "propertyName": "year,main_class,class_name,area_km,geom", "maxFeatures": "3000",
        "bbox": f"{west},{south},{east},{north}",
    }
    response = client.get(PRODES_WFS.format(ws=workspace), params=params)
    if response.status_code != 200:
        params["propertyName"] = ""
        response = client.get(PRODES_WFS.format(ws=workspace), params={k: v for k, v in params.items() if v})
    response.raise_for_status()
    return response.json().get("features") or []


def _bioma(client: httpx.Client, bounds: tuple[float, float, float, float]) -> str:
    west, south, east, north = bounds
    for km in (0.0, 15.0):
        w, s, e, n = _expand((west, south, east, north), km) if km else bounds
        params = {"where": "1=1", "geometry": json.dumps({"xmin": w, "ymin": s, "xmax": e, "ymax": n, "spatialReference": {"wkid": 4326}}),
                  "geometryType": "esriGeometryEnvelope", "inSR": "4326", "spatialRel": "esriSpatialRelIntersects", "outFields": "bioma",
                  "returnGeometry": "false", "f": "json"}
        try:
            response = client.get(PAMGIA.format(service="biomas_ibge_250k_2019", layer=2), params=params)
            names = [f["attributes"]["bioma"] for f in response.json().get("features") or [] if f.get("attributes", {}).get("bioma")]
        except Exception:
            names = []
        if names:
            return " e ".join(sorted(set(names)))
    return ""


# --------------------------------------------------------------------------- medida na grade

class _Grid:
    def __init__(self, geometry: dict[str, Any]):
        west, south, east, north = area_analysis.geometry_bounds(geometry)
        pad_x, pad_y = (east - west) * 0.04 + 0.002, (north - south) * 0.04 + 0.002
        self.west, self.north = west - pad_x, north + pad_y
        span = max(east - west + 2 * pad_x, north - south + 2 * pad_y)
        self.step = max(0.00003, span / 1400)  # ~3 m a ~12 m: a borda de um embargo pequeno não infla a área
        self.width = max(1, math.ceil((east - west + 2 * pad_x) / self.step))
        self.height = max(1, math.ceil((north - south + 2 * pad_y) / self.step))
        self.weights = [math.cos(math.radians(self.north - (y + 0.5) * self.step)) for y in range(self.height)]
        self.inside = self.mask(geometry)
        self.total = self._weight(self.inside)
        self.area_ha = area_analysis.geometry_area_ha(geometry)

    def bounds(self) -> list[list[float]]:
        return [[self.north - self.height * self.step, self.west], [self.north, self.west + self.width * self.step]]

    def _px(self, p: list[float]) -> tuple[float, float]:
        return (p[0] - self.west) / self.step, (self.north - p[1]) / self.step

    def mask(self, geometry: dict[str, Any]) -> Image.Image:
        image = Image.new("1", (self.width, self.height), 0)
        draw = ImageDraw.Draw(image)
        for polygon in _polygons(geometry):
            outer, *holes = polygon
            if len(outer) >= 3:
                draw.polygon([self._px(p) for p in outer], fill=1)
            for hole in holes:
                if len(hole) >= 3:
                    draw.polygon([self._px(p) for p in hole], fill=0)
        return image

    def _weight(self, mask: Image.Image, top: int = 0) -> float:
        data = mask.convert("L").tobytes()
        total = 0.0
        w = mask.width
        for y in range(mask.height):
            count = data[y * w:(y + 1) * w].count(255)
            if count:
                total += count * self.weights[top + y]
        return total

    def piece(self, geometry: dict[str, Any]) -> tuple[tuple[int, int, int, int], Image.Image] | None:
        """Desenha o polígono só no retângulo que ele ocupa na grade (rápido para muitas manchas pequenas)."""
        polygons = _polygons(geometry)
        pts = [self._px(p) for polygon in polygons for ring in polygon for p in ring]
        if not pts:
            return None
        x0 = max(0, int(math.floor(min(x for x, _ in pts))))
        y0 = max(0, int(math.floor(min(y for _, y in pts))))
        x1 = min(self.width, int(math.ceil(max(x for x, _ in pts))) + 1)
        y1 = min(self.height, int(math.ceil(max(y for _, y in pts))) + 1)
        if x1 <= x0 or y1 <= y0:
            return None
        image = Image.new("1", (x1 - x0, y1 - y0), 0)
        draw = ImageDraw.Draw(image)
        for polygon in polygons:
            outer, *holes = polygon
            if len(outer) >= 3:
                draw.polygon([(x - x0, y - y0) for x, y in (self._px(p) for p in outer)], fill=1)
            for hole in holes:
                if len(hole) >= 3:
                    draw.polygon([(x - x0, y - y0) for x, y in (self._px(p) for p in hole)], fill=0)
        return (x0, y0, x1, y1), image

    def grown(self, meters: float) -> Image.Image:
        """O imóvel com uma faixa de alguns metros em volta."""
        image = self.inside.convert("L")
        for _ in range(max(1, round(meters / (self.step * 110574)))):
            image = image.filter(ImageFilter.MaxFilter(3))
        return image.convert("1", dither=Image.Dither.NONE)

    def overlap_ha(self, piece: tuple[tuple[int, int, int, int], Image.Image] | None) -> float:
        if self.total <= 0 or piece is None:
            return 0.0
        box, image = piece
        return self.area_ha * self._weight(ImageChops.logical_and(image, self.inside.crop(box)), box[1]) / self.total

    @staticmethod
    def add(layer: Image.Image, piece: tuple[tuple[int, int, int, int], Image.Image]) -> None:
        box, image = piece
        layer.paste(ImageChops.logical_or(layer.crop(box), image), box[:2])


def _polygons(geometry: dict[str, Any] | None) -> list[list[list[list[float]]]]:
    if not geometry:
        return []
    kind, coords = geometry.get("type"), geometry.get("coordinates") or []
    if kind == "Polygon":
        return [coords]
    if kind == "MultiPolygon":
        return list(coords)
    return []


# --------------------------------------------------------------------------- análise

def _date(value: Any) -> str:
    if value in (None, ""):
        return ""
    if isinstance(value, (int, float)) and value > 10**9:
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc).strftime("%d/%m/%Y")
    text = str(value)
    return text[:10]


def _item(key: str, props: dict[str, Any], hectares: float) -> dict[str, Any]:
    p = {k.lower(): v for k, v in (props or {}).items()}
    if key == "embargo_ibama":
        title = f"Termo de embargo {p.get('num_tad') or ''}{('-' + p['serie_tad']) if p.get('serie_tad') else ''}".strip()
        sub = " · ".join(x for x in (f"Embargado em {_date(p.get('dat_embargo'))}" if p.get("dat_embargo") else "", str(p.get("tipo_area") or "").strip()) if x)
    elif key == "embargo_icmbio":
        title = f"Auto de infração {p.get('numero_ai') or ''}{('-' + p['serie']) if p.get('serie') else ''}".strip()
        sub = " · ".join(x for x in (f"Autuado em {_date(p.get('data_auto'))}" if p.get("data_auto") else "", str(p.get("nome_uc") or "").strip().title()) if x)
    elif key == "terra_indigena":
        title = f"Terra indígena {str(p.get('terrai_nom') or '').strip()}".strip()
        sub = " · ".join(x for x in (str(p.get("etnia_nome") or "").strip(), str(p.get("fase_ti") or "").strip()) if x)
    elif key in ("uc_federal", "uc_estadual"):
        title = str(p.get("nome") or p.get("nome_uc") or "Unidade de conservação").strip().title()
        group = str(p.get("siglagrupo") or p.get("grupo") or "").upper()
        sub = " · ".join(x for x in (str(p.get("sigla") or p.get("categoria") or "").strip(),
                                     "Proteção integral" if group == "PI" else ("Uso sustentável" if group == "US" else "")) if x)
    elif key == "assentamento":
        title = str(p.get("nome_proje") or "Projeto de assentamento").strip().title()
        sub = " · ".join(x for x in (f"Criado em {_date(p.get('data_de_cr'))}" if p.get("data_de_cr") else "", str(p.get("municipio") or "").strip().title()) if x)
    elif key == "floresta_publica":
        title = str(p.get("nome") or "Floresta pública").strip().title()
        sub = " · ".join(x for x in (str(p.get("categoria") or "").strip().capitalize(), str(p.get("protecao") or "").strip().capitalize()) if x)
    else:
        title, sub = "Área encontrada", ""
    return {"title": title, "subtitle": sub, "hectares": round(hectares, 2), "hectares_label": f"{area_analysis._fmt(hectares)} ha"}


def _undestined(props: dict[str, Any]) -> bool:
    """Só a floresta pública sem destinação: as destinadas (UC, terra indígena) já têm linha própria."""
    p = {k.lower(): v for k, v in (props or {}).items()}
    return "SEM DESTINA" in str(p.get("protecao") or "").upper()


def _uc_group(props: dict[str, Any]) -> str:
    p = {k.lower(): v for k, v in (props or {}).items()}
    group = str(p.get("siglagrupo") or p.get("grupo") or "").upper()
    if group in ("PI", "US"):
        return group
    text = str(p.get("categoria") or p.get("sigla") or "").upper()
    integral = ("PARQUE", "PARNA", "ESEC", "ESTAÇÃO", "REBIO", "RESERVA BIOLÓGICA", "MONA", "MONUMENTO", "REVIS", "REFÚGIO")
    return "PI" if any(word in text for word in integral) else "US"


def bases() -> list[dict[str, str]]:
    """Bases que o usuário pode escolher na tela (o PRODES primeiro, como na lista do resultado)."""
    return [{"key": c["key"], "name": c["name"], "detail": c["detail"]} for c in [PRODES, *([ALERTS] if mapbiomas_alerts.configured() else []), *CHECKS]]


def parse_only(value: Any) -> set[str] | None:
    """"embargo_ibama,prodes" → conjunto de bases; vazio = todas."""
    keys = {k.strip() for k in str(value or "").split(",") if k.strip()}
    if not keys:
        return None
    keys &= {b["key"] for b in bases()}
    if not keys:
        raise area_analysis.AreaAnalysisError("Escolha pelo menos uma base para consultar.")
    return keys


def analyze_restrictions(geometry: Any, client: httpx.Client | None = None, only: set[str] | None = None, car: str = "") -> dict[str, Any]:
    chosen = [c for c in CHECKS if only is None or c["key"] in only]
    with_prodes = only is None or PRODES["key"] in only
    with_alerts = mapbiomas_alerts.configured() and (only is None or ALERTS["key"] in only)
    shape = area_analysis.normalize_geometry(geometry)
    grid = _Grid(shape)
    bounds = area_analysis.geometry_bounds(shape)
    own = client is None
    client = client or _client()
    try:
        def run(check: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
            try:
                found = _arcgis(client, check, shape)
                near = _arcgis_nearby(client, check, bounds) if check.get("nearby") else []
                return found, near, ""
            except Exception as exc:  # noqa: BLE001 — cada base falha sozinha, sem derrubar as outras
                return [], [], str(exc) or "erro"

        def run_prodes(ws: str) -> tuple[list[dict[str, Any]], str]:
            try:
                return _prodes(client, ws, bounds), ""
            except Exception as exc:  # noqa: BLE001
                return [], str(exc) or "erro"

        def run_alerts() -> tuple[list[dict[str, Any]], str, str]:
            west, south, east, north = bounds
            try:
                alerts, when = mapbiomas_alerts.alerts_near(client, (west - ALERT_PAD, south - ALERT_PAD, east + ALERT_PAD, north + ALERT_PAD), car)
                return alerts, when, ""
            except Exception as exc:  # noqa: BLE001
                return [], "", str(exc) or "erro"

        with ThreadPoolExecutor(max_workers=9) as pool:
            jobs = {c["key"]: pool.submit(run, c) for c in chosen}
            prodes_jobs = [pool.submit(run_prodes, ws) for ws in PRODES_WORKSPACES] if with_prodes else []
            bioma_job = pool.submit(_bioma, client, bounds)
            alerts_job = pool.submit(run_alerts) if with_alerts else None
            sigef_job = pool.submit(sigef_lookup.lookup_sigef, shape, client=client) if only is None else None
            results = {key: job.result() for key, job in jobs.items()}
            prodes_results = [job.result() for job in prodes_jobs]
            bioma = bioma_job.result()
            alerts_result = alerts_job.result() if alerts_job else None
            sigef_result = sigef_job.result() if sigef_job else None
    finally:
        if own:
            client.close()

    checks: list[dict[str, Any]] = []
    layers: dict[str, Image.Image] = {}
    for check in chosen:
        found, near, error = results[check["key"]]
        entry = {"key": check["key"], "name": check["name"], "detail": check["detail"], "items": [], "nearby": [], "hectares": 0.0}
        if error:
            entry.update(status="error", tag="Sem resposta", summary="A base não respondeu agora. Tente de novo mais tarde.")
            checks.append(entry)
            continue
        status = "ok"
        layer = Image.new("1", (grid.width, grid.height), 0)
        seen = set()
        for feature in found:
            if check["key"] == "floresta_publica" and not _undestined(feature.get("properties") or {}):
                continue
            piece = grid.piece(feature.get("geometry") or {})
            ha = grid.overlap_ha(piece)
            if ha < MIN_HA:
                continue
            grid.add(layer, piece)
            item = _item(check["key"], feature.get("properties") or {}, ha)
            entry["items"].append(item)
            entry["hectares"] += ha
            seen.add(item["title"])
            hit = check["hit"]
            if hit == "uc":
                hit = "block" if _uc_group(feature.get("properties") or {}) == "PI" else "warn"
                item["subtitle"] = item["subtitle"] or ("Proteção integral" if hit == "block" else "Uso sustentável")
            if hit == "block":
                status = "block"
            elif status == "ok":
                status = hit
        for feature in near:
            title = _item(check["key"], feature.get("properties") or {}, 0)["title"]
            if title not in seen and title not in entry["nearby"]:
                entry["nearby"].append(title)
        entry["items"].sort(key=lambda i: -i["hectares"])
        entry["hectares"] = round(entry["hectares"], 2)
        if status == "ok":
            entry.update(status="ok", tag="Nada consta",
                         summary=(f"Nada sobre o perímetro. A menos de {NEARBY_KM:.0f} km: {', '.join(entry['nearby'][:3])}." if entry["nearby"] else "Nada sobre o perímetro."))
        else:
            entry.update(status=status, tag=f"{'Impede' if status == 'block' else 'Verificar'} · {area_analysis._fmt(entry['hectares'])} ha",
                         summary=f"{len(entry['items'])} {'área' if len(entry['items']) == 1 else 'áreas'} sobre {area_analysis._fmt(entry['hectares'])} ha do perímetro.")
            layers[check["key"]] = layer
        checks.append(entry)

    if with_prodes:
        _prodes_entry(checks, layers, grid, prodes_results, bioma)
    alert_overlays: list[dict[str, Any]] = []
    if alerts_result is not None:
        alert_overlays = _alerts_entry(checks, layers, grid, *alerts_result)

    overlays = []
    by_key = {c["key"]: c for c in checks}
    prodes_layer_colors = (by_key.get(PRODES["key"]) or {}).get("layer_colors") or {}
    for key, layer in layers.items():
        color = prodes_layer_colors.get(key) or (RED if by_key[key]["status"] == "block" else AMBER)
        overlays.append({"key": key, "image": area_analysis._overlay_png(ImageChops.logical_and(layer, grid.inside).convert("L"), color), "color": color})
    overlays += alert_overlays
    blocks = sum(1 for c in checks if c["status"] == "block")
    warns = sum(1 for c in checks if c["status"] == "warn")
    errors = sum(1 for c in checks if c["status"] == "error")
    return {
        "checks": checks,
        "overlays": overlays,
        "overlay_bounds": grid.bounds(),
        "bioma": bioma,
        "counts": {"block": blocks, "warn": warns, "error": errors, "ok": len(checks) - blocks - warns - errors},
        "consulted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": SOURCE,
        "selected": [c["key"] for c in checks],
        "sigef": sigef_result,
        "note": "Consulta indicativa nas bases públicas oficiais. Não substitui certidão negativa dos órgãos.",
    }


def _prodes_entry(checks: list[dict[str, Any]], layers: dict[str, Image.Image], grid: _Grid,
                  prodes_results: list[tuple[list[dict[str, Any]], str]], bioma: str = "") -> None:
    """PRODES: soma por ano dentro do perímetro, separada pela data de corte do crédito rural."""
    entry = {"key": PRODES["key"], "name": PRODES["name"], "detail": PRODES["detail"], "items": [], "nearby": [], "hectares": 0.0}
    failed = [err for _, err in prodes_results if err]
    by_year: dict[int, float] = {}
    year_layers: dict[int, Image.Image] = {}
    for features, _ in prodes_results:
        for feature in features:
            props = feature.get("properties") or {}
            if str(props.get("main_class") or "desmatamento").lower() != "desmatamento":
                continue
            try:
                year = int(float(props.get("year")))
            except (TypeError, ValueError):
                continue
            piece = grid.piece(feature.get("geometry") or {})
            ha = grid.overlap_ha(piece)
            if ha < MIN_HA:
                continue
            by_year[year] = by_year.get(year, 0.0) + ha
            if year not in year_layers:
                year_layers[year] = Image.new("1", (grid.width, grid.height), 0)
            grid.add(year_layers[year], piece)
    after = {y: ha for y, ha in by_year.items() if y >= CODE_YEAR}
    before = sum(ha for y, ha in by_year.items() if y < CODE_YEAR)
    colors = prodes_colors(sorted(after))
    entry["items"] = [{"title": f"Desmatamento de {y}", "subtitle": f"PRODES {y} · ago/{y - 1} a jul/{y}", "hectares": round(ha, 2),
                       "hectares_label": f"{area_analysis._fmt(ha)} ha", "year": y, "color": colors[y], "layer": f"prodes:{y}"}
                      for y, ha in sorted(after.items(), key=lambda kv: -kv[1])]
    # Cada ano vira uma camada com cor própria; o antigo (até 2008) sai em cinza, só para referência.
    for y in sorted(after):
        layers[f"prodes:{y}"] = year_layers[y]
        entry.setdefault("layer_colors", {})[f"prodes:{y}"] = colors[y]
    old_years = sorted(y for y in by_year if y < CODE_YEAR)
    if old_years and before >= MIN_HA:
        old = Image.new("1", (grid.width, grid.height), 0)
        for y in old_years:
            old = ImageChops.logical_or(old, year_layers[y])
        layers["prodes:antigo"] = old
        entry.setdefault("layer_colors", {})["prodes:antigo"] = OLD_COLOR
        entry["before_years"] = [old_years[0], old_years[-1]]
    entry["hectares"] = round(sum(after.values()), 2)
    entry["before_ha"] = round(before, 2)
    credit = round(sum(ha for y, ha in after.items() if y >= CREDIT_YEAR), 2)
    entry.update(credit_ha=credit, mid_ha=round(entry["hectares"] - credit, 2), credit_cut=CREDIT_CUT, credit_note=credit_note(credit, bioma))
    if after:
        entry.update(status="warn", tag=f"Verificar · {area_analysis._fmt(entry['hectares'])} ha",
                     summary=f"Desmatamento depois de 22/07/2008 em {area_analysis._fmt(entry['hectares'])} ha "
                             f"({', '.join(str(y) for y in sorted(after))})"
                             + (f", sendo {area_analysis._fmt(credit)} ha depois de {CREDIT_CUT}" if credit >= MIN_HA else f", nada depois de {CREDIT_CUT}")
                             + ". Confira se há autorização de supressão.")
    elif len(failed) == len(PRODES_WORKSPACES):
        entry.update(status="error", tag="Sem resposta", summary="O PRODES não respondeu agora. Tente de novo mais tarde.")
    else:
        entry.update(status="ok", tag="Nada consta",
                     summary="Sem desmatamento depois de 22/07/2008." + (f" Desmatamento antigo (até 2008): {area_analysis._fmt(before)} ha." if before >= MIN_HA else ""))
    checks.insert(0, entry)


def credit_note(hectares: float, bioma: str) -> str:
    """Frase sobre o limite do crédito rural. Com mais de um bioma no imóvel não dá para cravar o limite."""
    if hectares < MIN_HA:
        return f"Sem desmatamento depois de {CREDIT_CUT}, a data de corte do crédito rural."
    limits = {b: CREDIT_LIMITS[b] for b in bioma.split(" e ") if b in CREDIT_LIMITS}
    ask = "Separe a autorização de supressão (ASV) ou outro documento aceito pelo banco."
    if not limits:
        return f"Conta para o crédito rural. {ask}"
    low, high = min(limits.values()), max(limits.values())
    fmt = lambda v: f"{v:g}".replace(".", ",")  # noqa: E731
    names = " e ".join(limits)
    if hectares > high:
        return f"Passa do limite de {fmt(high)} ha usado no crédito rural ({names}). {ask}"
    if hectares <= low:
        return f"Fica dentro do limite de {fmt(low)} ha usado no crédito rural ({names}). Confirme com o banco."
    return f"O limite do crédito rural vai de {fmt(low)} a {fmt(high)} ha conforme o bioma ({names}). Confirme com o banco. {ask}"


def _alert_png(layer: Image.Image, color: str) -> str:
    """Contorno forte e miolo transparente, para o alerta não esconder o PRODES."""
    solid = layer.convert("L")
    edge = ImageChops.subtract(solid, solid.filter(ImageFilter.MinFilter(11)))
    return area_analysis._overlay_png(ImageChops.lighter(edge, solid.point(lambda v: int(v * 0.35))), color)


def _alerts_entry(checks: list[dict[str, Any]], layers: dict[str, Image.Image], grid: _Grid,
                  alerts: list[dict[str, Any]], when: str, error: str) -> list[dict[str, Any]]:
    """Alertas do MapBiomas: os que pegam o imóvel e os vizinhos da divisa. Devolve as camadas do mapa."""
    entry: dict[str, Any] = {"key": ALERTS["key"], "name": ALERTS["name"], "detail": ALERTS["detail"], "items": [], "nearby": [], "outside": [],
                             "hectares": 0.0, "consulted_at": when, "credit": mapbiomas_alerts.CREDIT}
    checks.insert(1 if checks and checks[0]["key"] == PRODES["key"] else 0, entry)
    if error:
        entry.update(status="error", tag="Sem resposta", summary="O MapBiomas Alerta não respondeu agora. Tente de novo mais tarde.")
        return []
    inside_all = Image.new("1", (grid.width, grid.height), 0)
    edge: Image.Image | None = None
    overlays = []
    for alert in alerts:
        piece = grid.piece(alert["geometry"])
        ha = grid.overlap_ha(piece)
        base = {"code": alert["code"], "url": mapbiomas_alerts.REPORT_URL.format(code=alert["code"]), "geometry": alert["geometry"]}
        if ha < ALERT_MIN_HA:
            if piece is not None:
                edge = edge or grid.grown(ALERT_EDGE_M)
            if piece is not None and ImageChops.logical_and(piece[1], edge.crop(piece[0])).getbbox():  # do outro lado da divisa
                entry["outside"].append(base)
            continue
        key = f"mapbiomas:{alert['code']}"
        layer = Image.new("1", (grid.width, grid.height), 0)
        grid.add(layer, piece)
        grid.add(inside_all, piece)
        entry["items"].append({
            **base, "title": f"Alerta {alert['code']}", "subtitle": f"Detectado em {alert['detected']}" if alert["detected"] else "",
            "hectares": round(ha, 2), "hectares_label": f"{area_analysis._fmt(ha)} ha", "total_label": f"{area_analysis._fmt(alert['total_ha'])} ha",
            "detected": alert["detected"], "layer": key,
            "authorized_label": f"{area_analysis._fmt(alert['authorized_ha'])} ha" if alert["authorized_ha"] >= MIN_HA else "Não consta",
        })
        overlays.append({"key": key, "image": _alert_png(layer, ALERT_COLOR), "color": ALERT_COLOR})
    entry["items"].sort(key=lambda i: -i["hectares"])
    entry["outside"] = entry["outside"][:5]
    count = len(entry["items"])
    if not count:
        entry.update(status="ok", tag="Nada consta", summary="Nenhum alerta publicado dentro do perímetro."
                     + (f" Na divisa, do lado de fora: {', '.join(o['code'] for o in entry['outside'])}." if entry["outside"] else ""))
        return []
    # A união dos alertas evita contar duas vezes a área repetida entre eles.
    inside_all = ImageChops.logical_and(inside_all, grid.inside)
    inside_ha = grid._weight(inside_all)
    entry["hectares"] = round(grid.area_ha * inside_ha / grid.total, 2)
    years, covered = [], Image.new("1", (grid.width, grid.height), 0)
    for key, layer in layers.items():
        if key.startswith("prodes:") and key != "prodes:antigo":
            both = ImageChops.logical_and(inside_all, layer)
            if grid._weight(both) >= inside_ha * 0.05:
                years.append(int(key[7:]))
            covered = ImageChops.logical_or(covered, both)
    share = grid._weight(covered) / inside_ha if inside_ha else 0.0
    names = " e ".join(str(y) for y in sorted(years)) if len(years) < 3 else f"{min(years)} a {max(years)}"
    if not any(c["key"] == PRODES["key"] and c["status"] != "error" for c in checks):
        note = "Consulte também o PRODES, a base usada nas regras do crédito rural."
    elif share >= 0.8:
        note = f"Essa área já aparece no PRODES de {names}. Não some os hectares das duas bases."
    elif years:
        note = f"Parte dessa área já aparece no PRODES de {names}. Não some os hectares das duas bases."
    else:
        note = "Essa área não aparece no PRODES depois de 2008. Confira em campo."
    entry.update(status="warn", tag=f"Verificar · {area_analysis._fmt(entry['hectares'])} ha", note=note,
                 summary=f"{count} {'alerta' if count == 1 else 'alertas'} sobre {area_analysis._fmt(entry['hectares'])} ha do perímetro. {note}")
    return overlays


OLD_COLOR = "#8C9690"
ALERT_COLOR = "#1F5FA8"
_RAMP = ((0xF6, 0xD0, 0x6A), (0xE8, 0x89, 0x2E), (0xA3, 0x2B, 0x12))  # mais antigo → mais recente


def prodes_colors(years: list[int]) -> dict[int, str]:
    """Cor por ano do PRODES: amarelo nos anos mais antigos até vinho nos mais recentes."""
    if not years:
        return {}
    lo, hi = min(years), max(years)
    out = {}
    for year in years:
        t = 0.0 if hi == lo else (year - lo) / (hi - lo)
        a, b = (_RAMP[0], _RAMP[1]) if t <= 0.5 else (_RAMP[1], _RAMP[2])
        u = t * 2 if t <= 0.5 else (t - 0.5) * 2
        out[year] = "#" + "".join(f"{round(a[i] + (b[i] - a[i]) * u):02X}" for i in range(3))
    return out
