"""Dados públicos do imóvel para o laudo: solo, bacia, asfalto mais próximo, Amazônia Legal, bioma, coordenada e rota.

Tudo vem de bases públicas sem chave (WFS do IBGE) ou da análise já guardada no SiSGeo. A rota usa o Google
(Directions) só quando o imóvel não tem roteiro no cadastro. Cada busca falha sozinha, sem derrubar as outras:
o que não veio fica em branco para a pessoa digitar. Tudo é sugestão: quem confirma é a pessoa.
"""
from __future__ import annotations

import html
import logging
import math
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx

logger = logging.getLogger(__name__)

IBGE_WFS = "https://geoservicos.ibge.gov.br/geoserver/ows"
SOLO = "BDIA:pedo_area"
BACIA = "CGMAT:qg_2021_830_MicroRegHidro"
ESTRADAS = "CCAR:BC250_2017_Trecho_Rodoviario_L"
AMAZONIA = "CGMAT:pbqg22_15_LimAmazoniaLegal"
# Routes API (moderna). Só recursos da faixa Essentials: carro, sem trânsito (TRAFFIC_UNAWARE), sem paradas no meio,
# sem pedágio, sem trânsito na linha e sem modificadores de rota. A chave vai no cabeçalho, nunca na URL nem no log.
ROUTES_URL = "https://routes.googleapis.com/directions/v2:computeRoutes"
ROUTES_FIELDS = ("routes.distanceMeters,routes.duration,routes.legs.steps.distanceMeters,routes.legs.steps.navigationInstruction.instructions,"
                 "routes.legs.steps.navigationInstruction.maneuver,routes.legs.steps.startLocation")
TIMEOUT = 25.0
ENTRADA_M = 30  # a coordenada sem construções fica pelo menos 30 m para dentro da divisa


# --------------------------------------------------------------------------- geometria simples

def polygons(geometry: dict[str, Any] | None) -> list[list[list[list[float]]]]:
    """Lista de polígonos (anéis de [lon, lat]) de um Polygon ou MultiPolygon."""
    if not isinstance(geometry, dict):
        return []
    if geometry.get("type") == "Polygon":
        return [geometry.get("coordinates") or []]
    if geometry.get("type") == "MultiPolygon":
        return list(geometry.get("coordinates") or [])
    return []


def _in_ring(lon: float, lat: float, ring: list[list[float]]) -> bool:
    hit, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi, xj, yj = ring[i][0], ring[i][1], ring[j][0], ring[j][1]
        if (yi > lat) != (yj > lat) and lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-15) + xi:
            hit = not hit
        j = i
    return hit


def inside(lon: float, lat: float, geometry: dict[str, Any] | None) -> bool:
    for poly in polygons(geometry):
        if poly and _in_ring(lon, lat, poly[0]) and not any(_in_ring(lon, lat, h) for h in poly[1:]):
            return True
    return False


def _m_per_deg(lat: float) -> tuple[float, float]:
    return 111_320.0 * math.cos(math.radians(lat)), 110_574.0


def dist_m(a: tuple[float, float], b: tuple[float, float]) -> float:
    kx, ky = _m_per_deg((a[1] + b[1]) / 2)
    return math.hypot((a[0] - b[0]) * kx, (a[1] - b[1]) * ky)


def _seg_point(p: tuple[float, float], a: tuple[float, float], b: tuple[float, float]) -> tuple[float, float]:
    """Ponto do segmento a–b mais perto de p (em metros locais)."""
    kx, ky = _m_per_deg(p[1])
    ax, ay, bx, by, px, py = a[0] * kx, a[1] * ky, b[0] * kx, b[1] * ky, p[0] * kx, p[1] * ky
    dx, dy = bx - ax, by - ay
    t = 0.0 if dx == dy == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)))
    return (ax + t * dx) / kx, (ay + t * dy) / ky


def _lines(geometry: dict[str, Any]) -> list[list[list[float]]]:
    if geometry.get("type") == "LineString":
        return [geometry.get("coordinates") or []]
    if geometry.get("type") == "MultiLineString":
        return list(geometry.get("coordinates") or [])
    return []


def centroid(geometry: dict[str, Any] | None) -> tuple[float, float] | None:
    """Centro de massa do maior polígono; se cair fora (forma em U), o ponto de dentro mais perto dele."""
    polys = [p for p in polygons(geometry) if p and len(p[0]) >= 3]
    if not polys:
        return None
    ring = max(polys, key=lambda p: abs(_area(p[0])))[0]
    a = _area(ring)
    if abs(a) < 1e-14:
        return sum(p[0] for p in ring) / len(ring), sum(p[1] for p in ring) / len(ring)
    cx = cy = 0.0
    for i in range(len(ring) - 1):
        x0, y0, x1, y1 = ring[i][0], ring[i][1], ring[i + 1][0], ring[i + 1][1]
        f = x0 * y1 - x1 * y0
        cx, cy = cx + (x0 + x1) * f, cy + (y0 + y1) * f
    c = (cx / (6 * a), cy / (6 * a))
    if inside(c[0], c[1], geometry):
        return c
    return _inward(geometry, min(ring, key=lambda q: dist_m(c, (q[0], q[1]))), c) or c


def _area(ring: list[list[float]]) -> float:
    return sum(ring[i][0] * ring[i + 1][1] - ring[i + 1][0] * ring[i][1] for i in range(len(ring) - 1)) / 2


def edge_dist(p: tuple[float, float], geometry: dict[str, Any]) -> float:
    """Distância em metros do ponto até a divisa mais próxima."""
    best = float("inf")
    for poly in polygons(geometry):
        for ring in poly:
            for a, b in zip(ring, ring[1:]):
                best = min(best, dist_m(p, _seg_point(p, (a[0], a[1]), (b[0], b[1]))))
    return best


def _inward(geometry: dict[str, Any], edge: list[float] | tuple[float, float], toward: tuple[float, float]) -> tuple[float, float] | None:
    """Anda da divisa para dentro (na direção de `toward`) até ficar a pelo menos 30 m de qualquer divisa."""
    e = (edge[0], edge[1])
    d = dist_m(e, toward)
    if d < 1:
        return None
    m = float(ENTRADA_M)
    while m < d:
        t = m / d
        p = (e[0] + (toward[0] - e[0]) * t, e[1] + (toward[1] - e[1]) * t)
        if inside(p[0], p[1], geometry) and edge_dist(p, geometry) >= ENTRADA_M:
            return p
        m += 10 if m < 200 else 50
    return None


def dms(lon: float, lat: float) -> str:
    def one(v: float, pos: str, neg: str) -> str:
        a = abs(v)
        d = int(a)
        m = int((a - d) * 60)
        s = round(((a - d) * 60 - m) * 60)
        if s == 60:
            m, s = m + 1, 0
        if m == 60:
            d, m = d + 1, 0
        return f"{d:02d}°{m:02d}′{s:02d}″ {pos if v >= 0 else neg}"
    return f"{one(lat, 'N', 'S')} · {one(lon, 'L', 'O')}"


def fmt_km(m: float) -> str:
    return f"{m / 1000:.1f}".replace(".", ",") + " km"


# --------------------------------------------------------------------------- IBGE

def _wfs(client: httpx.Client, layer: str, bbox: tuple[float, float, float, float], limit: int = 50) -> list[dict[str, Any]]:
    params = {"service": "WFS", "version": "1.0.0", "request": "GetFeature", "outputFormat": "application/json", "typeName": layer,
              "bbox": ",".join(f"{v:.6f}" for v in bbox), "maxFeatures": str(limit)}
    response = client.get(IBGE_WFS, params=params)
    response.raise_for_status()
    return response.json().get("features") or []


def _at(client: httpx.Client, layer: str, lon: float, lat: float) -> dict[str, Any] | None:
    """Propriedades da feição (polígono) que contém o ponto."""
    d = 0.0005
    feats = _wfs(client, layer, (lon - d, lat - d, lon + d, lat + d), 20)
    for f in feats:
        if inside(lon, lat, f.get("geometry")):
            return f.get("properties") or {}
    return None


def _cap(s: str) -> str:
    return " ".join(w if w.lower() in ("de", "do", "da", "e") else w[:1].upper() + w[1:].lower() for w in str(s or "").split())


def soil(client: httpx.Client, lon: float, lat: float) -> str:
    p = _at(client, SOLO, lon, lat)
    if not p:
        return ""
    nome = " ".join(x for x in (_cap(p.get("ordem", "")).rstrip("s"), _cap(p.get("subordem", "")).replace("-a", "-A"), _cap(p.get("grande_gru", ""))) if x)
    if not nome:
        nome = re.sub(r"^\w+\s*-\s*", "", str(p.get("legenda") or "")).strip()
    partes = [nome]
    if p.get("textura"):
        partes.append(f"textura {str(p['textura']).strip().lower()}")
    if p.get("relevo"):
        relevo = re.sub(r"\s+", " ", str(p["relevo"])).strip().lower()
        partes.append(f"relevo {relevo}")
    return " · ".join(x for x in partes if x)


def basin(client: httpx.Client, lon: float, lat: float) -> str:
    p = _at(client, BACIA, lon, lat)
    if not p:
        return ""
    micro, macro = str(p.get("nm_microrh") or "").strip(), _cap(p.get("nm_macrorh") or "")
    if not micro:
        return macro
    micro = micro if re.match(r"(?i)^(rio|ribeir|córrego|corrego|lago|baía|litoral)", micro) else f"Rio {micro}"
    return f"{micro} · {macro}" if macro else micro


def legal_amazon(client: httpx.Client, lon: float, lat: float) -> bool:
    return _at(client, AMAZONIA, lon, lat) is not None


def nearest_paved(client: httpx.Client, lon: float, lat: float) -> float | None:
    """Distância em metros, em linha reta, até a rodovia pavimentada mais próxima (estradas do IBGE, de 2017)."""
    for km in (5, 15, 40):
        dlon, dlat = km * 1000 / _m_per_deg(lat)[0], km * 1000 / _m_per_deg(lat)[1]
        feats = _wfs(client, ESTRADAS, (lon - dlon, lat - dlat, lon + dlon, lat + dlat), 400)
        best = None
        for f in feats:
            if "pavimentad" not in str((f.get("properties") or {}).get("revestimento") or "").lower():
                continue
            for line in _lines(f.get("geometry") or {}):
                for a, b in zip(line, line[1:]):
                    q = _seg_point((lon, lat), (a[0], a[1]), (b[0], b[1]))
                    d = dist_m((lon, lat), q)
                    best = d if best is None or d < best else best
        if best is not None and best <= km * 1000:
            return best
    return None


def nearest_road_entry(client: httpx.Client, geometry: dict[str, Any]) -> tuple[float, float] | None:
    """Ponto da divisa mais perto de uma estrada (qualquer revestimento): a entrada provável do imóvel."""
    polys = polygons(geometry)
    if not polys:
        return None
    lons = [p[0] for poly in polys for p in poly[0]]
    lats = [p[1] for poly in polys for p in poly[0]]
    pad = 0.03
    feats = _wfs(client, ESTRADAS, (min(lons) - pad, min(lats) - pad, max(lons) + pad, max(lats) + pad), 400)
    rings = [poly[0] for poly in polys]
    best: tuple[float, tuple[float, float]] | None = None
    for f in feats:
        for line in _lines(f.get("geometry") or {}):
            for a, b in zip(line, line[1:]):
                for ring in rings:  # vértice da divisa até a estrada
                    for v in ring:
                        d = dist_m((v[0], v[1]), _seg_point((v[0], v[1]), (a[0], a[1]), (b[0], b[1])))
                        if best is None or d < best[0]:
                            best = (d, (v[0], v[1]))
            for r in line:  # ponto da estrada até o trecho de divisa mais perto
                for ring in rings:
                    for a, b in zip(ring, ring[1:]):
                        q = _seg_point((r[0], r[1]), (a[0], a[1]), (b[0], b[1]))
                        d = dist_m((r[0], r[1]), q)
                        if best is None or d < best[0]:
                            best = (d, q)
    return best[1] if best else None


def bioma(client: httpx.Client, lon: float, lat: float) -> str:
    from app.services import area_restrictions

    d = 0.001
    return area_restrictions._bioma(client, (lon - d, lat - d, lon + d, lat + d))


def access_class(m: float | None) -> str:
    if m is None:
        return ""
    km = m / 1000
    return "Ótima" if km <= 1 else "Muito boa" if km <= 10 else "Boa" if km <= 25 else "Desfavorável" if km <= 50 else "Má"


def legal_reserve(amazonia: bool | None, bio: str) -> tuple[str, str]:
    """Percentual de reserva legal do Código Florestal (art. 12) e a explicação."""
    if amazonia is None:
        return "", ""
    if not amazonia:
        return "20% · fora da Amazônia Legal", "Código Florestal: 20% fora da Amazônia Legal."
    b = (bio or "").lower()
    if "amaz" in b:
        return "80% · floresta na Amazônia Legal", "Código Florestal: na Amazônia Legal, 80% em área de floresta."
    if "cerrado" in b:
        return "35% · cerrado na Amazônia Legal", "Código Florestal: na Amazônia Legal, 35% em área de cerrado."
    return "20% · campos na Amazônia Legal", "Código Florestal: na Amazônia Legal, 20% em campos gerais."


# --------------------------------------------------------------------------- coordenada

def building_center(buildings: dict[str, Any] | None, geometry: dict[str, Any] | None) -> tuple[float, float] | None:
    """Centro do maior grupo de construções (a sede): junta as que ficam a menos de 250 m umas das outras."""
    feats = (buildings or {}).get("buildings") or []
    pts: list[tuple[float, float, float]] = []
    for f in feats:
        g = (f or {}).get("geometry") or {}
        ring = (polygons(g) or [[[]]])[0][0] if polygons(g) else []
        if len(ring) < 3:
            continue
        c = (sum(p[0] for p in ring) / len(ring), sum(p[1] for p in ring) / len(ring))
        if geometry and not inside(c[0], c[1], geometry):
            continue
        pts.append((c[0], c[1], float((f.get("properties") or {}).get("m2") or 1)))
    if not pts:
        return None
    groups: list[list[tuple[float, float, float]]] = []
    for p in sorted(pts, key=lambda x: -x[2]):
        for g in groups:
            if any(dist_m((p[0], p[1]), (q[0], q[1])) <= 250 for q in g):
                g.append(p)
                break
        else:
            groups.append([p])
    best = max(groups, key=lambda g: (sum(x[2] for x in g), len(g)))
    w = sum(x[2] for x in best) or 1
    return sum(x[0] * x[2] for x in best) / w, sum(x[1] * x[2] for x in best) / w


def coordinate(client: httpx.Client | None, geometry: dict[str, Any] | None, buildings: dict[str, Any] | None) -> dict[str, Any] | None:
    """Coordenada do laudo: centro das construções; sem elas, a entrada pela estrada 30 m para dentro; senão o centro."""
    if not geometry:
        return None
    c = building_center(buildings, geometry)
    if c:
        return {"lon": c[0], "lat": c[1], "label": dms(*c), "fonte": "sede",
                "tip": "Ponto no meio das construções que o SiSGeo achou no mapa do imóvel."}
    center = centroid(geometry)
    if client is not None and center:
        try:
            entry = nearest_road_entry(client, geometry)
        except Exception:
            logger.info("SiSGeo laudo: estradas do IBGE indisponíveis para a entrada")
            entry = None
        if entry:
            p = _inward(geometry, entry, center)
            if p:
                return {"lon": p[0], "lat": p[1], "label": dms(*p), "fonte": "entrada",
                        "tip": "Sem construções no mapa: ponto da entrada pela estrada, 30 m para dentro da divisa."}
    if center:
        return {"lon": center[0], "lat": center[1], "label": dms(*center), "fonte": "centro",
                "tip": "Sem construções nem estrada no mapa: centro do perímetro do imóvel."}
    return None


# --------------------------------------------------------------------------- rota

def _strip(s: str) -> str:
    s = re.sub(r"<div[^>]*>", " · ", s or "")
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", s))).strip(" ·")


def _routes_body(origin: tuple[float, float], dest: tuple[float, float]) -> dict[str, Any]:
    def wp(p: tuple[float, float]) -> dict[str, Any]:
        return {"location": {"latLng": {"latitude": round(p[1], 6), "longitude": round(p[0], 6)}}}
    return {"origin": wp(origin), "destination": wp(dest), "travelMode": "DRIVE", "routingPreference": "TRAFFIC_UNAWARE",
            "computeAlternativeRoutes": False, "languageCode": "pt-BR", "regionCode": "BR", "units": "METRIC"}


_VIA = re.compile(r"\b(?:na|no|pela|pelo|para a|para o|at[ée] a|at[ée] o)\s+((?:Rua|R\.|Av\.?|Avenida|Travessa|Tv\.|Pra[çc]a|Rodovia|Estrada|Rod\.|Alameda|"
                  r"Via|Anel|Contorno|Marginal|[A-Z]{2,3}-\d{2,3})\b[^,;·()]{0,50})")
_NOMEADA = re.compile(r"\b(?:na|no|pela|pelo)\s+[A-ZÀ-Ú0-9]|em dire[çc][ãa]o a|sentido")  # "na BR-116", "na Estr. p/ Planalto"


def _via(txt: str) -> str:
    m = _VIA.search(txt or "")
    return re.split(r"\s+(?:em dire[çc][ãa]o|sentido|e (?:vire|siga|continue)|passando)", _sp(m.group(1)))[0].rstrip(" .") if m else ""


def _sp(s: str) -> str:
    return re.sub(r"\s+", " ", s or "").strip()


def route_text(steps: list[dict[str, Any]], city: str, total_m: int = 0, mins: int = 0) -> str:
    """Roteiro que dá para seguir no campo. Voltas curtas dentro da cidade viram "pela Rua A e Av. B"; cada volta traz o
    ponto do percurso em km (como no hodômetro) e, quando o Google não sabe o nome da rua ou da estrada ("vire à
    esquerda"... qual?), a coordenada da entrada para o GPS."""
    trechos, ruas, curto, km = [], [], 0, 0
    for st in steps:
        d = int(st.get("distanceMeters") or 0)
        nav = st.get("navigationInstruction") or {}
        linhas = [_strip(x) for x in (nav.get("instructions") or "").split("\n") if _strip(x)]
        txt = linhas[0] if linhas else ""
        if len(linhas) > 1:  # "Passando por ..." e afins: referência que ajuda no campo
            txt += f" ({'; '.join(x[:1].lower() + x[1:] for x in linhas[1:3])})"
        partida = nav.get("maneuver") == "DEPART" or not trechos and not km
        if d < 300 and not partida:
            via = _via(txt)
            if via and via not in ruas:
                ruas.append(via)
            curto += d
            km += d
            continue
        trechos.append({"txt": txt, "d": d, "km": km, "loc": (st.get("startLocation") or {}).get("latLng") or {}, "ruas": ruas, "curto": curto,
                        "partida": partida})
        ruas, curto = [], 0
        km += d
    if not trechos:
        return ""
    out = []
    for i, t in enumerate(trechos):
        txt = t["txt"][:1].lower() + t["txt"][1:] if t["txt"] else "siga em frente"
        antes = f"pela {' e '.join(t['ruas'][:3])} ({fmt_km(t['curto'])}), " if t["ruas"] else (f"rode {fmt_km(t['curto'])} e " if t["curto"] >= 150 else "")
        onde = ""
        if not t["partida"]:
            lat, lon = t["loc"].get("latitude"), t["loc"].get("longitude")
            gps = f"; entrada em {dms(lon, lat)}" if not _NOMEADA.search(t["txt"]) and lat is not None and lon is not None else ""
            onde = f" (no km {fmt_km(t['km']).replace(' km', '')} do percurso{gps})"
        frase = f"{antes}{txt}{onde}" + (f" por {fmt_km(t['d'])}" if t["partida"] else f" e siga por {fmt_km(t['d'])}")
        out.append(f"{i + 1}) {frase[:1].upper()}{frase[1:]}")
    fim = f" Total: {fmt_km(total_m)}" + (f", cerca de {mins} min." if mins else ".") if total_m else ""
    return (f"Saindo do centro de {city}. " + "; ".join(out) + ", até a porteira." + fim)[:800]


def route(api_key: str, origin: tuple[float, float], dest: tuple[float, float], city: str, *, client: httpx.Client | None = None) -> dict[str, Any] | None:
    """Rota de carro do centro da cidade até o imóvel (Google Routes API, faixa Essentials), resumida nos trechos de 500 m ou mais.
    Sem chave, sem cota ou fora do ar: devolve None e a pessoa escreve o roteiro à mão."""
    if not api_key:
        return None
    headers = {"Content-Type": "application/json", "X-Goog-Api-Key": api_key, "X-Goog-FieldMask": ROUTES_FIELDS}
    own = client is None
    client = client or httpx.Client(timeout=TIMEOUT)
    try:
        resp = client.post(ROUTES_URL, json=_routes_body(origin, dest), headers=headers, timeout=15.0)
        status = resp.status_code
        data = resp.json() if status == 200 else {}
    except Exception as exc:  # só o tipo do erro: a mensagem poderia trazer o pedido
        logger.info("SiSGeo laudo: rota do Google indisponível (%s)", type(exc).__name__)
        return None
    finally:
        if own:
            client.close()
    if status != 200:
        logger.info("SiSGeo laudo: rota do Google recusada (HTTP %s)", status)
        return None
    rt = (data.get("routes") or [None])[0]
    if not rt:
        logger.info("SiSGeo laudo: rota do Google sem resultado")
        return None
    steps = [st for leg in rt.get("legs") or [] for st in leg.get("steps") or []]
    total_m = int(rt.get("distanceMeters") or 0)
    dur = str(rt.get("duration") or "0s").rstrip("s")
    mins = round(float(dur or 0) / 60) if re.fullmatch(r"\d+(?:\.\d+)?", dur or "") else 0
    text = route_text(steps, city, total_m, mins)
    return {"text": text, "km": fmt_km(total_m), "min": mins}


def _city_seat(location: str) -> tuple[tuple[float, float], str] | None:
    """Sede do município do imóvel ((lat, lon), nome). Aceita 'Carinhanha, BA' e também 'Fazenda X, zona rural, Carinhanha - BA'."""
    from app.services.ibge_municipalities import parse_location_uf_city, resolve_municipality_coords

    loc = (location or "").strip()
    seat = resolve_municipality_coords(loc)
    if seat:
        return seat, loc
    uf, city = parse_location_uf_city(loc)
    for part in reversed([p.strip() for p in re.split(r"[,;/|]| - ", city) if p.strip()]):
        seat = resolve_municipality_coords(f"{part}, {uf}" if uf else part)
        if seat:
            return seat, f"{part}{f' ({uf})' if uf else ''}"
    return None


def route_from_city(api_key: str, location: str, lon: float, lat: float, *, client: httpx.Client | None = None) -> dict[str, Any] | None:
    if not api_key:
        return None
    hit = _city_seat(location)
    if not hit:
        logger.info("SiSGeo laudo: rota sem município reconhecido no cadastro")
        return None
    seat, city = hit
    return route(api_key, (seat[1], seat[0]), (lon, lat), city, client=client)


# --------------------------------------------------------------------------- tudo junto

def lookup(geometry: dict[str, Any] | None, buildings: dict[str, Any] | None, *, location: str = "", has_route: bool = False,
           google_key: str = "", client: httpx.Client | None = None) -> dict[str, Any]:
    """Busca tudo em paralelo. Cada chave falha sozinha (fica vazia)."""
    out: dict[str, Any] = {}
    own = client is None
    client = client or httpx.Client(timeout=TIMEOUT, headers={"User-Agent": "SiSGeo/1.0"})
    try:
        coord = coordinate(client, geometry, buildings)
        out["coordenada"] = coord
        if not coord:
            return out
        lon, lat = coord["lon"], coord["lat"]
        jobs = {"solo": soil, "bacia": basin, "amazonia": legal_amazon, "asfalto_m": nearest_paved, "bioma": bioma}
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {k: pool.submit(fn, client, lon, lat) for k, fn in jobs.items()}
            for k, fut in futures.items():
                try:
                    out[k] = fut.result()
                except Exception:
                    logger.info("SiSGeo laudo: base pública %s indisponível", k)
                    out[k] = None
        m = out.get("asfalto_m")
        out["acesso"] = f"{access_class(m)} · asfalto a {fmt_km(m)}" if m is not None else ""
        out["reserva"], out["reserva_tip"] = legal_reserve(out.get("amazonia"), out.get("bioma") or "")
        if not has_route and google_key:
            out["rota"] = route_from_city(google_key, location, lon, lat, client=client)
    finally:
        if own:
            client.close()
    return out
