"""Glebas do SiSGeo para crédito rural: confere o contorno, guarda e gera o KML para o banco.

A tela desenha (static/js/gleba_geo.js); aqui tudo é conferido de novo antes de gravar. Regras do Manual de Crédito
Rural (Documento 1, campos 25 a 27): até 100 pontos por gleba, em ordem, SIRGAS 2000; a área não cultivada vai como
número em hectares, não como buraco no desenho. A margem por dentro da divisa é uma folga do SiSGeo, não regra do banco.
"""

from __future__ import annotations

import io
import json
import math
import re
import unicodedata
import zipfile
from datetime import datetime
from typing import Any
from xml.etree import ElementTree

from sqlalchemy.orm import Session

from app.models.area_record import AreaClient, AreaGleba, AreaProperty
from app.services import area_analysis
from app.services.area_records import AreaRecordError, _clean, _org, _org_filter, digits, fmt_document, get_property

MAX_POINTS = 100  # contando o primeiro ponto, que se repete no fim
MAX_GLEBAS = 60
MARGINS = (2, 5, 10)
WIDTHS = (1, 2, 3)
SLACK_M = 0.15  # arredondamento das coordenadas e do plano local
OVERLAP_M2 = 100.0  # encostar em outra gleba não é repetir área
GPS_TOLERANCE_M = 1.5

Point = tuple[float, float]
Ring = list[Point]


# --------------------------------------------------------------------------- contas no plano local (metros)

class Plane:
    """Plano local em metros, igual ao da tela: erro desprezível no tamanho de uma fazenda."""

    def __init__(self, lon0: float, lat0: float):
        e2 = (1 / 298.257223563) * (2 - 1 / 298.257223563)
        sin = math.sin(math.radians(lat0))
        w = 1 - e2 * sin * sin
        self.lon0, self.lat0 = lon0, lat0
        self.ky = math.radians(1) * 6378137 * (1 - e2) / w ** 1.5
        self.kx = math.radians(1) * 6378137 * math.cos(math.radians(lat0)) / math.sqrt(w)

    def ring(self, coords: Any) -> Ring:
        ring = [((p[0] - self.lon0) * self.kx, (p[1] - self.lat0) * self.ky) for p in coords]
        return ring[:-1] if len(ring) > 1 and ring[0] == ring[-1] else ring


def _edges(rings: list[Ring]) -> list[tuple[Point, Point]]:
    return [(a, ring[(i + 1) % len(ring)]) for ring in rings for i, a in enumerate(ring)]


def _cross(a: Point, b: Point, c: Point, d: Point) -> float | None:
    """Fração de a-b em que ela cruza c-d, ou None."""
    rx, ry, sx, sy = b[0] - a[0], b[1] - a[1], d[0] - c[0], d[1] - c[1]
    den = rx * sy - ry * sx
    if abs(den) <= 1e-9 * math.hypot(rx, ry) * math.hypot(sx, sy):  # paralelas
        return None
    t = ((c[0] - a[0]) * sy - (c[1] - a[1]) * sx) / den
    u = ((c[0] - a[0]) * ry - (c[1] - a[1]) * rx) / den
    return t if 0 <= t <= 1 and 0 <= u <= 1 else None


def _point_segment(p: Point, a: Point, b: Point) -> float:
    dx, dy = b[0] - a[0], b[1] - a[1]
    size = dx * dx + dy * dy
    t = max(0.0, min(1.0, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / size)) if size else 0.0
    return math.hypot(p[0] - a[0] - t * dx, p[1] - a[1] - t * dy)


def _segment_distance(a: Point, b: Point, c: Point, d: Point) -> float:
    if _cross(a, b, c, d) is not None:
        return 0.0
    return min(_point_segment(a, c, d), _point_segment(b, c, d), _point_segment(c, a, b), _point_segment(d, a, b))


def _inside(p: Point, rings: list[Ring]) -> bool:
    found = False
    for a, b in _edges(rings):
        if (a[1] > p[1]) != (b[1] > p[1]) and p[0] < (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0]:
            found = not found
    return found


def is_simple(ring: Ring) -> bool:
    n = len(ring)
    edges = _edges([ring])
    return not any(_segment_distance(*edges[i], *edges[j]) < 0.005 for i in range(n) for j in range(i + 2, n) if not (i == 0 and j == n - 1))


def keeps_margin(ring: Ring, rings: list[Ring], margin: float) -> bool:
    """O contorno inteiro fica dentro do imóvel, a pelo menos `margin` metros da divisa."""
    if not _inside(ring[0], rings):
        return False
    border = _edges(rings)
    for a, b in _edges([ring]):
        x0, x1 = min(a[0], b[0]) - margin, max(a[0], b[0]) + margin
        y0, y1 = min(a[1], b[1]) - margin, max(a[1], b[1]) + margin
        for c, d in border:
            if (c[0] < x0 and d[0] < x0) or (c[0] > x1 and d[0] > x1) or (c[1] < y0 and d[1] < y0) or (c[1] > y1 and d[1] > y1):
                continue
            if _segment_distance(a, b, c, d) < margin:
                return False
    return not any(_inside(hole[0], [ring]) for hole in rings if hole)  # buraco do imóvel no meio da gleba


def shared_area(base: Ring, others: list[Ring]) -> float:
    """Área de `base` que também está em algum dos outros (sem contar duas vezes), em m²."""
    if not others:
        return 0.0
    low, high = min(p[1] for p in base), max(p[1] for p in base)
    groups = [[(a, b) for a, b in _edges([ring]) if min(a[1], b[1]) < high and max(a[1], b[1]) > low] for ring in [base, *others]]
    every = [edge for group in groups for edge in group]
    cuts = {low, high}
    for i, (a, b) in enumerate(every):
        cuts.update(y for y in (a[1], b[1]) if low < y < high)
        for c, d in every[i + 1:]:
            t = _cross(a, b, c, d)
            if t is not None:
                y = a[1] + (b[1] - a[1]) * t
                if low < y < high:
                    cuts.add(y)

    def spans(group: list[tuple[Point, Point]], y: float) -> list[tuple[float, float]]:
        xs = sorted(a[0] + (b[0] - a[0]) * (y - a[1]) / (b[1] - a[1]) for a, b in group if (a[1] > y) != (b[1] > y))
        return list(zip(xs[::2], xs[1::2]))

    total = 0.0
    levels = sorted(cuts)
    for y0, y1 in zip(levels, levels[1:]):
        if y1 - y0 < 1e-7:
            continue
        y = (y0 + y1) / 2
        covered = sorted(span for group in groups[1:] for span in spans(group, y))
        for left, right in spans(groups[0], y):
            for start, end in covered:
                start, end = max(start, left), min(end, right)
                if end > start:
                    total += (end - start) * (y1 - y0)
                    left = end
    return total


def _ring_ha(coords: list[list[float]]) -> float:
    return area_analysis._ring_area_m2(coords) / 10000


# --------------------------------------------------------------------------- leitura do que a tela manda

def _coords(value: Any, limit: int, message: str) -> list[list[float]]:
    """Anel [lon, lat] fechado, com 11 casas (o que o Banco Central pede)."""
    points: list[list[float]] = []
    try:
        for p in value:
            lon, lat = round(float(p[0]), 11), round(float(p[1]), 11)
            if not (math.isfinite(lon) and math.isfinite(lat) and abs(lon) <= 180 and abs(lat) <= 90):
                raise ValueError
            if not points or points[-1] != [lon, lat]:
                points.append([lon, lat])
    except (TypeError, ValueError, IndexError, KeyError) as exc:
        raise AreaRecordError(message) from exc
    if len(points) > 1 and points[0] == points[-1]:
        points.pop()
    if len(points) < 3 or len(points) >= limit:
        raise AreaRecordError(message)
    return [*points, points[0]]


def _plane(geometry: dict) -> tuple[Plane, list[Ring]]:
    west, south, east, north = area_analysis.geometry_bounds(geometry)
    plane = Plane((west + east) / 2, (south + north) / 2)
    return plane, [plane.ring(ring) for polygon in geometry["coordinates"] for ring in polygon]


def _perimeter(prop: AreaProperty) -> dict:
    if not prop.geometry:
        raise AreaRecordError("Este imóvel está sem perímetro. Informe o perímetro em Imóveis para criar glebas.")
    return area_analysis.normalize_geometry(prop.geometry)


def perimeter_key(geometry: dict) -> str:
    from app.services.sisgeo_saved import geometry_key

    return geometry_key(geometry)


def _choice(value: Any, options: tuple[int, ...], default: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return default
    return number if number in options else default


def _drawing(value: Any, kind: str) -> dict:
    raw = value if isinstance(value, dict) else {}
    points = []
    for p in (raw.get("points") or [])[:300]:
        try:
            lon, lat = round(float(p[0]), 11), round(float(p[1]), 11)
        except (TypeError, ValueError, IndexError, KeyError):
            continue
        if math.isfinite(lon) and math.isfinite(lat):
            points.append([lon, lat])
    out: dict[str, Any] = {"points": points, "follow": bool(raw.get("follow", True))}
    if kind == "cerca":
        out["width"] = _choice(raw.get("width"), WIDTHS, 1)
        out["loop"] = bool(raw.get("loop"))
    return out


# --------------------------------------------------------------------------- cadastro

def list_glebas(db: Session, scope: Any, prop: AreaProperty) -> list[AreaGleba]:
    return _org_filter(db.query(AreaGleba), AreaGleba, scope).filter(AreaGleba.property_id == prop.id).order_by(AreaGleba.id).all()


def get_gleba(db: Session, scope: Any, gleba_id: Any) -> AreaGleba:
    try:
        number = int(gleba_id)
    except (TypeError, ValueError):
        number = 0
    found = _org_filter(db.query(AreaGleba), AreaGleba, scope).filter(AreaGleba.id == number).first() if number else None
    if found is None:
        raise AreaRecordError("Não achei essa gleba. Atualize a página.")
    return found


def save_gleba(db: Session, scope: Any, prop_id: Any, data: dict, user_email: str = "") -> AreaGleba:
    prop = get_property(db, scope, prop_id)
    if prop is None:
        raise AreaRecordError("Não achei esse imóvel. Atualize a página.")
    current = get_gleba(db, scope, data["id"]) if data.get("id") else None
    if current is not None and current.property_id != prop.id:
        raise AreaRecordError("Não achei essa gleba. Atualize a página.")
    if current is not None and current.sent_at:
        raise AreaRecordError("Esta gleba já foi enviada ao banco. Para mudar, faça uma cópia.")
    others = [g for g in list_glebas(db, scope, prop) if current is None or g.id != current.id]
    if current is None and len(others) >= MAX_GLEBAS:
        raise AreaRecordError(f"Cada imóvel aceita até {MAX_GLEBAS} glebas.")

    kind = "cerca" if data.get("kind") == "cerca" else "area"
    name = _clean(data.get("name"), 60)
    description = _clean(data.get("description"), 80)
    if not name:
        raise AreaRecordError("Dê um nome para a gleba.")
    if not description:
        raise AreaRecordError("Escreva a descrição. O banco pede esse campo.")
    document = digits(data.get("beneficiary_document"))
    if document and len(document) not in (11, 14):
        raise AreaRecordError("Confira o CPF ou CNPJ do beneficiário. O CPF tem 11 números e o CNPJ tem 14.")
    incra = digits(data.get("incra_code"))
    if incra and len(incra) != 13:
        raise AreaRecordError("O código do INCRA tem 13 números. Confira no CCIR.")

    perimeter = _perimeter(prop)
    margin = _choice(data.get("margin_m"), MARGINS, 5)
    coords = _coords(data.get("ring"), MAX_POINTS, f"O contorno precisa de 3 cantos ou mais e no máximo {MAX_POINTS} pontos.")
    plane, rings = _plane(perimeter)
    ring = plane.ring(coords)
    if not is_simple(ring):
        raise AreaRecordError("O traço da gleba cruza ele mesmo. Ajuste os cantos.")
    if not keeps_margin(ring, rings, margin - SLACK_M):
        raise AreaRecordError(f"A gleba passou da margem de {margin} m por dentro da divisa. Ajuste o contorno.")
    if kind == "area":
        taken = [g for g in others if g.kind == "area" and shared_area(ring, [plane.ring(g.geometry["coordinates"][0])]) > OVERLAP_M2]
        if taken:
            raise AreaRecordError(f"A gleba repete área da gleba {taken[0].name}. Afaste os cantos.")
    holes = []
    if kind == "area":
        for part in (data.get("uncultivated") or [])[:30]:
            holes.append(_coords(part, 101, "Não consegui ler uma das partes sem lavoura. Marque de novo."))
    area = _ring_ha(coords)
    # Desconta só o que cai dentro da gleba, sem contar duas vezes a parte repetida.
    uncultivated = min(area, shared_area(ring, [plane.ring(h) for h in holes]) / 10000)
    if holes and round(area - uncultivated, 2) <= 0:
        raise AreaRecordError("A parte sem lavoura ocupa a gleba inteira. Confira o que foi marcado.")

    item = current or AreaGleba(organization_id=_org(scope), property_id=prop.id, created_by=user_email)
    item.kind, item.name, item.description = kind, name, description
    item.geometry = {"type": "Polygon", "coordinates": [coords]}
    item.uncultivated, item.drawing, item.margin_m = holes, _drawing(data.get("drawing"), kind), margin
    item.area_ha, item.uncultivated_ha = round(area, 4), round(uncultivated, 4)
    item.length_m = None
    if kind == "cerca":
        try:
            item.length_m = round(max(0.0, min(1e6, float(data.get("length_m") or 0))), 1)
        except (TypeError, ValueError):
            item.length_m = 0.0
    item.beneficiary_name, item.beneficiary_document, item.incra_code = _clean(data.get("beneficiary_name"), 160), document, incra
    item.perimeter_key = perimeter_key(perimeter)
    db.add(item)
    db.flush()
    return item


def mark_sent(db: Session, scope: Any, gleba_id: Any, sent: bool) -> AreaGleba:
    item = get_gleba(db, scope, gleba_id)
    if sent and item.sent_at is None:
        from zoneinfo import ZoneInfo

        item.sent_at = datetime.now(ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)
    elif not sent:
        item.sent_at = None
    db.flush()
    return item


def delete_gleba(db: Session, scope: Any, gleba_id: Any) -> None:
    item = get_gleba(db, scope, gleba_id)
    if item.sent_at:
        raise AreaRecordError("Esta gleba já foi enviada ao banco. Desfaça o envio antes de excluir.")
    db.delete(item)
    db.flush()


def delete_for_property(db: Session, prop_id: int) -> None:
    db.query(AreaGleba).filter(AreaGleba.property_id == prop_id).delete(synchronize_session=False)


def counts(db: Session, scope: Any) -> dict[int, int]:
    from sqlalchemy import func

    return dict(_org_filter(db.query(AreaGleba.property_id, func.count(AreaGleba.id)), AreaGleba, scope).group_by(AreaGleba.property_id).all())


def _still_fits(item: AreaGleba, key: str, plane: Plane, rings: list[Ring]) -> bool:
    """O perímetro do imóvel pode ter sido trocado depois de a gleba ser salva."""
    return item.perimeter_key == key or keeps_margin(plane.ring(item.geometry["coordinates"][0]), rings, item.margin_m - SLACK_M)


def gleba_dict(g: AreaGleba, fits: bool = True) -> dict:
    return {
        "id": g.id, "kind": g.kind, "name": g.name, "description": g.description, "ring": g.geometry["coordinates"][0],
        "uncultivated": g.uncultivated or [], "drawing": g.drawing or {}, "margin_m": g.margin_m,
        "area_ha": round(g.area_ha, 2), "uncultivated_ha": round(g.uncultivated_ha or 0, 2), "length_m": g.length_m,
        "beneficiary_name": g.beneficiary_name or "", "beneficiary_document": g.beneficiary_document or "",
        "beneficiary_label": fmt_document(g.beneficiary_document or ""), "incra_code": g.incra_code or "",
        "sent_at": g.sent_at.strftime("%d/%m/%Y") if g.sent_at else "", "fits": fits,
    }


def client_glebas(db: Session, scope: Any, client_id: int) -> list[dict]:
    """As glebas de todos os imóveis de um cliente, sem os contornos: a lista só mostra; o desenho fica na página do imóvel."""
    out = []
    from app.services.area_cessions import usable_property_ids

    ids = usable_property_ids(db, scope, client_id)  # dele, em condomínio ou cedido a ele por contrato em vigor
    for prop in _org_filter(db.query(AreaProperty), AreaProperty, scope).filter(AreaProperty.id.in_(ids)).order_by(AreaProperty.name, AreaProperty.id):
        items = list_glebas(db, scope, prop)
        if not items or not prop.geometry:
            continue
        perimeter = area_analysis.normalize_geometry(prop.geometry)
        plane, rings = _plane(perimeter)
        key = perimeter_key(perimeter)
        for g in items:
            row = gleba_dict(g, _still_fits(g, key, plane, rings))
            out.append({**{k: v for k, v in row.items() if k not in ("ring", "uncultivated", "drawing")}, "property_id": prop.id})
    return out


def overview(db: Session, scope: Any, prop: AreaProperty) -> dict:
    """Tudo o que a tela precisa: imóvel, beneficiário padrão, perímetro e glebas."""
    from app.services.area_cessions import active_lessee

    # imóvel cedido: quem toma o crédito é quem usa o imóvel, não o proprietário
    client = active_lessee(db, scope, prop) or (db.get(AreaClient, prop.client_id) if prop.client_id else None)
    items = list_glebas(db, scope, prop)
    perimeter = area_analysis.normalize_geometry(prop.geometry) if prop.geometry else None
    glebas = []
    if perimeter:
        plane, rings = _plane(perimeter)
        key = perimeter_key(perimeter)
        glebas = [gleba_dict(g, _still_fits(g, key, plane, rings)) for g in items]
    incra = next((g.incra_code for g in reversed(items) if g.incra_code), "")
    ccir = digits(prop.ccir_number)
    return {
        "property": {
            "id": prop.id, "name": prop.name, "car_number": prop.car_number or "", "geometry": perimeter,
            "from_car": (prop.geometry_source or "").upper().startswith("CAR"),
            "area_ha": area_analysis.geometry_area_ha(perimeter) if perimeter else None,
            "incra_code": incra or (ccir if len(ccir) == 13 else ""),
        },
        "client": {"name": client.name, "document": client.document or "", "label": fmt_document(client.document or "")} if client else None,
        "glebas": glebas,
    }


# --------------------------------------------------------------------------- arquivos

def kml(g: AreaGleba) -> tuple[str, bytes]:
    """Um arquivo, uma gleba, um contorno só: é o que o GeoMapa Rural lê."""
    coords = [list(p) for p in g.geometry["coordinates"][0]]
    if sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(coords, coords[1:])) < 0:
        coords.reverse()
    points = " ".join(f"{lon:.11f},{lat:.11f},0" for lon, lat in coords)
    body = (
        '<?xml version="1.0" encoding="UTF-8"?>\n<kml xmlns="http://www.opengis.net/kml/2.2"><Document>'
        f"<name>{area_analysis._xml(g.name)}</name><Placemark><name>{area_analysis._xml(g.name)}</name>"
        f"<description>{area_analysis._xml(g.description)}</description>"
        f"<Polygon><outerBoundaryIs><LinearRing><coordinates>{points}</coordinates></LinearRing></outerBoundaryIs></Polygon>"
        "</Placemark></Document></kml>"
    )
    plain = unicodedata.normalize("NFD", g.name).encode("ascii", "ignore").decode().lower()
    slug = re.sub(r"[^a-z0-9]+", "-", plain).strip("-")[:60] or str(g.id)
    return f"gleba-{slug}.kml", body.encode("utf-8")


def _lines(data: bytes, gpx: bool) -> list[list[list[float]]]:
    """Linhas do arquivo: trilhas e rotas do GPX ou LineString do KML."""
    if b"<!DOCTYPE" in data[:2000] or b"<!ENTITY" in data:
        raise AreaRecordError("O arquivo está com erro de formato.")
    try:
        root = ElementTree.fromstring(data)
    except ElementTree.ParseError as exc:
        raise AreaRecordError("O arquivo está com erro de formato.") from exc
    out = []
    for element in root.iter():
        tag = element.tag.rsplit("}", 1)[-1]
        line = []
        if gpx and tag in ("trkseg", "rte"):
            pairs = [(p.get("lon"), p.get("lat")) for p in element if p.tag.rsplit("}", 1)[-1] in ("trkpt", "rtept")]
        elif not gpx and tag == "LineString":
            text = next((c.text or "" for c in element.iter() if c.tag.endswith("coordinates")), "")
            pairs = [tuple(chunk.split(",")[:2]) for chunk in text.split() if "," in chunk]
        else:
            continue
        for lon, lat in pairs:
            try:
                line.append([float(lon), float(lat)])
            except (TypeError, ValueError):
                continue
        if len(line) > 1:
            out.append(line)
    return out


def _thin(line: Ring, tolerance: float) -> list[int]:
    """Douglas-Peucker sem recursão: índices dos pontos que ficam."""
    keep, stack = {0, len(line) - 1}, [(0, len(line) - 1)]
    while stack:
        first, last = stack.pop()
        far, index = tolerance, None
        for i in range(first + 1, last):
            distance = _point_segment(line[i], line[first], line[last])
            if distance > far:
                far, index = distance, i
        if index is not None:
            keep.add(index)
            stack += [(first, index), (index, last)]
    return sorted(keep)


def _reduce(coords: list[list[float]], limit: int) -> list[list[float]]:
    plane = Plane(coords[0][0], coords[0][1])
    line = [((p[0] - plane.lon0) * plane.kx, (p[1] - plane.lat0) * plane.ky) for p in coords]
    tolerance = GPS_TOLERANCE_M
    while True:
        kept = _thin(line, tolerance)
        if len(kept) <= limit:
            return [coords[i] for i in kept]
        tolerance *= 1.4


def parse_file(filename: str, data: bytes, fence: bool = False) -> dict:
    """Lê KML, KMZ, GPX ou .zip. Devolve os cantos para a pessoa conferir no mapa: {'kind': 'area'|'cerca', 'points': [...]}."""
    name = (filename or "").lower()
    if not data:
        raise AreaRecordError("O arquivo está vazio.")
    if len(data) > area_analysis.MAX_UPLOAD_BYTES:
        raise AreaRecordError("O arquivo passa de 8 MB. Envie só a gleba.")
    if name.endswith((".kmz", ".zip")):
        try:
            archive = zipfile.ZipFile(io.BytesIO(data))
            inner = next((i for i in archive.infolist() if i.filename.lower().endswith((".kml", ".gpx")) and not i.filename.startswith("__MACOSX")), None)
            if inner is not None:
                if inner.file_size > 4 * area_analysis.MAX_UPLOAD_BYTES:
                    raise AreaRecordError("O arquivo compactado é grande demais. Envie só a gleba.")
                return parse_file(inner.filename, archive.read(inner)[: area_analysis.MAX_UPLOAD_BYTES], fence)
        except (zipfile.BadZipFile, RuntimeError) as exc:
            raise AreaRecordError("O arquivo compactado está corrompido.") from exc
    lines = _lines(data, name.endswith(".gpx")) if name.endswith((".gpx", ".kml")) else []
    polygon = None
    if not name.endswith(".gpx"):
        try:
            shape = area_analysis.normalize_geometry(area_analysis.parse_upload(filename, data))
            polygon = max((p[0] for p in shape["coordinates"]), key=_ring_ha)
        except area_analysis.AreaAnalysisError as exc:
            if not lines:
                raise AreaRecordError(str(exc)) from exc
    if polygon is not None:
        points = _reduce(polygon, 90) if len(polygon) > 90 else polygon
        return {"kind": "cerca" if fence else "area", "points": points if fence else points[:-1], "loop": fence}
    if not lines:
        raise AreaRecordError("Não achei trilha nem área nesse arquivo. Exporte a trilha do GPS em GPX ou KML.")
    line = max(lines, key=lambda item: len(item))
    plane = Plane(*line[0])
    closed = len(line) > 3 and math.hypot((line[-1][0] - line[0][0]) * plane.kx, (line[-1][1] - line[0][1]) * plane.ky) < 30
    if closed and not fence:  # volta completa na lavoura: vira área
        points = _reduce([*line[:-1], line[0]], 90)[:-1]
        if len(points) >= 3:
            return {"kind": "area", "points": points, "loop": False}
    return {"kind": "cerca", "points": _reduce(line, 45), "loop": False}


def parse_payload(raw: str) -> dict:
    try:
        data = json.loads(raw or "")
    except ValueError as exc:
        raise AreaRecordError("Não consegui ler a gleba enviada. Tente de novo.") from exc
    if not isinstance(data, dict):
        raise AreaRecordError("Não consegui ler a gleba enviada. Tente de novo.")
    return data
