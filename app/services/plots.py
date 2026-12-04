"""Setores: regras usadas pelo web e pelo app (nome único, contorno válido, inclusão na safra).

Nada aqui faz commit: quem chama decide a transação (o web pelas rotas, o app pelo envio da fila).
"""

from __future__ import annotations

import json
import math
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models import CropSeason, Plot

SEASON_AREA_UNITS = {"ha": ("Hectares (ha)", 1.0), "m2": ("Metros quadrados (m²)", 0.0001), "alq": ("Alqueire mineiro (4,84 ha)", 4.84), "alq_sp": ("Alqueire paulista (2,42 ha)", 2.42)}
MAX_BOUNDARY_POINTS = 2000


class BoundaryError(ValueError):
    """Contorno recusado, com a mensagem pronta para o usuário."""


def plot_name_taken(db: Session, farm_id: int, name: str, exclude_id: int | None = None) -> bool:
    query = db.query(Plot.id).filter(Plot.farm_id == farm_id, func.lower(Plot.name) == (name or "").strip().lower())
    if exclude_id:
        query = query.filter(Plot.id != exclude_id)
    return query.first() is not None


def season_area_from_plots(plots, unit: str) -> float:
    hectares = sum(float(plot.area_hectares or 0) for plot in plots)
    return round(hectares / SEASON_AREA_UNITS.get(unit, SEASON_AREA_UNITS["ha"])[1], 2)


def _crosses(a, b, c, d) -> bool:
    def side(p, q, r) -> float:
        return (q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0])

    d1, d2, d3, d4 = side(c, d, a), side(c, d, b), side(a, b, c), side(a, b, d)
    return ((d1 > 0) != (d2 > 0)) and ((d3 > 0) != (d4 > 0)) and 0 not in (d1, d2, d3, d4)


def ring_self_intersects(ring: list[tuple[float, float]]) -> bool:
    """True quando dois lados não vizinhos do anel (aberto, sem repetir o primeiro ponto) se cruzam."""
    n = len(ring)
    for i in range(n):
        for j in range(i + 2, n):
            if i == 0 and j == n - 1:
                continue
            if _crosses(ring[i], ring[(i + 1) % n], ring[j], ring[(j + 1) % n]):
                return True
    return False


def clean_boundary(value: Any) -> str:
    """Valida o contorno vindo do app e devolve o GeoJSON no formato que o web grava: um ``Polygon`` com um anel
    fechado de ``[lng, lat]``. Levanta ``BoundaryError`` com a explicação."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise BoundaryError("O contorno do setor não foi entendido. Desenhe de novo.") from None
    if not isinstance(value, dict) or value.get("type") != "Polygon":
        raise BoundaryError("O contorno do setor não foi entendido. Desenhe de novo.")
    rings = value.get("coordinates")
    if not isinstance(rings, list) or len(rings) != 1 or not isinstance(rings[0], list):
        raise BoundaryError("O contorno do setor precisa ser uma área só, sem buracos.")
    ring: list[tuple[float, float]] = []
    for point in rings[0]:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            raise BoundaryError("O contorno do setor tem um ponto inválido. Desenhe de novo.")
        try:
            lng, lat = float(point[0]), float(point[1])
        except (TypeError, ValueError):
            raise BoundaryError("O contorno do setor tem um ponto inválido. Desenhe de novo.") from None
        if not (math.isfinite(lng) and math.isfinite(lat) and -180 <= lng <= 180 and -90 <= lat <= 90):
            raise BoundaryError("O contorno do setor tem um ponto fora do mapa. Desenhe de novo.")
        pair = (round(lng, 7), round(lat, 7))
        if not ring or ring[-1] != pair:
            ring.append(pair)
    if len(ring) > 1 and ring[0] == ring[-1]:
        ring.pop()
    if len(ring) < 3:
        raise BoundaryError("Marque pelo menos 3 cantos para fechar o contorno.")
    if len(ring) > MAX_BOUNDARY_POINTS:
        raise BoundaryError("O contorno tem pontos demais. Refaça com menos cantos.")
    if ring_self_intersects(ring):
        raise BoundaryError("As linhas do contorno se cruzam. Ajuste os pontos e envie de novo.")
    return json.dumps({"type": "Polygon", "coordinates": [[[x, y] for x, y in ring + [ring[0]]]]})


def include_plot_in_season(db: Session, season: CropSeason, plot: Plot) -> bool:
    """Coloca o setor na safra (se ela não estiver encerrada) e refaz a área dela, como o assistente do web."""
    from app.models.crop_season import crop_season_plots
    from app.services.forms import planting_for_season

    if season.farm_id != plot.farm_id or season.status == "encerrada":
        return False
    if plot not in season.plots:
        season.plots.append(plot)
        area = season_area_from_plots(season.plots, season.area_unit or "ha")
        if area > 0:
            season.cultivated_area = area
        db.flush()
        planting = planting_for_season(plot, season.start_date, season.end_date)
        db.execute(crop_season_plots.update()
                   .where(crop_season_plots.c.season_id == season.id, crop_season_plots.c.plot_id == plot.id)
                   .values(planting_id=planting.id if planting else None))
    return True
