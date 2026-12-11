"""Clima típico do perímetro: médias mensais de 1991 a 2020 do TerraClimate (Google Earth Engine).

Uma só consulta ao Earth Engine (getRegion no centro do imóvel) traz a série mensal; as médias
saem aqui. A grade do TerraClimate tem ~4 km, então um ponto representa bem o imóvel.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from statistics import median
from typing import Any

import httpx

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

ASSET = "IDAHO_EPSCOR/TERRACLIMATE"
BANDS = ("pr", "tmmx", "tmmn", "pet", "def")
SCALE_M = 4638.3
YEARS = (1991, 2020)
SOURCE = "TerraClimate (Universidade de Idaho) · médias mensais de 1991 a 2020, grade de ~4 km, via Google Earth Engine"
NOTE = "É o clima típico da região (média de 30 anos), não a previsão do ano. A falta de água vem do balanço de água no solo do próprio TerraClimate."
MONTHS = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]
SHORT = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
DRY_MM = 60.0  # mês seco (critério de Köppen)


def _point(geometry: dict[str, Any]) -> tuple[float, float]:
    west, south, east, north = aa.geometry_bounds(geometry)
    return (west + east) / 2, (south + north) / 2


def _expression(lon: float, lat: float) -> dict[str, Any]:
    collection = {"functionInvocationValue": {"functionName": "ImageCollection.load", "arguments": {"id": {"constantValue": ASSET}}}}
    point = {"functionInvocationValue": {"functionName": "GeometryConstructors.Point", "arguments": {"coordinates": {"constantValue": [lon, lat]}}}}
    return {"result": "0", "values": {"0": {"functionInvocationValue": {
        "functionName": "ImageCollection.getRegion",
        "arguments": {"collection": collection, "geometry": point, "scale": {"constantValue": SCALE_M}},
    }}}}


def _fetch(lon: float, lat: float) -> list[list[Any]]:
    creds = aa._ee_credentials()
    if not creds:
        raise aa.AreaAnalysisError("O clima precisa do Google Earth Engine configurado.")
    project = aa._ee_project(creds)
    if not project:
        raise aa.AreaAnalysisError("O clima precisa do projeto do Google Earth Engine configurado.")
    try:
        response = httpx.post(f"{aa.EE_API}/projects/{project}/value:compute", headers=aa._ee_headers(creds),
                              json={"expression": _expression(lon, lat)}, timeout=60)
        response.raise_for_status()
        return response.json()["result"]
    except Exception as exc:
        detail = exc.response.text[:300] if isinstance(exc, httpx.HTTPStatusError) else str(exc)[:300]
        logger.warning("TerraClimate indisponível: %s", detail)
        raise aa.AreaAnalysisError("Não consegui buscar o clima agora. Tente de novo em alguns minutos.") from exc


def _range_label(months: list[int]) -> str:
    """Maior sequência de meses (dando a volta no ano), ex.: 'novembro a março'."""
    if not months:
        return ""
    if len(months) == 12:
        return "o ano todo"
    best: list[int] = []
    for start in months:
        if (start - 1) % 12 in months:
            continue
        run = [start]
        while (run[-1] + 1) % 12 in months and len(run) < 12:
            run.append((run[-1] + 1) % 12)
        if len(run) > len(best):
            best = run
    if len(best) == 1:
        return MONTHS[best[0]].lower()
    return f"{MONTHS[best[0]].lower()} a {MONTHS[best[-1]].lower()}"


def _climate_type(aridity: float) -> str:
    # Índice de aridez (chuva ÷ evapotranspiração), classes do PNUMA usadas na delimitação do Semiárido.
    if aridity < 0.2:
        return "Clima árido"
    if aridity < 0.5:
        return "Clima semiárido"
    if aridity < 0.65:
        return "Clima subúmido seco"
    if aridity < 1.0:
        return "Clima subúmido"
    return "Clima úmido"


def summarize(rows: list[list[Any]]) -> dict[str, Any]:
    if not rows or len(rows) < 2:
        raise aa.AreaAnalysisError("O mapa de clima não tem dados para esta área.")
    header = rows[0]
    col = {name: header.index(name) for name in ("time", *BANDS) if name in header}
    if len(col) < len(BANDS) + 1:
        raise aa.AreaAnalysisError("O mapa de clima veio sem as informações esperadas.")
    sums = [{b: 0.0 for b in BANDS} for _ in range(12)]
    counts = [0] * 12
    for row in rows[1:]:
        when = datetime.fromtimestamp(row[col["time"]] / 1000, tz=timezone.utc)
        if not YEARS[0] <= when.year <= YEARS[1]:
            continue
        values = [row[col[b]] for b in BANDS]
        if any(v is None for v in values):
            continue
        for b, v in zip(BANDS, values):
            sums[when.month - 1][b] += float(v)
        counts[when.month - 1] += 1
    if min(counts) == 0:
        raise aa.AreaAnalysisError("O mapa de clima não tem dados para esta área.")
    mean = [{b: sums[m][b] / counts[m] for b in BANDS} for m in range(12)]
    # Fatores de escala do catálogo (temperatura, evapotranspiração e déficit em décimos);
    # confere pela grandeza para não depender de como o valor chega.
    t_factor = 0.1 if median(m["tmmx"] for m in mean) > 70 else 1.0
    e_factor = 0.1 if sum(m["pet"] for m in mean) > 4000 else 1.0
    months = []
    for i, m in enumerate(mean):
        tmax, tmin = m["tmmx"] * t_factor, m["tmmn"] * t_factor
        months.append({
            "name": MONTHS[i], "short": SHORT[i], "rain": round(m["pr"]), "pet": round(m["pet"] * e_factor),
            "deficit": round(max(0.0, m["def"] * e_factor)), "tmax": round(tmax, 1), "tmin": round(tmin, 1), "tmean": round((tmax + tmin) / 2, 1),
        })
    rain_year = sum(m["rain"] for m in months)
    pet_year = sum(m["pet"] for m in months)
    deficit_year = sum(m["deficit"] for m in months)
    temp_mean = sum(m["tmean"] for m in months) / 12
    aridity = rain_year / pet_year if pet_year else 0.0
    dry = [i for i, m in enumerate(months) if m["rain"] < DRY_MM]
    wet = [i for i in range(12) if i not in dry]
    wet_share = 100.0 * sum(months[i]["rain"] for i in wet) / rain_year if rain_year else 0.0
    hot = max(range(12), key=lambda i: months[i]["tmax"])
    cold = min(range(12), key=lambda i: months[i]["tmin"])
    fmt0 = lambda v: aa._fmt(v, 0)  # noqa: E731
    if len(dry) >= 5:
        hint = (f"Chuva concentrada de {_range_label(wet)} e falta de água de {fmt0(deficit_year)} mm no ano. "
                "Lavoura de sequeiro só na estação chuvosa; fora dela, só com irrigação.")
    elif dry:
        hint = (f"Seca de {_range_label(dry)} ({len(dry)} {'mês' if len(dry) == 1 else 'meses'}), com falta de água de {fmt0(deficit_year)} mm no ano. "
                "Plante no começo das chuvas e planeje a irrigação para o período seco.")
    else:
        hint = f"Chuva bem distribuída no ano, com falta de água de {fmt0(deficit_year)} mm. Bom para lavoura de sequeiro."
    return {
        "months": months,
        "summary": {
            "rain_year": rain_year, "rain_label": f"{fmt0(rain_year)} mm",
            "temp_mean": round(temp_mean, 1), "temp_label": f"{aa._fmt(temp_mean, 1)} °C",
            "deficit_year": deficit_year, "deficit_label": f"{fmt0(deficit_year)} mm",
            "aridity": round(aridity, 2), "type": _climate_type(aridity),
        },
        "wet": {"months": len(wet), "label": _range_label(wet), "share": round(wet_share)},
        "dry": {"months": len(dry), "label": _range_label(dry)},
        "hottest": {"month": MONTHS[hot].lower(), "value": months[hot]["tmax"], "label": f"{aa._fmt(months[hot]['tmax'], 1)} °C"},
        "coldest": {"month": MONTHS[cold].lower(), "value": months[cold]["tmin"], "label": f"{aa._fmt(months[cold]['tmin'], 1)} °C"},
        "hint": hint,
    }


def analyze_climate(geometry: Any) -> dict[str, Any]:
    perimeter = aa.describe_perimeter(geometry, source="")
    lon, lat = _point(perimeter["geometry"])
    result = summarize(_fetch(lon, lat))
    west, south, east, north = aa.geometry_bounds(perimeter["geometry"])
    return {
        "area_ha": perimeter["area_ha"],
        **result,
        "period": "1991 a 2020",
        "classes": [],
        "overlays": [],
        "overlay_bounds": [[south, west], [north, east]],
        "source": SOURCE,
        "note": NOTE,
    }
