"""Alertas de desmatamento do MapBiomas Alerta (API GraphQL oficial, v2).

A conta é gratuita e o acesso é por e-mail e senha (mutation signIn), que devolve um token. Cada novo login
invalida o token anterior: por isso o token fica guardado na memória e só é renovado quando a API o recusa.
Sem MAPBIOMAS_ALERTA_EMAIL e MAPBIOMAS_ALERTA_PASSWORD a base simplesmente não aparece na tela.

Dados sob licença CC BY 4.0: sempre mostrar o crédito (CREDIT) e o link do laudo do alerta.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from app.core.config import get_settings

logger = logging.getLogger(__name__)

ENDPOINT = "https://plataforma.alerta.mapbiomas.org/api/v2/graphql"
REPORT_URL = "https://plataforma.alerta.mapbiomas.org/alerta/{code}"
CREDIT = "MapBiomas Alerta · CC BY 4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/deed.pt-br"
CACHE_TTL = timedelta(days=7)  # os alertas são publicados por semana
PAGE_SIZE = 100
MAX_PAGES = 10
LOGIN_PAUSE_S = 600  # login recusado: espera antes de insistir, para não bloquear a conta
_FIELDS = ("alertCode areaHa detectedAt publishedAt sources crossedDeforestationAuthorizationsArea geometryWkt")

_lock = threading.Lock()
_session: dict[str, Any] = {"token": "", "refused_at": 0.0}


class MapbiomasError(RuntimeError):
    pass


class _TokenRefused(MapbiomasError):
    pass


def SessionLocal():  # noqa: N802 — trocado nos testes
    from app.db.session import SessionLocal as factory

    return factory()


def configured() -> bool:
    settings = get_settings()
    return bool(settings.mapbiomas_alerta_email and settings.mapbiomas_alerta_password)


def _post(client: httpx.Client, query: str, variables: dict[str, Any] | None = None, token: str = "") -> dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    response = client.post(ENDPOINT, json={"query": query, "variables": variables or {}}, headers=headers)
    if response.status_code == 401:
        raise _TokenRefused("token recusado")
    response.raise_for_status()
    payload = response.json()
    errors = payload.get("errors") or []
    if errors:
        message = " ".join(str(e.get("message") or "") for e in errors if isinstance(e, dict))
        if "token" in message.lower():
            raise _TokenRefused("token recusado")
        raise MapbiomasError(message[:200] or "erro na consulta")
    return payload.get("data") or {}


def _login(client: httpx.Client, refused: str = "") -> str:
    """Devolve o token guardado; entra de novo se não houver ou se o guardado for o que a API recusou."""
    with _lock:
        if _session["token"] and _session["token"] != refused:
            return _session["token"]
        if time.monotonic() - _session["refused_at"] < LOGIN_PAUSE_S and _session["refused_at"]:
            raise MapbiomasError("login recusado há pouco")
        settings = get_settings()
        _session["token"] = ""
        try:
            data = _post(client, "mutation($email: String!, $password: String!) { signIn(email: $email, password: $password) { token } }",
                         {"email": settings.mapbiomas_alerta_email, "password": settings.mapbiomas_alerta_password})
        except httpx.HTTPError:
            raise  # fora do ar não é senha errada: pode tentar de novo na próxima consulta
        except MapbiomasError as exc:
            _session["refused_at"] = time.monotonic()
            logger.warning("MapBiomas Alerta recusou o login; confira MAPBIOMAS_ALERTA_EMAIL e MAPBIOMAS_ALERTA_PASSWORD")
            raise MapbiomasError("login recusado") from exc
        token = str((data.get("signIn") or {}).get("token") or "")
        if not token:
            _session["refused_at"] = time.monotonic()
            raise MapbiomasError("login sem token")
        _session.update(token=token, refused_at=0.0)
        return token


def _query(client: httpx.Client, query: str) -> dict[str, Any]:
    token = _login(client)
    try:
        return _post(client, query, token=token)
    except _TokenRefused:
        return _post(client, query, token=_login(client, refused=token))


def normalize_car(value: Any) -> str:
    """"BA 2920205 D292…" ou com pontos → BA-2920205-D292FA9F… (formato da API). Vazio se não for um CAR."""
    text = re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
    match = re.fullmatch(r"([A-Z]{2})(\d{7})([A-F0-9]{32})", text)
    return "-".join(match.groups()) if match else ""


def _pages(client: httpx.Client, where: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for page in range(1, MAX_PAGES + 1):
        data = _query(client, f"{{ alerts({where}, page: {page}, limit: {PAGE_SIZE}) {{ metadata {{ totalPages }} collection {{ {_FIELDS} }} }} }}")
        alerts = data.get("alerts")
        if not isinstance(alerts, dict):
            raise MapbiomasError("resposta sem alertas")
        out += [a for a in alerts.get("collection") or [] if isinstance(a, dict)]
        if page >= int((alerts.get("metadata") or {}).get("totalPages") or 1):
            return out
    raise MapbiomasError("alertas demais para o perímetro")  # nunca mostrar lista cortada como se fosse completa


def parse_wkt(text: Any) -> dict[str, Any] | None:
    """POLYGON ou MULTIPOLYGON (WGS84) → GeoJSON MultiPolygon."""
    polygons = []
    for body in re.findall(r"\(\s*(\([^()]*\)(?:\s*,\s*\([^()]*\))*)\s*\)", str(text or "")):
        rings = []
        for ring in re.findall(r"\(([^()]*)\)", body):
            try:
                points = [[float(n) for n in pair.split()[:2]] for pair in ring.split(",") if pair.strip()]
            except ValueError:
                return None
            if len(points) >= 4 and all(len(p) == 2 for p in points):
                rings.append(points)
        if rings:
            polygons.append(rings)
    return {"type": "MultiPolygon", "coordinates": polygons} if polygons else None


def date_label(value: Any) -> str:
    text = str(value or "")[:10]
    match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", text)
    return f"{match[3]}/{match[2]}/{match[1]}" if match else text


def _clean(raw: dict[str, Any]) -> dict[str, Any]:
    geometry = parse_wkt(raw.get("geometryWkt"))
    code = str(raw.get("alertCode") or "").strip()
    if geometry is None or not code.isdigit():
        raise MapbiomasError("alerta sem contorno")
    return {"code": code, "total_ha": float(raw.get("areaHa") or 0), "detected": date_label(raw.get("detectedAt")),
            "authorized_ha": float(raw.get("crossedDeforestationAuthorizationsArea") or 0),
            "sources": [str(s) for s in raw.get("sources") or []][:6], "geometry": geometry}


def _cache_get(key: str) -> tuple[list[dict[str, Any]], str] | None:
    from app.models.area_cache import MapbiomasAlertCache

    try:
        with SessionLocal() as db:
            row = db.get(MapbiomasAlertCache, key)
            if row is None:
                return None
            when = row.fetched_at if row.fetched_at.tzinfo else row.fetched_at.replace(tzinfo=timezone.utc)
            return (row.payload, when.isoformat(timespec="seconds")) if datetime.now(timezone.utc) - when < CACHE_TTL else None
    except Exception:  # noqa: BLE001 — sem o cache a consulta segue direto na API
        logger.exception("Cache dos alertas do MapBiomas indisponível")
        return None


def _cache_put(key: str, alerts: list[dict[str, Any]], when: datetime) -> None:
    from app.models.area_cache import MapbiomasAlertCache

    try:
        with SessionLocal() as db:
            db.query(MapbiomasAlertCache).filter(MapbiomasAlertCache.fetched_at < when - CACHE_TTL).delete()
            db.merge(MapbiomasAlertCache(key=key, payload=alerts, fetched_at=when))
            db.commit()
    except Exception:  # noqa: BLE001
        logger.exception("Não consegui guardar os alertas do MapBiomas")


def alerts_near(client: httpx.Client, bounds: tuple[float, float, float, float], car: str = "") -> tuple[list[dict[str, Any]], str]:
    """Alertas no retângulo do perímetro (e os ligados ao CAR). Devolve a lista e quando foi consultada."""
    west, south, east, north = (round(v, 5) for v in bounds)
    car = normalize_car(car)
    key = hashlib.sha256(json.dumps([west, south, east, north, car]).encode()).hexdigest()
    cached = _cache_get(key)
    if cached is not None:
        return cached
    # A documentação não diz a ordem do boundingBox. A ordem trocada cai no oceano e volta vazia; por isso as duas são
    # consultadas, para uma mudança na API não virar um "nada consta" falso. O contorno é conferido depois, na grade.
    wheres = [f"boundingBox: [{west}, {south}, {east}, {north}]", f"boundingBox: [{south}, {west}, {north}, {east}]"]
    found: dict[str, dict[str, Any]] = {}
    answered, last = 0, None
    for where in wheres:
        try:
            for raw in _pages(client, where):
                alert = _clean(raw)
                found[alert["code"]] = alert
            answered += 1
        except (_TokenRefused, httpx.HTTPError):
            raise
        except MapbiomasError as exc:
            last = exc
    if not answered:
        raise last or MapbiomasError("sem resposta")
    if car:
        for raw in _pages(client, f'propertyCodes: ["{car}"]'):
            alert = _clean(raw)
            found[alert["code"]] = alert
    alerts = sorted(found.values(), key=lambda a: -a["total_ha"])
    now = datetime.now(timezone.utc)
    _cache_put(key, alerts, now)
    return alerts, now.isoformat(timespec="seconds")
