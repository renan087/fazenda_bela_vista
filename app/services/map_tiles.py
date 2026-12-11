"""Mapa-base do Google (Map Tiles API) na Análise de área: chave própria e controle de consumo.

As fotos vêm direto do Google para o navegador (sem passar pelo servidor, que não guarda
tiles). O navegador informa quantos tiles carregou; aqui somamos por dia no horário do
Pacífico, o mesmo em que o Google zera a cota diária. Passou do limite diário ou do mês,
ou o Google recusou por cota, a tela volta sozinha para o Esri até o dia seguinte.
"""

from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.models.map_tile_usage import MapTileUsage

PROVIDER = "google_map_tiles"
QUOTA_TZ = ZoneInfo("America/Los_Angeles")
MAX_REPORT = 5000  # um relatório do navegador nunca soma mais que isso


def _today() -> date:
    return datetime.now(QUOTA_TZ).date()


def _row(db: Session, day: date) -> MapTileUsage | None:
    return db.get(MapTileUsage, (day, PROVIDER))


def status(db: Session, *, include_key: bool = True) -> dict:
    settings = get_settings()
    key = (settings.google_map_tiles_api_key or "").strip()
    daily = max(int(settings.google_map_tiles_daily_limit or 0), 0)
    monthly = max(int(settings.google_map_tiles_monthly_limit or 0), 0)
    today = _today()
    row = _row(db, today)
    used_today = row.tiles if row else 0
    used_month = db.scalar(
        select(func.coalesce(func.sum(MapTileUsage.tiles), 0)).where(
            MapTileUsage.provider == PROVIDER, MapTileUsage.day >= today.replace(day=1), MapTileUsage.day <= today
        )
    ) or 0
    reason = ""
    if not key:
        reason = "sem_chave"
    elif row and row.blocked:
        reason = "cota_google"
    elif daily and used_today >= daily:
        reason = "limite_dia"
    elif monthly and used_month >= monthly:
        reason = "limite_mes"
    data = {
        "enabled": not reason,
        "reason": reason,
        "used_today": int(used_today),
        "daily_limit": daily,
        "used_month": int(used_month),
        "monthly_limit": monthly,
    }
    if include_key and not reason:
        data["key"] = key
    return data


def record(db: Session, tiles: int, blocked: bool = False) -> dict:
    tiles = min(max(int(tiles or 0), 0), MAX_REPORT)
    if tiles or blocked:
        today = _today()
        row = _row(db, today)
        if row is None:
            row = MapTileUsage(day=today, provider=PROVIDER, tiles=0, blocked=0)
            db.add(row)
        row.tiles = (row.tiles or 0) + tiles
        if blocked:
            row.blocked = 1
        db.commit()
    return status(db, include_key=False)
