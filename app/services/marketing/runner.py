"""Rodada do Marketing: acerta etapas dos clientes, anda com as réguas, testa assuntos (Piloto) e faz os envios da vez."""

from __future__ import annotations

import asyncio
import logging

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingSetting
from app.services.marketing import campaigns, customers, flows, messages, pilot
from app.services.marketing.common import now

logger = logging.getLogger(__name__)


def settings(db: Session) -> MarketingSetting:
    row = db.scalar(select(MarketingSetting).limit(1))
    if row is None:
        row = MarketingSetting(paused=False, weekly_limit=3, windows=[[6, 8], [18, 21]])
        db.add(row)
        db.flush()
    return row


def tick(db: Session) -> dict:
    """Uma rodada completa. Com a IA pausada só acerta as etapas (nada é preparado nem enviado)."""
    config = settings(db)
    summary = {"clientes": customers.sync(db)}
    if not config.paused:
        facts = customers.Facts(db)
        summary["reguas"] = flows.run(db, facts)
        try:
            summary["piloto"] = pilot.tick(db)
        except Exception:  # a IA fora do ar não pode travar os envios
            logger.exception("Falha no nível Piloto do Marketing")
        summary["envios"] = messages.send_due(db, config)
        campaigns.refresh_status(db)
    config.last_run_at = now()
    db.flush()
    return summary


def _tick_once() -> None:
    from app.db.session import SessionLocal

    with SessionLocal() as db:
        try:
            tick(db)
            db.commit()
        except Exception:
            db.rollback()
            raise


async def run_marketing_loop(interval_seconds: int = 900) -> None:
    await asyncio.sleep(60)
    while True:
        try:
            await asyncio.to_thread(_tick_once)
        except Exception:
            logger.exception("Falha na rodada do Marketing")
        await asyncio.sleep(interval_seconds)
