"""Rotina periódica do app mobile: poda do log de sincronização, reservas de anexos abandonadas e
refresh tokens vencidos. Só roda com PostgreSQL."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from sqlalchemy import delete

from app.core.timezone import utc_now
from app.models import MobileRefreshToken

logger = logging.getLogger(__name__)
INTERVAL_SECONDS = 6 * 60 * 60


def run_mobile_maintenance_once() -> dict:
    from app.db.session import SessionLocal, engine
    from app.services import media_storage
    from app.services.mobile import sync

    if engine.dialect.name != "postgresql":
        return {}
    with SessionLocal() as db:
        pruned = sync.prune_changes(db)
        stale = media_storage.cleanup_stale_uploads(db)
        detached = media_storage.cleanup_detached_media(db)
        orphans = media_storage.sweep_orphan_objects(db)
        expired = db.execute(
            delete(MobileRefreshToken).where(MobileRefreshToken.expires_at < utc_now() - timedelta(days=30))
        ).rowcount
        db.commit()
    return {"sync_changes_pruned": pruned, "stale_uploads": stale, "detached_media": detached,
            "orphan_objects": orphans, "expired_tokens": expired}


async def run_mobile_maintenance_loop() -> None:
    await asyncio.sleep(120)
    while True:
        try:
            result = await asyncio.to_thread(run_mobile_maintenance_once)
            if any(result.values()):
                logger.info("Manutenção do app mobile: %s", result)
        except Exception:
            logger.exception("Falha na manutenção do app mobile")
        await asyncio.sleep(INTERVAL_SECONDS)
