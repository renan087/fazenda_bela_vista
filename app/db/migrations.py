"""Executa as migrations do Alembic no arranque, com trava consultiva do PostgreSQL.

Ordem no arranque: ``create_tables()`` (esquema legado) → ``run_migrations()`` (Alembic).
A trava evita que duas instâncias migrem ao mesmo tempo durante um deploy.
"""

from __future__ import annotations

import logging
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[2]
MIGRATION_LOCK_KEY = 7_318_205_410  # chave fixa da pg_advisory_lock das migrations do SiSFarm


def alembic_config() -> Config:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    return cfg


def run_migrations(engine: Engine | None = None) -> None:
    if engine is None:
        from app.db.session import engine as default_engine

        engine = default_engine
    if engine.dialect.name != "postgresql":
        logger.info("Migrations do Alembic ignoradas (banco %s).", engine.dialect.name)
        return
    cfg = alembic_config()
    with engine.connect() as connection:
        connection.execute(text("SELECT pg_advisory_lock(:k)"), {"k": MIGRATION_LOCK_KEY})
        connection.commit()
        try:
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "head")
            connection.commit()
        finally:
            connection.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": MIGRATION_LOCK_KEY})
            connection.commit()
    logger.info("Migrations do Alembic aplicadas.")
