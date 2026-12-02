"""Migration da fundação mobile sobre um banco no formato antigo: backfill, gatilhos e rollback."""

from __future__ import annotations

from alembic import command
from sqlalchemy import text

from app.db.migrations import alembic_config, run_migrations


def _columns(conn):
    return set(conn.execute(text(
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'rainfall_records'"
    )).scalars())


def test_downgrade_then_upgrade_backfills_existing_rows(world):
    engine = world.engine
    cfg = alembic_config()
    with engine.connect() as conn:
        cfg.attributes["connection"] = conn
        command.downgrade(cfg, "base")
        conn.commit()
    with engine.begin() as conn:
        # Simula a tabela do jeito que está em produção hoje (sem colunas de sincronização).
        conn.execute(text("ALTER TABLE rainfall_records DROP COLUMN uuid, DROP COLUMN version, "
                          "DROP COLUMN created_at, DROP COLUMN updated_at"))
        assert "uuid" not in _columns(conn)
        assert not conn.execute(text("SELECT to_regclass('sync_changes')")).scalar()
        for day in (1, 2, 3):
            conn.execute(text("INSERT INTO rainfall_records (farm_id, rainfall_date, millimeters) VALUES (:f, :d, 5)"),
                         {"f": world.ids["f1"], "d": f"2026-08-0{day}"})
    run_migrations(engine)
    with engine.begin() as conn:
        assert {"uuid", "version", "created_at", "updated_at"} <= _columns(conn)
        rows = conn.execute(text("SELECT uuid, version, updated_at FROM rainfall_records")).all()
        assert len(rows) == 3 and len({r.uuid for r in rows}) == 3
        assert all(r.version == 1 and r.updated_at is not None for r in rows)
        # Backfill não gera eventos falsos; o primeiro evento vem da próxima escrita.
        assert conn.execute(text("SELECT count(*) FROM sync_changes")).scalar() == 0
        conn.execute(text("UPDATE rainfall_records SET notes = 'x' WHERE rainfall_date = '2026-08-01'"))
        assert conn.execute(text("SELECT count(*) FROM sync_changes")).scalar() == 1
        assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar() == "0003"


def test_upgrade_is_idempotent(world):
    run_migrations(world.engine)
    run_migrations(world.engine)
    with world.engine.begin() as conn:
        triggers = conn.execute(text(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'rainfall_records'::regclass AND NOT tgisinternal"
        )).scalar()
    assert triggers == 6
