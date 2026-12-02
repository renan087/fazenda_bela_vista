"""Irrigação no app: sincronização dos registros de irrigação.

``irrigation_records`` ganha uuid/version/created_at/updated_at e ``farm_id`` (preenchido por gatilho a
partir do setor, para o app sincronizar por fazenda sem mudar o código do web). Lançamentos da
fertirrigação também descem para o app (só consulta). Só adiciona; o código anterior funciona com o
esquema novo.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-03
"""
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

TABLE = "irrigation_records"
ENTITY = "irrigation"
TRIGGERS = ("before_insert", "before_update", "capture_insert", "capture_update", "capture_delete", "block_truncate")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    # --- colunas + backfill (antes dos gatilhos, sem gerar eventos falsos) --------------------------
    op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL")
    op.execute(f"UPDATE {TABLE} r SET farm_id = p.farm_id FROM plots p WHERE p.id = r.plot_id AND r.farm_id IS NULL")
    op.execute(f"CREATE INDEX IF NOT EXISTS ix_{TABLE}_farm_id ON {TABLE} (farm_id)")
    op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS uuid UUID")
    op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS version INTEGER NOT NULL DEFAULT 1")
    op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ")
    op.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")
    op.execute(f"UPDATE {TABLE} SET uuid = gen_random_uuid() WHERE uuid IS NULL")
    op.execute(f"UPDATE {TABLE} SET created_at = irrigation_date::timestamptz WHERE created_at IS NULL")
    op.execute(f"UPDATE {TABLE} SET updated_at = now() WHERE updated_at IS NULL")
    op.execute(f"ALTER TABLE {TABLE} ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
    op.execute(f"ALTER TABLE {TABLE} ALTER COLUMN updated_at SET DEFAULT now()")
    op.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_{TABLE}_uuid ON {TABLE} (uuid)")

    # --- farm_id vem sempre do setor ---------------------------------------------------------------
    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_farm_from_plot() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            NEW.farm_id := (SELECT farm_id FROM plots WHERE id = NEW.plot_id);
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        f"CREATE TRIGGER {TABLE}_a_farm BEFORE INSERT OR UPDATE OF plot_id ON {TABLE} "
        "FOR EACH ROW EXECUTE FUNCTION sisfarm_farm_from_plot()"
    )

    # --- gatilhos de sincronização ------------------------------------------------------------------
    op.execute(f"CREATE TRIGGER {TABLE}_sync_before_insert BEFORE INSERT ON {TABLE} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_before_write()")
    op.execute(
        f"CREATE TRIGGER {TABLE}_sync_before_update BEFORE UPDATE ON {TABLE} "
        f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_before_write()"
    )
    op.execute(f"CREATE TRIGGER {TABLE}_sync_capture_insert AFTER INSERT ON {TABLE} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{ENTITY}')")
    op.execute(
        f"CREATE TRIGGER {TABLE}_sync_capture_update AFTER UPDATE ON {TABLE} "
        f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_capture('{ENTITY}')"
    )
    op.execute(f"CREATE TRIGGER {TABLE}_sync_capture_delete AFTER DELETE ON {TABLE} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{ENTITY}')")
    op.execute(f"CREATE TRIGGER {TABLE}_sync_block_truncate BEFORE TRUNCATE ON {TABLE} FOR EACH STATEMENT EXECUTE FUNCTION sisfarm_sync_block_truncate()")


def downgrade() -> None:
    for suffix in TRIGGERS:
        op.execute(f"DROP TRIGGER IF EXISTS {TABLE}_sync_{suffix} ON {TABLE}")
    op.execute(f"DROP TRIGGER IF EXISTS {TABLE}_a_farm ON {TABLE}")
    op.execute("DROP FUNCTION IF EXISTS sisfarm_farm_from_plot()")
    # Colunas ficam (o modelo atual as usa); remover só numa migration de contração futura.
