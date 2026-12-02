"""Pragas no app: sincronização de focos, inspeções e rondas.

- ``pest_incidents``: uuid/version/created_at/updated_at e ``farm_id`` (preenchido por gatilho a partir
  do setor, para o app sincronizar por fazenda sem mudar o código do web).
- ``pest_inspections``: uuid (a observação do app vira inspeção com o mesmo uuid) e gatilho que
  "toca" o foco a cada inspeção nova/alterada/excluída — o app recebe o histórico atualizado.
- ``pest_rounds``: uuid/version/updated_at (rondas planejadas no web aparecem no app).
Só adiciona; o código anterior funciona com o esquema novo.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-02
"""
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

TABLES = {"pest_incidents": "pest_incident", "pest_rounds": "pest_round"}


def _sync_triggers(table: str, entity: str) -> None:
    op.execute(f"CREATE TRIGGER {table}_sync_before_insert BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_before_write()")
    op.execute(
        f"CREATE TRIGGER {table}_sync_before_update BEFORE UPDATE ON {table} "
        f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_before_write()"
    )
    op.execute(f"CREATE TRIGGER {table}_sync_capture_insert AFTER INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{entity}')")
    op.execute(
        f"CREATE TRIGGER {table}_sync_capture_update AFTER UPDATE ON {table} "
        f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_capture('{entity}')"
    )
    op.execute(f"CREATE TRIGGER {table}_sync_capture_delete AFTER DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{entity}')")
    op.execute(f"CREATE TRIGGER {table}_sync_block_truncate BEFORE TRUNCATE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION sisfarm_sync_block_truncate()")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    # --- colunas + backfill (antes dos gatilhos, sem gerar eventos falsos) --------------------------
    op.execute("ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL")
    op.execute("UPDATE pest_incidents i SET farm_id = p.farm_id FROM plots p WHERE p.id = i.plot_id AND i.farm_id IS NULL")
    op.execute("CREATE INDEX IF NOT EXISTS ix_pest_incidents_farm_id ON pest_incidents (farm_id)")
    for table in ("pest_incidents", "pest_rounds"):
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS uuid UUID")
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS version INTEGER NOT NULL DEFAULT 1")
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")
        op.execute(f"UPDATE {table} SET uuid = gen_random_uuid() WHERE uuid IS NULL")
        op.execute(f"UPDATE {table} SET updated_at = now() WHERE updated_at IS NULL")
        op.execute(f"ALTER TABLE {table} ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
        op.execute(f"ALTER TABLE {table} ALTER COLUMN updated_at SET DEFAULT now()")
        op.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_{table}_uuid ON {table} (uuid)")
    op.execute("ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ")
    op.execute("UPDATE pest_incidents SET created_at = occurrence_date::timestamptz WHERE created_at IS NULL")

    op.execute("ALTER TABLE pest_inspections ADD COLUMN IF NOT EXISTS uuid UUID")
    op.execute("UPDATE pest_inspections SET uuid = gen_random_uuid() WHERE uuid IS NULL")
    op.execute("ALTER TABLE pest_inspections ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
    op.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_pest_inspections_uuid ON pest_inspections (uuid)")

    # --- farm_id do foco vem sempre do setor (o código do web não precisa saber disso) ---------------
    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_pest_incident_farm() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            NEW.farm_id := (SELECT farm_id FROM plots WHERE id = NEW.plot_id);
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER pest_incidents_a_farm BEFORE INSERT OR UPDATE OF plot_id ON pest_incidents "
        "FOR EACH ROW EXECUTE FUNCTION sisfarm_pest_incident_farm()"
    )

    # --- inspeção nova/alterada/excluída "toca" o foco (versão nova chega ao app) -------------------
    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_pest_inspection_touch() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE pest_incidents SET updated_at = clock_timestamp()
            WHERE id = (CASE WHEN TG_OP = 'DELETE' THEN OLD.incident_id ELSE NEW.incident_id END);
            RETURN NULL;
        END
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER pest_inspections_touch_incident AFTER INSERT OR UPDATE OR DELETE ON pest_inspections "
        "FOR EACH ROW EXECUTE FUNCTION sisfarm_pest_inspection_touch()"
    )

    for table, entity in TABLES.items():
        _sync_triggers(table, entity)


def downgrade() -> None:
    for table in TABLES:
        for suffix in ("before_insert", "before_update", "capture_insert", "capture_update", "capture_delete", "block_truncate"):
            op.execute(f"DROP TRIGGER IF EXISTS {table}_sync_{suffix} ON {table}")
    op.execute("DROP TRIGGER IF EXISTS pest_incidents_a_farm ON pest_incidents")
    op.execute("DROP TRIGGER IF EXISTS pest_inspections_touch_incident ON pest_inspections")
    op.execute("DROP FUNCTION IF EXISTS sisfarm_pest_incident_farm()")
    op.execute("DROP FUNCTION IF EXISTS sisfarm_pest_inspection_touch()")
    # Colunas ficam (o modelo atual as usa); remover só numa migration de contração futura.
