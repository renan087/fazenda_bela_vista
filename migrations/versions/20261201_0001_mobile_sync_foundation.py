"""Fundação do app mobile: aparelhos, tokens, sincronização (log de mudanças por gatilhos) e anexos no R2.

Estratégia (expandir → migrar → contrair):
- Só adiciona: tabelas novas e colunas com valor padrão em ``rainfall_records``. O código antigo do
  web continua funcionando com o esquema novo, então reverter o deploy não exige reverter o banco.
- O log ``sync_changes`` é alimentado por gatilhos do PostgreSQL. Assim, toda escrita é capturada:
  ORM, ``query.update()/delete()`` em massa, SQL direto e exclusões em cascata. ``TRUNCATE`` é
  bloqueado nas tabelas sincronizadas (não gera eventos por linha).
- O cursor de sincronização é o ``xid8`` da transação, lido com o horizonte de visibilidade
  (``pg_snapshot_xmin``): nenhuma transação ainda aberta fica para trás (ver docs/mobile/sync.md).

Revision ID: 0001
Revises:
Create Date: 2026-12-01
"""
import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

SYNCED_FARM_TABLES = {"rainfall_records": "rainfall"}


def _now():
    return sa.text("now()")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")

    op.create_table(
        "mobile_devices",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("organization_id", sa.Integer(), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=True),
        sa.Column("installation_id", sa.String(64), nullable=False),
        sa.Column("name", sa.String(120), nullable=False, server_default=""),
        sa.Column("platform", sa.String(16), nullable=False, server_default="android"),
        sa.Column("os_version", sa.String(40), nullable=False, server_default=""),
        sa.Column("app_version", sa.String(40), nullable=False, server_default=""),
        sa.Column("vault_key_encrypted", sa.Text(), nullable=True),
        sa.Column("credential_stamp", sa.String(64), nullable=False, server_default=""),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_reason", sa.String(120), nullable=True),
        sa.UniqueConstraint("user_id", "installation_id", name="uq_mobile_devices_user_installation"),
    )
    op.create_index("ix_mobile_devices_user_id", "mobile_devices", ["user_id"])
    op.create_index("ix_mobile_devices_organization_id", "mobile_devices", ["organization_id"])

    op.create_table(
        "mobile_refresh_tokens",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("device_id", sa.Uuid(), sa.ForeignKey("mobile_devices.id", ondelete="CASCADE"), nullable=False),
        sa.Column("family_id", sa.Uuid(), nullable=False),
        sa.Column("token_hash", sa.String(64), nullable=False, unique=True),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_mobile_refresh_tokens_device_id", "mobile_refresh_tokens", ["device_id"])
    op.create_index("ix_mobile_refresh_tokens_family_id", "mobile_refresh_tokens", ["family_id"])

    op.create_table(
        "mobile_offline_grants",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("device_id", sa.Uuid(), sa.ForeignKey("mobile_devices.id", ondelete="CASCADE"), nullable=False),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("organization_id", sa.Integer(), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("permissions_json", sa.Text(), nullable=False, server_default="[]"),
        sa.Column("farm_ids_json", sa.Text(), nullable=False, server_default="[]"),
        sa.Column("read_only", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_index("ix_mobile_offline_grants_device_id", "mobile_offline_grants", ["device_id"])

    op.create_table(
        "mobile_organization_settings",
        sa.Column("organization_id", sa.Integer(), sa.ForeignKey("organizations.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("offline_days", sa.Integer(), nullable=False, server_default="7"),
        sa.CheckConstraint("offline_days BETWEEN 1 AND 30", name="ck_mobile_org_offline_days"),
    )

    op.create_table(
        "sync_operations",
        sa.Column("op_id", sa.Uuid(), primary_key=True),
        sa.Column("organization_id", sa.Integer(), nullable=False),
        sa.Column("user_id", sa.Integer(), nullable=False),
        sa.Column("device_id", sa.Uuid(), nullable=False),
        sa.Column("entity", sa.String(40), nullable=False),
        sa.Column("action", sa.String(10), nullable=False),
        sa.Column("record_uuid", sa.Uuid(), nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("payload_json", sa.Text(), nullable=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("result_json", sa.Text(), nullable=False, server_default="{}"),
        sa.Column("grant_id", sa.Uuid(), nullable=True),
        sa.Column("client_created_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
    )
    op.create_index("ix_sync_operations_device_id", "sync_operations", ["device_id"])
    op.create_index("ix_sync_operations_org_status", "sync_operations", ["organization_id", "status"])

    op.create_table(
        "media_objects",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("organization_id", sa.Integer(), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column("farm_id", sa.Integer(), nullable=True),
        sa.Column("uploaded_by_user_id", sa.Integer(), nullable=True),
        sa.Column("device_id", sa.Uuid(), nullable=True),
        sa.Column("entity", sa.String(40), nullable=False),
        sa.Column("record_uuid", sa.Uuid(), nullable=False),
        sa.Column("storage", sa.String(12), nullable=False, server_default="r2"),
        sa.Column("object_key", sa.String(300), nullable=False, unique=True),
        sa.Column("content_type", sa.String(80), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), nullable=False),
        sa.Column("sha256", sa.String(64), nullable=False),
        sa.Column("status", sa.String(12), nullable=False, server_default="pending"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=_now()),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("size_bytes > 0", name="ck_media_objects_size_positive"),
    )
    op.create_index("ix_media_objects_record", "media_objects", ["entity", "record_uuid"])
    op.create_index("ix_media_objects_org_status", "media_objects", ["organization_id", "status"])

    op.create_table(
        "media_usage_monthly",
        sa.Column("organization_id", sa.Integer(), sa.ForeignKey("organizations.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("month", sa.String(7), primary_key=True),
        sa.Column("uploaded_bytes", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("upload_count", sa.Integer(), nullable=False, server_default="0"),
    )

    # --- Log de mudanças -------------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE sync_changes (
            id BIGSERIAL PRIMARY KEY,
            txid XID8 NOT NULL DEFAULT pg_current_xact_id(),
            entity VARCHAR(40) NOT NULL,
            record_uuid UUID NOT NULL,
            farm_id INTEGER,
            op CHAR(1) NOT NULL CHECK (op IN ('U', 'D')),
            version INTEGER NOT NULL,
            changed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute("CREATE INDEX ix_sync_changes_txid ON sync_changes (txid, id)")
    op.execute("CREATE INDEX ix_sync_changes_farm_txid ON sync_changes (farm_id, txid, id)")
    op.execute("CREATE INDEX ix_sync_changes_changed_at ON sync_changes (changed_at)")
    op.execute("CREATE TABLE sync_state (key VARCHAR(60) PRIMARY KEY, value TEXT NOT NULL)")

    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_sync_before_write() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                NEW.version := 1;
                NEW.created_at := COALESCE(NEW.created_at, now());
                NEW.updated_at := now();
                RETURN NEW;
            END IF;
            IF NEW.uuid IS DISTINCT FROM OLD.uuid THEN
                RAISE EXCEPTION 'O identificador de sincronização (uuid) não pode ser alterado em %', TG_TABLE_NAME;
            END IF;
            NEW.version := OLD.version + 1;
            NEW.created_at := OLD.created_at;
            NEW.updated_at := now();
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_sync_capture() RETURNS trigger
        LANGUAGE plpgsql AS $$
        DECLARE
            v_entity TEXT := TG_ARGV[0];
        BEGIN
            IF TG_OP = 'DELETE' THEN
                INSERT INTO sync_changes (entity, record_uuid, farm_id, op, version)
                VALUES (v_entity, OLD.uuid, OLD.farm_id, 'D', OLD.version);
                RETURN OLD;
            END IF;
            IF TG_OP = 'UPDATE' AND OLD.farm_id IS DISTINCT FROM NEW.farm_id THEN
                -- Registro mudou de fazenda: quem só enxerga a fazenda antiga deve removê-lo.
                INSERT INTO sync_changes (entity, record_uuid, farm_id, op, version)
                VALUES (v_entity, OLD.uuid, OLD.farm_id, 'D', OLD.version);
            END IF;
            INSERT INTO sync_changes (entity, record_uuid, farm_id, op, version)
            VALUES (v_entity, NEW.uuid, NEW.farm_id, 'U', NEW.version);
            RETURN NEW;
        END
        $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION sisfarm_sync_block_truncate() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'TRUNCATE não é permitido em % (tabela sincronizada com o app). Use DELETE.', TG_TABLE_NAME;
        END
        $$
        """
    )

    for table, entity in SYNCED_FARM_TABLES.items():
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS uuid UUID")
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS version INTEGER NOT NULL DEFAULT 1")
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ")
        op.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")
        # Backfill dos registros existentes (antes dos gatilhos, para não gerar versões falsas).
        op.execute(f"UPDATE {table} SET uuid = gen_random_uuid() WHERE uuid IS NULL")
        op.execute(f"UPDATE {table} SET updated_at = now() WHERE updated_at IS NULL")
        op.execute(f"ALTER TABLE {table} ALTER COLUMN uuid SET DEFAULT gen_random_uuid()")
        op.execute(f"ALTER TABLE {table} ALTER COLUMN uuid SET NOT NULL")
        op.execute(f"ALTER TABLE {table} ALTER COLUMN updated_at SET DEFAULT now()")
        op.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_{table}_uuid ON {table} (uuid)")
        op.execute(
            f"CREATE TRIGGER {table}_sync_before_insert BEFORE INSERT ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_before_write()"
        )
        op.execute(
            f"CREATE TRIGGER {table}_sync_before_update BEFORE UPDATE ON {table} "
            f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_before_write()"
        )
        op.execute(
            f"CREATE TRIGGER {table}_sync_capture_insert AFTER INSERT ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{entity}')"
        )
        op.execute(
            f"CREATE TRIGGER {table}_sync_capture_update AFTER UPDATE ON {table} "
            f"FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION sisfarm_sync_capture('{entity}')"
        )
        op.execute(
            f"CREATE TRIGGER {table}_sync_capture_delete AFTER DELETE ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION sisfarm_sync_capture('{entity}')"
        )
        op.execute(
            f"CREATE TRIGGER {table}_sync_block_truncate BEFORE TRUNCATE ON {table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION sisfarm_sync_block_truncate()"
        )


def downgrade() -> None:
    for table in SYNCED_FARM_TABLES:
        for suffix in ("before_insert", "before_update", "capture_insert", "capture_update", "capture_delete", "block_truncate"):
            op.execute(f"DROP TRIGGER IF EXISTS {table}_sync_{suffix} ON {table}")
        # As colunas uuid/version/created_at/updated_at ficam (o modelo atual as usa); remover só numa
        # migration de "contração" futura, depois que nenhum código depender delas.
    op.execute("DROP FUNCTION IF EXISTS sisfarm_sync_block_truncate()")
    op.execute("DROP FUNCTION IF EXISTS sisfarm_sync_capture()")
    op.execute("DROP FUNCTION IF EXISTS sisfarm_sync_before_write()")
    op.execute("DROP TABLE IF EXISTS sync_state")
    op.execute("DROP TABLE IF EXISTS sync_changes")
    for table in ("media_usage_monthly", "media_objects", "sync_operations", "mobile_organization_settings",
                  "mobile_offline_grants", "mobile_refresh_tokens", "mobile_devices"):
        op.drop_table(table)
