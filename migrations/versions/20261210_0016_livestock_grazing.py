"""Pecuária (etapa 4): pastagem e nutrição — tempos de ocupação e descanso de cada pasto, vedação para a seca,
medidas da altura do capim, plano de suplementação de cada lote e abastecimentos do cocho.

Revision ID: 0016
Revises: 0015
Create Date: 2026-12-10
"""
from alembic import op

revision = "0016"
down_revision = "0015"
branch_labels = None
depends_on = None

SYNC = """
	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
	version INTEGER DEFAULT '1' NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE,
	updated_at TIMESTAMP WITH TIME ZONE,"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in (
        "ALTER TABLE livestock_pastures ADD COLUMN occupation_days INTEGER",
        "ALTER TABLE livestock_pastures ADD COLUMN rest_days INTEGER",
        "ALTER TABLE livestock_pastures ADD COLUMN continuous BOOLEAN DEFAULT false NOT NULL",
        "ALTER TABLE livestock_pastures ADD COLUMN deferred_until DATE",
    ):
        op.execute(sql)
    op.execute(f"""
        CREATE TABLE livestock_pasture_checks (
	id SERIAL NOT NULL,
	organization_id INTEGER NOT NULL,
	farm_id INTEGER NOT NULL,
	pasture_id INTEGER NOT NULL,
	check_date DATE NOT NULL,
	height_cm NUMERIC(5, 1) NOT NULL,
	moment VARCHAR(10) NOT NULL,
	created_by_user_id INTEGER,{SYNC}
	PRIMARY KEY (id),
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
	FOREIGN KEY(pasture_id) REFERENCES livestock_pastures (id) ON DELETE CASCADE,
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)""")
    op.execute(f"""
        CREATE TABLE livestock_feed_plans (
	id SERIAL NOT NULL,
	organization_id INTEGER NOT NULL,
	farm_id INTEGER NOT NULL,
	lot_id INTEGER NOT NULL,
	input_id INTEGER NOT NULL,
	mode VARCHAR(6) NOT NULL,
	amount NUMERIC(8, 2) NOT NULL,
	pack_kg NUMERIC(8, 2),
	starts_on DATE NOT NULL,
	is_active BOOLEAN DEFAULT true NOT NULL,
	created_by_user_id INTEGER,{SYNC}
	PRIMARY KEY (id),
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE CASCADE,
	FOREIGN KEY(input_id) REFERENCES input_catalog (id) ON DELETE CASCADE,
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)""")
    op.execute(f"""
        CREATE TABLE livestock_feedings (
	id SERIAL NOT NULL,
	organization_id INTEGER NOT NULL,
	farm_id INTEGER NOT NULL,
	lot_id INTEGER,
	input_id INTEGER NOT NULL,
	stock_output_id INTEGER,
	feed_date DATE NOT NULL,
	quantity NUMERIC(10, 2) NOT NULL,
	unit VARCHAR(20) NOT NULL,
	kg NUMERIC(10, 2) NOT NULL,
	heads INTEGER NOT NULL,
	cost NUMERIC(12, 2),
	leftover VARCHAR(10),
	created_by_user_id INTEGER,{SYNC}
	PRIMARY KEY (id),
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
	FOREIGN KEY(input_id) REFERENCES input_catalog (id) ON DELETE CASCADE,
	FOREIGN KEY(stock_output_id) REFERENCES stock_outputs (id) ON DELETE SET NULL,
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)""")
    for t in ("livestock_pasture_checks", "livestock_feed_plans", "livestock_feedings"):
        op.execute(f"CREATE UNIQUE INDEX ux_{t}_uuid ON {t} (uuid)")
        op.execute(f"CREATE INDEX ix_{t}_organization_id ON {t} (organization_id)")
    for sql in (
        "CREATE INDEX ix_livestock_pasture_checks_pasture ON livestock_pasture_checks (pasture_id, check_date)",
        "CREATE INDEX ix_livestock_feed_plans_lot_id ON livestock_feed_plans (lot_id)",
        "CREATE INDEX ix_livestock_feedings_farm_date ON livestock_feedings (farm_id, feed_date)",
        "CREATE INDEX ix_livestock_feedings_lot_id ON livestock_feedings (lot_id)",
    ):
        op.execute(sql)


def downgrade() -> None:
    for t in ("livestock_feedings", "livestock_feed_plans", "livestock_pasture_checks"):
        op.execute(f"DROP TABLE IF EXISTS {t}")
    for c in ("occupation_days", "rest_days", "continuous", "deferred_until"):
        op.execute(f"ALTER TABLE livestock_pastures DROP COLUMN IF EXISTS {c}")
