"""Pecuária (etapa 7): rastreabilidade e equipamentos — dispositivo e data do número oficial de cada animal,
faixas de brincos recebidas, histórico de brincos (colocado, perdido, trocado) e equipamentos do curral (bastão e balança).

Revision ID: 0017
Revises: 0016
Create Date: 2026-12-10
"""
from alembic import op

revision = "0017"
down_revision = "0016"
branch_labels = None
depends_on = None

SYNC = """
	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
	version INTEGER DEFAULT '1' NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE,
	updated_at TIMESTAMP WITH TIME ZONE,"""
BASE = """
	id SERIAL NOT NULL,
	organization_id INTEGER NOT NULL,
	farm_id INTEGER NOT NULL,"""
FKS = """
	PRIMARY KEY (id),
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE livestock_animals ADD COLUMN id_device VARCHAR(20)")
    op.execute("ALTER TABLE livestock_animals ADD COLUMN id_date DATE")
    op.execute(f"""
        CREATE TABLE livestock_tag_ranges ({BASE}
	first_number VARCHAR(20) NOT NULL,
	last_number VARCHAR(20) NOT NULL,
	device VARCHAR(20) NOT NULL,
	supplier VARCHAR(120),
	invoice VARCHAR(40),
	received_on DATE NOT NULL,
	unit_cost NUMERIC(10, 2),
	created_by_user_id INTEGER,{SYNC}{FKS}
)""")
    op.execute(f"""
        CREATE TABLE livestock_tag_events ({BASE}
	animal_id INTEGER NOT NULL,
	kind VARCHAR(12) NOT NULL,
	number VARCHAR(20),
	old_number VARCHAR(20),
	event_date DATE NOT NULL,
	device VARCHAR(20),
	range_id INTEGER,
	lot_id INTEGER,
	session_id INTEGER,
	cost NUMERIC(10, 2),
	notes VARCHAR(200),
	created_by_user_id INTEGER,{SYNC}{FKS},
	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE,
	FOREIGN KEY(range_id) REFERENCES livestock_tag_ranges (id) ON DELETE SET NULL,
	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
	FOREIGN KEY(session_id) REFERENCES livestock_sessions (id) ON DELETE SET NULL
)""")
    op.execute(f"""
        CREATE TABLE livestock_devices ({BASE}
	kind VARCHAR(10) NOT NULL,
	name VARCHAR(80) NOT NULL,
	link VARCHAR(12) NOT NULL,
	stable_secs INTEGER DEFAULT 2 NOT NULL,
	after_read VARCHAR(10) DEFAULT 'peso' NOT NULL,
	is_active BOOLEAN DEFAULT true NOT NULL,
	last_used_at TIMESTAMP WITH TIME ZONE,
	last_value VARCHAR(40),
	reads INTEGER DEFAULT 0 NOT NULL,
	created_by_user_id INTEGER,{SYNC}{FKS}
)""")
    for t in ("livestock_tag_ranges", "livestock_tag_events", "livestock_devices"):
        op.execute(f"CREATE UNIQUE INDEX ux_{t}_uuid ON {t} (uuid)")
        op.execute(f"CREATE INDEX ix_{t}_organization_id ON {t} (organization_id)")
    for sql in (
        "CREATE INDEX ix_livestock_tag_ranges_farm_id ON livestock_tag_ranges (farm_id)",
        "CREATE INDEX ix_livestock_tag_events_animal_id ON livestock_tag_events (animal_id)",
        "CREATE INDEX ix_livestock_tag_events_farm_date ON livestock_tag_events (farm_id, event_date)",
        "CREATE INDEX ix_livestock_devices_farm_id ON livestock_devices (farm_id)",
    ):
        op.execute(sql)


def downgrade() -> None:
    for t in ("livestock_devices", "livestock_tag_events", "livestock_tag_ranges"):
        op.execute(f"DROP TABLE IF EXISTS {t}")
    for c in ("id_device", "id_date"):
        op.execute(f"ALTER TABLE livestock_animals DROP COLUMN IF EXISTS {c}")
