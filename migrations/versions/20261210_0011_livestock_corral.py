"""Pecuária (etapa 2): curral — produtos do gado, manejos, pesagens, aplicações, agenda e regras da sanidade.

Cria tabelas novas e a coluna da meta de abate no lote (livestock_lots, também do Alembic). Com uuid e version para o app do curral.

Revision ID: 0011
Revises: 0010
Create Date: 2026-12-10
"""
from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE livestock_lots ADD COLUMN IF NOT EXISTS target_weight_kg NUMERIC(6, 1)")
    op.execute(
        """
        CREATE TABLE livestock_products (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	input_id INTEGER NOT NULL,
        	kind VARCHAR(20) NOT NULL,
        	dose_mode VARCHAR(10) NOT NULL,
        	dose_ml NUMERIC(10, 2),
        	dose_per_kg NUMERIC(10, 2),
        	withdrawal_days INTEGER DEFAULT '0' NOT NULL,
        	booster_days INTEGER,
        	notes VARCHAR(200),
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	CONSTRAINT uq_livestock_products_org_input UNIQUE (organization_id, input_id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(input_id) REFERENCES input_catalog (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_products_uuid ON livestock_products (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_products_input_id ON livestock_products (input_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_products_organization_id ON livestock_products (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_sessions (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	session_date DATE NOT NULL,
        	corral VARCHAR(80),
        	lot_names VARCHAR(300),
        	actions VARCHAR(120),
        	head_count INTEGER NOT NULL,
        	total_cost NUMERIC(12, 2),
        	notes TEXT,
        	created_by_user_id INTEGER,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_sessions_uuid ON livestock_sessions (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sessions_farm_id ON livestock_sessions (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sessions_organization_id ON livestock_sessions (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_weighings (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	animal_id INTEGER NOT NULL,
        	session_id INTEGER,
        	weigh_date DATE NOT NULL,
        	weight_kg NUMERIC(7, 1) NOT NULL,
        	lot_id INTEGER,
        	source VARCHAR(12) NOT NULL,
        	created_by_user_id INTEGER,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE,
        	FOREIGN KEY(session_id) REFERENCES livestock_sessions (id) ON DELETE SET NULL,
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_weighings_uuid ON livestock_weighings (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_weighings_animal_date ON livestock_weighings (animal_id, weigh_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_weighings_farm_id ON livestock_weighings (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_weighings_lot_id ON livestock_weighings (lot_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_weighings_organization_id ON livestock_weighings (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_weighings_session_id ON livestock_weighings (session_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_applications (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	animal_id INTEGER NOT NULL,
        	session_id INTEGER,
        	product_id INTEGER,
        	product_name VARCHAR(160) NOT NULL,
        	applied_date DATE NOT NULL,
        	dose NUMERIC(10, 2),
        	dose_unit VARCHAR(10) NOT NULL,
        	reason VARCHAR(160),
        	withdrawal_until DATE,
        	cost NUMERIC(12, 2),
        	lot_id INTEGER,
        	created_by_user_id INTEGER,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE,
        	FOREIGN KEY(session_id) REFERENCES livestock_sessions (id) ON DELETE SET NULL,
        	FOREIGN KEY(product_id) REFERENCES livestock_products (id) ON DELETE SET NULL,
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_applications_uuid ON livestock_applications (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_animal_date ON livestock_applications (animal_id, applied_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_farm_id ON livestock_applications (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_lot_id ON livestock_applications (lot_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_organization_id ON livestock_applications (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_product_id ON livestock_applications (product_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_session_id ON livestock_applications (session_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_applications_withdrawal_until ON livestock_applications (withdrawal_until)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_health_tasks (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	title VARCHAR(160) NOT NULL,
        	due_date DATE NOT NULL,
        	product_id INTEGER,
        	lot_id INTEGER,
        	head_count INTEGER NOT NULL,
        	session_id INTEGER,
        	status VARCHAR(12) NOT NULL,
        	notes VARCHAR(200),
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(product_id) REFERENCES livestock_products (id) ON DELETE SET NULL,
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(session_id) REFERENCES livestock_sessions (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_health_tasks_uuid ON livestock_health_tasks (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_health_tasks_due_date ON livestock_health_tasks (due_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_health_tasks_farm_id ON livestock_health_tasks (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_health_tasks_organization_id ON livestock_health_tasks (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_health_rules (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	title VARCHAR(160) NOT NULL,
        	product_id INTEGER,
        	months VARCHAR(40) NOT NULL,
        	day INTEGER NOT NULL,
        	target VARCHAR(20) NOT NULL,
        	target_values VARCHAR(200),
        	is_active BOOLEAN DEFAULT 'true' NOT NULL,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(product_id) REFERENCES livestock_products (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_health_rules_uuid ON livestock_health_rules (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_health_rules_farm_id ON livestock_health_rules (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_health_rules_organization_id ON livestock_health_rules (organization_id)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS livestock_health_rules CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_health_tasks CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_applications CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_weighings CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_sessions CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_products CASCADE")
    op.execute("ALTER TABLE livestock_lots DROP COLUMN IF EXISTS target_weight_kg")
