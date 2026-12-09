"""Pecuária (etapa 1): pastos e piquetes, lotes, animais e movimentações.

Só cria tabelas novas; nenhuma tabela existente muda. As tabelas já nascem com uuid e version
para o app do curral; os gatilhos de sync_changes entram quando o rebanho chegar ao app.

Revision ID: 0010
Revises: 0009
Create Date: 2026-12-10
"""
from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE livestock_pastures (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	name VARCHAR(120) NOT NULL,
        	grass VARCHAR(80),
        	area_ha NUMERIC(12, 2),
        	capacity_ua_ha NUMERIC(6, 2),
        	water VARCHAR(40),
        	boundary_geojson TEXT,
        	notes TEXT,
        	is_active BOOLEAN DEFAULT 'true' NOT NULL,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	CONSTRAINT uq_livestock_pastures_farm_name UNIQUE (farm_id, name),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_pastures_uuid ON livestock_pastures (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_pastures_farm_id ON livestock_pastures (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_pastures_organization_id ON livestock_pastures (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_lots (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	name VARCHAR(80) NOT NULL,
        	description VARCHAR(200),
        	pasture_id INTEGER,
        	pasture_since DATE,
        	is_active BOOLEAN DEFAULT 'true' NOT NULL,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	CONSTRAINT uq_livestock_lots_farm_name UNIQUE (farm_id, name),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(pasture_id) REFERENCES livestock_pastures (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_lots_uuid ON livestock_lots (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_lots_farm_id ON livestock_lots (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_lots_organization_id ON livestock_lots (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_lots_pasture_id ON livestock_lots (pasture_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_animals (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	tag VARCHAR(30),
        	sisbov VARCHAR(30),
        	sex VARCHAR(1) NOT NULL,
        	birth_date DATE,
        	birth_estimated BOOLEAN DEFAULT 'false' NOT NULL,
        	category_hint VARCHAR(20),
        	breed VARCHAR(60),
        	marks VARCHAR(160),
        	lot_id INTEGER,
        	pasture_id INTEGER,
        	mother_id INTEGER,
        	mother_tag VARCHAR(30),
        	father VARCHAR(80),
        	origin VARCHAR(20) NOT NULL,
        	is_breeder BOOLEAN DEFAULT 'false' NOT NULL,
        	has_calved BOOLEAN DEFAULT 'false' NOT NULL,
        	status VARCHAR(20) NOT NULL,
        	exit_date DATE,
        	exit_cause VARCHAR(80),
        	notes TEXT,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(pasture_id) REFERENCES livestock_pastures (id) ON DELETE SET NULL,
        	FOREIGN KEY(mother_id) REFERENCES livestock_animals (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_animals_uuid ON livestock_animals (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_farm_id ON livestock_animals (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_mother_id ON livestock_animals (mother_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_status ON livestock_animals (status)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_pasture_id ON livestock_animals (pasture_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_organization_id ON livestock_animals (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_farm_tag ON livestock_animals (farm_id, tag)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_animals_lot_id ON livestock_animals (lot_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_movements (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	kind VARCHAR(20) NOT NULL,
        	move_date DATE NOT NULL,
        	head_count INTEGER NOT NULL,
        	lot_id INTEGER,
        	from_pasture_id INTEGER,
        	to_pasture_id INTEGER,
        	from_lot_id INTEGER,
        	to_lot_id INTEGER,
        	to_farm_id INTEGER,
        	destination VARCHAR(160),
        	gta_number VARCHAR(40),
        	cause VARCHAR(80),
        	details VARCHAR(300),
        	created_by_user_id INTEGER,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(from_pasture_id) REFERENCES livestock_pastures (id) ON DELETE SET NULL,
        	FOREIGN KEY(to_pasture_id) REFERENCES livestock_pastures (id) ON DELETE SET NULL,
        	FOREIGN KEY(from_lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(to_lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
        	FOREIGN KEY(to_farm_id) REFERENCES farms (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_movements_uuid ON livestock_movements (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_movements_to_pasture_id ON livestock_movements (to_pasture_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_movements_farm_date ON livestock_movements (farm_id, move_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_movements_organization_id ON livestock_movements (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_movements_from_pasture_id ON livestock_movements (from_pasture_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_movement_animals (
        	movement_id INTEGER NOT NULL,
        	animal_id INTEGER NOT NULL,
        	PRIMARY KEY (movement_id, animal_id),
        	FOREIGN KEY(movement_id) REFERENCES livestock_movements (id) ON DELETE CASCADE,
        	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_movement_animals_animal_id ON livestock_movement_animals (animal_id)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS livestock_movement_animals CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_movements CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_animals CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_lots CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_pastures CASCADE")
