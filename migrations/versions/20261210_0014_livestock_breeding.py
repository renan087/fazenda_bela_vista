"""Pecuária (etapa 5): reprodução — estação de monta, protocolos de IATF e monta com touro, fêmeas de cada protocolo,
inseminações, diagnósticos de prenhez, decisões sobre as vazias e desmamas.

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-10
"""
from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE livestock_breeding_seasons (
	id SERIAL NOT NULL, 
	organization_id INTEGER NOT NULL, 
	farm_id INTEGER NOT NULL, 
	name VARCHAR(80) NOT NULL, 
	starts_on DATE NOT NULL, 
	ends_on DATE NOT NULL, 
	notes VARCHAR(200), 
	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
	version INTEGER DEFAULT '1' NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE, 
	updated_at TIMESTAMP WITH TIME ZONE, 
	PRIMARY KEY (id), 
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE
)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_breeding_seasons_uuid ON livestock_breeding_seasons (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_seasons_organization_id ON livestock_breeding_seasons (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_seasons_farm_id ON livestock_breeding_seasons (farm_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_protocols (
	id SERIAL NOT NULL, 
	organization_id INTEGER NOT NULL, 
	farm_id INTEGER NOT NULL, 
	season_id INTEGER, 
	name VARCHAR(120) NOT NULL, 
	kind VARCHAR(10) NOT NULL, 
	model VARCHAR(12) NOT NULL, 
	d0 DATE NOT NULL, 
	steps TEXT NOT NULL, 
	done VARCHAR(60) DEFAULT '' NOT NULL, 
	semen_input_id INTEGER, 
	sire VARCHAR(80), 
	status VARCHAR(12) NOT NULL, 
	created_by_user_id INTEGER, 
	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
	version INTEGER DEFAULT '1' NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE, 
	updated_at TIMESTAMP WITH TIME ZONE, 
	PRIMARY KEY (id), 
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE, 
	FOREIGN KEY(season_id) REFERENCES livestock_breeding_seasons (id) ON DELETE SET NULL, 
	FOREIGN KEY(semen_input_id) REFERENCES input_catalog (id) ON DELETE SET NULL, 
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_protocols_uuid ON livestock_protocols (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_protocols_organization_id ON livestock_protocols (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_protocols_farm_id ON livestock_protocols (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_protocols_season_id ON livestock_protocols (season_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_protocol_animals (
	protocol_id INTEGER NOT NULL, 
	animal_id INTEGER NOT NULL, 
	PRIMARY KEY (protocol_id, animal_id), 
	FOREIGN KEY(protocol_id) REFERENCES livestock_protocols (id) ON DELETE CASCADE, 
	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE
)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_protocol_animals_animal_id ON livestock_protocol_animals (animal_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_breeding_events (
	id SERIAL NOT NULL, 
	organization_id INTEGER NOT NULL, 
	farm_id INTEGER NOT NULL, 
	animal_id INTEGER NOT NULL, 
	protocol_id INTEGER, 
	session_id INTEGER, 
	kind VARCHAR(14) NOT NULL, 
	event_date DATE NOT NULL, 
	result VARCHAR(14), 
	source VARCHAR(10), 
	sire VARCHAR(80), 
	ecc NUMERIC(2, 1), 
	expected_calving DATE, 
	weight_kg NUMERIC(6, 1), 
	notes VARCHAR(160), 
	created_by_user_id INTEGER, 
	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
	version INTEGER DEFAULT '1' NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE, 
	updated_at TIMESTAMP WITH TIME ZONE, 
	PRIMARY KEY (id), 
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE, 
	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE, 
	FOREIGN KEY(protocol_id) REFERENCES livestock_protocols (id) ON DELETE SET NULL, 
	FOREIGN KEY(session_id) REFERENCES livestock_sessions (id) ON DELETE SET NULL, 
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_livestock_breeding_events_uuid ON livestock_breeding_events (uuid)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_events_protocol_id ON livestock_breeding_events (protocol_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_events_animal_date ON livestock_breeding_events (animal_id, event_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_events_organization_id ON livestock_breeding_events (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_breeding_events_farm_id ON livestock_breeding_events (farm_id)
        """
    )


def downgrade() -> None:
    for table in ("livestock_breeding_events", "livestock_protocol_animals", "livestock_protocols", "livestock_breeding_seasons"):
        op.execute(f"DROP TABLE IF EXISTS {table}")
