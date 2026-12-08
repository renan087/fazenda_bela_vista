"""Empreitas com medição: como paga (por medida ou valor fechado), medições e o vínculo do apontamento.

Acrescenta colunas em labor_contracts (sem dados ainda: a empreita não tinha tela), cria
labor_measurements e liga labor_entries à medição que o gerou.

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-06
"""
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        ALTER TABLE labor_contracts
            ADD COLUMN pay_mode VARCHAR(20) NOT NULL DEFAULT 'fechado',
            ADD COLUMN unit VARCHAR(20),
            ADD COLUMN unit_price NUMERIC(14, 4),
            ADD COLUMN planned_quantity NUMERIC(14, 3),
            ADD COLUMN plot_ids TEXT NOT NULL DEFAULT '',
            ADD COLUMN worker_ids TEXT NOT NULL DEFAULT '',
            ADD COLUMN created_by_user_id INTEGER REFERENCES users (id) ON DELETE SET NULL,
            ADD COLUMN updated_at TIMESTAMP WITH TIME ZONE
        """
    )
    op.execute(
        """
        CREATE TABLE labor_measurements (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	contract_id INTEGER NOT NULL,
        	measure_date DATE NOT NULL,
        	quantity NUMERIC(14, 3) NOT NULL,
        	amount NUMERIC(14, 2) NOT NULL DEFAULT 0,
        	measured_by VARCHAR(120),
        	notes TEXT,
        	status VARCHAR(20) NOT NULL DEFAULT 'ativa',
        	created_by_user_id INTEGER,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	cancelled_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(contract_id) REFERENCES labor_contracts (id) ON DELETE CASCADE,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute("CREATE INDEX ix_labor_measurements_contract_id ON labor_measurements (contract_id)")
    op.execute("CREATE INDEX ix_labor_measurements_organization_id ON labor_measurements (organization_id)")
    op.execute("ALTER TABLE labor_entries ADD COLUMN measurement_id INTEGER REFERENCES labor_measurements (id) ON DELETE SET NULL")
    op.execute("CREATE INDEX ix_labor_entries_measurement_id ON labor_entries (measurement_id)")


def downgrade() -> None:
    op.execute("ALTER TABLE labor_entries DROP COLUMN IF EXISTS measurement_id")
    op.execute("DROP TABLE IF EXISTS labor_measurements CASCADE")
    op.execute(
        """
        ALTER TABLE labor_contracts
            DROP COLUMN IF EXISTS pay_mode, DROP COLUMN IF EXISTS unit, DROP COLUMN IF EXISTS unit_price,
            DROP COLUMN IF EXISTS planned_quantity, DROP COLUMN IF EXISTS plot_ids, DROP COLUMN IF EXISTS worker_ids,
            DROP COLUMN IF EXISTS created_by_user_id, DROP COLUMN IF EXISTS updated_at
        """
    )
