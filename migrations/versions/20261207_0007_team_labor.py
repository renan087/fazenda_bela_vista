"""Equipe e diárias: pessoas, valores com vigência, apontamentos, rateio, vales e acertos.

Só cria tabelas novas; nenhuma tabela existente muda. As que o app vai sincronizar
(team_workers, team_crews, labor_entries) já nascem com uuid e version; os gatilhos de
sync_changes entram quando o módulo chegar ao app.

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-05
"""
from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE labor_services (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	name VARCHAR(120) NOT NULL,
        	unit VARCHAR(20) NOT NULL,
        	unit_label VARCHAR(40),
        	is_harvest BOOLEAN NOT NULL,
        	is_active BOOLEAN NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_services_organization_id ON labor_services (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE team_crews (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	name VARCHAR(120) NOT NULL,
        	leader_name VARCHAR(120),
        	is_active BOOLEAN NOT NULL,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_crews_organization_id ON team_crews (organization_id)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_team_crews_uuid ON team_crews (uuid)
        """
    )
    op.execute(
        """
        CREATE TABLE team_fixed_cost_rules (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	criterion VARCHAR(20) NOT NULL,
        	divisor NUMERIC(8, 2),
        	valid_from DATE NOT NULL,
        	created_by_user_id INTEGER,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_fixed_cost_rules_organization_id ON team_fixed_cost_rules (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE team_settings (
        	organization_id INTEGER NOT NULL,
        	last_allocation_method VARCHAR(20),
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (organization_id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE TABLE labor_settlements (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	period_start DATE NOT NULL,
        	period_end DATE NOT NULL,
        	status VARCHAR(20) NOT NULL,
        	payment_when VARCHAR(10) NOT NULL,
        	due_date DATE,
        	finance_account_id INTEGER,
        	total_net NUMERIC(14, 2) NOT NULL,
        	notes TEXT,
        	created_by_user_id INTEGER,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	cancelled_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(finance_account_id) REFERENCES finance_accounts (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_settlements_farm_id ON labor_settlements (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_settlements_organization_id ON labor_settlements (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE team_workers (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	name VARCHAR(160) NOT NULL,
        	nickname VARCHAR(80),
        	kind VARCHAR(20) NOT NULL,
        	role_title VARCHAR(80),
        	crew_id INTEGER,
        	user_id INTEGER,
        	monthly_salary NUMERIC(14, 2),
        	cpf VARCHAR(14),
        	phone VARCHAR(30),
        	email VARCHAR(160),
        	pix_key VARCHAR(140),
        	notes TEXT,
        	is_active BOOLEAN NOT NULL,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(crew_id) REFERENCES team_crews (id) ON DELETE SET NULL,
        	FOREIGN KEY(user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_workers_crew_id ON team_workers (crew_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_workers_organization_id ON team_workers (organization_id)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_team_workers_uuid ON team_workers (uuid)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_contracts (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	name VARCHAR(160) NOT NULL,
        	service_id INTEGER,
        	mode VARCHAR(20) NOT NULL,
        	contractor_worker_id INTEGER,
        	total_amount NUMERIC(14, 2) NOT NULL,
        	status VARCHAR(20) NOT NULL,
        	start_date DATE,
        	notes TEXT,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(service_id) REFERENCES labor_services (id) ON DELETE SET NULL,
        	FOREIGN KEY(contractor_worker_id) REFERENCES team_workers (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_contracts_farm_id ON labor_contracts (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_contracts_organization_id ON labor_contracts (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_rates (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	service_id INTEGER,
        	worker_id INTEGER,
        	plot_id INTEGER,
        	unit VARCHAR(20) NOT NULL,
        	amount NUMERIC(14, 4) NOT NULL,
        	valid_from DATE NOT NULL,
        	valid_until DATE,
        	created_by_user_id INTEGER,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(service_id) REFERENCES labor_services (id) ON DELETE CASCADE,
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE CASCADE,
        	FOREIGN KEY(plot_id) REFERENCES plots (id) ON DELETE CASCADE,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_rates_organization_id ON labor_rates (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_rates_service_id ON labor_rates (service_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_rates_worker_id ON labor_rates (worker_id)
        """
    )
    op.execute(
        """
        CREATE TABLE team_worker_farms (
        	id SERIAL NOT NULL,
        	worker_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	PRIMARY KEY (id),
        	CONSTRAINT uq_team_worker_farms UNIQUE (worker_id, farm_id),
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_worker_farms_farm_id ON team_worker_farms (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_team_worker_farms_worker_id ON team_worker_farms (worker_id)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_advances (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	worker_id INTEGER NOT NULL,
        	advance_date DATE NOT NULL,
        	amount NUMERIC(14, 2) NOT NULL,
        	method VARCHAR(40) NOT NULL,
        	balance_before NUMERIC(14, 2) NOT NULL,
        	over_balance BOOLEAN NOT NULL,
        	finance_transaction_id INTEGER,
        	status VARCHAR(20) NOT NULL,
        	notes TEXT,
        	created_by_user_id INTEGER,
        	created_at TIMESTAMP WITH TIME ZONE NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE RESTRICT,
        	FOREIGN KEY(finance_transaction_id) REFERENCES finance_transactions (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_advances_farm_id ON labor_advances (farm_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_advances_organization_id ON labor_advances (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_advances_worker_id ON labor_advances (worker_id)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_settlement_items (
        	id SERIAL NOT NULL,
        	settlement_id INTEGER NOT NULL,
        	worker_id INTEGER NOT NULL,
        	days NUMERIC(8, 2) NOT NULL,
        	worked_amount NUMERIC(14, 2) NOT NULL,
        	fixed_adjustment NUMERIC(14, 2) NOT NULL,
        	advances_open NUMERIC(14, 2) NOT NULL,
        	advances_deducted NUMERIC(14, 2) NOT NULL,
        	net_amount NUMERIC(14, 2) NOT NULL,
        	finance_transaction_id INTEGER,
        	signing_document_id VARCHAR(64),
        	PRIMARY KEY (id),
        	FOREIGN KEY(settlement_id) REFERENCES labor_settlements (id) ON DELETE CASCADE,
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE RESTRICT,
        	FOREIGN KEY(finance_transaction_id) REFERENCES finance_transactions (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_settlement_items_settlement_id ON labor_settlement_items (settlement_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_settlement_items_worker_id ON labor_settlement_items (worker_id)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_entries (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	farm_id INTEGER NOT NULL,
        	season_id INTEGER,
        	work_date DATE NOT NULL,
        	worker_id INTEGER NOT NULL,
        	service_id INTEGER,
        	kind VARCHAR(20) NOT NULL,
        	quantity NUMERIC(12, 3) NOT NULL,
        	unit_label VARCHAR(40),
        	unit_value NUMERIC(14, 4) NOT NULL,
        	amount NUMERIC(14, 2) NOT NULL,
        	allocation_method VARCHAR(20),
        	status VARCHAR(20) NOT NULL,
        	settlement_id INTEGER,
        	contract_id INTEGER,
        	agricultural_operation_id INTEGER,
        	notes TEXT,
        	created_by_user_id INTEGER,
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
        	version INTEGER DEFAULT '1' NOT NULL,
        	created_at TIMESTAMP WITH TIME ZONE,
        	updated_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
        	FOREIGN KEY(season_id) REFERENCES crop_seasons (id) ON DELETE SET NULL,
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE RESTRICT,
        	FOREIGN KEY(service_id) REFERENCES labor_services (id) ON DELETE SET NULL,
        	FOREIGN KEY(settlement_id) REFERENCES labor_settlements (id) ON DELETE SET NULL,
        	FOREIGN KEY(contract_id) REFERENCES labor_contracts (id) ON DELETE SET NULL,
        	FOREIGN KEY(agricultural_operation_id) REFERENCES agricultural_operations (id) ON DELETE SET NULL,
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_agricultural_operation_id ON labor_entries (agricultural_operation_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_contract_id ON labor_entries (contract_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_farm_date ON labor_entries (farm_id, work_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_organization_id ON labor_entries (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_season_id ON labor_entries (season_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_settlement_id ON labor_entries (settlement_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_entries_worker_id ON labor_entries (worker_id)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX ux_labor_entries_uuid ON labor_entries (uuid)
        """
    )
    op.execute(
        """
        CREATE TABLE labor_allocations (
        	id SERIAL NOT NULL,
        	entry_id INTEGER NOT NULL,
        	plot_id INTEGER,
        	amount NUMERIC(14, 2) NOT NULL,
        	PRIMARY KEY (id),
        	FOREIGN KEY(entry_id) REFERENCES labor_entries (id) ON DELETE CASCADE,
        	FOREIGN KEY(plot_id) REFERENCES plots (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_allocations_entry_id ON labor_allocations (entry_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_labor_allocations_plot_id ON labor_allocations (plot_id)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS labor_allocations CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_entries CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_settlement_items CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_advances CASCADE")
    op.execute("DROP TABLE IF EXISTS team_worker_farms CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_rates CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_contracts CASCADE")
    op.execute("DROP TABLE IF EXISTS team_workers CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_settlements CASCADE")
    op.execute("DROP TABLE IF EXISTS team_settings CASCADE")
    op.execute("DROP TABLE IF EXISTS team_fixed_cost_rules CASCADE")
    op.execute("DROP TABLE IF EXISTS team_crews CASCADE")
    op.execute("DROP TABLE IF EXISTS labor_services CASCADE")
