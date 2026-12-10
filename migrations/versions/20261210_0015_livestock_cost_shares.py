"""Pecuária (etapa 6): rateio de despesas entre os lotes — o que foi pago no Financeiro (ou saiu do estoque) sem lote
é dividido entre os lotes do gado; o Financeiro não muda.

Revision ID: 0015
Revises: 0014
Create Date: 2026-12-10
"""
from alembic import op

revision = "0015"
down_revision = "0014"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE livestock_cost_shares (
	id SERIAL NOT NULL,
	organization_id INTEGER NOT NULL,
	farm_id INTEGER NOT NULL,
	finance_transaction_id INTEGER,
	stock_output_id INTEGER,
	lot_id INTEGER,
	category VARCHAR(20) NOT NULL,
	method VARCHAR(10) NOT NULL,
	share_date DATE NOT NULL,
	amount NUMERIC(12, 2) NOT NULL,
	heads INTEGER,
	created_by_user_id INTEGER,
	uuid UUID DEFAULT gen_random_uuid() NOT NULL,
	version INTEGER DEFAULT '1' NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE,
	updated_at TIMESTAMP WITH TIME ZONE,
	PRIMARY KEY (id),
	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE,
	FOREIGN KEY(finance_transaction_id) REFERENCES finance_transactions (id) ON DELETE CASCADE,
	FOREIGN KEY(stock_output_id) REFERENCES stock_outputs (id) ON DELETE CASCADE,
	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL,
	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
)
        """
    )
    for sql in (
        "CREATE UNIQUE INDEX ux_livestock_cost_shares_uuid ON livestock_cost_shares (uuid)",
        "CREATE INDEX ix_livestock_cost_shares_organization_id ON livestock_cost_shares (organization_id)",
        "CREATE INDEX ix_livestock_cost_shares_farm_date ON livestock_cost_shares (farm_id, share_date)",
        "CREATE INDEX ix_livestock_cost_shares_finance_transaction_id ON livestock_cost_shares (finance_transaction_id)",
        "CREATE INDEX ix_livestock_cost_shares_stock_output_id ON livestock_cost_shares (stock_output_id)",
        "CREATE INDEX ix_livestock_cost_shares_lot_id ON livestock_cost_shares (lot_id)",
    ):
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS livestock_cost_shares")
