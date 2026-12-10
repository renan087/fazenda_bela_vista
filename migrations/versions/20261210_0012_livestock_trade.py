"""Pecuária (etapa 3): compra e venda de gado — compras, vendas com GTA e nota, itens com carcaça e documentos (PDF).

Também acrescenta em livestock_animals o custo de entrada e a compra de origem.

Revision ID: 0012
Revises: 0011
Create Date: 2026-12-10
"""
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE livestock_purchases (
        	id SERIAL NOT NULL, 
        	organization_id INTEGER NOT NULL, 
        	farm_id INTEGER NOT NULL, 
        	arrival_date DATE NOT NULL, 
        	seller_name VARCHAR(180) NOT NULL, 
        	seller_city VARCHAR(120), 
        	description VARCHAR(160), 
        	categories TEXT NOT NULL, 
        	head_count INTEGER NOT NULL, 
        	total_kg NUMERIC(12, 1), 
        	price_mode VARCHAR(10) NOT NULL, 
        	price NUMERIC(12, 2) NOT NULL, 
        	animals_value NUMERIC(14, 2) NOT NULL, 
        	freight NUMERIC(12, 2) NOT NULL, 
        	commission NUMERIC(12, 2) NOT NULL, 
        	total_cost NUMERIC(14, 2) NOT NULL, 
        	installments INTEGER NOT NULL, 
        	first_due DATE, 
        	gta_number VARCHAR(40), 
        	gta_series VARCHAR(10), 
        	nfe_number VARCHAR(60), 
        	lot_id INTEGER, 
        	pasture_id INTEGER, 
        	quarantine_until DATE, 
        	finance_transaction_id INTEGER, 
        	freight_transaction_id INTEGER, 
        	notes TEXT, 
        	created_by_user_id INTEGER, 
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
        	version INTEGER DEFAULT '1' NOT NULL, 
        	created_at TIMESTAMP WITH TIME ZONE, 
        	updated_at TIMESTAMP WITH TIME ZONE, 
        	PRIMARY KEY (id), 
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE, 
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL, 
        	FOREIGN KEY(pasture_id) REFERENCES livestock_pastures (id) ON DELETE SET NULL, 
        	FOREIGN KEY(finance_transaction_id) REFERENCES finance_transactions (id) ON DELETE SET NULL, 
        	FOREIGN KEY(freight_transaction_id) REFERENCES finance_transactions (id) ON DELETE SET NULL, 
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_purchases_organization_id ON livestock_purchases (organization_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_purchases_farm_date ON livestock_purchases (farm_id, arrival_date)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_sales (
        	id SERIAL NOT NULL, 
        	organization_id INTEGER NOT NULL, 
        	farm_id INTEGER NOT NULL, 
        	sale_date DATE NOT NULL, 
        	buyer_id INTEGER, 
        	buyer_name VARCHAR(180) NOT NULL, 
        	buyer_city VARCHAR(120), 
        	purpose VARCHAR(12) NOT NULL, 
        	price_mode VARCHAR(10) NOT NULL, 
        	price NUMERIC(12, 2) NOT NULL, 
        	yield_pct NUMERIC(5, 2), 
        	funrural_pct NUMERIC(5, 2) NOT NULL, 
        	head_count INTEGER NOT NULL, 
        	live_kg NUMERIC(12, 1), 
        	gross NUMERIC(14, 2) NOT NULL, 
        	net NUMERIC(14, 2) NOT NULL, 
        	estimated_net NUMERIC(14, 2) NOT NULL, 
        	carcass_kg NUMERIC(12, 1), 
        	status VARCHAR(12) NOT NULL, 
        	closed_on DATE, 
        	due_date DATE, 
        	gta_number VARCHAR(40), 
        	gta_series VARCHAR(10), 
        	gta_valid_until DATE, 
        	nfe_number VARCHAR(60), 
        	finance_transaction_id INTEGER, 
        	notes TEXT, 
        	created_by_user_id INTEGER, 
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
        	version INTEGER DEFAULT '1' NOT NULL, 
        	created_at TIMESTAMP WITH TIME ZONE, 
        	updated_at TIMESTAMP WITH TIME ZONE, 
        	PRIMARY KEY (id), 
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE, 
        	FOREIGN KEY(buyer_id) REFERENCES coffee_buyers (id) ON DELETE SET NULL, 
        	FOREIGN KEY(finance_transaction_id) REFERENCES finance_transactions (id) ON DELETE SET NULL, 
        	FOREIGN KEY(created_by_user_id) REFERENCES users (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sales_farm_date ON livestock_sales (farm_id, sale_date)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sales_organization_id ON livestock_sales (organization_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_sale_items (
        	id SERIAL NOT NULL, 
        	sale_id INTEGER NOT NULL, 
        	animal_id INTEGER NOT NULL, 
        	lot_id INTEGER, 
        	live_kg NUMERIC(7, 1), 
        	carcass_kg NUMERIC(7, 1), 
        	grading VARCHAR(80), 
        	uuid UUID DEFAULT gen_random_uuid() NOT NULL, 
        	version INTEGER DEFAULT '1' NOT NULL, 
        	created_at TIMESTAMP WITH TIME ZONE, 
        	updated_at TIMESTAMP WITH TIME ZONE, 
        	PRIMARY KEY (id), 
        	FOREIGN KEY(sale_id) REFERENCES livestock_sales (id) ON DELETE CASCADE, 
        	FOREIGN KEY(animal_id) REFERENCES livestock_animals (id) ON DELETE CASCADE, 
        	FOREIGN KEY(lot_id) REFERENCES livestock_lots (id) ON DELETE SET NULL
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sale_items_sale_id ON livestock_sale_items (sale_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_sale_items_animal_id ON livestock_sale_items (animal_id)
        """
    )
    op.execute(
        """
        CREATE TABLE livestock_documents (
        	id SERIAL NOT NULL, 
        	organization_id INTEGER NOT NULL, 
        	farm_id INTEGER NOT NULL, 
        	owner_type VARCHAR(10) NOT NULL, 
        	owner_id INTEGER NOT NULL, 
        	kind VARCHAR(10) NOT NULL, 
        	filename VARCHAR(255) NOT NULL, 
        	content_type VARCHAR(120) NOT NULL, 
        	file_data BYTEA NOT NULL, 
        	created_at TIMESTAMP WITH TIME ZONE, 
        	PRIMARY KEY (id), 
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE, 
        	FOREIGN KEY(farm_id) REFERENCES farms (id) ON DELETE CASCADE
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_documents_owner ON livestock_documents (owner_type, owner_id)
        """
    )
    op.execute(
        """
        CREATE INDEX ix_livestock_documents_organization_id ON livestock_documents (organization_id)
        """
    )
    op.execute("ALTER TABLE livestock_animals ADD COLUMN IF NOT EXISTS entry_cost NUMERIC(12, 2)")
    op.execute("ALTER TABLE livestock_animals ADD COLUMN IF NOT EXISTS purchase_id INTEGER REFERENCES livestock_purchases (id) ON DELETE SET NULL")
    op.execute("CREATE INDEX IF NOT EXISTS ix_livestock_animals_purchase_id ON livestock_animals (purchase_id)")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_livestock_animals_purchase_id")
    op.execute("ALTER TABLE livestock_animals DROP COLUMN IF EXISTS purchase_id")
    op.execute("ALTER TABLE livestock_animals DROP COLUMN IF EXISTS entry_cost")
    op.execute("DROP TABLE IF EXISTS livestock_documents CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_sale_items CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_sales CASCADE")
    op.execute("DROP TABLE IF EXISTS livestock_purchases CASCADE")
