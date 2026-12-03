"""Colheita no app: identidade (uuid) dos lotes, usada pelo registro offline e pelas fotos.

Só adiciona; o código anterior funciona com o esquema novo.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-03
"""
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS uuid UUID")
    op.execute("UPDATE harvest_records SET uuid = gen_random_uuid() WHERE uuid IS NULL")
    op.execute("ALTER TABLE harvest_records ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
    op.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_harvest_records_uuid ON harvest_records (uuid)")


def downgrade() -> None:
    pass  # A coluna fica (o modelo atual a usa); remover só numa migration de contração futura.
