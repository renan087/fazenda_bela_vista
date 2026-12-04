"""Setores no app: identidade (uuid) dos setores, usada para criar e redesenhar o contorno sem internet.

Só adiciona; o código anterior funciona com o esquema novo.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-03
"""
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE plots ADD COLUMN IF NOT EXISTS uuid UUID")
    op.execute("UPDATE plots SET uuid = gen_random_uuid() WHERE uuid IS NULL")
    op.execute("ALTER TABLE plots ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
    op.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_plots_uuid ON plots (uuid)")


def downgrade() -> None:
    pass  # A coluna fica (o modelo atual a usa); remover só numa migration de contração futura.
