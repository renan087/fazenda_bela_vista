"""Máquinas no app: identidade (uuid) das manutenções, usada pelo registro offline e pelas fotos.

Só adiciona; o código anterior funciona com o esquema novo.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-03
"""
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE equipment_maintenances ADD COLUMN IF NOT EXISTS uuid UUID")
    op.execute("UPDATE equipment_maintenances SET uuid = gen_random_uuid() WHERE uuid IS NULL")
    op.execute("ALTER TABLE equipment_maintenances ALTER COLUMN uuid SET DEFAULT gen_random_uuid(), ALTER COLUMN uuid SET NOT NULL")
    op.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_equipment_maintenances_uuid ON equipment_maintenances (uuid)")


def downgrade() -> None:
    pass  # A coluna fica (o modelo atual a usa); remover só numa migration de contração futura.
