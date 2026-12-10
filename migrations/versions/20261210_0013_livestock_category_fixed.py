"""Pecuária: categoria do animal escolhida pelo produtor (não muda com a idade).

Revision ID: 0013
Revises: 0012
Create Date: 2026-12-10
"""
from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE livestock_animals ADD COLUMN IF NOT EXISTS category_fixed BOOLEAN NOT NULL DEFAULT false")


def downgrade() -> None:
    op.execute("ALTER TABLE livestock_animals DROP COLUMN IF EXISTS category_fixed")
