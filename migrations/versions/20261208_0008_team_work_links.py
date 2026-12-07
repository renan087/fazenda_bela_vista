"""Quem fez: liga pessoas da equipe a operações, adubações, agendamentos e rondas.

Só cria a tabela team_work_links; nenhuma tabela existente muda. O texto responsible_name dos
registros continua sendo gravado (o app e os relatórios usam).

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-06
"""
from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        CREATE TABLE team_work_links (
        	id SERIAL NOT NULL,
        	organization_id INTEGER NOT NULL,
        	record_type VARCHAR(20) NOT NULL,
        	record_id INTEGER NOT NULL,
        	worker_id INTEGER NOT NULL,
        	legacy BOOLEAN NOT NULL DEFAULT false,
        	created_at TIMESTAMP WITH TIME ZONE,
        	PRIMARY KEY (id),
        	CONSTRAINT uq_team_work_links UNIQUE (record_type, record_id, worker_id),
        	FOREIGN KEY(organization_id) REFERENCES organizations (id) ON DELETE CASCADE,
        	FOREIGN KEY(worker_id) REFERENCES team_workers (id) ON DELETE CASCADE
        )
        """
    )
    op.execute("CREATE INDEX ix_team_work_links_record ON team_work_links (record_type, record_id)")
    op.execute("CREATE INDEX ix_team_work_links_organization_id ON team_work_links (organization_id)")
    op.execute("CREATE INDEX ix_team_work_links_worker_id ON team_work_links (worker_id)")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS team_work_links CASCADE")
