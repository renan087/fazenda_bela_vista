"""Ambiente do Alembic.

Usa a conexão recebida de ``app.db.migrations`` (já com a trava consultiva) ou abre uma nova a
partir de ``app.core.config`` quando chamado pela linha de comando (``alembic upgrade head``).
"""

from alembic import context
from sqlalchemy import create_engine, pool

import app.models  # noqa: F401  (registra os modelos no metadata)
from app.core.config import get_settings
from app.db.base import Base

target_metadata = Base.metadata


def _include_object(obj, name, type_, reflected, compare_to):
    # O autogenerate só considera tabelas sob responsabilidade do Alembic.
    if type_ == "table":
        return bool(getattr(obj, "info", {}).get("managed_by") == "alembic")
    return True


def _run(connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=_include_object,
        transaction_per_migration=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connection = context.config.attributes.get("connection")
    if connection is not None:
        _run(connection)
        return
    url = context.config.get_main_option("sqlalchemy.url") or get_settings().database_url
    engine = create_engine(url, poolclass=pool.NullPool, future=True)
    with engine.connect() as conn:
        _run(conn)
        conn.commit()


if context.is_offline_mode():
    raise SystemExit("Use o modo online (alembic upgrade head) com o banco certo em DATABASE_URL_OVERRIDE.")
run_migrations_online()
