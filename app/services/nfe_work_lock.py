"""Coordenação de trabalho caro entre processos, sem manter transação aberta."""

from contextlib import contextmanager
from hashlib import sha256
from threading import Lock

from sqlalchemy import text

_guard = Lock()
_running: set[str] = set()


@contextmanager
def try_work_lock(db, key: str):
    bind = db.get_bind()
    if bind.dialect.name == "postgresql":
        lock_id = int.from_bytes(sha256(key.encode()).digest()[:8], "big", signed=True)
        with bind.connect() as conn:
            params = {"key": lock_id}
            acquired = conn.execute(text("SELECT pg_try_advisory_lock(:key)"), params).scalar_one()
            try:
                conn.commit()
                yield acquired
            finally:
                if acquired:
                    try:
                        conn.execute(text("SELECT pg_advisory_unlock(:key)"), params)
                        conn.commit()
                    except Exception:
                        # Uma conexão devolvida ao pool nunca pode carregar o lock.
                        conn.invalidate()
        return

    with _guard:
        acquired = key not in _running
        if acquired:
            _running.add(key)
    try:
        yield acquired
    finally:
        if acquired:
            with _guard:
                _running.remove(key)
