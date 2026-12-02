"""Servidor LOCAL só com a API do app (/api/m1), para desenvolver o SiSFarm Mobile no emulador.

Não sobe as rotinas do web (backup, cobrança, e-mails, WhatsApp), então é seguro rodar com o
banco local. Recusa qualquer banco que não seja localhost.

Uso (no diretório do backend):
    DATABASE_URL_OVERRIDE=postgresql://localhost/sisfarm_dev \
    .venv/bin/python scripts/mobile_dev_server.py

O app no emulador Android acessa o Mac em http://10.0.2.2:8000.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# Desliga integrações externas neste processo (vale mais que o .env).
for name in ("SMTP_HOST", "SUPABASE_URL", "SUPABASE_SERVICE_ROLE_KEY", "OPENAI_API_KEY", "ASAAS_API_KEY",
             "WHATSAPP_ACCESS_TOKEN", "ANTHROPIC_API_KEY"):
    os.environ[name] = ""
os.environ.setdefault("MOBILE_NEW_DEVICE_EMAIL_CHECK", "false")

import uvicorn  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402

from app.api.mobile.router import router  # noqa: E402
from app.core.config import get_settings  # noqa: E402
from app.db.init_db import create_tables  # noqa: E402
from app.db.migrations import run_migrations  # noqa: E402


def main() -> None:
    url = make_url(get_settings().database_url)
    if url.host not in (None, "localhost", "127.0.0.1"):
        raise SystemExit(f"Recusado: este servidor só roda com banco local (recebido host={url.host!r}).")
    create_tables()
    run_migrations()
    app = FastAPI(title="SiSFarm Mobile API (dev)")
    app.include_router(router)
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), log_level="info")


if __name__ == "__main__":
    main()
