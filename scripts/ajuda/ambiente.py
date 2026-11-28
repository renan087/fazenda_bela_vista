"""Servidor efêmero de captura. Executado como subprocesso por capturar.cjs."""
import base64
from datetime import date
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sys
from tempfile import TemporaryDirectory

import uvicorn
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from itsdangerous import TimestampSigner
from starlette.middleware.sessions import SessionMiddleware

ROOT = Path(__file__).resolve().parents[2]



def main():
    with TemporaryDirectory(prefix="sisfarm-ajuda-") as workspace:
        os.chdir(workspace)
        app_dir = Path("app")
        shutil.copytree(ROOT / "app", app_dir, ignore=shutil.ignore_patterns("static", "templates", "__pycache__"))
        sys.path.insert(0, workspace)
        Path("docs").symlink_to(ROOT / "docs")
        (app_dir / "templates").symlink_to(ROOT / "app/templates")
        static = app_dir / "static"
        static.mkdir()
        for file in (ROOT / "app/static").iterdir():
            if file.name != "generated":
                (static / file.name).symlink_to(file)
        os.environ["DATABASE_URL_OVERRIDE"] = "sqlite:///" + str(Path(workspace) / "demo.db")
        from app.db.base import Base
        from app.db.session import engine, SessionLocal, set_database_timezone
        from sqlalchemy import event
        event.remove(engine, "connect", set_database_timezone)
        from app.models import CropSeason, Farm, Organization, User
        from app.routers import auth
        from app.web import routes

        Base.metadata.create_all(engine)
        email = "ana@example.test"
        with SessionLocal() as db:
            db.add(Organization(id=1, name="Cooperativa de demonstração", slug="sisfarm", onboarding_dismissed=True))
            db.add(User(id=1, organization_id=1, email=email, name="Ana Campo", hashed_password="inutilizável", is_admin=True))
            for i, name in enumerate(("Fazenda do Ipê", "Sítio da Serra"), 1):
                db.add(Farm(id=i, organization_id=1, name=name, location="Bahia", total_area=42))
                db.flush()
                db.add(CropSeason(farm_id=i, name="Café de demonstração", culture="Café", status="ativa",
                                  start_date=date(2026, 1, 1), end_date=date(2026, 12, 31), cultivated_area=8))
            db.commit()
        key = secrets.token_urlsafe(32)
        cookie = TimestampSigner(key).sign(base64.b64encode(json.dumps({"user_email": email}).encode())).decode()
        app = FastAPI()
        app.add_middleware(SessionMiddleware, secret_key=key, session_cookie="help_demo")
        app.mount("/static", StaticFiles(directory=static, follow_symlink=True), name="static")
        app.include_router(auth.router)
        app.include_router(routes.router)

        def offline(event, args):
            if event in {"socket.connect", "socket.getaddrinfo"}:
                raise OSError("Integrações externas desativadas na captura")

        server_socket = socket.socket()
        server_socket.bind(("127.0.0.1", 0))
        server_socket.listen()
        print(json.dumps({"port": server_socket.getsockname()[1], "cookie": cookie}), flush=True)
        sys.addaudithook(offline)
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False))
        server.run(sockets=[server_socket])


if __name__ == "__main__":
    main()
