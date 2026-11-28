"""Servidor efêmero de captura com dados fictícios realistas para a Central de Ajuda."""
from __future__ import annotations

import base64
from datetime import date
from decimal import Decimal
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

        from sqlalchemy import event
        from app.db.base import Base
        from app.db.session import SessionLocal, engine, set_database_timezone

        try:
            event.remove(engine, "connect", set_database_timezone)
        except Exception:
            pass

        from app.models import (
            CoffeeVariety,
            CropSeason,
            Farm,
            HarvestRecord,
            InputCatalog,
            Organization,
            Plot,
            RainfallRecord,
            User,
        )
        from app.routers import auth
        from app.web import digital_documents, routes

        Base.metadata.create_all(engine)
        email = "ana@example.test"
        with SessionLocal() as db:
            db.add(Organization(id=1, name="Cooperativa de demonstração", slug="sisfarm", onboarding_dismissed=True))
            db.add(User(id=1, organization_id=1, email=email, name="Ana Campo", hashed_password="inutilizável", is_admin=True))
            for i, name in enumerate(("Fazenda do Ipê", "Sítio da Serra"), 1):
                db.add(Farm(id=i, organization_id=1, name=name, location="Patrocínio - MG", total_area=42))
                db.flush()
                db.add(
                    CropSeason(
                        farm_id=i,
                        name="Safra 2026/2027",
                        culture="Café",
                        status="ativa",
                        start_date=date(2026, 1, 1),
                        end_date=date(2026, 12, 31),
                        cultivated_area=18,
                    )
                )
            db.flush()
            var = CoffeeVariety(organization_id=1, name="Catuaí Vermelho IAC 144", notes="Alta produtividade e boa peneira")
            db.add(var)
            db.flush()
            plot = Plot(
                farm_id=1,
                variety_id=var.id,
                name="Talhão Alto do Ipê",
                area_hectares=6.5,
                plant_count=26000,
                spacing_row_meters=3.5,
                spacing_plant_meters=0.7,
            )
            db.add(plot)
            db.flush()
            db.add(
                RainfallRecord(
                    farm_id=1,
                    plot_id=plot.id,
                    rainfall_date=date(2026, 9, 1),
                    millimeters=24.5,
                    notes="Chuva uniforme à tarde",
                )
            )
            db.add(
                InputCatalog(
                    organization_id=1,
                    name="Diesel S10",
                    normalized_name="diesel s10",
                    category="Combustíveis",
                    item_type="combustivel",
                    default_unit="L",
                    low_stock_threshold=100,
                )
            )
            db.add(
                InputCatalog(
                    organization_id=1,
                    name="NPK 20-05-20",
                    normalized_name="npk 20-05-20",
                    category="Fertilizantes",
                    item_type="insumo_agricola",
                    default_unit="kg",
                    low_stock_threshold=500,
                )
            )
            db.add(
                HarvestRecord(
                    season_id=1,
                    plot_id=plot.id,
                    harvest_date=date(2026, 8, 20),
                    lot_code="2026-L001",
                    harvest_type="derriça",
                    measure_unit="litros",
                    measured_quantity=Decimal("4800"),
                    yield_factor=Decimal("480"),
                    sacks_produced=Decimal("10.00"),
                    sacks_estimated=True,
                    initial_destination="terreiro",
                )
            )
            db.commit()

        key = secrets.token_urlsafe(32)
        session_payload = {
            "user_email": email,
            "active_farm_id": 1,
            "active_season_id": 1,
        }
        cookie = TimestampSigner(key).sign(base64.b64encode(json.dumps(session_payload).encode())).decode()
        cookie_no_ctx = TimestampSigner(key).sign(base64.b64encode(json.dumps({"user_email": email}).encode())).decode()

        app = FastAPI()
        app.add_middleware(SessionMiddleware, secret_key=key, session_cookie="help_demo")
        app.mount("/static", StaticFiles(directory=static, follow_symlink=True), name="static")
        app.include_router(auth.router)
        app.include_router(digital_documents.router)
        app.include_router(routes.router)

        def offline(event_name, args):
            if event_name in {"socket.connect", "socket.getaddrinfo"}:
                host = args[0][0] if event_name == "socket.connect" and isinstance(args[0], tuple) else args[0]
                if host not in ("127.0.0.1", "localhost", "::1"):
                    raise OSError("Integrações externas desativadas na captura")

        server_socket = socket.socket()
        server_socket.bind(("127.0.0.1", 0))
        server_socket.listen()
        print(
            json.dumps({"port": server_socket.getsockname()[1], "cookie": cookie, "cookie_no_ctx": cookie_no_ctx}),
            flush=True,
        )
        sys.addaudithook(offline)
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False))
        server.run(sockets=[server_socket])


if __name__ == "__main__":
    main()
