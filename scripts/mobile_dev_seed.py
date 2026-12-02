"""Cria dados de teste LOCAIS para o app: organização, fazendas, talhões e um usuário de campo.

Credenciais de teste (somente banco local; nunca use em produção):
    e-mail: campo@sisfarm.test
    senha:  definida em MOBILE_DEV_PASSWORD (padrão: Campo-Teste-2026)

Uso:
    DATABASE_URL_OVERRIDE=postgresql://localhost/sisfarm_dev .venv/bin/python scripts/mobile_dev_seed.py
"""

from __future__ import annotations

import os
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy.engine import make_url  # noqa: E402

from app.core.config import get_settings  # noqa: E402
from app.core.security import get_password_hash  # noqa: E402
from app.db.session import SessionLocal  # noqa: E402
from app.models import Farm, Organization, Plot, RainfallRecord, Role, User  # noqa: E402
from app.services.rbac_service import ROLE_SLUG_ADMIN, ensure_organization_roles, seed_permissions, set_user_roles_for_organization  # noqa: E402

EMAIL = "campo@sisfarm.test"


def main() -> None:
    url = make_url(get_settings().database_url)
    if url.host not in (None, "localhost", "127.0.0.1"):
        raise SystemExit("Recusado: só para banco local.")
    password = os.environ.get("MOBILE_DEV_PASSWORD", "Campo-Teste-2026")
    with SessionLocal() as db:
        org = db.query(Organization).filter_by(slug="fazenda-demo-mobile").first()
        if not org:
            org = Organization(name="Fazenda Demonstração", slug="fazenda-demo-mobile")
            db.add(org)
            db.flush()
        seed_permissions(db)
        ensure_organization_roles(db, org.id)
        user = db.query(User).filter_by(email=EMAIL).first()
        if not user:
            user = User(name="Joana Campo", email=EMAIL, hashed_password=get_password_hash(password), organization_id=org.id)
            db.add(user)
            db.flush()
        user.hashed_password = get_password_hash(password)
        admin_role = db.query(Role).filter_by(organization_id=org.id, slug=ROLE_SLUG_ADMIN).one()
        set_user_roles_for_organization(db, user, [admin_role.id])
        farms = {f.name: f for f in db.query(Farm).filter_by(organization_id=org.id)}
        for name, area in (("Bela Vista", 120), ("Santa Rita", 48)):
            if name not in farms:
                farm = Farm(organization_id=org.id, name=name, location="Patrocínio, MG", total_area=area)
                db.add(farm)
                db.flush()
                farms[name] = farm
                for index in range(1, 4):
                    db.add(Plot(farm_id=farm.id, name=f"Talhão {index}", area_hectares=10 * index, plant_count=4000 * index))
        db.flush()
        main_farm = farms["Bela Vista"]
        user.active_farm_id = main_farm.id
        if not db.query(RainfallRecord).filter_by(farm_id=main_farm.id).count():
            today = date.today()
            for offset, mm in ((1, 12.5), (4, 3.2), (9, 28.0), (35, 41.5), (40, 7.0)):
                db.add(RainfallRecord(farm_id=main_farm.id, rainfall_date=today - timedelta(days=offset), millimeters=mm,
                                      source="Pluviômetro"))
        db.commit()
    print(f"Pronto: {EMAIL} na organização 'Fazenda Demonstração' (banco local).")


if __name__ == "__main__":
    main()
