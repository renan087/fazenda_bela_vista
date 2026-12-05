"""Conta de demonstração para a revisão e o teste fechado da Google Play (dados fictícios).

O que faz (pode rodar de novo; não duplica nada):
- organização própria "Fazenda Modelo (demonstração)" (slug ``demonstracao-google-play``), separada das contas reais;
- um usuário com o perfil Operador (todos os módulos, sem gerenciar usuários), sem verificação em duas etapas;
- fazendas, setores, variedades, safras, chuvas, produtos no estoque e máquinas, todos fictícios;
- liberação de acesso ("implantação") por 90 dias no plano com mais módulos, sem cobrança.

A senha é gerada aqui e gravada só no arquivo de ``--senha-arquivo`` (permissão 600); nunca aparece na tela.
Para entrar no app sem o código de aparelho novo, o e-mail também precisa estar em ``MOBILE_REVIEW_EMAILS``.

Uso (banco local):
    DATABASE_URL_OVERRIDE=postgresql://localhost/sisfarm_dev .venv/bin/python scripts/conta_demo_play.py \
        --senha-arquivo ~/Documents/sisfarm-play/conta-demonstracao.txt

Em produção só com autorização do responsável, acrescentando ``--confirmo-producao``.
``--nova-senha`` troca a senha (encerra os aparelhos conectados à conta de demonstração).
"""

from __future__ import annotations

import argparse
import os
import secrets
import string
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy.engine import make_url  # noqa: E402

from app.core.config import get_settings  # noqa: E402
from app.core.security import get_password_hash  # noqa: E402
from app.core.timezone import today_in_app_timezone  # noqa: E402
from app.db.session import SessionLocal  # noqa: E402
from app.models import (  # noqa: E402
    CoffeeVariety, CropSeason, EquipmentAsset, Farm, InputCatalog, Organization, Plot, PlotPlanting, PurchasedInput,
    RainfallRecord, Role, SubscriptionPlan, User,
)
from app.services.access_grants import MAX_GRANT_DAYS, active_grant, create_grant  # noqa: E402
from app.services.mobile.auth import REVIEW_ORGANIZATION_SLUG  # noqa: E402
from app.services.rbac_service import ROLE_SLUG_OPERATOR, ensure_organization_roles, seed_permissions, set_user_roles_for_organization  # noqa: E402
from app.services.subscription_plans import plan_modules  # noqa: E402

ORG_NAME = "Fazenda Modelo (demonstração)"
USER_NAME = "Produtor Demonstração"
DEFAULT_EMAIL = "demo.play@sisfarm.com.br"

FARMS = (("Fazenda Modelo", "Patrocínio, MG", 96), ("Sítio Boa Esperança", "Monte Carmelo, MG", 38))
VARIETIES = (("Catuaí Vermelho 144", "Media"), ("Mundo Novo 376", "Tardia"), ("Arara", "Tardia"))
PLOTS = (  # nome, gleba, variedade, plantio, área (ha), plantas, rua, planta, irrigação
    ("Setor 1 — Alto", "Gleba Norte", "Catuaí Vermelho 144", date(2018, 11, 5), 12.0, 57000, 3.5, 0.6, "drip"),
    ("Setor 2 — Represa", "Gleba Norte", "Arara", date(2021, 12, 1), 9.5, 52700, 3.6, 0.5, "drip"),
    ("Setor 3 — Baixada", "Baixada", "Mundo Novo 376", date(2015, 10, 20), 15.0, 56300, 3.8, 0.7, "none"),
)
STOCK = (  # produto, categoria, unidade, quantidade
    ("Ureia 46%", "Fertilizante", "kg", 2500), ("Cloreto de potássio", "Fertilizante", "kg", 1800),
    ("Nitrato de cálcio", "Solúvel", "kg", 600), ("Óleo diesel", "Combustível", "L", 900),
)
MACHINES = (("Trator Valtra A950", "Máquina", "trator", 2140), ("Pulverizador Arbus 2000", "Implemento", None, None),
            ("Caminhonete", "Veículo", None, None))


def _password() -> str:
    alphabet = string.ascii_letters + string.digits
    core = "".join(secrets.choice(alphabet) for _ in range(14))
    return f"Demo-{core}-{secrets.randbelow(90) + 10}"


def _write_secret(path: Path, email: str, password: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(
            "Conta de demonstração SiSFarm Mobile (Google Play)\n"
            f"E-mail: {email}\nSenha: {password}\n"
            "PIN: cada testador cria o seu no primeiro acesso (6 números).\n"
            "Informe estes dados em Play Console > Conteúdo do app > Acesso ao app.\n"
        )
    os.chmod(path, 0o600)


def _best_plan(db) -> SubscriptionPlan | None:
    plans = db.query(SubscriptionPlan).all()
    return max(plans, key=lambda p: (len(plan_modules(p)), p.id)) if plans else None


def run(email: str, secret_file: Path, new_password: bool, production: bool = False) -> str:
    today = today_in_app_timezone()
    with SessionLocal() as db:
        org = db.query(Organization).filter_by(slug=REVIEW_ORGANIZATION_SLUG).first()
        if not org:
            org = Organization(name=ORG_NAME, slug=REVIEW_ORGANIZATION_SLUG)
            db.add(org)
            db.flush()
        seed_permissions(db)
        ensure_organization_roles(db, org.id)

        user = db.query(User).filter_by(email=email).first()
        if user and user.organization_id != org.id:
            raise SystemExit("Recusado: esse e-mail já pertence a outra conta. Use outro e-mail para a demonstração.")
        password = None
        if not user:
            password = _password()
            _write_secret(secret_file, email, password)  # antes de gravar no banco: a senha nunca se perde
            user = User(name=USER_NAME, email=email, hashed_password=get_password_hash(password), organization_id=org.id)
            db.add(user)
            db.flush()
        elif new_password:
            password = _password()
            _write_secret(secret_file, email, password)
            user.hashed_password = get_password_hash(password)
        user.is_active = True
        user.name = USER_NAME
        user.is_two_factor_enabled = False
        role = db.query(Role).filter_by(organization_id=org.id, slug=ROLE_SLUG_OPERATOR).one()
        set_user_roles_for_organization(db, user, [role.id])

        varieties = {}
        for name, cycle in VARIETIES:
            v = db.query(CoffeeVariety).filter_by(organization_id=org.id, name=name).first()
            if not v:
                v = CoffeeVariety(organization_id=org.id, name=name, species="Arabica", maturation_cycle=cycle)
                db.add(v)
                db.flush()
            varieties[name] = v

        farms = []
        for farm_name, location, area in FARMS:
            farm = db.query(Farm).filter_by(organization_id=org.id, name=farm_name).first()
            if not farm:
                farm = Farm(organization_id=org.id, name=farm_name, location=location, total_area=area)
                db.add(farm)
                db.flush()
            farms.append(farm)
            for name, group, variety, planted, ha, plants, row, plant, irrigation in PLOTS:
                plot = db.query(Plot).filter_by(farm_id=farm.id, name=name).first()
                if plot:
                    continue
                plot = Plot(farm_id=farm.id, name=name, area_hectares=ha, plant_count=plants, group_name=group,
                            variety_id=varieties[variety].id, planting_date=planted, spacing_row_meters=row,
                            spacing_plant_meters=plant, irrigation_type=irrigation)
                db.add(plot)
                db.flush()
                db.add(PlotPlanting(plot_id=plot.id, culture="Café", variety_id=varieties[variety].id, planting_date=planted,
                                    plant_count=plants, spacing_row_meters=row, spacing_plant_meters=plant,
                                    estimated_yield_sacks=ha * 32))
            db.flush()
            if not db.query(CropSeason).filter_by(farm_id=farm.id).first():
                season_plots = db.query(Plot).filter_by(farm_id=farm.id).all()
                area_total = sum(float(p.area_hectares) for p in season_plots)
                start = date(today.year if today.month >= 7 else today.year - 1, 7, 1)
                active = CropSeason(farm_id=farm.id, name=f"Safra {start.year}/{start.year + 1}", start_date=start,
                                    end_date=date(start.year + 1, 6, 30), culture="Cafe", cultivated_area=area_total, status="ativa")
                active.plots.extend(season_plots)
                db.add(active)
            for item_name, category, unit, qty in STOCK:
                item = db.query(InputCatalog).filter_by(organization_id=org.id, name=item_name).first()
                if not item:
                    item = InputCatalog(organization_id=org.id, name=item_name, normalized_name=item_name.lower(),
                                        item_type="insumo_agricola", category=category, default_unit=unit, is_active=True)
                    db.add(item)
                    db.flush()
                if not db.query(PurchasedInput).filter_by(input_id=item.id, farm_id=farm.id).first():
                    db.add(PurchasedInput(input_id=item.id, farm_id=farm.id, name=item.name, normalized_name=item.normalized_name,
                                          quantity_purchased=1, package_size=qty, package_unit=unit, unit_price=1,
                                          purchase_date=today - timedelta(days=20), total_quantity=qty, available_quantity=qty,
                                          total_cost=qty, entry_origin="purchase"))
            for machine, category, subtype, meter in MACHINES:
                if not db.query(EquipmentAsset).filter_by(farm_id=farm.id, name=machine).first():
                    db.add(EquipmentAsset(farm_id=farm.id, name=machine, category=category, subtype=subtype, status="ativo",
                                          initial_meter=meter))
        db.flush()
        main_farm = farms[0]
        user.active_farm_id = main_farm.id
        if not db.query(RainfallRecord).filter_by(farm_id=main_farm.id).count():
            for offset, mm in ((1, 12.5), (4, 3.2), (9, 28.0), (16, 6.4), (35, 41.5), (40, 7.0), (62, 18.0)):
                db.add(RainfallRecord(farm_id=main_farm.id, rainfall_date=today - timedelta(days=offset), millimeters=mm,
                                      source="Pluviômetro"))

        note = ""
        if not active_grant(db, org.id, today):
            plan = _best_plan(db)
            if plan is None and production:
                raise SystemExit("Nenhum plano cadastrado: a conta ficaria sem acesso. Nada foi gravado.")
            if plan is None:
                note = " Sem planos neste banco: liberação de acesso não criada (fora de produção os módulos ficam abertos)."
            else:
                create_grant(db, organization_id=org.id, reason="implantacao", plan_id=plan.id, user=None, today=today,
                             ends_on=today + timedelta(days=MAX_GRANT_DAYS),
                             justification="Conta de demonstração com dados fictícios para a revisão e o teste fechado da Google Play.")
        db.commit()
    if password:
        return f"Pronto: conta {email} na organização '{ORG_NAME}'. Senha gravada em {secret_file} (não exibida)." + note
    return f"Pronto: conta {email} atualizada; senha mantida (use --nova-senha para trocar)." + note


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--email", default=DEFAULT_EMAIL)
    parser.add_argument("--senha-arquivo", required=True, type=Path)
    parser.add_argument("--nova-senha", action="store_true")
    parser.add_argument("--confirmo-producao", action="store_true")
    args = parser.parse_args()
    url = make_url(get_settings().database_url)
    if url.host not in (None, "localhost", "127.0.0.1") and not args.confirmo_producao:
        raise SystemExit("Recusado: banco fora desta máquina. Em produção, só com autorização e --confirmo-producao.")
    print(run(args.email.strip().lower(), args.senha_arquivo.expanduser(), args.nova_senha, args.confirmo_producao))


if __name__ == "__main__":
    main()
