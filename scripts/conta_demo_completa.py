"""Conta de demonstração completa do SiSFarm (dados e documentos fictícios).

O que cria (organização própria, separada das contas reais):
- usuário administrador com senha fácil de digitar (padrão ``demo1234``; troque com ``--senha``);
- três fazendas com cadastro completo (CAR, CCIR, ITR, matrícula, mapa) e PDFs fictícios anexados;
- café: variedades, setores com análise de solo em PDF, safra, estoque, máquinas com nota e documentos, chuvas;
- financeiro: contas, compradores, lançamentos com comprovantes em PDF;
- pecuária: pastos, lotes, ~140 animais, compra com GTA e nota, pesagens, manejos no curral, vacinas e
  remédios com carência, calendário sanitário, nascimentos, mortes, trocas de pasto e de lote,
  transferência entre fazendas, vendas (abate fechada pelo romaneio, recria e uma esperando romaneio) e reprodução
  (estação de monta, IATF com diagnóstico, ressincronização, sêmen no estoque, monta com touro e partos previstos).

Todo PDF leva a marca "DOCUMENTO FICTÍCIO — DEMONSTRAÇÃO": nenhum vale como documento real.

Uso (banco local):
    DATABASE_URL_OVERRIDE=postgresql://localhost/sisfarm_dev .venv/bin/python scripts/conta_demo_completa.py

``--recriar`` apaga a organização de demonstração e monta tudo de novo (datas relativas a hoje).
Em produção só com autorização do responsável, acrescentando ``--confirmo-producao``.

Acesso: liberação de implantação (90 dias) no plano interno "Demonstração (interno)", arquivado, com todos
os módulos — inclusive a Pecuária — e sem limites de fazendas, usuários ou hectares. ``--recriar`` renova o prazo.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402

from app.core.config import get_settings  # noqa: E402
from app.core.security import get_password_hash  # noqa: E402
from app.core.timezone import today_in_app_timezone  # noqa: E402
from app.db.init_db import create_tables  # noqa: E402
from app.db.session import SessionLocal  # noqa: E402
from app.models import (  # noqa: E402
    AgronomicProfile, CoffeeBuyer, CoffeeVariety, CropSeason, EquipmentAsset, EquipmentAssetAttachment, EquipmentAssetDocument, Farm, FarmAttachment,
    FinanceAccount, FinanceTransaction, FinanceTransactionAttachment, InputCatalog, Organization, Plot, PlotAttachment, PlotPlanting,
    PurchasedInput, RainfallRecord, Role, SubscriptionPlan, User,
)
from app.models.livestock import LivestockAnimal, LivestockDevice, LivestockFeedPlan, LivestockLot, LivestockPastureCheck, LivestockSale, LivestockWeighing  # noqa: E402
from app.services import livestock_breeding as breeding  # noqa: E402
from app.services import livestock_corral as corral  # noqa: E402
from app.services import livestock_costs as costs  # noqa: E402
from app.services import livestock_grazing as grazing  # noqa: E402
from app.services import livestock_trace as trace  # noqa: E402
from app.services import livestock_health as health  # noqa: E402
from app.services import livestock_herd as herd  # noqa: E402
from app.services import livestock_trade as trade  # noqa: E402
from app.services import livestock_weights as weights  # noqa: E402
from app.services.forms import evaluate_area_divergence  # noqa: E402
from app.services.access_grants import MAX_GRANT_DAYS, active_grant, create_grant  # noqa: E402
from app.services.rbac_service import ROLE_SLUG_ADMIN, ensure_organization_roles, seed_permissions, set_user_roles_for_organization  # noqa: E402
from app.services.subscription_plans import FEATURES_MARKER, PLAN_FEATURES, PLAN_MODULES  # noqa: E402

ORG_NAME = "Agropecuária Demonstração"
ORG_SLUG = "demonstracao-sisfarm"
USER_NAME = "Produtor Demonstração"
DEFAULT_EMAIL = "demo@sisfarm.com.br"
DEFAULT_PASSWORD = "demo1234"
FICTICIO = "DOCUMENTO FICTÍCIO — DEMONSTRAÇÃO SiSFarm — SEM VALOR LEGAL"

LAT0, LNG0 = -18.9441, -46.9925  # região de Patrocínio (MG)


# ---------------------------------------------------------------- PDFs fictícios
def pdf(title: str, subtitle: str, rows: list[tuple[str, str]], notes: str = "") -> bytes:
    from reportlab.lib.colors import HexColor
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas

    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=A4)
    w, h = A4
    c.setTitle(f"{title} (fictício)")
    c.saveState()
    c.setFillColor(HexColor("#F3D9D6"))
    c.setFont("Helvetica-Bold", 46)
    c.translate(w / 2, h / 2)
    c.rotate(40)
    c.drawCentredString(0, 20, "FICTÍCIO")
    c.setFont("Helvetica-Bold", 20)
    c.drawCentredString(0, -20, "DEMONSTRAÇÃO · SEM VALOR LEGAL")
    c.restoreState()
    c.setFillColor(HexColor("#B42318"))
    c.rect(0, h - 26, w, 26, stroke=0, fill=1)
    c.setFillColor(HexColor("#FFFFFF"))
    c.setFont("Helvetica-Bold", 10)
    c.drawCentredString(w / 2, h - 17, FICTICIO)
    c.setFillColor(HexColor("#16201A"))
    c.setFont("Helvetica-Bold", 18)
    c.drawString(48, h - 72, title)
    c.setFont("Helvetica", 11)
    c.setFillColor(HexColor("#5B6660"))
    c.drawString(48, h - 92, subtitle)
    c.setStrokeColor(HexColor("#E3E8E2"))
    c.line(48, h - 104, w - 48, h - 104)
    y = h - 132
    for label, value in rows:
        c.setFont("Helvetica", 10)
        c.setFillColor(HexColor("#7A857E"))
        c.drawString(48, y, label)
        c.setFont("Helvetica-Bold", 11)
        c.setFillColor(HexColor("#16201A"))
        c.drawString(220, y, str(value)[:70])
        y -= 22
        if y < 110:
            c.showPage()
            y = h - 72
    if notes:
        c.setFont("Helvetica-Oblique", 10)
        c.setFillColor(HexColor("#5B6660"))
        c.drawString(48, max(y - 10, 90), notes[:110])
    c.setFont("Helvetica", 8.5)
    c.setFillColor(HexColor("#B42318"))
    c.drawCentredString(w / 2, 40, "Gerado automaticamente para a conta de demonstração do SiSFarm. Dados inventados; não use como documento.")
    c.showPage()
    c.save()
    return buf.getvalue()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _square(x0, y0, x1, y1) -> str:
    pts = [[LNG0 + x0, LAT0 + y0], [LNG0 + x1, LAT0 + y0], [LNG0 + x1, LAT0 + y1], [LNG0 + x0, LAT0 + y1]]
    return json.dumps({"type": "Polygon", "coordinates": [pts + [pts[0]]]})


DEMO_PLAN_CODE = "demonstracao-interna"


def _demo_plan(db) -> SubscriptionPlan:
    """Plano interno só da demonstração: todos os módulos e recursos, sem limites.

    Fica arquivado (fora da vitrine e da contratação). Os planos comerciais com assinantes não podem
    ser editados, e a demonstração não deve depender de quais módulos cada um vende.
    """
    plan = db.query(SubscriptionPlan).filter_by(code=DEMO_PLAN_CODE).first()
    if plan is None:
        plan = SubscriptionPlan(code=DEMO_PLAN_CODE, version=1, name="Demonstração (interno)", status="arquivado",
                                description="Uso interno: conta de demonstração com todos os módulos e sem limites. Não é vendido.",
                                trial_days=0, display_order=999, icon="crown", is_featured=False)
        db.add(plan)
    plan.modules_json = json.dumps([*(code for code, _ in PLAN_MODULES), *(code for code, _, _ in PLAN_FEATURES), FEATURES_MARKER])
    plan.max_farms = plan.max_users = plan.max_hectares = None
    plan.max_assistant_messages = plan.max_nfe_per_month = plan.max_documents_per_month = None
    db.flush()
    return plan


# ---------------------------------------------------------------- conta
def _account(db, email: str, password: str) -> tuple[Organization, User]:
    org = Organization(name=ORG_NAME, slug=ORG_SLUG, is_active=True, onboarding_dismissed=True)
    db.add(org)
    db.flush()
    seed_permissions(db)
    ensure_organization_roles(db, org.id)
    user = db.query(User).filter_by(email=email).first()
    if user:
        raise SystemExit("Recusado: esse e-mail já pertence a outra conta. Use outro e-mail com --email.")
    user = User(name=USER_NAME, display_name="Produtor Demo", email=email, hashed_password=get_password_hash(password),
                organization_id=org.id, is_active=True, is_two_factor_enabled=False, phone="(34) 99999-0000",
                job_title="Proprietário", created_at=_now())
    db.add(user)
    db.flush()
    org.primary_user_id = user.id
    role = db.query(Role).filter_by(organization_id=org.id, slug=ROLE_SLUG_ADMIN).one()
    set_user_roles_for_organization(db, user, [role.id])
    return org, user


# ---------------------------------------------------------------- fazendas e café
FARMS = [
    dict(name="Fazenda Santa Helena", location="Patrocínio, MG", total_area=420, activities="agricultura,pecuaria",
         car="MG-3148103-7A2F.91C4.5D10.4B7E.8E21.06AF.3C5D.0001", ccir="950.041.123.456-7", itr="7.654.321-0",
         matricula="12.345", cartorio="Cartório de Registro de Imóveis de Patrocínio", car_area=418.6, rl=84.0, app=21.5,
         altitude=960, box=(0, 0, 0.032, 0.024), notes="Sede, curral e café irrigado. Conta de demonstração: tudo aqui é fictício."),
    dict(name="Retiro São José", location="Serra do Salitre, MG", total_area=260, activities="pecuaria",
         car="MG-3166808-1B3C.22D9.7E40.9F11.2A6B.4C8D.0E1F.0002", ccir="950.041.987.654-3", itr="7.123.456-8",
         matricula="8.901", cartorio="Cartório de Registro de Imóveis de Serra do Salitre", car_area=259.1, rl=52.0, app=14.2,
         altitude=1040, box=(0.04, 0.01, 0.062, 0.03), notes="Cria e recria. Recebe novilhas da Santa Helena."),
    dict(name="Sítio Boa Vista", location="Cruzeiro da Fortaleza, MG", total_area=48, activities="agricultura",
         car="MG-3120300-9C8B.33A1.6F20.7D45.1E9A.2B3C.4D5E.0003", ccir="950.041.555.111-2", itr="7.987.012-4",
         matricula="4.567", cartorio="Cartório de Registro de Imóveis de Patrocínio", car_area=47.8, rl=9.6, app=3.1,
         altitude=1120, box=(-0.02, -0.018, -0.012, -0.012), notes="Café de montanha, colheita manual."),
]
VARIETIES = (("Catuaí Vermelho 144", "Media"), ("Mundo Novo 376", "Tardia"), ("Arara", "Tardia"), ("Topázio", "Media"))
PLOTS = {  # nome, gleba, variedade, plantio, ha, plantas, rua, planta, irrigação, caixa
    "Fazenda Santa Helena": [
        ("Talhão 1 — Alto", "Gleba Norte", "Catuaí Vermelho 144", date(2017, 11, 5), 22.0, 104000, 3.6, 0.6, "drip", (0.022, 0.013, 0.030, 0.022)),
        ("Talhão 2 — Represa", "Gleba Norte", "Arara", date(2021, 12, 1), 14.5, 80500, 3.6, 0.5, "drip", (0.022, 0.002, 0.030, 0.012)),
        ("Talhão 3 — Baixada", "Baixada", "Mundo Novo 376", date(2014, 10, 20), 18.0, 67600, 3.8, 0.7, "none", (0.012, 0.013, 0.021, 0.022)),
    ],
    "Sítio Boa Vista": [
        ("Lavoura da Sede", "Única", "Topázio", date(2019, 11, 15), 16.0, 72700, 3.5, 0.63, "none", (-0.0195, -0.0175, -0.016, -0.0125)),
        ("Lavoura Nova", "Única", "Catuaí Vermelho 144", date(2023, 12, 10), 9.0, 47000, 3.4, 0.56, "none", (-0.0155, -0.0175, -0.0125, -0.0125)),
    ],
}
STOCK = (  # produto, categoria, unidade, quantidade, custo total
    ("Ureia 46%", "Fertilizante", "kg", 3000, 9600.0), ("Cloreto de potássio", "Fertilizante", "kg", 2000, 7400.0),
    ("Nitrato de cálcio", "Solúvel", "kg", 800, 4560.0), ("Óleo diesel", "Combustível", "L", 1500, 9150.0),
    ("Glifosato 480", "Herbicida", "L", 60, 2280.0),
)
VET_STOCK = (  # produto, unidade, quantidade, custo total, cadastro sanitário
    ("Ivermectina 1%", "L", 2.0, 1100.0, {"kind": "vermifugo", "dose_mode": "peso", "dose_ml": "1", "dose_per_kg": "50", "withdrawal_days": "35"}),
    ("Vacina contra clostridioses", "L", 1.5, 1470.0, {"kind": "vacina", "dose_mode": "fixa", "dose_ml": "5", "withdrawal_days": "21", "booster_days": "30"}),
    ("Vacina contra raiva", "L", 0.6, 540.0, {"kind": "vacina", "dose_mode": "fixa", "dose_ml": "2", "withdrawal_days": "0"}),
    ("Vacina B19 (brucelose)", "L", 0.1, 380.0, {"kind": "vacina", "dose_mode": "fixa", "dose_ml": "2", "withdrawal_days": "0"}),
    ("Oxitetraciclina 20%", "L", 0.5, 610.0, {"kind": "antibiotico", "dose_mode": "peso", "dose_ml": "1", "dose_per_kg": "10", "withdrawal_days": "28"}),
)
MACHINES = (("Trator Valtra A950", "Máquina", "trator", 2140, 289000.0), ("Pulverizador Arbus 2000", "Implemento", None, None, 98000.0),
            ("Caminhonete Hilux", "Veículo", None, 48200, 245000.0))


def _farms(db, org, today) -> dict[str, Farm]:
    out = {}
    for f in FARMS:
        farm = Farm(organization_id=org.id, name=f["name"], location=f["location"], total_area=f["total_area"], activities=f["activities"],
                    car_registration_number=f["car"], ccir_number=f["ccir"], itr_registration_number=f["itr"],
                    property_registration_number=f["matricula"], registry_office=f["cartorio"], boundary_geojson=_square(*f["box"]),
                    notes=f["notes"], car_status="Ativo", car_condition="Aguardando análise", car_declared_area=f["car_area"],
                    car_legal_reserve_ha=f["rl"], car_app_ha=f["app"], car_checked_at=_now())
        area = evaluate_area_divergence(float(f["total_area"]), farm.boundary_geojson).get("polygon_area")
        if area:  # o cadastro bate com o mapa
            farm.total_area = round(area, 1)
            farm.car_declared_area = round(area - 0.8, 1)
            farm.car_legal_reserve_ha = round(area * 0.2, 1)
            farm.car_app_ha = round(area * 0.05, 1)
        db.add(farm)
        db.flush()
        out[farm.name] = farm
        db.add(AgronomicProfile(farm_id=farm.id, culture="Café" if "agricultura" in f["activities"] else "Pastagem", region="Cerrado Mineiro",
                                climate="Tropical de altitude, inverno seco", soil_type="Latossolo Vermelho-Amarelo", irrigation_system="Gotejamento",
                                altitude_meters=f["altitude"], terrain_slope="Suave ondulado", sun_exposure="Face norte",
                                production_system="Mecanizado" if f["total_area"] > 100 else "Manual", target_productivity_sacks_per_ha=38,
                                last_liming_date=today - timedelta(days=260), last_gypsum_date=today - timedelta(days=250),
                                last_organic_matter_date=today - timedelta(days=200), cultivar="Catuaí Vermelho 144"))
        docs = [
            ("CCIR", f"CCIR {today.year}", f"{today.year} · {f['ccir']}", date(today.year + 1, 12, 31), "Certificado de Cadastro de Imóvel Rural"),
            ("ITR", f"ITR {today.year}", f"Exercício {today.year} · {f['itr']}", None, "Declaração do Imposto Territorial Rural"),
            ("Matrícula", f"Matrícula {f['matricula']}", f["matricula"], None, "Certidão de matrícula do imóvel"),
            ("Recibo do CAR", "Recibo do CAR", f["car"][:30], None, "Recibo de inscrição no Cadastro Ambiental Rural"),
            ("Licença ambiental", "Licença ambiental", "LAS 1234/2024", today + timedelta(days=700), "Licença ambiental simplificada"),
        ]
        if "pecuaria" in f["activities"]:
            docs.append(("Outorga de água", "Outorga de água", "Portaria 5678/2023", date(today.year + 2, 6, 30), "Outorga de uso de água (represa)"))
        for doc_type, label, ref, valid, title in docs:
            content = pdf(title, f"{farm.name} · {farm.location}", [
                ("Imóvel", farm.name), ("Município", farm.location), ("Área total", f"{f['total_area']} ha"), ("Número / referência", ref),
                ("Proprietário", USER_NAME), ("Validade", valid.strftime("%d/%m/%Y") if valid else "—")])
            db.add(FarmAttachment(farm_id=farm.id, filename=f"{label} - {farm.name}.pdf", content_type="application/pdf", file_data=content,
                                  doc_type=doc_type, reference=ref, valid_until=valid))
    return out


def _coffee(db, org, farms, today):
    varieties = {}
    for name, cycle in VARIETIES:
        v = CoffeeVariety(organization_id=org.id, name=name, species="Arabica", maturation_cycle=cycle)
        db.add(v)
        db.flush()
        varieties[name] = v
    start = date(today.year if today.month >= 7 else today.year - 1, 7, 1)
    for farm_name, plots in PLOTS.items():
        farm = farms[farm_name]
        created = []
        for name, group, variety, planted, ha, plants, row, plant, irrigation, box in plots:
            plot = Plot(farm_id=farm.id, name=name, area_hectares=ha, plant_count=plants, group_name=group, variety_id=varieties[variety].id,
                        planting_date=planted, spacing_row_meters=row, spacing_plant_meters=plant, irrigation_type=irrigation,
                        boundary_geojson=_square(*box))
            db.add(plot)
            db.flush()
            created.append(plot)
            db.add(PlotPlanting(plot_id=plot.id, culture="Café", variety_id=varieties[variety].id, planting_date=planted, plant_count=plants,
                                spacing_row_meters=row, spacing_plant_meters=plant, estimated_yield_sacks=ha * 34))
            soil = pdf("Laudo de análise de solo", f"{farm.name} · {name}", [
                ("Amostra", f"0–20 cm · {name}"), ("pH (CaCl2)", "5,4"), ("Matéria orgânica", "2,8 dag/kg"), ("Fósforo (Mehlich)", "18,5 mg/dm³"),
                ("Potássio", "142 mg/dm³"), ("Cálcio", "3,1 cmolc/dm³"), ("Magnésio", "0,9 cmolc/dm³"), ("Saturação por bases (V%)", "58%"),
                ("Laboratório", "Laboratório Solo Fértil (fictício)"), ("Coleta", (today - timedelta(days=120)).strftime("%d/%m/%Y"))])
            db.add(PlotAttachment(plot_id=plot.id, filename=f"Análise de solo - {name}.pdf", content_type="application/pdf", file_data=soil))
        season = CropSeason(farm_id=farm.id, name=f"Safra {start.year}/{start.year + 1}", start_date=start, end_date=date(start.year + 1, 6, 30),
                            culture="Cafe", cultivated_area=sum(p[4] for p in plots), status="ativa")
        season.plots.extend(created)
        db.add(season)
        db.add(CropSeason(farm_id=farm.id, name=f"Safra {start.year - 1}/{start.year}", start_date=date(start.year - 1, 7, 1),
                          end_date=date(start.year, 6, 30), culture="Cafe", cultivated_area=sum(p[4] for p in plots), status="encerrada"))
        for item_name, category, unit, qty, cost in STOCK:
            _stock(db, org, farm, item_name, category, unit, qty, cost, today - timedelta(days=60))
        for machine, category, subtype, meter, value in MACHINES if farm_name == "Fazenda Santa Helena" else MACHINES[:1]:
            asset = EquipmentAsset(farm_id=farm.id, name=machine, category=category, subtype=subtype, status="ativo", initial_meter=meter)
            db.add(asset)
            db.flush()
            nota = pdf("Nota fiscal de compra", machine, [("Fornecedor", "Máquinas do Cerrado Ltda (fictício)"), ("Data", "15/03/2023"),
                                                          ("Valor", f"R$ {value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")),
                                                          ("Número", "000.123.456"), ("Comprador", farm.name)])
            db.add(EquipmentAssetAttachment(equipment_asset_id=asset.id, filename=f"Nota fiscal - {machine}.pdf", content_type="application/pdf",
                                            file_data=nota))
            db.add(EquipmentAssetDocument(asset_id=asset.id, kind="seguro", title="Seguro contra roubo e incêndio", expires_on=today + timedelta(days=200),
                                          notes="Apólice fictícia 9988776"))
            if category == "Veículo":
                db.add(EquipmentAssetDocument(asset_id=asset.id, kind="crlv", title=f"CRLV {today.year}", expires_on=date(today.year + 1, 3, 31)))
    main = farms["Fazenda Santa Helena"]
    rnd = random.Random(7)
    for back in range(0, 330, 3):
        day = today - timedelta(days=back)
        wet = day.month in (10, 11, 12, 1, 2, 3)
        if rnd.random() < (0.45 if wet else 0.05):
            mm = round(rnd.uniform(4, 48 if wet else 12), 1)
            for farm in farms.values():
                db.add(RainfallRecord(farm_id=farm.id, rainfall_date=day, millimeters=mm, source="Pluviômetro"))
    return main


def _stock(db, org, farm, name, category, unit, qty, cost, day):
    item = db.query(InputCatalog).filter_by(organization_id=org.id, name=name).first()
    if not item:
        item = InputCatalog(organization_id=org.id, name=name, normalized_name=name.lower(), item_type="insumo_agricola", category=category,
                            default_unit=unit, is_active=True)
        db.add(item)
        db.flush()
    db.add(PurchasedInput(input_id=item.id, farm_id=farm.id, name=name, normalized_name=name.lower(), quantity_purchased=1, package_size=qty,
                          package_unit=unit, unit_price=cost, purchase_date=day, total_quantity=qty, available_quantity=qty, total_cost=cost,
                          entry_origin="purchase"))
    db.flush()
    return item


# ---------------------------------------------------------------- financeiro
BUYERS = (
    ("Frigorífico Boa Carne Ltda", "Boa Carne", "11222333000181", "Araguari", "MG", "boacarne"),
    ("Cafeeira Alto Paranaíba Ltda", "Cafeeira AP", "22333444000190", "Patrocínio", "MG", "cafeeiraap"),
    ("Agropecuária Três Irmãos", "Três Irmãos", "33444555000109", "Coromandel", "MG", "tresirmaos"),
)


def _finance(db, org, farms, today) -> dict[int, FinanceAccount]:
    for name, trade_name, doc, city, uf, slug in BUYERS:
        db.add(CoffeeBuyer(organization_id=org.id, person_type="pj", name=name, trade_name=trade_name, document=doc, city=city, state=uf,
                           phone="3438000000", email=f"contato@{slug}.exemplo.com", active=True))
    accounts = {}
    for farm in farms.values():
        acc = FinanceAccount(farm_id=farm.id, account_name="Banco do Brasil", initial_balance_date=today.replace(month=1, day=1),
                             initial_balance=85000, bank_code="001", bank_name="Banco do Brasil", branch_number="1234-5",
                             account_number="98765-4", is_default=True, display_order=0, created_at=_now())
        db.add(acc)
        db.add(FinanceAccount(farm_id=farm.id, account_name="Sicoob", initial_balance_date=today.replace(month=1, day=1), initial_balance=22000,
                              bank_code="756", bank_name="Sicoob", branch_number="3021", account_number="11223-3", display_order=1, created_at=_now()))
        db.flush()
        accounts[farm.id] = acc
    main = farms["Fazenda Santa Helena"]
    entries = [  # dias atrás, tipo, valor, categoria, produto/serviço, contraparte, documento
        (95, "despesa", 18400.0, "Fertilizantes", "Adubo formulado 20-05-20", "Casa do Adubo (fictícia)", "NF 45.871"),
        (70, "despesa", 6230.0, "Combustível", "Óleo diesel S10", "Posto Cerrado (fictício)", "NF 9.102"),
        (52, "despesa", 12800.0, "Mão de obra", "Diárias da colheita", "Equipe de colheita", "Recibo 0042"),
        (40, "receita", 96500.0, "Venda de café", "Café arábica tipo 6 — 50 sacas", "Cafeeira Alto Paranaíba Ltda", "NF 1.204"),
        (25, "despesa", 3480.0, "Manutenção", "Revisão do trator", "Máquinas do Cerrado Ltda (fictício)", "OS 7781"),
        (12, "despesa", 2150.0, "Energia elétrica", "Conta de energia — irrigação", "Distribuidora de energia (fictícia)", "Fatura 11/2026"),
    ]
    for back, op, amount, category, product, who, docno in entries:
        tx = FinanceTransaction(farm_id=main.id, finance_account_id=accounts[main.id].id, operation_type=op, launch_date=today - timedelta(days=back),
                                amount=amount, category=category, product_service=product, description=product, counterparty_name=who,
                                document_number=docno, payment_method="pix" if op == "despesa" else "transferencia", payment_condition="a_vista",
                                installment_count=1, source="manual", is_reversed=False, created_at=_now())
        db.add(tx)
        db.flush()
        content = pdf("Comprovante" if op == "despesa" else "Nota fiscal de venda", f"{main.name} · {product}", [
            ("Data", (today - timedelta(days=back)).strftime("%d/%m/%Y")), ("Contraparte", who), ("Documento", docno),
            ("Valor", f"R$ {amount:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")), ("Forma", "Pix / transferência")])
        db.add(FinanceTransactionAttachment(finance_transaction_id=tx.id, filename=f"{docno}.pdf", content_type="application/pdf", file_data=content))
    return accounts


# ---------------------------------------------------------------- pecuária
PASTURES = [  # nome, capim, ha, UA/ha, água, caixa
    ("Pasto do Córrego", "Braquiária (Marandu)", 86, 2.4, "Córrego", (0.001, 0.001, 0.011, 0.010)),
    ("Maternidade", "Tifton", 25, 2.5, "Bebedouro", (0.012, 0.001, 0.018, 0.006)),
    ("Piquete 3", "Mombaça", 18, 2.2, "Bebedouro", (0.012, 0.007, 0.018, 0.011)),
    ("Retiro", "Braquiária (Marandu)", 120, 2.0, "Represa", (0.001, 0.011, 0.011, 0.023)),
    ("Pasto da Sede", "Tifton", 30, 2.5, "Bebedouro", (0.019, 0.001, 0.021, 0.011)),
    ("Invernada", "Braquiária (Marandu)", 70, 2.0, "Represa", (0.022, 0.001, 0.032, 0.012)),
    ("Capão", "Braquiária (Marandu)", 50, 2.0, "Córrego", (0.022, 0.013, 0.032, 0.023)),
    ("Várzea", "Braquiária (Marandu)", 60, 2.0, "Córrego", (0.033, 0.001, 0.040, 0.012)),
    ("Piquete 1", "Mombaça", 16, 3.0, "Bebedouro", (0.012, 0.012, 0.015, 0.023)),
    ("Piquete 2", "Mombaça", 16, 3.0, "Bebedouro", (0.0155, 0.012, 0.018, 0.023)),
]
LOTS = [  # nome, descrição, pasto, meta de abate
    ("Matrizes A", "Vacas com bezerro ao pé", "Maternidade", None),
    ("Recria 1", "Garrotes de 12 a 18 meses", "Pasto do Córrego", None),
    ("Engorda 2", "Bois para abate", "Retiro", "540"),
    ("Novilhas", "Para a próxima estação de monta", "Piquete 3", None),
    ("Touros", "Reprodutores", "Pasto da Sede", None),
]
BREEDS = ("Nelore", "Nelore", "Nelore", "Angus x Nelore", "Brahman")


def _iso(d: date) -> str:
    return d.isoformat()


def _livestock(db, org, user, farms, accounts, today):
    rnd = random.Random(11)
    farm = farms["Fazenda Santa Helena"]
    retiro = farms["Retiro São José"]
    acc = accounts[farm.id]
    start = today - timedelta(days=330)
    uid = user.id

    # estoque veterinário e cadastro sanitário
    vet = {}
    for name, unit, qty, cost, product in VET_STOCK:
        item = _stock(db, org, farm, name, "Veterinários", unit, qty, cost, start)
        health.save_product(db, farm, {"input_id": item.id, **product})
        vet[name] = item
    _stock(db, org, farm, "Sal mineral 80P", "Nutrição animal", "kg", 1500, 5250.0, start)

    P = {}
    for name, grass, ha, cap, water, box in PASTURES:
        P[name] = herd.save_pasture(db, farm, herd.PastureData(name=name, grass=grass, area_ha=ha, capacity_ua_ha=cap, water=water,
                                                                boundary_geojson=_square(*box)))
    L = {}
    for name, desc, pasture, target in LOTS:
        L[name] = herd.save_lot(db, farm, {"name": name, "description": desc, "pasture_id": P[pasture].id}, start)
        L[name].pasture_since = start
    db.flush()
    for name, _d, _p, target in LOTS:
        if target:
            weights.set_target(db, farm, L[name].id, target)

    tag = [300]

    def add(lot, sex, years, n, **kw):
        out = []
        for _ in range(n):
            tag[0] += 1
            born = start - timedelta(days=int(years * 365 + rnd.randint(-45, 45)))
            out.append(herd.create_animal(db, farm, {"tag": f"0{tag[0]}", "sex": sex, "birth_date": _iso(born), "breed": rnd.choice(BREEDS),
                                                     "lot_id": L[lot].id, "origin": "existente", "sisbov": f"BR0{rnd.randint(10**12, 10**13 - 1)}",
                                                     **kw}, uid, start))
        return out

    cows = add("Matrizes A", "F", 5, 28, has_calved=True)
    recria = add("Recria 1", "M", 0.6, 26)
    engorda = add("Engorda 2", "M", 1.8, 30)
    novilhas = add("Novilhas", "F", 1.0, 18)
    add("Touros", "M", 4, 3, is_breeder=True, father="Touro Nelore PO (central)")
    db.flush()

    # pesagens de histórico (balança do curral), a cada ~60 dias
    base = {"Matrizes A": 440, "Recria 1": 190, "Engorda 2": 330, "Novilhas": 230, "Touros": 780}
    gain = {"Matrizes A": 0.05, "Recria 1": 0.52, "Engorda 2": 0.62, "Novilhas": 0.40, "Touros": 0.02}
    w0 = {}
    for a in herd._active(db, farm):
        lot = a.lot.name
        w0[a.id] = (lot, base[lot] + rnd.randint(-28, 28))
    for back in (320, 260, 200):
        day = today - timedelta(days=back)
        for aid, (lot, kg0) in w0.items():
            kg = kg0 + gain[lot] * (330 - back) + rnd.randint(-6, 6)
            db.add(LivestockWeighing(organization_id=org.id, farm_id=farm.id, animal_id=aid, weigh_date=day, weight_kg=round(kg),
                                     lot_id=L[lot].id, source="curral"))
    db.flush()

    def wkg(aid, back):
        lot, kg0 = w0[aid]
        return str(round(kg0 + gain[lot] * (330 - back) + rnd.randint(-8, 8)))

    # calendário sanitário
    health.save_rule(db, farm, {"title": "Vermifugação das águas", "months": [3, 6, 10], "target": "lotes",
                                "target_values": [L["Recria 1"].id, L["Novilhas"].id]})
    health.save_rule(db, farm, {"title": "Raiva — dose anual", "months": [4], "day": 10, "target": "todos"})
    health.save_rule(db, farm, {"title": "Clostridioses — reforço anual", "months": [1], "day": 15, "target": "lotes",
                                "target_values": [L["Matrizes A"].id, L["Novilhas"].id]})

    # compra de garrotes com GTA e nota
    d_buy = today - timedelta(days=240)
    res = trade.purchase_preview(db, farm, {
        "date": _iso(d_buy), "seller_name": "Fazenda Água Limpa (fictícia)", "seller_city": "Monte Carmelo · MG",
        "groups": [{"cat": "garrote", "heads": 20, "kg": 4300}], "price_mode": "kg", "price": "13.80", "freight": "2400",
        "commission": "1500", "installments": "2", "first_due": _iso(d_buy + timedelta(days=30)), "account_id": acc.id,
        "gta_number": "MG 0458123", "gta_series": "A", "nfe_number": "1.987", "tag_mode": "seq", "tag_start": "0500",
        "lot_id": L["Recria 1"].id, "quarantine": True, "notes": "Garrotes desmamados, chegaram bem."}, d_buy, confirm=True, user_id=uid)
    buy_id = res.get("purchase_id") or _last_id(db, "livestock_purchases", farm.id)
    trade.save_document(db, farm, "compra", buy_id, "gta", "GTA MG 0458123.pdf", "application/pdf", pdf(
        "Guia de Trânsito Animal (GTA)", "Série A · nº 0458123", [
            ("Origem", "Fazenda Água Limpa — Monte Carmelo/MG"), ("Destino", f"{farm.name} — {farm.location}"), ("Espécie", "Bovina"),
            ("Quantidade", "20 machos de 12 a 24 meses"), ("Finalidade", "Recria"), ("Emissão", d_buy.strftime("%d/%m/%Y")),
            ("Órgão emissor", "IMA (exemplo)")]))
    trade.save_document(db, farm, "compra", buy_id, "nota", "Nota 1.987.pdf", "application/pdf", pdf(
        "Nota fiscal de produtor (compra de gado)", "Nº 1.987", [
            ("Emitente", "Fazenda Água Limpa (fictícia)"), ("Destinatário", USER_NAME), ("Produto", "20 bovinos — garrotes"),
            ("Peso", "4.300 kg"), ("Valor", "R$ 59.340,00"), ("Emissão", d_buy.strftime("%d/%m/%Y"))]))
    for back in (200,):
        for a in herd._active(db, farm):
            if a.id not in w0 and a.lot_id == L["Recria 1"].id:
                w0[a.id] = ("Recria 1", 215 + rnd.randint(-15, 15) - round(0.52 * 130))
    db.flush()

    # manejo no curral: engorda — pesar e vacinar (clostridioses, com reforço)
    d1 = today - timedelta(days=150)
    rows = [{"animal_id": a.id, "kg": wkg(a.id, 150), "apply": [vet["Vacina contra clostridioses"].id]} for a in engorda]
    corral.preview(db, farm, {"date": _iso(d1), "corral": "Curral da Sede", "lot_ids": [L["Engorda 2"].id], "actions": ["pesar", "vacinar"],
                              "input_ids": [vet["Vacina contra clostridioses"].id], "rows": rows}, d1, confirm=True, user_id=uid)

    # troca de pasto da recria
    _rotation(db, org, farm, P, L, uid, today)

    # transferência de 6 novilhas para o Retiro São José
    d_tr = today - timedelta(days=95)
    herd.movement(db, farm, {"kind": "transferencia", "animal_ids": [a.id for a in novilhas[:6]], "to_farm_id": retiro.id,
                             "gta_number": "MG 0461877", "date": _iso(d_tr), "notes": "Novilhas para a estação de monta do Retiro"},
                  uid, d_tr, confirm=True)

    # venda para abate (arroba), fechada pelo romaneio
    d_s1 = today - timedelta(days=75)
    sold1 = engorda[:12]
    for a in sold1:
        db.add(LivestockWeighing(organization_id=org.id, farm_id=farm.id, animal_id=a.id, weigh_date=d_s1 - timedelta(days=1),
                                 weight_kg=float(wkg(a.id, 76)) + 20, lot_id=a.lot_id, source="curral"))
    db.flush()
    trade.sale_preview(db, farm, {"animal_ids": [a.id for a in sold1], "date": _iso(d_s1), "purpose": "abate", "price_mode": "arroba",
                                  "buyer_name": "Frigorífico Boa Carne Ltda", "buyer_city": "Araguari · MG", "price": "312", "yield_pct": "53",
                                  "funrural_pct": "1.5", "account_id": acc.id, "due_days": "30", "gta_number": "MG 0460021", "gta_series": "A",
                                  "gta_valid_until": _iso(d_s1 + timedelta(days=5)), "nfe_number": "2.115"}, d_s1, confirm=True, user_id=uid)
    sale1 = _last_sale(db, farm)
    rom = [{"item_id": it.id, "carcass_kg": str(round(float(it.live_kg or 520) * 0.535, 1)), "grading": rnd.choice(["Macho · 4 dentes", "Macho · 2 dentes"])}
           for it in sale1.items]
    trade.close_preview(db, farm, sale1.id, {"rows": rom}, d_s1 + timedelta(days=3), confirm=True)
    _sale_docs(db, farm, sale1, "MG 0460021", "2.115", d_s1, romaneio=True)

    # morte (raio) e manejo da recria: pesar + vermifugar
    herd.movement(db, farm, {"kind": "morte", "animal_ids": [engorda[12].id], "cause": "Raio", "date": _iso(today - timedelta(days=60)),
                             "notes": "Encontrado perto da cerca do Retiro após temporal"}, uid, today - timedelta(days=60), confirm=True)
    d2 = today - timedelta(days=45)
    rec_now = [a for a in herd._active(db, farm) if a.lot_id == L["Recria 1"].id]
    rows = [{"animal_id": a.id, "kg": wkg(a.id, 45), "apply": [vet["Ivermectina 1%"].id]} for a in rec_now]
    rows[3]["note"] = "Tosse — observar"
    corral.preview(db, farm, {"date": _iso(d2), "corral": "Curral da Sede", "lot_ids": [L["Recria 1"].id], "actions": ["pesar", "vermifugar"],
                              "input_ids": [vet["Ivermectina 1%"].id], "rows": rows}, d2, confirm=True, user_id=uid)

    # venda de recria (por kg vivo), já fechada
    d_s2 = today - timedelta(days=40)
    sold2 = [a for a in rec_now if a.tag and a.tag.startswith("05")][:8]
    trade.sale_preview(db, farm, {"animal_ids": [a.id for a in sold2], "date": _iso(d_s2), "purpose": "recria", "price_mode": "kg",
                                  "buyer_name": "Agropecuária Três Irmãos", "buyer_city": "Coromandel · MG", "price": "14.20", "funrural_pct": "1.5",
                                  "account_id": acc.id, "due_days": "0", "gta_number": "MG 0462310", "gta_series": "A",
                                  "gta_valid_until": _iso(d_s2 + timedelta(days=3)), "nfe_number": "2.140"}, d_s2, confirm=True, user_id=uid)
    _sale_docs(db, farm, _last_sale(db, farm), "MG 0462310", "2.140", d_s2, romaneio=False)

    # troca de lote: 3 novilhas mais pesadas vão para as matrizes
    d_tl = today - timedelta(days=20)
    herd.movement(db, farm, {"kind": "troca_lote", "animal_ids": [a.id for a in novilhas[6:9]], "to_lot_id": L["Matrizes A"].id,
                             "date": _iso(d_tl), "notes": "Prenhes confirmadas no toque"}, uid, d_tl, confirm=True)

    # nascimentos
    for i, cow in enumerate(cows[:8]):
        day = today - timedelta(days=34 - i * 4)
        herd.movement(db, farm, {"kind": "nascimento", "mother_id": cow.id, "sex": "MF"[i % 2], "tag": f"0{700 + i}",
                                 "father": "Touro 0329" if i % 3 else "IATF — Nelore PO", "date": _iso(day)}, uid, day, confirm=True)
    db.flush()

    # tratamento individual com carência (oxitetraciclina)
    d_tt = today - timedelta(days=12)
    sick = next(a for a in herd._active(db, farm) if a.lot_id == L["Engorda 2"].id)
    health.apply(db, farm, {"input_id": vet["Oxitetraciclina 20%"].id, "animal_ids": [sick.id], "date": _iso(d_tt),
                            "notes": "Pneumonia — 3 dias de tratamento"}, uid, d_tt, confirm=True)

    # morte de bezerro
    calf = db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.tag == "0703").first()
    if calf:
        herd.movement(db, farm, {"kind": "morte", "animal_ids": [calf.id], "cause": "Diarreia", "date": _iso(today - timedelta(days=9))},
                      uid, today - timedelta(days=9), confirm=True)

    # venda para abate esperando o romaneio
    d_s3 = today - timedelta(days=5)
    sold3 = [a for a in herd._active(db, farm) if a.lot_id == L["Engorda 2"].id and a.id != sick.id][:10]
    for a in sold3:
        db.add(LivestockWeighing(organization_id=org.id, farm_id=farm.id, animal_id=a.id, weigh_date=d_s3 - timedelta(days=1),
                                 weight_kg=float(wkg(a.id, 6)) + 25, lot_id=a.lot_id, source="curral"))
    db.flush()
    trade.sale_preview(db, farm, {"animal_ids": [a.id for a in sold3], "date": _iso(d_s3), "purpose": "abate", "price_mode": "arroba",
                                  "buyer_name": "Frigorífico Boa Carne Ltda", "buyer_city": "Araguari · MG", "price": "318", "yield_pct": "53.5",
                                  "funrural_pct": "1.5", "account_id": acc.id, "due_days": "30", "gta_number": "MG 0463954", "gta_series": "A",
                                  "gta_valid_until": _iso(d_s3 + timedelta(days=5)), "nfe_number": "2.171"}, d_s3, confirm=True, user_id=uid)
    _sale_docs(db, farm, _last_sale(db, farm), "MG 0463954", "2.171", d_s3, romaneio=False)

    # tarefas antigas (quarentena da compra, reforço de 5 meses atrás) já foram feitas
    from app.models.livestock import LivestockHealthTask
    for t in db.query(LivestockHealthTask).filter(LivestockHealthTask.farm_id == farm.id, LivestockHealthTask.status == "pendente"):
        health.close_task(db, farm, t.id, "feito")
    db.flush()

    # manejo recente das matrizes: pesar, raiva e clostridioses (o reforço fica marcado para daqui a ~4 semanas)
    d3 = today - timedelta(days=3)
    mat = [a for a in herd._active(db, farm) if a.lot_id == L["Matrizes A"].id and a.has_calved][:20]
    rows = [{"animal_id": a.id, "kg": wkg(a.id, 3) if a.id in w0 else str(450 + rnd.randint(-20, 20)),
             "apply": [vet["Vacina contra raiva"].id, vet["Vacina contra clostridioses"].id]} for a in mat]
    corral.preview(db, farm, {"date": _iso(d3), "corral": "Curral da Sede", "lot_ids": [L["Matrizes A"].id], "actions": ["pesar", "vacinar"],
                              "input_ids": [vet["Vacina contra raiva"].id, vet["Vacina contra clostridioses"].id], "rows": rows},
                   d3, confirm=True, user_id=uid)

    # reprodução: estação de monta, IATF, ressincronização, diagnósticos e sêmen no estoque
    _breeding(db, org, farm, L, cows, novilhas[6:9], uid, today, rnd, d_tl)

    # Retiro São José: cria própria
    _retiro(db, org, retiro, uid, today, rnd)

    # custos do gado: despesas pagas no Financeiro sem lote — parte já rateada, parte esperando
    _cattle_costs(db, farm, acc, uid, today)

    # cocho: sal mineral e proteinado, com plano por lote e abastecimentos (baixa no estoque e custo na Nutrição)
    _feeding(db, org, farm, L, uid, today)

    # rastreabilidade: duas faixas de brincos, quase todo o rebanho com número oficial; Engorda 2 e bezerros sem; um perdido e um repetido
    _trace(db, org, farm, L, uid, today)


def _trace(db, org, farm, L, uid, today):
    num = lambda n: f"07600001234{n:04d}"  # noqa: E731
    trace.save_range(db, farm, {"first": num(4000), "last": num(4239), "device": "brinco_botton", "supplier": "Agropecuária Boa Vista",
                                "invoice": "18.442", "unit_cost": "6,20", "received_on": _iso(today - timedelta(days=300))}, uid, today)
    trace.save_range(db, farm, {"first": num(5600), "last": num(5919), "device": "brinco_botton", "supplier": "Agropecuária Boa Vista",
                                "invoice": "21.907", "unit_cost": "6,50", "received_on": _iso(today - timedelta(days=20))}, uid, today)
    db.flush()
    active = sorted(herd._active(db, farm), key=lambda a: a.tag or "")
    for a in active:  # só os touros mantêm o SISBOV antigo; o resto ganha o número do PNIB
        if a.lot_id != L["Touros"].id:
            a.sisbov = None
    db.flush()
    animals = [a for a in active if a.lot_id != L["Engorda 2"].id and herd.category(a, today) != "bezerro" and not a.sisbov]
    animals.sort(key=lambda a: a.tag or "")
    nums = list(range(4000, 4240)) + list(range(5600, 5920))
    rows = [{"animal_id": a.id, "number": num(nums[i])} for i, a in enumerate(animals[:len(nums) - 40])]
    day = today - timedelta(days=200)
    for k in range(0, len(rows), 200):
        trace.assign(db, farm, {"rows": rows[k:k + 200], "date": _iso(day), "device": "brinco_botton"}, uid, day, confirm=True)
        db.flush()
    mat = [a for a in animals if a.lot_id == L["Matrizes A"].id]
    if mat:
        trace.lost(db, farm, {"animal_id": mat[0].id, "notes": "caiu no Pasto da Sede", "date": _iso(today - timedelta(days=12))}, uid, today)
    rec = [a for a in animals if a.lot_id == L["Recria 1"].id and a.sisbov]
    if len(rec) >= 2:
        rec[1].sisbov = rec[0].sisbov  # digitado errado numa planilha antiga
    trace.save_device(db, farm, {"kind": "bastao", "link": "teclado", "name": "Bastão do curral", "after_read": "peso"}, uid)
    trace.save_device(db, farm, {"kind": "balanca", "link": "usb", "name": "Balança do tronco", "stable_secs": 2}, uid)
    db.flush()
    for d in db.query(LivestockDevice).filter_by(farm_id=farm.id, kind="bastao"):
        d.reads, d.last_used_at, d.last_value = 46, _now() - timedelta(days=3), num(4012)
    db.flush()


def _rotation(db, org, farm, P, L, uid, today):
    """Rodízio dos últimos meses: Engorda atrasada na Invernada, Recria saindo do Córrego, Novilhas no Mombaça, Várzea vedada."""
    moves = [  # dias atrás, lote, pasto de destino
        (95, "Engorda 2", "Capão"), (70, "Recria 1", "Várzea"), (63, "Engorda 2", "Retiro"), (40, "Novilhas", "Piquete 2"),
        (33, "Engorda 2", "Invernada"), (27, "Recria 1", "Pasto do Córrego"), (5, "Novilhas", "Piquete 3"),
    ]
    for back, lot, pasture in moves:
        day = today - timedelta(days=back)
        herd.movement(db, farm, {"kind": "troca_pasto", "lot_id": L[lot].id, "to_pasture_id": P[pasture].id, "date": _iso(day)}, uid, day, confirm=True)
    for name in ("Maternidade", "Pasto da Sede"):  # vacas com bezerro e touros ficam direto
        grazing.save_times(db, farm, {"pasture_id": P[name].id, "continuous": True}, today)
    grazing.save_times(db, farm, {"pasture_id": P["Várzea"].id, "deferred_until": _iso(today + timedelta(days=120))}, today)
    checks = [("Invernada", 33, 32, "medida"), ("Invernada", 2, 13, "medida"), ("Retiro", 33, 16, "saida"), ("Retiro", 3, 31, "medida"),
              ("Capão", 4, 34, "medida"), ("Pasto do Córrego", 27, 30, "medida"), ("Pasto do Córrego", 6, 22, "medida"),
              ("Piquete 3", 5, 88, "medida"), ("Piquete 1", 7, 92, "medida"), ("Várzea", 27, 14, "saida")]
    for name, back, cm, moment in checks:
        db.add(LivestockPastureCheck(organization_id=org.id, farm_id=farm.id, pasture_id=P[name].id, check_date=today - timedelta(days=back),
                                     height_cm=cm, moment=moment, created_by_user_id=uid, created_at=_now(), updated_at=_now()))
    db.flush()


def _feeding(db, org, farm, L, uid, today):
    sal = db.query(InputCatalog).filter_by(organization_id=org.id, name="Sal mineral 80P").first()
    prot = _stock(db, org, farm, "Proteinado das águas 40%", "Nutrição animal", "kg", 300, 960.0, today - timedelta(days=70))
    plans = {"Matrizes A": (sal, "g_cab", 80), "Recria 1": (sal, "g_cab", 100), "Novilhas": (sal, "g_cab", 80), "Touros": (sal, "g_cab", 100),
             "Engorda 2": (prot, "g_kg", 1)}
    start = today - timedelta(days=64)
    for name, (item, mode, amount) in plans.items():
        grazing.save_plan(db, farm, {"lot_id": L[name].id, "input_id": item.id, "mode": mode, "amount": amount}, uid, start)
        db.flush()
        for p in db.query(LivestockFeedPlan).filter_by(lot_id=L[name].id, is_active=True):
            p.starts_on = start
    db.flush()
    rows = {r["id"]: r for r in grazing.feeding(db, farm, today)["lots"]}
    # (dias atrás, dias que o abastecimento deve durar): o último decide quando acaba; Recria come pouco e Engorda come mais
    plan_days = {"Matrizes A": [(64, 10), (54, 10), (44, 10), (34, 10), (24, 10), (14, 10), (4, 10)],
                 "Recria 1": [(64, 10), (54, 10), (44, 10), (34, 10), (24, 10), (14, 5), (4, 10)],
                 "Engorda 2": [(64, 10), (54, 10), (44, 10), (34, 10), (24, 10), (14, 12.5), (4, 10)],
                 "Novilhas": [(60, 10), (50, 10), (40, 10), (30, 10), (20, 10), (10, 10)],
                 "Touros": [(58, 14), (44, 14), (30, 14), (16, 14), (2, 14)]}
    left = ["vazio", "vazio", "pouco", "vazio", "pouco", "molhado", "vazio"]
    for name, seq in plan_days.items():
        row = rows[L[name].id]
        per_day = row["goal"] * row["heads"]
        item = plans[name][0]
        for i, (back, last) in enumerate(seq):
            day = today - timedelta(days=back)
            grazing.feed(db, farm, {"lot_id": L[name].id, "input_id": item.id, "quantity": str(round(per_day * last)), "date": _iso(day),
                                    "leftover": left[i % len(left)]}, uid, today, confirm=True)
            db.flush()


def _cattle_costs(db, farm, acc, uid, today):
    bills = [  # dias atrás, valor, categoria, produto/serviço, contraparte
        (300, 3200.0, "Mão de obra", "Salário do vaqueiro — janeiro", "José Aparecido (vaqueiro)"),
        (270, 3200.0, "Mão de obra", "Salário do vaqueiro — fevereiro", "José Aparecido (vaqueiro)"),
        (240, 3200.0, "Mão de obra", "Salário do vaqueiro — março", "José Aparecido (vaqueiro)"),
        (210, 3200.0, "Mão de obra", "Salário do vaqueiro — abril", "José Aparecido (vaqueiro)"),
        (180, 3200.0, "Mão de obra", "Salário do vaqueiro — maio", "José Aparecido (vaqueiro)"),
        (150, 3200.0, "Mão de obra", "Salário do vaqueiro — junho", "José Aparecido (vaqueiro)"),
        (120, 3200.0, "Mão de obra", "Salário do vaqueiro — julho", "José Aparecido (vaqueiro)"),
        (90, 3200.0, "Mão de obra", "Salário do vaqueiro — agosto", "José Aparecido (vaqueiro)"),
        (200, 9800.0, "Fertilizantes", "Adubação de pastagem — ureia", "Casa do Adubo (fictícia)"),
        (160, 4600.0, "Manutenção de Benfeitorias", "Reforma de cerca do Retiro", "Cercas Cerrado (fictício)"),
        (130, 1850.0, "Combustíveis", "Diesel do trator — roçada de pasto", "Posto Cerrado (fictício)"),
        (60, 3200.0, "Mão de obra", "Salário do vaqueiro — setembro", "José Aparecido (vaqueiro)"),
        (30, 3200.0, "Mão de obra", "Salário do vaqueiro — outubro", "José Aparecido (vaqueiro)"),
        (20, 7400.0, "Outros Custos de Insumos", "Sal mineral — 60 sacos", "Agropecuária Boi Forte (fictícia)"),
        (8, 1380.0, "Combustíveis", "Diesel — trato do gado", "Posto Cerrado (fictício)"),
    ]
    ids = []
    for back, amount, category, product, who in bills:
        tx = FinanceTransaction(farm_id=farm.id, finance_account_id=acc.id, operation_type="despesa", launch_date=today - timedelta(days=back),
                                amount=amount, category=category, product_service=product, description=product, counterparty_name=who,
                                payment_method="pix", payment_condition="a_vista", installment_count=1, source="manual", is_reversed=False,
                                created_at=_now())
        db.add(tx)
        db.flush()
        ids.append((back, category, tx.id))
    # o que é do café fica fora; salários e manutenção antigos já rateados; os do último mês esperam
    coffee = [p["key"] for p in costs.pending(db, farm, date(1900, 1, 1), today)
              if p["kind"] == "tx" and not any(p["key"] == f"t{i}" for _, _, i in ids)]
    if coffee:
        costs.share(db, farm, {"keys": coffee, "dismiss": True}, uid, today, confirm=True)
    labor = [f"t{i}" for back, c, i in ids if c == "Mão de obra" and back >= 60]
    costs.share(db, farm, {"keys": labor, "method": "ua"}, uid, today, confirm=True)
    pasture = [f"t{i}" for back, c, i in ids if c in ("Fertilizantes", "Manutenção de Benfeitorias")]
    costs.share(db, farm, {"keys": pasture, "method": "area"}, uid, today, confirm=True)
    diesel = [f"t{i}" for back, c, i in ids if c == "Combustíveis" and back > 100]
    costs.share(db, farm, {"keys": diesel, "method": "ua", "cattle_pct": "60"}, uid, today, confirm=True)


def _breeding(db, org, farm, L, cows, heifers, uid, today, rnd, d_tl):
    lot = L["Matrizes A"]
    netuno = _stock(db, org, farm, "Sêmen Nelore PO Netuno", "Veterinários", "dose", 60, 2280.0, today - timedelta(days=90))
    angus = _stock(db, org, farm, "Sêmen Angus Black Jack", "Veterinários", "dose", 30, 1650.0, today - timedelta(days=90))
    s0 = today - timedelta(days=75)
    breeding.save_season(db, farm, {"name": f"Estação {s0.year}/{str(s0.year + 1)[2:]}", "starts_on": _iso(s0),
                                    "ends_on": _iso(today + timedelta(days=60))}, s0)
    db.flush()
    calved = {c.id for c in cows[:8]}
    apt = [c for c in cows if c.id not in calved and c.lot_id == lot.id]
    g1, g2 = apt[:16], apt[16:]
    ecc = ["2.5", "3", "3", "3.5", "3.5", "4"]

    def visit(day, actions, rows, pid=None, step=None):
        corral.preview(db, farm, {"date": _iso(day), "corral": "Curral da Sede", "lot_ids": [lot.id], "actions": actions, "input_ids": [],
                                  "rows": rows, "protocol_id": pid, "step": step}, day, confirm=True, user_id=uid)
        db.flush()

    # bezerros da estação passada (~7 meses): três já desmamados e pesados, os outros prontos para desmamar
    for i, cow in enumerate(apt[:7]):
        day = today - timedelta(days=214 + i * 6)
        herd.movement(db, farm, {"kind": "nascimento", "mother_id": cow.id, "sex": "MF"[i % 2], "tag": f"0{720 + i}",
                                 "father": "Sêmen Nelore PO Netuno", "date": _iso(day)}, uid, day, confirm=True)
    db.flush()
    calves = [a for a in herd._active(db, farm) if a.tag in ("0726", "0725", "0724")]
    visit(today - timedelta(days=1), ["pesar", "desmama"], [{"animal_id": c.id, "kg": str(196 + 9 * i)} for i, c in enumerate(calves)])

    # IATF 1: protocolo completo, inseminação e diagnóstico (10 prenhes, 5 vazias, 1 duvidosa)
    d0 = today - timedelta(days=62)
    p1 = breeding.protocol(db, farm, {"model": "3", "d0": _iso(d0), "animal_ids": [c.id for c in g1], "semen_input_id": netuno.id,
                                      "sire": "Sêmen Nelore PO Netuno", "name": "IATF 1 · Matrizes A"}, uid, d0, confirm=True)["protocol_id"]
    breeding.mark_step(db, farm, p1, 0)
    breeding.mark_step(db, farm, p1, 1)
    visit(d0 + timedelta(days=10), ["inseminar"], [{"animal_id": c.id, "repro": {"ia": True, "sire": "Sêmen Nelore PO Netuno",
                                                   "semen_input_id": netuno.id, "ecc": rnd.choice(ecc)}} for c in g1], p1, 2)
    res = ["prenhe"] * 10 + ["vazia"] * 5 + ["duvidosa"]
    visit(d0 + timedelta(days=40), ["diagnostico"], [{"animal_id": c.id, "repro": {"dg": r, "source": "iatf"}} for c, r in zip(g1, res)], p1, 3)
    empty = [c for c, r in zip(g1, res) if r == "vazia"]

    # ressincronização de 3 vazias com outro sêmen: inseminadas, diagnóstico daqui a uns 20 dias; 2 vazias esperam decisão
    r0 = today - timedelta(days=20)
    p2 = breeding.protocol(db, farm, {"model": "ressinc", "d0": _iso(r0), "animal_ids": [c.id for c in empty[:3]], "semen_input_id": angus.id,
                                      "sire": "Sêmen Angus Black Jack", "name": "Ressinc 1 · Matrizes A"}, uid, r0, confirm=True)["protocol_id"]
    breeding.mark_step(db, farm, p2, 0)
    breeding.mark_step(db, farm, p2, 1)
    visit(r0 + timedelta(days=10), ["inseminar"], [{"animal_id": c.id, "repro": {"ia": True, "sire": "Sêmen Angus Black Jack",
                                                   "semen_input_id": angus.id, "ecc": "3"}} for c in empty[:3]], p2, 2)

    # IATF 2: começou anteontem (o implante já foi colocado; a retirada aparece em Para fazer)
    if g2:
        n0 = today - timedelta(days=2)
        p3 = breeding.protocol(db, farm, {"model": "4", "d0": _iso(n0), "animal_ids": [c.id for c in g2], "semen_input_id": netuno.id,
                                          "sire": "Sêmen Nelore PO Netuno", "name": "IATF 2 · Matrizes A"}, uid, n0, confirm=True)["protocol_id"]
        breeding.mark_step(db, farm, p3, 0)

    # novilhas que vieram prenhes do touro (toque na troca de lote)
    visit(d_tl, ["diagnostico"], [{"animal_id": h.id, "repro": {"dg": "prenhe", "source": "touro", "gest_days": str(205 + 20 * i), "ecc": "3.5"}}
                                  for i, h in enumerate(heifers)])


def _retiro(db, org, farm, uid, today, rnd):
    start = today - timedelta(days=300)
    pastos = {}
    for name, grass, ha, cap, water, box in (("Invernada Grande", "Braquiária (Decumbens)", 140, 1.8, "Represa", (0.041, 0.011, 0.055, 0.025)),
                                             ("Piquete do Curral", "Tifton", 22, 2.4, "Bebedouro", (0.056, 0.011, 0.061, 0.018))):
        pastos[name] = herd.save_pasture(db, farm, herd.PastureData(name=name, grass=grass, area_ha=ha, capacity_ua_ha=cap, water=water,
                                                                     boundary_geojson=_square(*box)))
    lot = herd.save_lot(db, farm, {"name": "Cria", "description": "Vacas e bezerros", "pasture_id": pastos["Invernada Grande"].id}, start)
    lot.pasture_since = start
    db.flush()
    for i in range(22):
        born = start - timedelta(days=int(6 * 365 + rnd.randint(-200, 200)))
        a = herd.create_animal(db, farm, {"tag": f"R{100 + i}", "sex": "F", "birth_date": _iso(born), "breed": "Nelore", "lot_id": lot.id,
                                          "origin": "existente", "has_calved": True}, uid, start)
        db.add(LivestockWeighing(organization_id=org.id, farm_id=farm.id, animal_id=a.id, weigh_date=today - timedelta(days=80),
                                 weight_kg=430 + rnd.randint(-30, 30), lot_id=lot.id, source="curral"))
    db.flush()
    cows = [a for a in herd._active(db, farm) if a.lot_id == lot.id][:4]
    for i, cow in enumerate(cows):
        day = today - timedelta(days=50 - i * 9)
        herd.movement(db, farm, {"kind": "nascimento", "mother_id": cow.id, "sex": "FM"[i % 2], "tag": f"R{200 + i}", "date": _iso(day)},
                      uid, day, confirm=True)
    db.flush()
    # monta natural: o touro está com as vacas que não pariram agora
    t0 = today - timedelta(days=45)
    breeding.save_season(db, farm, {"name": f"Estação {t0.year}/{str(t0.year + 1)[2:]}", "starts_on": _iso(t0),
                                    "ends_on": _iso(today + timedelta(days=75))}, t0)
    db.flush()
    calved = {c.id for c in cows}
    breeding.protocol(db, farm, {"model": "touro", "d0": _iso(t0), "end": _iso(today + timedelta(days=75)), "sire": "Touro Bravo",
                                 "animal_ids": [a.id for a in herd._active(db, farm) if a.lot_id == lot.id and a.sex == "F" and a.id not in calved]},
                      uid, t0, confirm=True)


def _last_id(db, table: str, farm_id: int) -> int:
    return db.execute(text(f"SELECT max(id) FROM {table} WHERE farm_id = :f"), {"f": farm_id}).scalar()


def _last_sale(db, farm) -> LivestockSale:
    return db.query(LivestockSale).filter(LivestockSale.farm_id == farm.id).order_by(LivestockSale.id.desc()).first()


def _sale_docs(db, farm, sale, gta, nfe, day, *, romaneio: bool):
    heads = f"{sale.head_count} bovinos"
    trade.save_document(db, farm, "venda", sale.id, "gta", f"GTA {gta}.pdf", "application/pdf", pdf(
        "Guia de Trânsito Animal (GTA)", f"Série A · nº {gta.split()[-1]}", [
            ("Origem", f"{farm.name} — {farm.location}"), ("Destino", f"{sale.buyer_name} — {sale.buyer_city or ''}"), ("Espécie", "Bovina"),
            ("Quantidade", heads), ("Finalidade", "Abate" if sale.purpose == "abate" else "Recria"), ("Emissão", day.strftime("%d/%m/%Y")),
            ("Órgão emissor", "IMA (exemplo)")]))
    trade.save_document(db, farm, "venda", sale.id, "nota", f"Nota {nfe}.pdf", "application/pdf", pdf(
        "Nota fiscal de produtor (venda de gado)", f"Nº {nfe}", [
            ("Emitente", USER_NAME), ("Destinatário", sale.buyer_name), ("Produto", heads),
            ("Peso vivo", f"{float(sale.live_kg or 0):,.0f} kg".replace(",", ".")), ("Emissão", day.strftime("%d/%m/%Y"))]))
    if romaneio:
        rows = [("Animal", "Carcaça · tipificação")]
        for it in sale.items:
            rows.append((herd.tag_label(it.animal), f"{float(it.carcass_kg or 0):.1f} kg · {it.grading or '—'}"))
        trade.save_document(db, farm, "venda", sale.id, "romaneio", "Romaneio de abate.pdf", "application/pdf", pdf(
            "Romaneio de abate", f"{sale.buyer_name} · abate em {(day + timedelta(days=2)).strftime('%d/%m/%Y')}", rows))


# ---------------------------------------------------------------- execução
def _drop(db) -> None:
    org = db.query(Organization).filter_by(slug=ORG_SLUG).first()
    if not org:
        return
    farm_ids = [f.id for f in db.query(Farm).filter_by(organization_id=org.id)]
    # Pecuária: tabelas do Alembic, apagadas na ordem das dependências.
    db.execute(text("DELETE FROM livestock_cost_shares WHERE organization_id = :o"), {"o": org.id})
    for table in ("livestock_tag_events", "livestock_tag_ranges", "livestock_devices", "livestock_feedings", "livestock_feed_plans", "livestock_pasture_checks"):
        db.execute(text(f"DELETE FROM {table} WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("DELETE FROM livestock_breeding_events WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("DELETE FROM livestock_protocol_animals WHERE protocol_id IN (SELECT id FROM livestock_protocols WHERE organization_id = :o)"),
               {"o": org.id})
    db.execute(text("DELETE FROM livestock_protocols WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("DELETE FROM livestock_breeding_seasons WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("DELETE FROM livestock_sale_items WHERE sale_id IN (SELECT id FROM livestock_sales WHERE organization_id = :o)"), {"o": org.id})
    for table in ("livestock_documents", "livestock_sales", "livestock_purchases", "livestock_applications",
                  "livestock_weighings", "livestock_health_tasks", "livestock_health_rules", "livestock_sessions", "livestock_products",
                  "livestock_movements"):
        db.execute(text(f"DELETE FROM {table} WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("UPDATE livestock_animals SET mother_id = NULL WHERE organization_id = :o"), {"o": org.id})
    for table in ("livestock_animals", "livestock_lots", "livestock_pastures"):
        db.execute(text(f"DELETE FROM {table} WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("UPDATE users SET active_farm_id = NULL, active_season_id = NULL WHERE organization_id = :o"), {"o": org.id})
    if farm_ids:
        db.execute(text("DELETE FROM agronomic_profiles WHERE farm_id = ANY(:f)"), {"f": farm_ids})
        db.execute(text("DELETE FROM plots WHERE farm_id = ANY(:f)"), {"f": farm_ids})  # o ORM só soltaria os setores
    for fid in farm_ids:
        db.delete(db.get(Farm, fid))
    db.flush()
    # cadastros da organização que ficariam soltos (a chave vira NULL ao apagar a organização)
    for table in ("coffee_varieties", "input_catalog", "audit_logs"):
        db.execute(text(f"DELETE FROM {table} WHERE organization_id = :o"), {"o": org.id})
    db.execute(text("DELETE FROM users WHERE organization_id = :o"), {"o": org.id})
    db.delete(org)
    db.flush()


def run(email: str, password: str, recreate: bool, production: bool) -> str:
    today = today_in_app_timezone()
    create_tables()
    with SessionLocal() as db:
        exists = db.query(Organization).filter_by(slug=ORG_SLUG).first()
        if exists and not recreate:
            raise SystemExit("A conta de demonstração já existe. Use --recriar para apagar e montar de novo.")
        if exists:
            _drop(db)
        org, user = _account(db, email, password)
        farms = _farms(db, org, today)
        main = _coffee(db, org, farms, today)
        accounts = _finance(db, org, farms, today)
        _livestock(db, org, user, farms, accounts, today)
        user.active_farm_id = main.id
        user.preferences_json = json.dumps({"system_area": "pecuaria"})
        note = ""
        if not active_grant(db, org.id, today):
            create_grant(db, organization_id=org.id, reason="implantacao", plan_id=_demo_plan(db).id, user=None, today=today,
                         ends_on=today + timedelta(days=MAX_GRANT_DAYS),
                         justification="Conta de demonstração com dados fictícios para apresentar o sistema.")
            note = f" (acesso liberado até {(today + timedelta(days=MAX_GRANT_DAYS)).strftime('%d/%m/%Y')}, todos os módulos e sem limites)"
        db.commit()
        heads = db.query(LivestockAnimal).filter(LivestockAnimal.organization_id == org.id, LivestockAnimal.status == "ativo").count()
    return f"Pronto: {email} / senha definida, organização '{ORG_NAME}', 3 fazendas, {heads} animais no rebanho{note}."


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--email", default=DEFAULT_EMAIL)
    parser.add_argument("--senha", default=DEFAULT_PASSWORD)
    parser.add_argument("--recriar", action="store_true")
    parser.add_argument("--confirmo-producao", action="store_true")
    args = parser.parse_args()
    url = make_url(get_settings().database_url)
    if url.host not in (None, "localhost", "127.0.0.1") and not args.confirmo_producao:
        raise SystemExit("Recusado: banco fora desta máquina. Em produção, só com autorização e --confirmo-producao.")
    print(run(args.email.strip().lower(), args.senha, args.recriar, args.confirmo_producao))


if __name__ == "__main__":
    main()
