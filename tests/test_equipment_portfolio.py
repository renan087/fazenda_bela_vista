import asyncio
import json
from datetime import date, timedelta

import pytest

from app.models.equipment_asset import EquipmentAsset
from app.models.equipment_asset_document import EquipmentAssetDocument
from app.models.equipment_maintenance_plan import EquipmentMaintenancePlan
from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.finance_transaction_installment import FinanceTransactionInstallment
from app.services import equipment_portfolio as ep
from app.services.equipment_registration import monthly_payment, next_codes
from tests.test_inputs_hub import hub, env  # noqa: F401


@pytest.fixture
def mb(hub, monkeypatch):
    env, x = hub
    from app.models.farm import Farm

    farm = env.db.get(Farm, env.scope["active_farm_id"])
    monkeypatch.setattr(env.routes, "_launch_scope_or_redirect", lambda *a, **k: ({**env.scope, "active_farm": farm}, None))
    account = env.db.query(FinanceAccount).filter(FinanceAccount.farm_id == farm.id).first()
    return env, x, farm, account


def _run(coro):
    return asyncio.run(coro)


def test_depreciation_is_linear_until_residual_and_stops_at_sale():
    asset = EquipmentAsset(name="Trator", category="Máquina", subtype="trator", acquisition_value=120000,
                           acquisition_date=date(2021, 1, 10), useful_life_years=10, residual_value=24000)
    dep = ep.depreciation(asset, date(2026, 1, 10))
    assert dep["monthly"] == 800 and dep["months_used"] == 60 and dep["book_value"] == 72000
    assert ep.depreciation(asset, date(2040, 1, 1))["book_value"] == 24000  # nunca abaixo do residual
    asset.disposed_at = date(2023, 1, 10)
    assert ep.depreciation(asset, date(2026, 1, 10))["months_used"] == 24
    implement = EquipmentAsset(name="Grade", category="Máquina", subtype="carreta_agricola", acquisition_value=10000, acquisition_date=date(2025, 1, 1))
    assert ep.depreciation(implement, date(2025, 1, 1))["residual"] == 1000  # padrão de 10% para implemento


def test_season_depreciation_counts_only_months_inside_the_season():
    asset = EquipmentAsset(name="Trator", category="Máquina", subtype="trator", acquisition_value=120000,
                           acquisition_date=date(2020, 1, 1), useful_life_years=10, residual_value=0)
    assert ep.season_depreciation(asset, date(2026, 7, 1), date(2026, 11, 1)) == 4000


def test_installment_math_and_codes():
    assert monthly_payment(120000, 0, 12) == 10000
    assert 2390 < monthly_payment(120000, 7.5, 60) < 2420
    assets = [EquipmentAsset(asset_code="TR-02"), EquipmentAsset(asset_code="tr-07"), EquipmentAsset(asset_code="IM-01")]
    codes = next_codes(assets)
    assert codes["maq"] == 8 and codes["impl"] == 2 and codes["vei"] == 1


def test_portfolio_rows_summary_alerts_and_documents(mb):
    env, x, farm, account = mb
    x["trator"].acquisition_value = 285000
    x["trator"].acquisition_date = date.today() - timedelta(days=400)
    env.db.add(EquipmentAssetDocument(asset_id=x["trator"].id, kind="seguro", title="Seguro Porto", expires_on=date.today() + timedelta(days=10)))
    env.db.commit()
    repo = env.routes._repository(env.db)
    pf = ep.build_portfolio(repo, env.db, farm_id=farm.id, farm_ids=[farm.id], season=None, today=date.today())
    rows = {r["id"]: r for r in pf["rows"]}
    trator = rows[x["trator"].id]
    assert trator["group"] == "maq" and rows[x["galpao"].id]["group"] == "inst"
    assert trator["attention"] and pf["summary"]["alerts"] >= 1
    assert any(d["title"] == "Seguro Porto" and d["tone"] == "am" for d in trator["docs"])
    assert trator["book_raw"] < 285000 and pf["summary"]["count"] == 2


def _register(env, payload, token=None):
    form = [("payload", json.dumps(payload))] + ([("upload_token", token)] if token else [])
    req = env.request("/insumos/patrimonio/nota", form=form)
    return _run(env.routes.register_equipment_from_note_action(req, db=env.db, user=env.user))


def _asset(name, value, **extra):
    return {"name": name, "kind": "maq", "category": "Máquina", "subtype": "trator", "value": value, "life": "10", "residual": value * 0.2,
            "meter": 12, "code": "TR-02", "plans": [{"description": "Troca de óleo", "interval_hours": 250, "on": True},
                                                      {"description": "Revisão", "interval_days": 365, "on": False}], **extra}


def test_register_two_assets_paid_cash_links_one_transaction_and_plans(mb):
    env, x, farm, account = mb
    grade = {**_asset("Grade aradora", 32000), "kind": "impl", "subtype": "carreta_agricola", "code": "IM-05", "towed_by": "novo:0"}
    resp = _register(env, {"note": {"supplier": "Agro Máquinas", "invoice": "4512", "date": date.today().isoformat(), "access_key": "3126" + "0" * 40},
                           "assets": [_asset("Trator 5078E", 285000), grade],
                           "payment": {"mode": "vista", "account_id": str(account.id), "method": "PIX"}})
    assert resp.status_code == 303 and resp.headers["location"] == "/insumos/patrimonio", env.session.get("flash")
    trator = env.db.query(EquipmentAsset).filter_by(name="Trator 5078E").one()
    grade = env.db.query(EquipmentAsset).filter_by(name="Grade aradora").one()
    assert trator.finance_transaction_id == grade.finance_transaction_id
    tx = env.db.get(FinanceTransaction, trator.finance_transaction_id)
    assert float(tx.amount) == 317000 and tx.payment_condition == "a_vista"
    assert grade.towed_by_asset_id == trator.id and float(trator.initial_meter) == 12 and trator.useful_life_years == 10
    plans = env.db.query(EquipmentMaintenancePlan).filter_by(asset_id=trator.id).all()
    assert [p.description for p in plans] == ["Troca de óleo"] and float(plans[0].next_due_hours) == 262


def test_register_financed_with_down_payment_creates_entry_and_installments(mb):
    env, x, farm, account = mb
    resp = _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Colhedora", 600000)],
                           "payment": {"mode": "fin", "account_id": str(account.id), "count": "60", "first_due": (date.today() + timedelta(days=40)).isoformat(),
                                       "rate": 7.5, "down": 120000, "bank": "Banco do Brasil", "line": "Moderfrota"}})
    assert resp.status_code == 303, env.session.get("flash")
    asset = env.db.query(EquipmentAsset).filter_by(name="Colhedora").one()
    assert asset.financing_line == "Moderfrota" and float(asset.down_payment) == 120000
    tx = env.db.get(FinanceTransaction, asset.finance_transaction_id)
    parcels = env.db.query(FinanceTransactionInstallment).filter_by(finance_transaction_id=tx.id).all()
    assert len(parcels) == 60 and float(tx.amount) > 480000  # com juros
    assert env.db.query(FinanceTransaction).filter(FinanceTransaction.product_service.like("Entrada%")).count() == 1


def test_register_rejects_invalid_and_keeps_nothing(mb):
    env, x, farm, account = mb
    before = env.db.query(EquipmentAsset).count()
    _register(env, {"note": {}, "assets": [], "payment": {"mode": "vista"}})
    assert env.session["flash"]["kind"] == "error"
    _register(env, {"note": {}, "assets": [_asset("Sem conta", 1000)], "payment": {"mode": "parc", "count": "3", "first_due": "2027-01-01"}})
    assert "conta" in env.session["flash"]["message"]
    assert env.db.query(EquipmentAsset).count() == before


def test_register_uses_uploaded_note_once_for_every_asset(mb):
    from app.models.equipment_asset_attachment import EquipmentAssetAttachment
    from app.services import purchase_note_uploads as up

    env, x, farm, account = mb
    scope = up.UploadScope(env.routes._scope_organization_id(env.scope), farm.id, env.user.id)
    token = up.store_upload(env.db, raw_bytes=b"%PDF nota", filename="nota.pdf", content_type="application/pdf", scope=scope)
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("A", 1000), _asset("B", 2000)], "payment": {"mode": "vista"}}, token)
    ids = [a.id for a in env.db.query(EquipmentAsset).filter(EquipmentAsset.name.in_(["A", "B"]))]
    files = env.db.query(EquipmentAssetAttachment).filter(EquipmentAssetAttachment.equipment_asset_id.in_(ids)).all()
    assert len(files) == 2 and {f.file_data for f in files} == {b"%PDF nota"}
    assert up.claim_upload(env.db, token, scope) is None


def test_document_and_sale_routes(mb):
    env, x, farm, account = mb
    trator = x["trator"]
    trator.acquisition_value = 100000
    trator.acquisition_date = date.today() - timedelta(days=800)
    env.db.commit()
    req = env.request(f"/insumos/patrimonio/{trator.id}/documentos", form=[("kind", "seguro"), ("title", "Seguro"), ("expires_on", "2027-04-01")])
    _run(env.routes.add_equipment_asset_document_action(trator.id, req, db=env.db, user=env.user))
    assert env.db.query(EquipmentAssetDocument).filter_by(asset_id=trator.id).count() == 1
    from app.core.timezone import today_in_app_timezone

    req = env.request(f"/insumos/patrimonio/{trator.id}/baixa", form=[("reason", "venda"), ("disposed_at", env.routes.today_in_app_timezone().isoformat()),
                                                                     ("value", "90.000,00"), ("buyer", "José"), ("finance_account_id", str(account.id))])
    _run(env.routes.dispose_equipment_asset_action(trator.id, req, db=env.db, user=env.user))
    env.db.refresh(trator)
    assert trator.status == "baixado" and trator.disposal_reason == "venda" and float(trator.disposal_value) == 90000, env.session.get("flash")
    tx = env.db.get(FinanceTransaction, trator.disposal_transaction_id)
    assert tx.operation_type == "receita" and float(tx.amount) == 90000
    assert not [p for p in trator.maintenance_plans if p.is_active]


def test_wizard_page_renders_importer_and_kinds(mb):
    env, x, farm, account = mb
    resp = env.routes.equipment_wizard_page(env.request("/insumos/patrimonio/novo"), db=env.db, user=env.user, csrf_token="x")
    html = resp.body.decode()
    assert "data-nfi-key" in html and "note_importer.js" in html and "equipment_wizard.js" in html
    assert 'data-vr-drawer="conta"' in html and 'data-vr-drawer="cartao"' in html
    data = json.loads(html.split("data-ew-data>")[1].split("</script>")[0])
    assert [k["key"] for k in data["kinds"]] == ["maq", "impl", "vei", "equip", "irr", "inst"]
    assert data["machines"] and data["codes"]["maq"] >= 1


def test_register_on_credit_card_uses_card_payment_account(mb):
    from app.models.finance_credit_card import FinanceCreditCard

    env, x, farm, account = mb
    from datetime import datetime, timezone

    card = FinanceCreditCard(farm_id=farm.id, card_name="Visa Sicoob", issuer="Sicoob", brand="Visa", closing_day=5, due_day=12,
                             created_at=datetime.now(timezone.utc))
    env.db.add(card)
    env.db.commit()
    resp = _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Roçadeira", 19500)],
                           "payment": {"mode": "cartao", "card_id": str(card.id), "count": "10"}})
    assert resp.status_code == 303 and env.session["flash"]["kind"] == "success", env.session.get("flash")
    asset = env.db.query(EquipmentAsset).filter_by(name="Roçadeira").one()
    tx = env.db.get(FinanceTransaction, asset.finance_transaction_id)
    assert tx.finance_account_id == account.id and tx.credit_card_id == card.id
    assert env.db.query(FinanceTransactionInstallment).filter_by(finance_transaction_id=tx.id).count() == 10


def test_meter_reading_updates_use_and_rejects_lower_values(mb):
    from app.models.equipment_meter_reading import EquipmentMeterReading

    env, x, farm, account = mb
    trator = x["trator"]
    req = env.request(f"/insumos/patrimonio/{trator.id}/horimetro", form=[("reading", "1.320,50"), ("read_on", env.routes.today_in_app_timezone().isoformat())])
    _run(env.routes.update_equipment_meter_action(trator.id, req, db=env.db, user=env.user))
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    repo = env.routes._repository(env.db)
    pf = ep.build_portfolio(repo, env.db, farm_id=farm.id, farm_ids=[farm.id], season=None, today=date.today())
    row = next(r for r in pf["rows"] if r["id"] == trator.id)
    assert row["use"] == "1.320 h" or row["use"] == "1.321 h"
    assert any(h["kind"] == "meter" for h in row["history"])
    req = env.request(f"/insumos/patrimonio/{trator.id}/horimetro", form=[("reading", "100,00")])
    _run(env.routes.update_equipment_meter_action(trator.id, req, db=env.db, user=env.user))
    assert "menor que a última" in env.session["flash"]["message"]
    assert env.db.query(EquipmentMeterReading).filter_by(asset_id=trator.id).count() == 1


def test_edit_page_and_update_keep_value_and_payment(mb):
    env, x, farm, account = mb
    trator = x["trator"]
    trator.acquisition_value = 100000
    env.db.commit()
    html = env.routes.equipment_edit_page(trator.id, env.request(f"/insumos/patrimonio/{trator.id}/editar"), db=env.db, user=env.user, csrf_token="x").body.decode()
    data = json.loads(html.split("data-ew-data>")[1].split("</script>")[0])
    assert data["edit"]["id"] == trator.id and data["edit"]["value"] == "100.000,00"
    asset = {**data["edit"], "name": "Trator 4x4 TDA", "serial": "SER-1", "value": 100000, "residual": 15000, "life": "12", "meter": 50}
    req = env.request(f"/insumos/patrimonio/{trator.id}/atualizar", form=[("payload", json.dumps({"assets": [asset]}))])
    _run(env.routes.update_equipment_from_wizard_action(trator.id, req, db=env.db, user=env.user))
    env.db.refresh(trator)
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    assert trator.name == "Trator 4x4 TDA" and trator.serial_number == "SER-1" and trator.useful_life_years == 12
    assert float(trator.acquisition_value) == 100000


def test_edit_from_sheet_returns_to_sheet(mb):
    env, x, farm, account = mb
    trator = x["trator"]
    html = env.routes.equipment_edit_page(trator.id, env.request(f"/insumos/patrimonio/{trator.id}/editar"), db=env.db, user=env.user, csrf_token="x").body.decode()
    data = json.loads(html.split("data-ew-data>")[1].split("</script>")[0])
    req = env.request(f"/insumos/patrimonio/{trator.id}/atualizar", form=[("payload", json.dumps({"assets": [{**data["edit"], "name": "Trator novo"}]})), ("voltar", "ficha")])
    resp = _run(env.routes.update_equipment_from_wizard_action(trator.id, req, db=env.db, user=env.user))
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    assert resp.headers["location"] == f"/insumos/patrimonio/{trator.id}/ficha"


def test_xml_extras_become_freight_split_by_wizard():
    from app.services import meudanfe_service as md
    from app.services.purchase_import import normalize_purchase_for_wizard
    from tests.test_meudanfe_repository import SAMPLE_NFE_XML

    xml = SAMPLE_NFE_XML.replace("<vNF>6650.00</vNF>", "<vProd>6650.00</vProd><vFrete>350.00</vFrete><vNF>7000.00</vNF>")
    _, extracted = md.parse_nfe_xml(xml)
    assert extracted.freight_total == 350
    out = normalize_purchase_for_wizard(extracted, wizard_data={})
    assert out["note"]["freight"] == 350


def test_edit_changes_payment_on_same_transaction_and_saves_supplier(mb):
    env, x, farm, account = mb
    today = env.routes.today_in_app_timezone()
    _register(env, {"note": {"date": today.isoformat(), "supplier": "Agro A"}, "assets": [_asset("Plantadeira", 50000)],
                    "payment": {"mode": "vista", "account_id": str(account.id)}})
    asset = env.db.query(EquipmentAsset).filter_by(name="Plantadeira").one()
    assert asset.supplier_name == "Agro A"
    tx_id = asset.finance_transaction_id
    payload = {"assets": [{**_asset("Plantadeira", 60000), "kind": "maq"}], "note": {"supplier": "Agro B", "invoice": "77", "date": today.isoformat()},
               "payment": {"mode": "parc", "account_id": str(account.id), "count": "5", "first_due": (today + timedelta(days=30)).isoformat()},
               "payment_changed": True}
    req = env.request(f"/insumos/patrimonio/{asset.id}/atualizar", form=[("payload", json.dumps(payload))])
    _run(env.routes.update_equipment_from_wizard_action(asset.id, req, db=env.db, user=env.user))
    env.db.refresh(asset)
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    assert asset.finance_transaction_id == tx_id and asset.supplier_name == "Agro B" and asset.invoice_number == "77"
    tx = env.db.get(FinanceTransaction, tx_id)
    assert float(tx.amount) == 60000 and tx.payment_condition == "a_prazo"
    assert env.db.query(FinanceTransactionInstallment).filter_by(finance_transaction_id=tx_id).count() == 5
    assert env.db.get(EquipmentAsset, asset.id) is not None


def test_edit_payment_is_locked_when_note_has_other_assets(mb):
    env, x, farm, account = mb
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Bem X", 1000), _asset("Bem Y", 2000)],
                    "payment": {"mode": "vista", "account_id": str(account.id)}})
    asset = env.db.query(EquipmentAsset).filter_by(name="Bem X").one()
    html = env.routes.equipment_edit_page(asset.id, env.request(f"/insumos/patrimonio/{asset.id}/editar"), db=env.db, user=env.user, csrf_token="x").body.decode()
    data = json.loads(html.split("data-ew-data>")[1].split("</script>")[0])
    assert "outros bens" in data["edit_purchase"]["lock"]
    payload = {"assets": [{**_asset("Bem X", 9999)}], "note": {}, "payment": {"mode": "parc"}, "payment_changed": True}
    req = env.request(f"/insumos/patrimonio/{asset.id}/atualizar", form=[("payload", json.dumps(payload))])
    _run(env.routes.update_equipment_from_wizard_action(asset.id, req, db=env.db, user=env.user))
    env.db.refresh(asset)
    assert float(asset.acquisition_value) == 1000  # valor e pagamento intactos


def test_old_edit_link_redirects_and_document_can_be_removed(mb):
    env, x, farm, account = mb
    resp = env.routes.equipment_assets_page(env.request("/insumos/patrimonio"), edit_id=x["trator"].id, farm_id=None, status=None, db=env.db, user=env.user, csrf_token="x")
    assert resp.headers["location"] == f"/insumos/patrimonio/{x['trator'].id}/editar"
    doc = EquipmentAssetDocument(asset_id=x["trator"].id, kind="seguro", title="Seguro")
    env.db.add(doc)
    env.db.commit()
    req = env.request(f"/insumos/patrimonio/{x['trator'].id}/documentos/{doc.id}/excluir", form=[])
    _run(env.routes.delete_equipment_asset_document_action(x["trator"].id, doc.id, req, db=env.db, user=env.user))
    assert env.db.query(EquipmentAssetDocument).count() == 0


def _delete(env, asset_id):
    req = env.request(f"/insumos/patrimonio/{asset_id}/excluir")
    return env.routes.delete_equipment_asset_action(asset_id, req, csrf_token="x", db=env.db, user=env.user)


def test_delete_single_asset_removes_its_purchase(mb):
    env, x, farm, account = mb
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Engano", 5000)], "payment": {"mode": "vista", "account_id": str(account.id)}})
    asset = env.db.query(EquipmentAsset).filter_by(name="Engano").one()
    tx_id = asset.finance_transaction_id
    _delete(env, asset.id)
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    assert env.db.query(EquipmentAsset).filter_by(name="Engano").count() == 0
    assert env.db.get(FinanceTransaction, tx_id) is None


def test_failed_registration_on_card_leaves_no_purchase_behind(mb, monkeypatch):
    """A compra no cartão só existe junto com o bem: falhou o cadastro, nada fica no Financeiro."""
    from app.core.timezone import app_now
    from app.models.finance_credit_card import FinanceCreditCard
    from app.services import equipment_registration as er

    env, x, farm, account = mb
    card = FinanceCreditCard(farm_id=farm.id, card_name="Agro", issuer="Nubank", closing_day=3, due_day=10, credit_limit=5000,
                             payment_account_id=account.id, is_default=True, is_active=True, created_at=app_now())
    env.db.add(card)
    env.db.commit()
    before = env.db.query(FinanceTransaction).count()
    payload = {"note": {"date": date.today().isoformat()}, "assets": [_asset("Semeadora", 5000)],
               "payment": {"mode": "cartao", "card_id": str(card.id), "count": "3"}}

    def boom(**_):
        raise RuntimeError("banco fora")

    with monkeypatch.context() as patch:
        patch.setattr(er, "EquipmentMaintenancePlan", boom)
        _register(env, payload)
    assert "Nada foi gravado" in env.session["flash"]["message"]
    assert env.db.query(FinanceTransaction).count() == before
    _register(env, payload)
    asset = env.db.query(EquipmentAsset).filter_by(name="Semeadora").one()
    assert env.db.query(FinanceTransaction).count() == before + 1
    assert len(env.db.get(FinanceTransaction, asset.finance_transaction_id).installments) == 3
    _delete(env, asset.id)
    assert env.db.query(FinanceTransaction).count() == before


def test_delete_one_asset_of_shared_note_keeps_the_others(mb):
    env, x, farm, account = mb
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Fica", 3000), _asset("Sai", 1000)],
                    "payment": {"mode": "vista", "account_id": str(account.id)}})
    fica = env.db.query(EquipmentAsset).filter_by(name="Fica").one()
    sai = env.db.query(EquipmentAsset).filter_by(name="Sai").one()
    _delete(env, sai.id)
    env.db.expire_all()
    assert env.db.get(EquipmentAsset, fica.id) is not None
    tx = env.db.get(FinanceTransaction, fica.finance_transaction_id)
    assert tx is not None and float(tx.amount) == 3000 and tx.product_service == "Aquisição de Fica"


def test_delete_blocked_when_purchase_has_paid_installments(mb):
    env, x, farm, account = mb
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Pago", 1200)],
                    "payment": {"mode": "parc", "account_id": str(account.id), "count": "3", "first_due": date.today().isoformat()}})
    asset = env.db.query(EquipmentAsset).filter_by(name="Pago").one()
    inst = env.db.query(FinanceTransactionInstallment).filter_by(finance_transaction_id=asset.finance_transaction_id).first()
    inst.status = "pago"
    env.db.commit()
    _delete(env, asset.id)
    assert "parcelas pagas" in env.session["flash"]["message"]
    assert env.db.get(EquipmentAsset, asset.id) is not None


def test_register_saves_assets_and_warns_when_note_attachment_fails(mb, monkeypatch):
    from app.services import purchase_note_uploads as up

    env, x, farm, account = mb
    scope = up.UploadScope(env.routes._scope_organization_id(env.scope), farm.id, env.user.id)
    token = up.store_upload(env.db, raw_bytes=b"%PDF nota", filename="nota.pdf", content_type="application/pdf", scope=scope)
    monkeypatch.setattr(up, "attach_upload_to_assets", lambda *a, **k: False)
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Falha anexo", 1000)], "payment": {"mode": "vista"}}, token)
    assert env.session["flash"]["kind"] == "error" and "não foi anexada" in env.session["flash"]["message"]
    assert env.db.query(EquipmentAsset).filter_by(name="Falha anexo").count() == 1  # o bem fica salvo
    assert up.claim_upload(env.db, token, scope) is not None  # o arquivo continua disponível


def test_attachment_falls_back_when_database_copy_fails(mb, monkeypatch):
    from app.models.equipment_asset_attachment import EquipmentAssetAttachment
    from app.services import purchase_note_uploads as up

    env, x, farm, account = mb
    scope = up.UploadScope(env.routes._scope_organization_id(env.scope), farm.id, env.user.id)
    token = up.store_upload(env.db, raw_bytes=b"%PDF nota", filename="nota.pdf", content_type="application/pdf", scope=scope)

    def broken_insert(*a, **k):
        raise RuntimeError("INSERT ... SELECT recusado")

    monkeypatch.setattr(up, "insert", broken_insert)
    _register(env, {"note": {"date": date.today().isoformat()}, "assets": [_asset("Com anexo", 1000)], "payment": {"mode": "vista"}}, token)
    assert env.session["flash"]["kind"] == "success", env.session.get("flash")
    asset = env.db.query(EquipmentAsset).filter_by(name="Com anexo").one()
    files = env.db.query(EquipmentAssetAttachment).filter_by(equipment_asset_id=asset.id).all()
    assert [f.file_data for f in files] == [b"%PDF nota"]
    assert up.claim_upload(env.db, token, scope) is None  # temporário consumido


def test_uses_fuel_defaults_and_override():
    from app.services import inputs_hub as ih

    assert ih.default_uses_fuel("Máquina", "trator") and ih.default_uses_fuel("Veículo", "caminhonete")
    assert ih.default_uses_fuel("Equipamento", "gerador") and ih.default_uses_fuel("Equipamento", "motobomba")
    assert not ih.default_uses_fuel("Máquina", "pulverizador")
    assert not ih.default_uses_fuel("Equipamento", "outro_equipamento")  # câmera, balança...
    assert not ih.default_uses_fuel("Benfeitoria", "galpao")
    camera = EquipmentAsset(name="Câmera", category="Equipamento", subtype="outro_equipamento")
    assert not ih.uses_fuel(camera)
    camera.uses_fuel = True  # ex.: motosserra cadastrada como "outro equipamento"
    assert ih.uses_fuel(camera)
    trator = EquipmentAsset(name="Trator", category="Máquina", subtype="trator", uses_fuel=False)
    assert not ih.uses_fuel(trator)


def test_camera_does_not_show_in_fuel_list_but_marked_equipment_does(mb):
    env, x, farm, account = mb
    camera = EquipmentAsset(farm_id=farm.id, name="Câmera de segurança", category="Equipamento", subtype="outro_equipamento", status="ativo")
    motosserra = EquipmentAsset(farm_id=farm.id, name="Motosserra", category="Equipamento", subtype="outro_equipamento", status="ativo", uses_fuel=True)
    env.db.add_all([camera, motosserra])
    env.db.commit()
    repo = env.routes._repository(env.db)
    pf = ep.build_portfolio(repo, env.db, farm_id=farm.id, farm_ids=[farm.id], season=None, today=date.today())
    rows = {r["id"]: r for r in pf["rows"]}
    assert rows[camera.id]["uses_fuel"] is False
    assert rows[motosserra.id]["uses_fuel"] is True and rows[x["trator"].id]["uses_fuel"] is True


def test_registration_and_edit_keep_uses_fuel(mb):
    from app.services.equipment_registration import validate_assets

    env, x, farm, account = mb
    profiles = env.routes.EQUIPMENT_ASSET_CATEGORY_PROFILES
    raw = {"name": "Câmera", "category": "Equipamento", "subtype": "outro_equipamento", "value": 800}
    assert validate_assets([raw], profiles)[0]["uses_fuel"] is False
    assert validate_assets([{**raw, "uses_fuel": True}], profiles)[0]["uses_fuel"] is True
    trator = x["trator"]
    html = env.routes.equipment_edit_page(trator.id, env.request(f"/insumos/patrimonio/{trator.id}/editar"), db=env.db, user=env.user, csrf_token="x").body.decode()
    data = json.loads(html.split("data-ew-data>")[1].split("</script>")[0])
    assert data["edit"]["uses_fuel"] is True
    req = env.request(f"/insumos/patrimonio/{trator.id}/atualizar", form=[("payload", json.dumps({"assets": [{**data["edit"], "uses_fuel": False}]}))])
    _run(env.routes.update_equipment_from_wizard_action(trator.id, req, db=env.db, user=env.user))
    env.db.refresh(trator)
    assert trator.uses_fuel is False
