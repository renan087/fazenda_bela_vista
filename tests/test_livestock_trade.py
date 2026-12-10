"""SiSFarm Pecuária — etapa 3: compra e venda de gado (venda com GTA e nota, fechamento do abate, compra)."""

import asyncio
from datetime import date, datetime, timezone

import pytest

from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockHealthTask, LivestockLot, LivestockPasture,
                                  LivestockPurchase, LivestockSale, LivestockWeighing)
from app.services import livestock_herd as herd, livestock_trade as trade
from app.services.livestock_herd import HerdError
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_corral import TODAY, _herd, farm  # noqa: F401
from tests.test_livestock_herd import _json_request


def _account(env, farm):
    acc = FinanceAccount(farm_id=farm.id, account_name="Banco do Brasil", initial_balance_date=date(2026, 1, 1), initial_balance=0,
                         bank_code="001", bank_name="Banco do Brasil", created_at=datetime.now(timezone.utc))
    env.db.add(acc)
    env.db.commit()
    return acc


def _weigh(env, farm, animals, kgs):
    for a, kg in zip(animals, kgs):
        env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=TODAY, weight_kg=kg, lot_id=a.lot_id))
    env.db.commit()


def _sale_payload(animals, acc, **extra):
    return {"animal_ids": [a.id for a in animals], "date": TODAY.isoformat(), "buyer_name": "Frigorífico Boa Carne", "purpose": "abate",
            "price_mode": "arroba", "price": "320,00", "yield_pct": "53,0", "funrural_pct": "1,5", "due_days": "30", "account_id": acc.id,
            "gta_number": "MG 415.302", "gta_series": "B", **extra}


def test_sale_blocks_carence_and_creates_receivable(env, farm):
    lot, animals = _herd(env, farm)
    _weigh(env, farm, animals, [540, 550, 560])
    acc = _account(env, farm)
    env.db.add(LivestockApplication(organization_id=farm.organization_id, farm_id=farm.id, animal_id=animals[2].id, product_name="Ivermectina",
                                    applied_date=TODAY, dose=10, dose_unit="ml", withdrawal_until=date(2027, 1, 13)))
    env.db.commit()
    with pytest.raises(HerdError, match="carência"):
        trade.sale_preview(env.db, farm, _sale_payload(animals, acc), TODAY)
    pre = trade.sale_preview(env.db, farm, _sale_payload(animals[:2], acc), TODAY)
    labels = {line["label"]: line["value"] for line in pre["lines"]}
    # 1090 kg × 53% = 577,7 kg = 38,51 @ × 320 = 12.324,27; Funrural 1,5% = 184,86
    assert labels["Rebanho da fazenda"] == "3 → 1 cabeças"
    assert labels["Valor bruto (R$ 320,00 a arroba)"] == "R$ 12.324,27"
    assert pre["net"] == 12139.41
    assert any("romaneio" in w for w in pre["warnings"])
    res = trade.sale_preview(env.db, farm, _sale_payload(animals[:2], acc), TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    sale = env.db.get(LivestockSale, res["sale_id"])
    assert sale.status == "romaneio" and sale.head_count == 2 and len(sale.items) == 2
    assert {a.status for a in animals[:2]} == {"vendido"} and animals[2].status == "ativo"
    tx = env.db.get(FinanceTransaction, sale.finance_transaction_id)
    assert tx.operation_type == "receita" and float(tx.amount) == 12139.41 and tx.category == "Venda Pecuária"
    assert tx.installments[0].due_date == date(2027, 1, 8)

    # Fechamento pelo romaneio: carcaça real maior que a estimada
    items = {it.animal_id: it.id for it in sale.items}
    rows = [{"item_id": items[animals[0].id], "carcass_kg": "295,0", "grading": "Macho · 2 dentes"},
            {"item_id": items[animals[1].id], "carcass_kg": "300,0", "grading": ""}]
    pre = trade.close_preview(env.db, farm, sale.id, {"rows": rows}, TODAY)
    assert pre["net"] == round(round(595 / 15 * 320, 2) - round(round(595 / 15 * 320, 2) * 0.015, 2), 2)
    trade.close_preview(env.db, farm, sale.id, {"rows": rows}, TODAY, confirm=True)
    env.db.commit()
    assert sale.status == "fechada" and float(sale.carcass_kg) == 595.0
    assert float(env.db.get(FinanceTransaction, sale.finance_transaction_id).installments[0].amount) == pre["net"]
    assert "carcaça 295,0 kg" in trade.animal_trade(env.db, farm, animals[0])["sale"]


def test_sale_by_head_without_weights_and_errors(env, farm):
    lot, animals = _herd(env, farm, 2)
    acc = _account(env, farm)
    with pytest.raises(HerdError, match="sem pesagem"):
        trade.sale_preview(env.db, farm, _sale_payload(animals, acc, price_mode="kg", price="14,00"), TODAY)
    with pytest.raises(HerdError, match="comprador"):
        trade.sale_preview(env.db, farm, _sale_payload(animals, acc, buyer_name="", price_mode="cabeca"), TODAY)
    res = trade.sale_preview(env.db, farm, _sale_payload(animals, acc, purpose="recria", price_mode="cabeca", price="3.000,00", funrural_pct="0"),
                             TODAY, confirm=True)
    env.db.commit()
    sale = env.db.get(LivestockSale, res["sale_id"])
    assert sale.status == "fechada" and float(sale.net) == 6000.0


def test_purchase_creates_animals_lot_payables_and_quarantine(env, farm):
    acc = _account(env, farm)
    pasture = LivestockPasture(organization_id=farm.organization_id, farm_id=farm.id, name="Maternidade", area_ha=10, capacity_ua_ha=2)
    env.db.add(pasture)
    env.db.commit()
    payload = {"date": TODAY.isoformat(), "seller_name": "Fazenda Três Barras", "groups": [{"cat": "garrote", "heads": "3", "kg": "816"}],
               "price_mode": "kg", "price": "13,50", "freight": "300,00", "commission": "150,00", "installments": "2", "first_due": "2027-01-08",
               "account_id": acc.id, "gta_number": "MG 414.020", "tag_mode": "seq", "tag_start": "1501", "new_lot_name": "Recria 2",
               "pasture_id": pasture.id, "quarantine": True}
    pre = trade.purchase_preview(env.db, farm, payload, TODAY)
    labels = {line["label"]: line["value"] for line in pre["lines"]}
    assert labels["Brincos"] == "1501 a 1503"
    assert labels["Custo total"] == "R$ 11.466,00 · R$ 3.822,00 por cabeça"  # 816 × 13,50 + 300 + 150
    assert labels["Contas a pagar · Banco do Brasil"].startswith("2 × R$ 5.583,00")
    res = trade.purchase_preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    p = env.db.get(LivestockPurchase, res["purchase_id"])
    new = env.db.query(LivestockAnimal).filter(LivestockAnimal.purchase_id == p.id).all()
    assert len(new) == 3 and {a.tag for a in new} == {"1501", "1502", "1503"}
    assert all(a.origin == "comprado" and float(a.entry_cost) == 3822.0 and a.pasture_id == pasture.id for a in new)
    assert herd.category(new[0], TODAY) == "garrote"
    assert env.db.query(LivestockLot).filter(LivestockLot.name == "Recria 2").one().id == new[0].lot_id
    assert env.db.query(LivestockWeighing).filter(LivestockWeighing.animal_id == new[0].id).one().weight_kg == 272
    tx = env.db.get(FinanceTransaction, p.finance_transaction_id)
    assert tx.operation_type == "despesa" and len(tx.installments) == 2 and float(tx.amount) == 11166.0
    assert float(env.db.get(FinanceTransaction, p.freight_transaction_id).amount) == 300.0
    assert env.db.query(LivestockHealthTask).filter(LivestockHealthTask.due_date == date(2026, 12, 30)).count() == 1
    with pytest.raises(HerdError, match="1501"):
        trade.purchase_preview(env.db, farm, {**payload, "new_lot_name": "Outro"}, TODAY)


def test_trade_pages_render(env, farm):
    import json
    from app.web import livestock as web

    lot, animals = _herd(env, farm, 1)
    acc = _account(env, farm)
    for fn, url, text in ((web.livestock_sales, "/pecuaria/vendas", "Vendas e GTA"), (web.livestock_purchases, "/pecuaria/compras", "Compras de gado")):
        resp = fn(env.request(url), db=env.db, user=env.user)
        assert resp.status_code == 200 and text in resp.body.decode()
    res = asyncio.run(web.livestock_sale_save(_json_request(env, "/pecuaria/vendas/conferir", {**_sale_payload(animals, acc, price_mode="cabeca", price="5.000,00"),
                                                                                              "confirm": True}), db=env.db, user=env.user))
    body = json.loads(res.body)
    assert res.status_code == 200 and body["ok"] and env.db.query(LivestockSale).count() == 1
    html = web.livestock_sales(env.request("/pecuaria/vendas"), db=env.db, user=env.user).body.decode()
    assert "Frigorífico Boa Carne" in html and "MG 415.302" in html
    ficha = web.livestock_animal(animals[0].id, env.request(f"/pecuaria/animais/{animals[0].id}"), db=env.db, user=env.user).body.decode()
    assert "Vendido para Frigorífico Boa Carne" in ficha
    bad = asyncio.run(web.livestock_purchase_save(_json_request(env, "/pecuaria/compras/conferir", {"seller_name": ""}), db=env.db, user=env.user))
    assert bad.status_code == 400 and "vendeu" in json.loads(bad.body)["error"]
