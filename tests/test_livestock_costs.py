"""SiSFarm Pecuária — etapa 6: custos do gado (por lote, rateio, vendas) e indicadores."""

import asyncio
import json
from datetime import date, datetime, timedelta

import pytest

from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.livestock import LivestockApplication, LivestockCostShare, LivestockWeighing
from app.services import livestock_costs as costs, livestock_herd as herd
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_corral import TODAY, farm  # noqa: F401
from tests.test_livestock_herd import _json_request


def _herd(env, farm):
    l1 = herd.save_lot(env.db, farm, {"name": "Recria"}, TODAY)
    l2 = herd.save_lot(env.db, farm, {"name": "Engorda"}, TODAY)
    env.db.flush()
    bois = [herd.create_animal(env.db, farm, {"tag": f"10{i}", "sex": "M", "birth_date": "2025-01-01", "lot_id": (l1 if i < 3 else l2).id},
                               env.user.id, TODAY) for i in range(4)]
    env.db.flush()
    for a in bois:  # 300 kg há 100 dias → 360 kg hoje: 60 kg = 2 @ cada
        for d, kg in ((TODAY - timedelta(days=100), 300), (TODAY, 360)):
            env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=d, weight_kg=kg,
                                         lot_id=a.lot_id, source="manual", created_at=herd._now(), updated_at=herd._now()))
    env.db.add(LivestockApplication(organization_id=farm.organization_id, farm_id=farm.id, animal_id=bois[0].id, product_name="Vacina aftosa",
                                    applied_date=TODAY - timedelta(days=20), cost=12, lot_id=l1.id, dose_unit="ml",
                                    created_at=herd._now(), updated_at=herd._now()))
    acc = FinanceAccount(farm_id=farm.id, account_name="Banco", bank_code="001", bank_name="Banco", initial_balance_date=date(2026, 1, 1),
                         initial_balance=0, created_at=datetime(2026, 1, 1))
    env.db.add(acc)
    env.db.flush()
    txs = []
    for cat, amount in (("Mão de obra", 1000.0), ("Fungicida", 500.0), ("Combustíveis", 300.0)):
        t = FinanceTransaction(farm_id=farm.id, finance_account_id=acc.id, operation_type="despesa", launch_date=TODAY - timedelta(days=10),
                               amount=amount, category=cat, product_service=cat, description=cat, payment_method="pix", payment_condition="a_vista",
                               installment_count=1, source="manual", is_reversed=False, created_at=datetime(2026, 1, 1))
        env.db.add(t)
        txs.append(t)
    env.db.commit()
    return l1, l2, bois, txs


def test_pending_share_and_cost_per_arroba(env, farm):
    l1, l2, bois, (labor, fung, diesel) = _herd(env, farm)
    pend = costs.pending(env.db, farm, TODAY - timedelta(days=364), TODAY)
    keys = {p["key"] for p in pend}
    assert f"t{labor.id}" in keys and f"t{diesel.id}" in keys and f"t{fung.id}" not in keys  # defensivo é da lavoura
    # prévia por cabeça: 3 na Recria, 1 na Engorda — nada gravado
    prev = costs.share(env.db, farm, {"keys": [f"t{labor.id}"], "method": "cabeca"}, env.user.id, TODAY, confirm=False)
    assert [l["value"] for l in prev["lines"]] == ["R$ 250,00", "R$ 750,00"] and env.db.query(LivestockCostShare).count() == 0
    with pytest.raises(HerdError, match="somam"):
        costs.share(env.db, farm, {"keys": [f"t{labor.id}"], "method": "manual", "manual": {str(l1.id): "50", str(l2.id): "40"}},
                    env.user.id, TODAY, confirm=False)
    costs.share(env.db, farm, {"keys": [f"t{labor.id}"], "method": "cabeca"}, env.user.id, TODAY, confirm=True)
    costs.share(env.db, farm, {"keys": [f"t{diesel.id}"], "dismiss": True}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    assert costs.pending(env.db, farm, TODAY - timedelta(days=364), TODAY) == []
    ov = costs.overview(env.db, farm, TODAY)
    rows = {r["name"]: r for r in ov["lots"]}
    assert rows["Recria"]["at"] == 6 and rows["Recria"]["cost_text"] == "R$ 762"  # 750 rateados + 12 da vacina
    assert rows["Recria"]["unit_text"] == "R$ 127" and rows["Engorda"]["unit_text"] == "R$ 125"
    assert ov["summary"]["at"] == "8 @" and ov["band"]["unit"] == "R$ 126"  # (1000 + 12) ÷ 8 @ = 126,50
    assert {o["key"] for o in ov["origin"]} == {"mao_obra", "sanidade"}
    # desfazer devolve para Sem lote
    costs.undo(env.db, farm, f"t{labor.id}")
    env.db.commit()
    assert [p["key"] for p in costs.pending(env.db, farm, TODAY - timedelta(days=364), TODAY)] == [f"t{labor.id}"]


def test_split_is_cent_exact_and_partial():
    parts = costs._split(100.0, [1, 1, 1])
    assert sum(parts) == 100.0 and parts == [33.33, 33.33, 33.34]
    with pytest.raises(HerdError):
        costs._split(10, [0, 0])


def test_cost_pages_and_actions(env, farm):
    l1, l2, bois, (labor, fung, diesel) = _herd(env, farm)
    req = lambda url, body: _json_request(env, url, body)  # noqa: E731
    resp = asyncio.run(web_livestock.livestock_cost_share(req("/pecuaria/custos/ratear", {"keys": [f"t{labor.id}"], "method": "ua"}),
                                                          db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"] and env.db.query(LivestockCostShare).count() == 0  # prévia não grava
    resp = asyncio.run(web_livestock.livestock_cost_share(req("/pecuaria/custos/ratear", {"keys": [f"t{labor.id}"], "method": "ua", "confirm": True}),
                                                          db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"] and env.db.query(LivestockCostShare).count() == 2
    for fn, url, text in ((web_livestock.livestock_costs, "/pecuaria/custos", "Custos do gado"),
                          (web_livestock.livestock_indicators, "/pecuaria/indicadores", "Ganho por dia")):
        page = fn(env.request(url), db=env.db, user=env.user)
        html = page.body.decode("utf-8")
        assert page.status_code == 200 and text in html, url
    csv = web_livestock.livestock_costs_csv(env.request("/pecuaria/custos/planilha.csv"), db=env.db, user=env.user)
    assert "Mão de obra" in csv.body.decode("utf-8")
    ind = costs.indicators(env.db, farm, TODAY)
    gmd = ind["sections"][0]["cards"][0]
    assert gmd["key"] == "gmd" and gmd["value"] == "0,60"
