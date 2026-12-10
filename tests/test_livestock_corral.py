"""SiSFarm Pecuária — etapa 2: manejo no curral, pesagens, produtos do gado, carência e calendário."""

import asyncio
import json
from datetime import date

import pytest

from app.models.farm import Farm
from app.models.input_catalog import InputCatalog
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockHealthTask, LivestockLot, LivestockSession,
                                  LivestockWeighing)
from app.models.purchased_input import PurchasedInput
from app.models.stock_output import StockOutput
from app.services import livestock_corral as corral, livestock_health as health, livestock_herd as herd, livestock_weights as weights
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_herd import _json_request

TODAY = date(2026, 12, 9)


@pytest.fixture
def farm(env, monkeypatch):
    f = env.db.query(Farm).one()
    f.activities = "agricultura,pecuaria"
    env.db.commit()
    monkeypatch.setattr(web_livestock, "validate_csrf", lambda request, token: None)
    monkeypatch.setattr(web_livestock, "today_in_app_timezone", lambda: TODAY)
    monkeypatch.setattr("app.services.forms.today_in_app_timezone", lambda: TODAY)
    return f


def _stock(env, farm, name, liters, total_cost, unit="L"):
    cat = InputCatalog(organization_id=farm.organization_id, name=name, normalized_name=name.lower(), item_type="insumo_agricola",
                       category="Veterinários", default_unit=unit)
    env.db.add(cat)
    env.db.flush()
    env.db.add(PurchasedInput(input_id=cat.id, farm_id=farm.id, name=name, quantity_purchased=1, package_size=liters, package_unit=unit,
                              unit_price=total_cost, purchase_date=date(2026, 11, 1), total_quantity=liters, available_quantity=liters,
                              total_cost=total_cost))
    env.db.commit()
    return cat


def _herd(env, farm, n=3):
    lot = herd.save_lot(env.db, farm, {"name": "Engorda 2"}, TODAY)
    env.db.flush()
    animals = [herd.create_animal(env.db, farm, {"tag": f"040{i}", "sex": "M", "birth_date": "2024-11-01", "lot_id": lot.id}, env.user.id, TODAY)
               for i in range(1, n + 1)]
    env.db.commit()
    return lot, animals


def _setup_products(env, farm):
    iver = _stock(env, farm, "Ivermectina 1%", 0.5, 275.0)
    vac = _stock(env, farm, "Vacina clostridioses", 0.25, 245.0)
    health.save_product(env.db, farm, {"input_id": iver.id, "kind": "vermifugo", "dose_mode": "peso", "dose_ml": "1", "dose_per_kg": "50", "withdrawal_days": "35"})
    health.save_product(env.db, farm, {"input_id": vac.id, "kind": "vacina", "dose_mode": "fixa", "dose_ml": "5", "withdrawal_days": "21", "booster_days": "30"})
    env.db.commit()
    return iver, vac


def test_weights_gmd_forecast_and_ua_by_weight(env, farm):
    lot, (a1, a2, a3) = _herd(env, farm)
    for a, before, now in ((a1, 400, 431), (a2, 420, 438)):
        env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=date(2026, 10, 9), weight_kg=before, lot_id=lot.id))
        env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=TODAY, weight_kg=now, lot_id=lot.id))
    weights.set_target(env.db, farm, lot.id, "540")
    env.db.commit()
    rows = weights.lot_rows(env.db, farm, TODAY)
    row = next(r for r in rows if r["id"] == lot.id)
    assert row["weighed_text"] == "2 de 3" and row["avg"] == 434.5
    assert row["gmd_text"] == "0,40 kg"  # (31/61 + 18/61) / 2
    assert row["forecast"].startswith("ago/") and row["forecast_pct"] == 80
    assert herd.ua_of(a1, TODAY, herd.last_weights(env.db, farm.id)) == pytest.approx(431 / 450)
    assert weights.gain_since([(date(2026, 10, 9), 400.0)], 386, TODAY)["drop"]
    with pytest.raises(HerdError):
        weights.parse_kg("4")
    s = weights.summary(env.db, farm, TODAY)
    assert s["arrobas_text"] == "29 @" and s["stale"] == 1


def test_single_application_doses_by_weight_and_gives_stock_out(env, farm):
    _lot, (a1, *_rest) = _herd(env, farm)
    iver, _vac = _setup_products(env, farm)
    with pytest.raises(HerdError, match="Sem peso"):
        health.apply(env.db, farm, {"input_id": iver.id, "animal_ids": [a1.id]}, env.user.id, TODAY, confirm=False)
    env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a1.id, weigh_date=TODAY, weight_kg=400))
    env.db.commit()
    prev = health.apply(env.db, farm, {"input_id": iver.id, "animal_ids": [a1.id], "reason": "Bicheira"}, env.user.id, TODAY, confirm=False)
    values = {l["label"]: l["value"] for l in prev["lines"]}
    assert values["Dose"] == "8 ml" and values["Ivermectina 1% no estoque"] == "0,50 L → 0,49 L"
    assert values["0401 livre para abate em"] == "13/01/2027"
    health.apply(env.db, farm, {"input_id": iver.id, "animal_ids": [a1.id], "reason": "Bicheira"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    app = env.db.query(LivestockApplication).one()
    assert float(app.dose) == 8.0 and app.withdrawal_until == date(2027, 1, 13)
    out = env.db.query(StockOutput).filter(StockOutput.reference_type == "livestock_application").one()
    assert out.origin == "pecuaria" and float(out.quantity) == 0.01
    assert health.carence_by_animal(env.db, farm, TODAY)[a1.id][0] == date(2027, 1, 13)


def test_corral_session_preview_and_confirm(env, farm):
    lot, (a1, a2, a3) = _herd(env, farm)
    enf = herd.save_lot(env.db, farm, {"name": "Enfermaria"}, TODAY)
    iver, vac = _setup_products(env, farm)
    env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a2.id, weigh_date=date(2026, 10, 9), weight_kg=398, lot_id=lot.id))
    env.db.commit()
    payload = {"date": TODAY.isoformat(), "corral": "Curral da Sede", "lot_ids": [lot.id], "actions": ["pesar", "vacinar", "vermifugar"],
               "input_ids": [iver.id, vac.id],
               "rows": [{"animal_id": a1.id, "kg": "450", "apply": [iver.id, vac.id]},
                        {"animal_id": a2.id, "kg": "386", "apply": [iver.id, vac.id], "to_lot_id": enf.id, "note": "Mancando"}]}
    prev = corral.preview(env.db, farm, payload, TODAY)
    lines = {l["label"]: l["value"] for l in prev["lines"]}
    assert prev["ok"] and lines["Animais que passaram"] == "2" and lines["Pesagens"] == "2 animais"
    assert lines["Ivermectina 1% no estoque"] == "0,50 L → 0,48 L"  # 9 + 7,7 ml
    assert lines["Vacina clostridioses no estoque"] == "0,25 L → 0,24 L"
    assert lines["Reforço de Vacina clostridioses"] == "marcado para 08/01/2027"
    assert lines["0402"] == "vai para o lote Enfermaria"
    assert [m["tag"] for m in prev["missing"]] == ["0403"]
    assert any("Perderam peso: 0402" in w for w in prev["warnings"]) and any("carência até 13/01/2027" in w for w in prev["warnings"])
    assert env.db.query(LivestockSession).count() == 0

    res = corral.preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    assert "2 pesagens" in res["message"] and "4 aplicações" in res["message"] and "1 troca de lote" in res["message"]
    assert env.db.query(LivestockWeighing).filter(LivestockWeighing.session_id.isnot(None)).count() == 2
    doses = sorted(float(x.dose) for x in env.db.query(LivestockApplication).filter(LivestockApplication.product_name == "Ivermectina 1%"))
    assert doses == [7.7, 9.0]
    task = env.db.query(LivestockHealthTask).one()
    assert task.due_date == date(2027, 1, 8) and task.head_count == 2
    assert env.db.get(LivestockAnimal, a2.id).lot_id == enf.id
    assert env.db.query(StockOutput).filter(StockOutput.reference_type == "livestock_session").count() == 2
    cal = health.calendar(env.db, farm, TODAY)
    assert cal[0]["title"] == "Reforço: Vacina clostridioses" and cal[0]["day"] == "08"


def test_corral_blocks_short_stock_and_unconfigured_product(env, farm):
    lot, (a1, *_r) = _herd(env, farm)
    iver, vac = _setup_products(env, farm)
    raw = _stock(env, farm, "Oxitetraciclina", 0.02, 30.0)
    base = {"lot_ids": [lot.id], "input_ids": [iver.id], "rows": [{"animal_id": a1.id, "kg": "450", "apply": [iver.id], "doses": {str(iver.id): "30"}}]}
    prev = corral.preview(env.db, farm, base, TODAY)
    assert prev["ok"]
    with pytest.raises(HerdError, match="Diga antes a dose"):
        corral.preview(env.db, farm, {**base, "input_ids": [raw.id]}, TODAY)
    health.save_product(env.db, farm, {"input_id": raw.id, "kind": "remedio", "dose_mode": "fixa", "dose_ml": "40", "withdrawal_days": "28"})
    short = {**base, "input_ids": [raw.id], "rows": [{"animal_id": a1.id, "apply": [raw.id]}]}
    prev = corral.preview(env.db, farm, short, TODAY)
    assert not prev["ok"] and "Falta Oxitetraciclina" in prev["warnings"][0]
    with pytest.raises(HerdError, match="Falta Oxitetraciclina"):
        corral.preview(env.db, farm, short, TODAY, confirm=True)
    with pytest.raises(HerdError, match="duas vezes"):
        corral.preview(env.db, farm, {**base, "rows": base["rows"] * 2}, TODAY)


def test_calendar_rules_and_b19(env, farm):
    lot, _animals = _herd(env, farm, 1)
    herd.create_animal(env.db, farm, {"tag": "1250", "sex": "F", "birth_date": "2026-07-01", "lot_id": lot.id}, env.user.id, TODAY)
    herd.create_animal(env.db, farm, {"tag": "1251", "sex": "F", "birth_date": "2026-11-01"}, env.user.id, TODAY)
    health.save_rule(env.db, farm, {"title": "Vermifugação das águas", "months": [2, 5, 9], "target": "lotes", "target_values": [lot.id]})
    env.db.commit()
    cal = health.calendar(env.db, farm, TODAY)
    b19 = next(c for c in cal if c.get("b19"))
    assert "1 bezerra entre 3 e 8 meses" in b19["sub"] and b19["iso"] == "2027-03-01"
    verm = [c for c in cal if c["title"] == "Vermifugação das águas"]
    assert [c["iso"] for c in verm] == ["2027-02-01", "2027-05-01", "2027-09-01"] and "2 animais" in verm[0]["sub"]
    with pytest.raises(HerdError):
        health.save_rule(env.db, farm, {"title": "x", "months": []})


def test_pages_and_actions(env, farm):
    lot, (a1, *_r) = _herd(env, farm)
    iver, _vac = _setup_products(env, farm)
    for fn, url, text in (
        (web_livestock.livestock_corral, "/pecuaria/curral", "Manejo no curral"),
        (web_livestock.livestock_weights, "/pecuaria/pesagens", "Peso médio por lote"),
        (web_livestock.livestock_health, "/pecuaria/sanidade", "Vacinas e tratamentos"),
    ):
        page = fn(env.request(url), db=env.db, user=env.user)
        assert page.status_code == 200 and text in page.body.decode("utf-8"), url
    resp = asyncio.run(web_livestock.livestock_weight(_json_request(env, "/pecuaria/pesagens/registrar", {"animal_id": a1.id, "kg": "410", "confirm": True}), db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"]
    resp = asyncio.run(web_livestock.livestock_corral_save(_json_request(env, "/pecuaria/curral/conferir", {
        "lot_ids": [lot.id], "input_ids": [iver.id], "rows": [{"animal_id": a1.id, "kg": "415", "apply": [iver.id]}]}), db=env.db, user=env.user))
    body = json.loads(resp.body)
    assert body["ok"] and body["lines"] and env.db.query(LivestockSession).count() == 0
    resp = asyncio.run(web_livestock.livestock_corral_save(_json_request(env, "/pecuaria/curral/conferir", {
        "confirm": True, "lot_ids": [lot.id], "input_ids": [iver.id], "rows": [{"animal_id": a1.id, "kg": "415", "apply": [iver.id]}]}), db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"] and env.db.query(LivestockSession).count() == 1
    ficha = web_livestock.livestock_animal(a1.id, env.request(f"/pecuaria/animais/{a1.id}"), db=env.db, user=env.user)
    html = ficha.body.decode("utf-8")
    assert "Em carência até 13/01/2027" in html and "Pesagens" in html
    bad = asyncio.run(web_livestock.livestock_product_save(_json_request(env, "/pecuaria/sanidade/produto", {"input_id": iver.id, "dose_mode": "peso", "dose_ml": "1"}), db=env.db, user=env.user))
    assert bad.status_code == 400


def test_corral_overview_queue_and_done(env, farm):
    lot, (a1, a2, _a3) = _herd(env, farm)
    iver, vac = _setup_products(env, farm)
    env.db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a2.id, weigh_date=date(2026, 8, 1), weight_kg=380, lot_id=lot.id))
    env.db.commit()
    ov = corral.overview(env.db, farm, TODAY)
    q = next(x for x in ov["queue"] if x["name"] == "Engorda 2")
    assert q["tone"] == "late" and "pesar" in q["acts"] and q["why"][0]["label"] == "Pesagem há 130 dias"
    assert ov["summary"]["queue"] == 1 and ov["done"] == []
    payload = {"date": TODAY.isoformat(), "corral": "Curral da Sede", "lot_ids": [lot.id], "actions": ["pesar", "vacinar"], "input_ids": [vac.id],
               "rows": [{"animal_id": a1.id, "kg": "450", "apply": [vac.id]}, {"animal_id": a2.id, "kg": "370", "apply": [vac.id]}]}
    corral.preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    ov = corral.overview(env.db, farm, TODAY)
    d = ov["done"][0]
    assert d["title"] == "Engorda 2" and d["heads"] == 2 and d["avg"] == "410 kg" and d["mon"] == "dez"
    labels = [r["label"] for r in d["rows"]]
    assert labels[0] == "Pesagem" and "Vacina clostridioses" in labels and labels[-1] == "Atenção"  # a2 perdeu peso
    assert ov["summary"]["sessions"] == 1 and ov["summary"]["cost"] != "R$ 0,00"
    reforco = next(x for x in ov["queue"] if x["name"] == "Engorda 2")
    assert any(w["label"].startswith("Reforço") for w in reforco["why"]) and vac.id in reforco["inputs"]
