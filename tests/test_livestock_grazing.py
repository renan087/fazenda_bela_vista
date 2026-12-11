"""SiSFarm Pecuária — etapa 4: rodízio de pastos e suplementação no cocho."""

import asyncio
import json
from datetime import timedelta

import pytest

from app.models.livestock import LivestockFeeding, LivestockLot, LivestockPasture, LivestockPastureCheck
from app.models.stock_output import StockOutput
from app.services import livestock_costs as costs, livestock_grazing as gz, livestock_herd as herd
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_corral import TODAY, _stock, farm  # noqa: F401
from tests.test_livestock_herd import _json_request


def _pasture(env, farm, name, grass, area, cap, **kw):
    p = LivestockPasture(organization_id=farm.organization_id, farm_id=farm.id, name=name, grass=grass, area_ha=area, capacity_ua_ha=cap,
                         water="bebedouro", created_at=herd._now(), updated_at=herd._now(), **kw)
    env.db.add(p)
    env.db.flush()
    return p


def _setup(env, farm):
    sede = _pasture(env, farm, "Pasto da Sede", "Braquiária (Marandu)", 20, 1.5)
    retiro = _pasture(env, farm, "Retiro", "Marandu", 30, 1.5)
    piquete = _pasture(env, farm, "Piquete 3", "Mombaça", 5, 3)
    vedado = _pasture(env, farm, "Reserva", "Marandu", 40, 1.5, deferred_until=TODAY + timedelta(days=60))
    lot = herd.save_lot(env.db, farm, {"name": "Recria"}, TODAY)
    env.db.flush()
    for i in range(10):
        herd.create_animal(env.db, farm, {"tag": f"20{i}", "sex": "M", "birth_date": "2025-01-01", "lot_id": lot.id}, env.user.id, TODAY)
    env.db.flush()
    # Recria entrou no Retiro há 60 dias, saiu para a Sede há 40 dias (Marandu: 30 de ocupação → passou 10)
    herd.movement(env.db, farm, {"kind": "troca_pasto", "lot_id": lot.id, "to_pasture_id": retiro.id, "date": (TODAY - timedelta(days=60)).isoformat()},
                  env.user.id, TODAY, confirm=True)
    herd.movement(env.db, farm, {"kind": "troca_pasto", "lot_id": lot.id, "to_pasture_id": sede.id, "date": (TODAY - timedelta(days=40)).isoformat()},
                  env.user.id, TODAY, confirm=True)
    env.db.commit()
    return sede, retiro, piquete, vedado, lot


def test_rotation_states_queue_and_move(env, farm):
    sede, retiro, piquete, vedado, lot = _setup(env, farm)
    r = gz.rotation(env.db, farm, TODAY)
    keys = {p["name"]: p["key"] for p in r["pastures"]}
    assert keys == {"Pasto da Sede": "passou", "Retiro": "pronto", "Piquete 3": "pronto", "Reserva": "vedado"}
    late = r["todo"][0]
    assert late["when"] == "Atrasado" and "Passou 10 dias" in [w["text"] for w in late["why"]]
    dest = r["lots"][0]["dest"]
    assert dest[0]["name"] == "Retiro" and dest[0].get("best")  # o Piquete 3 (5 ha) também cabe, mas o Retiro tem mais descanso
    assert next(d for d in dest if d["name"] == "Reserva")["off"]
    assert r["plan"][0]["title"] == "Recria → Retiro"
    assert any(s["k"] == "x" for s in r["calendar"]["rows"][0]["segs"])  # passou do ponto no calendário
    # vedado não recebe; prévia não grava; confirmar move e guarda a altura da saída
    with pytest.raises(HerdError, match="vedado"):
        gz.move(env.db, farm, {"lot_id": lot.id, "to_pasture_id": vedado.id}, env.user.id, TODAY, confirm=False)
    prev = gz.move(env.db, farm, {"lot_id": lot.id, "to_pasture_id": retiro.id, "height_cm": "12"}, env.user.id, TODAY, confirm=False)
    env.db.rollback()
    assert prev["impact"][0]["label"] == "Pasto da Sede" and env.db.get(LivestockLot, lot.id).pasture_id == sede.id
    gz.move(env.db, farm, {"lot_id": lot.id, "to_pasture_id": retiro.id, "height_cm": "12"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    assert env.db.get(LivestockLot, lot.id).pasture_id == retiro.id
    assert env.db.query(LivestockPastureCheck).filter_by(pasture_id=sede.id, moment="saida").count() == 1
    r = gz.rotation(env.db, farm, TODAY)
    keys = {p["name"]: p["key"] for p in r["pastures"]}
    assert keys["Pasto da Sede"] == "descanso" and keys["Retiro"] == "ocupado"
    # tempos do pasto: contínuo sai do rodízio
    gz.save_times(env.db, farm, {"pasture_id": retiro.id, "continuous": True}, TODAY)
    env.db.commit()
    assert {p["name"]: p["key"] for p in gz.rotation(env.db, farm, TODAY)["pastures"]}["Retiro"] == "continuo"
    with pytest.raises(HerdError):
        gz.measure(env.db, farm, {"pasture_id": sede.id, "height_cm": "0"}, env.user.id, TODAY)


def test_feeding_plan_consumption_stock_and_costs(env, farm):
    sede, retiro, piquete, vedado, lot = _setup(env, farm)
    sal = _stock(env, farm, "Sal mineral 80P", 300, 900.0, unit="kg")  # R$ 3/kg
    with pytest.raises(HerdError):
        gz.save_plan(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "mode": "g_kg", "amount": "80"}, env.user.id, TODAY)
    gz.save_plan(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "mode": "g_cab", "amount": "100"}, env.user.id, TODAY)
    env.db.commit()
    # 30 kg há 30 dias para 10 cabeças → 100 g/cab/dia; 20 kg hoje
    prev = gz.feed(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "quantity": "30", "date": (TODAY - timedelta(days=30)).isoformat()},
                   env.user.id, TODAY, confirm=False)
    assert prev["cost"] == "R$ 90,00" and env.db.query(LivestockFeeding).count() == 0
    gz.feed(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "quantity": "30", "date": (TODAY - timedelta(days=30)).isoformat()},
            env.user.id, TODAY, confirm=True)
    gz.feed(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "quantity": "20", "leftover": "pouco"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    out = env.db.query(StockOutput).filter(StockOutput.reference_type == gz.FEED_REF).all()
    assert len(out) == 2 and round(sum(float(o.quantity) for o in out), 2) == 50
    c = gz.feeding(env.db, farm, TODAY)
    row = c["lots"][0]
    assert row["now_text"] == "100 g" and row["tone"] == "good" and row["due_text"] == "29/12"  # 20 kg ÷ 1 kg/dia = 20 dias
    assert c["summary"]["stock_days"] == 250  # 250 kg ÷ 1 kg por dia
    with pytest.raises(HerdError, match="Falta"):
        gz.feed(env.db, farm, {"lot_id": lot.id, "input_id": sal.id, "quantity": "999"}, env.user.id, TODAY, confirm=False)
    # entra em Custos do gado › Nutrição sem rateio e não aparece como pendente
    items = [i for i in costs.items(env.db, farm, TODAY - timedelta(days=364), TODAY) if i["cat"] == "nutricao"]
    assert round(sum(i["amount"] for i in items), 2) == 150 and all(i["lot_id"] == lot.id for i in items)
    assert not [p for p in costs.pending(env.db, farm, TODAY - timedelta(days=364), TODAY) if "Sal" in p.get("label", "")]
    # desfazer devolve ao estoque
    gz.undo_feed(env.db, farm, c["history"][0]["id"])
    env.db.commit()
    assert env.db.query(LivestockFeeding).count() == 1 and env.db.query(StockOutput).filter(StockOutput.reference_type == gz.FEED_REF).count() == 1


def test_grazing_pages_and_actions(env, farm):
    sede, retiro, piquete, vedado, lot = _setup(env, farm)
    req = lambda url, body: _json_request(env, url, body)  # noqa: E731
    resp = asyncio.run(web_livestock.livestock_rotation_move(req("/pecuaria/rodizio/mover", {"lot_id": lot.id, "to_pasture_id": piquete.id}),
                                                             db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"] and env.db.get(LivestockLot, lot.id).pasture_id == sede.id  # prévia não grava
    resp = asyncio.run(web_livestock.livestock_rotation_measure(req("/pecuaria/rodizio/medir", {"pasture_id": sede.id, "height_cm": "14"}),
                                                                db=env.db, user=env.user))
    assert "14 cm" in json.loads(resp.body)["message"]
    for fn, url, text in ((web_livestock.livestock_rotation, "/pecuaria/rodizio", "Rodízio de pastos"),
                          (web_livestock.livestock_feeding, "/pecuaria/cocho", "Suplementação no cocho")):
        page = fn(env.request(url), db=env.db, user=env.user)
        assert page.status_code == 200 and text in page.body.decode("utf-8"), url
