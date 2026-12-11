"""SiSFarm Pecuária — etapa 7: rastreabilidade (número oficial, faixas, perdas, ficha) e equipamentos."""

import asyncio
import json
from datetime import timedelta

import pytest

from app.models.livestock import LivestockAnimal, LivestockDevice, LivestockTagEvent
from app.services import livestock_corral as corral, livestock_costs as costs, livestock_herd as herd, livestock_trace as trace
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_corral import TODAY, farm  # noqa: F401
from tests.test_livestock_herd import _json_request

N = lambda tail: f"07600001234{tail:04d}"  # noqa: E731


def _setup(env, farm):
    engorda = herd.save_lot(env.db, farm, {"name": "Engorda 2"}, TODAY)
    engorda.target_weight_kg = 540
    env.db.flush()
    ids = []
    for i in range(4):
        a = herd.create_animal(env.db, farm, {"tag": f"04{i}", "sex": "M", "birth_date": "2024-06-01", "lot_id": engorda.id}, env.user.id, TODAY)
        ids.append(a.id)
    calf = herd.create_animal(env.db, farm, {"tag": "900", "sex": "F", "birth_date": (TODAY - timedelta(days=60)).isoformat()}, env.user.id, TODAY)
    env.db.flush()
    trace.save_range(env.db, farm, {"first": N(5600), "last": N(5619), "device": "brinco_botton", "supplier": "Allflex", "unit_cost": "6,50",
                                    "received_on": (TODAY - timedelta(days=20)).isoformat()}, env.user.id, TODAY)
    env.db.commit()
    return engorda, ids, calf


def test_assign_numbers_queue_costs_and_lost(env, farm):
    engorda, ids, calf = _setup(env, farm)
    o = trace.overview(env.db, farm, TODAY)
    assert o["summary"]["with"] == 0 and o["summary"]["stock"] == 20
    assert o["todo"][0]["kind"] == "lote" and o["todo"][0]["rank"] == 0  # quem vai sair vem primeiro
    assert any(t["kind"] == "bezerros" for t in o["todo"])
    # número errado, fora da faixa e repetido na mesma leitura
    with pytest.raises(HerdError, match="15 dígitos"):
        trace.assign(env.db, farm, {"rows": [{"animal_id": ids[0], "number": "123"}]}, env.user.id, TODAY, confirm=False)
    with pytest.raises(HerdError, match="nenhuma faixa"):
        trace.assign(env.db, farm, {"rows": [{"animal_id": ids[0], "number": N(9999)}]}, env.user.id, TODAY, confirm=False)
    with pytest.raises(HerdError, match="duas vezes"):
        trace.assign(env.db, farm, {"rows": [{"animal_id": ids[0], "number": N(5600)}, {"animal_id": ids[1], "number": N(5600)}]}, env.user.id, TODAY, confirm=False)
    prev = trace.assign(env.db, farm, {"rows": [{"animal_id": i, "number": N(5600 + k)} for k, i in enumerate(ids[:3])]}, env.user.id, TODAY, confirm=False)
    assert prev["count"] == 3 and any(line["label"] == "Brincos no estoque" and line["value"] == "17" for line in prev["impact"])
    env.db.rollback()
    trace.assign(env.db, farm, {"rows": [{"animal_id": i, "number": N(5600 + k)} for k, i in enumerate(ids[:3])]}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    assert env.db.get(LivestockAnimal, ids[0]).sisbov == N(5600)
    # número que já está em outro animal
    with pytest.raises(HerdError, match="já está no"):
        trace.assign(env.db, farm, {"rows": [{"animal_id": ids[3], "number": N(5601)}]}, env.user.id, TODAY, confirm=False)
    # custo do brinco entra na Sanidade do lote
    rows = [r for r in costs.items(env.db, farm, TODAY - timedelta(days=1), TODAY) if r.get("source") == "Brinco oficial"]
    assert len(rows) == 3 and rows[0]["cat"] == "sanidade" and rows[0]["lot_id"] == engorda.id and rows[0]["amount"] == 6.5
    # brinco perdido: fica no histórico e o animal volta para a fila; o número perdido não é reaproveitado
    trace.lost(env.db, farm, {"animal_id": ids[0], "notes": "caiu no pasto"}, env.user.id, TODAY)
    env.db.commit()
    o = trace.overview(env.db, farm, TODAY)
    assert any(t["kind"] == "perdido" for t in o["todo"]) and o["summary"]["check"] == 1
    with pytest.raises(HerdError, match="já foi usado"):
        trace.assign(env.db, farm, {"rows": [{"animal_id": ids[3], "number": N(5600)}]}, env.user.id, TODAY, confirm=False)
    trace.assign(env.db, farm, {"rows": [{"animal_id": ids[0], "number": N(5610)}]}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    kinds = [e.kind for e in env.db.query(LivestockTagEvent).filter(LivestockTagEvent.animal_id == ids[0]).order_by(LivestockTagEvent.id)]
    assert kinds == ["colocado", "perdido", "trocado"]
    f = trace.timeline(env.db, farm, ids[0], TODAY)
    assert f["number"].endswith("5610") and any(e["title"] == "Brinco eletrônico perdido" for e in f["events"])
    assert "Brinco" in trace.csv_text(env.db, farm, TODAY).splitlines()[0]


def test_corral_reads_official_number(env, farm):
    engorda, ids, calf = _setup(env, farm)
    payload = {"date": TODAY.isoformat(), "actions": ["brincar"], "lot_ids": [engorda.id],
               "rows": [{"animal_id": ids[0], "kg": "", "eid": N(5605)}, {"animal_id": ids[1], "kg": "", "eid": "076 0000 1234 5606"}]}
    res = corral.preview(env.db, farm, payload, TODAY)
    assert res["ok"] and any(line["label"] == "Números oficiais" for line in res["lines"])
    env.db.rollback()
    bad = {**payload, "rows": [{"animal_id": ids[0], "kg": "", "eid": N(9000)}]}
    assert not corral.preview(env.db, farm, bad, TODAY)["ok"]
    env.db.rollback()
    corral.preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    assert env.db.get(LivestockAnimal, ids[1]).sisbov == N(5606)
    assert env.db.query(LivestockTagEvent).filter(LivestockTagEvent.session_id.isnot(None)).count() == 2


def test_devices_and_pages(env, farm):
    engorda, ids, calf = _setup(env, farm)
    with pytest.raises(HerdError, match="tipo"):
        trace.save_device(env.db, farm, {"kind": "radio"}, env.user.id)
    trace.save_device(env.db, farm, {"kind": "bastao", "link": "teclado", "name": "Bastão do curral"}, env.user.id)
    trace.save_device(env.db, farm, {"kind": "balanca", "link": "usb", "name": "Balança", "stable_secs": "3"}, env.user.id)
    env.db.commit()
    dev = env.db.query(LivestockDevice).filter(LivestockDevice.kind == "bastao").one()
    trace.assign(env.db, farm, {"rows": [{"animal_id": ids[0], "number": N(5600)}]}, env.user.id, TODAY, confirm=True)
    out = trace.device_read(env.db, farm, {"id": dev.id, "value": N(5600)})
    assert "040" in out["animal"]
    env.db.commit()
    d = trace.devices(env.db, farm, TODAY)
    assert d["summary"]["count"] == 2 and d["devices"][0]["reads"] + d["devices"][1]["reads"] == 1
    assert {x["kind"] for x in corral.state(env.db, farm, TODAY)["devices"]} == {"bastao", "balanca"}
    req = lambda url, body: _json_request(env, url, body)  # noqa: E731
    resp = asyncio.run(web_livestock.livestock_trace_assign(req("/pecuaria/rastreabilidade/colocar", {"rows": [{"animal_id": ids[1], "number": N(5601)}]}),
                                                           db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"] and not env.db.get(LivestockAnimal, ids[1]).sisbov  # prévia não grava
    resp = asyncio.run(web_livestock.livestock_device_remove(req("/pecuaria/equipamentos/remover", {"id": dev.id}), db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"]
    for fn, url, text in ((web_livestock.livestock_trace_page, "/pecuaria/rastreabilidade", "Identificação e brincos"),
                          (web_livestock.livestock_devices_page, "/pecuaria/equipamentos", "Equipamentos")):
        page = fn(env.request(url), db=env.db, user=env.user)
        assert page.status_code == 200 and text in page.body.decode("utf-8"), url
    sheet = web_livestock.livestock_trace_sheet(ids[0], env.request(f"/pecuaria/rastreabilidade/ficha/{ids[0]}"), db=env.db, user=env.user)
    assert sheet.status_code == 200 and "Ficha de rastreabilidade" in sheet.body.decode("utf-8")
