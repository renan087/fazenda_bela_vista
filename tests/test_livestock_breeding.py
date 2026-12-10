"""SiSFarm Pecuária — etapa 5: reprodução (estação, IATF, tronco, diagnóstico, partos e desmama)."""

import asyncio
import json
from datetime import date, timedelta

import pytest

from app.models.livestock import LivestockBreedingEvent, LivestockProtocol
from app.models.stock_output import StockOutput
from app.services import livestock_breeding as breeding, livestock_corral as corral, livestock_herd as herd
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_livestock_corral import TODAY, _stock, farm  # noqa: F401
from tests.test_livestock_herd import _json_request


def _cows(env, farm, n=3):
    lot = herd.save_lot(env.db, farm, {"name": "Matrizes A"}, TODAY)
    env.db.flush()
    cows = [herd.create_animal(env.db, farm, {"tag": f"020{i}", "sex": "F", "birth_date": "2020-09-01", "lot_id": lot.id, "has_calved": True},
                               env.user.id, TODAY) for i in range(1, n + 1)]
    env.db.commit()
    return lot, cows


def _status(env, farm, a, today=TODAY):
    return breeding.overview(env.db, farm, today)["matrizes"][[m["id"] for m in breeding.overview(env.db, farm, today)["matrizes"]].index(a.id)]


def test_protocol_preview_excludes_unfit_and_creates_steps(env, farm):
    lot, (c1, c2, c3) = _cows(env, farm)
    # c3 pariu há 10 dias: ainda não está apta
    herd.movement(env.db, farm, {"kind": "nascimento", "mother_id": c3.id, "sex": "M", "date": (TODAY - timedelta(days=10)).isoformat()}, env.user.id, TODAY, confirm=True)
    semen = _stock(env, farm, "Sêmen Netuno", 52, 1976.0, unit="dose")
    env.db.commit()
    payload = {"model": "3", "d0": TODAY.isoformat(), "animal_ids": [c1.id, c2.id, c3.id], "semen_input_id": semen.id}
    prev = breeding.protocol(env.db, farm, payload, env.user.id, TODAY, confirm=False)
    lines = {l["label"]: l["value"] for l in prev["lines"]}
    assert prev["heads"] == 2 and lines["Fêmeas no protocolo"] == "2"
    assert lines["D10 · Inseminar"] == "19/12/2026" and lines["D40 · Diagnóstico de prenhez"] == "18/01/2027"
    assert any("parida há menos de 40 dias" in w and "0203" in w for w in prev["warnings"])
    res = breeding.protocol(env.db, farm, payload, env.user.id, TODAY, confirm=True)
    env.db.commit()
    p = env.db.get(LivestockProtocol, res["protocol_id"])
    assert p.name == "IATF 1 · Matrizes A" and p.sire == "Sêmen Netuno" and len(p.animals) == 2
    ov = breeding.overview(env.db, farm, TODAY)
    todo = [t for t in ov["todo"] if t["kind"] == "passo"]
    assert todo[0]["why"][0]["label"] == "Colocar implante e benzoato" and todo[0]["when"] == "Hoje" and todo[0]["lots"] == [lot.id]
    keys = {m["id"]: m["key"] for m in ov["matrizes"]}
    assert keys[c1.id] == "em_protocolo" and keys[c3.id] == "parida"
    # nada apta: erro claro
    with pytest.raises(HerdError, match="Nenhuma das fêmeas"):
        breeding.protocol(env.db, farm, {**payload, "animal_ids": [c1.id]}, env.user.id, TODAY, confirm=False)
    breeding.mark_step(env.db, farm, p.id, 0)
    assert breeding._steps(p)[0]["done"] and p.status == "ativo"


def test_corral_insemination_and_pregnancy_diagnosis(env, farm):
    lot, (c1, c2, c3) = _cows(env, farm)
    semen = _stock(env, farm, "Sêmen Netuno", 10, 380.0, unit="dose")
    res = breeding.protocol(env.db, farm, {"model": "3", "d0": (TODAY - timedelta(days=10)).isoformat(), "animal_ids": [c1.id, c2.id, c3.id],
                                           "semen_input_id": semen.id}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    pid = res["protocol_id"]
    rows = [{"animal_id": c1.id, "repro": {"ia": True, "sire": "Sêmen Netuno", "semen_input_id": semen.id, "ecc": "3.5"}},
            {"animal_id": c2.id, "repro": {"ia": True, "sire": "Sêmen Netuno", "semen_input_id": semen.id}},
            {"animal_id": c3.id, "repro": {"ia": False}}]
    payload = {"date": TODAY.isoformat(), "lot_ids": [lot.id], "actions": ["inseminar"], "input_ids": [], "rows": rows, "protocol_id": pid, "step": 2}
    prev = corral.preview(env.db, farm, payload, TODAY)
    lines = {l["label"]: l["value"] for l in prev["lines"]}
    assert lines["Inseminadas"].startswith("2 · Sêmen Netuno") and lines["Sêmen Netuno no estoque"] == "10 dose → 8 dose"
    assert any("sem inseminar: 0203" in w for w in prev["warnings"])
    corral.preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    ia = env.db.query(LivestockBreedingEvent).filter_by(kind="inseminacao").all()
    assert len(ia) == 2 and all(e.protocol_id == pid for e in ia) and ia[0].expected_calving == TODAY + timedelta(days=290)
    assert float(next(e for e in ia if e.animal_id == c1.id).ecc) == 3.5
    assert breeding._steps(env.db.get(LivestockProtocol, pid))[2]["done"]
    assert float(env.db.query(StockOutput).filter(StockOutput.reference_type == "livestock_session").one().quantity) == 2
    # 30 dias depois: diagnóstico
    later = TODAY + timedelta(days=31)
    st = {m["id"]: m for m in breeding.overview(env.db, farm, later)["matrizes"]}
    assert st[c1.id]["key"] == "inseminada" and st[c1.id]["next"] == "diagnóstico 08/01"
    dg_rows = [{"animal_id": c1.id, "repro": {"dg": "prenhe", "source": "iatf"}}, {"animal_id": c2.id, "repro": {"dg": "vazia"}},
               {"animal_id": c3.id, "repro": {"dg": "prenhe", "source": "touro", "gest_days": "45"}}]
    dg = {"date": later.isoformat(), "lot_ids": [lot.id], "actions": ["diagnostico"], "input_ids": [], "rows": dg_rows}
    prev = corral.preview(env.db, farm, dg, later)
    lines = {l["label"]: l["value"] for l in prev["lines"]}
    assert lines["Diagnóstico de prenhez"] == "2 prenhes · 1 vazia" and lines["Taxa de prenhez neste diagnóstico"] == "67%"
    corral.preview(env.db, farm, dg, later, confirm=True, user_id=env.user.id)
    env.db.commit()
    ov = breeding.overview(env.db, farm, later)
    st = {m["id"]: m for m in ov["matrizes"]}
    assert st[c1.id]["key"] == "prenhe" and st[c1.id]["next"] == f"parto ~{herd.fmt_day(TODAY + timedelta(days=290))}"
    assert st[c2.id]["key"] == "vazia" and st[c2.id]["next"] == "Decidir"
    assert st[c3.id]["key"] == "prenhe"  # do touro, com dias de prenhez
    assert ov["summary"]["rate"] == "67%"
    assert any(t["kind"] == "decidir" and t["animal_ids"] == [c2.id] for t in ov["todo"])
    calv = breeding.calving(env.db, farm, later)
    assert [r["tag"] for r in calv["due"]] == ["0201", "0203"] or {r["tag"] for r in calv["due"]} == {"0201", "0203"}
    # decisão e ressincronização
    breeding.decide(env.db, farm, {"result": "descarte", "animal_ids": [c2.id]}, env.user.id, later)
    env.db.commit()
    st = {m["id"]: m for m in breeding.overview(env.db, farm, later)["matrizes"]}
    assert st[c2.id]["next"] == "Descartar"
    hist = breeding.history_map(env.db, farm, later, [c1.id])[str(c1.id)]
    assert hist["items"][0]["title"].startswith("Prenhe")


def test_diagnosis_requires_female_and_valid_result(env, farm):
    lot, (c1, *_r) = _cows(env, farm, 1)
    bull = herd.create_animal(env.db, farm, {"tag": "0900", "sex": "M", "birth_date": "2019-01-01", "lot_id": lot.id, "is_breeder": True}, env.user.id, TODAY)
    env.db.commit()
    base = {"date": TODAY.isoformat(), "lot_ids": [], "actions": ["diagnostico"], "input_ids": []}
    with pytest.raises(HerdError, match="macho"):
        corral.preview(env.db, farm, {**base, "rows": [{"animal_id": bull.id, "repro": {"dg": "prenhe"}}]}, TODAY)
    with pytest.raises(HerdError, match="resultado"):
        corral.preview(env.db, farm, {**base, "rows": [{"animal_id": c1.id, "repro": {"dg": "talvez"}}]}, TODAY)
    with pytest.raises(HerdError, match="escore"):
        corral.preview(env.db, farm, {**base, "rows": [{"animal_id": c1.id, "repro": {"dg": "vazia", "ecc": "7"}}]}, TODAY)


def test_weaning_in_corral_and_calving_page(env, farm):
    lot, (c1, *_r) = _cows(env, farm, 1)
    herd.movement(env.db, farm, {"kind": "nascimento", "mother_id": c1.id, "sex": "M", "tag": "0612", "father": "Bravo",
                                 "date": "2026-04-20"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    calf = herd.find_by_tag(env.db, farm, "0612")
    c = breeding.calving(env.db, farm, TODAY)
    assert [r["tag"] for r in c["ready"]] == ["0612"] and c["births"][0]["father"] == "Bravo"
    payload = {"date": TODAY.isoformat(), "lot_ids": [lot.id], "actions": ["pesar", "desmama"], "input_ids": [], "rows": [{"animal_id": calf.id, "kg": "210"}]}
    prev = corral.preview(env.db, farm, payload, TODAY)
    lines = {l["label"]: l["value"] for l in prev["lines"]}
    assert lines["Desmamados"] == "1 · média 210 kg" and lines["Peso ajustado aos 205 dias"] == "188 kg"  # 30 + 180/234 × 205
    corral.preview(env.db, farm, payload, TODAY, confirm=True, user_id=env.user.id)
    env.db.commit()
    c = breeding.calving(env.db, farm, TODAY)
    assert c["ready"] == [] and c["summary"]["wean"] == "210 kg"
    hist = breeding.history_map(env.db, farm, TODAY, [c1.id])[str(c1.id)]
    assert hist["calvings"] == 1 and any("Desmamou o 0612" in i["title"] for i in hist["items"])


def test_breeding_pages_and_actions(env, farm):
    lot, cows = _cows(env, farm, 2)
    req = lambda url, body: _json_request(env, url, body)  # noqa: E731
    resp = asyncio.run(web_livestock.livestock_season_save(req("/pecuaria/reproducao/estacao", {"starts_on": "2026-11-01", "ends_on": "2027-02-28"}),
                                                           db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"]
    resp = asyncio.run(web_livestock.livestock_protocol_save(req("/pecuaria/reproducao/protocolo", {"model": "touro", "d0": TODAY.isoformat(), "end": "2027-02-28",
                                                                                                     "animal_ids": [c.id for c in cows], "sire": "0900"}),
                                                             db=env.db, user=env.user))
    body = json.loads(resp.body)
    assert body["ok"] and env.db.query(LivestockProtocol).count() == 0  # prévia não grava
    resp = asyncio.run(web_livestock.livestock_protocol_save(req("/pecuaria/reproducao/protocolo", {"model": "touro", "d0": TODAY.isoformat(), "end": "2027-02-28",
                                                                                                     "animal_ids": [c.id for c in cows], "sire": "0900", "confirm": True}),
                                                             db=env.db, user=env.user))
    p = env.db.query(LivestockProtocol).one()
    assert p.kind == "touro" and p.name.startswith("Touro 0900") and p.season_id
    st = {m["id"]: m["key"] for m in breeding.overview(env.db, farm, TODAY)["matrizes"]}
    assert set(st.values()) == {"com_touro"}
    for fn, url, text in ((web_livestock.livestock_breeding, "/pecuaria/reproducao", "Estação de monta e IATF"),
                          (web_livestock.livestock_calving, "/pecuaria/partos", "Partos e desmama"),
                          (web_livestock.livestock_corral, "/pecuaria/curral", "data-pk-repro")):
        page = fn(env.request(url), db=env.db, user=env.user)
        html = page.body.decode("utf-8")
        assert page.status_code == 200 and text in html, url
