"""SiSFarm Pecuária — etapa 1: pastos, lotes, animais, movimentações com prévia e entrada por planilha."""

import asyncio
import io
import json
from datetime import date
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from starlette.datastructures import QueryParams

from app.models.farm import Farm
from app.models.livestock import LivestockAnimal, LivestockLot, LivestockMovement, LivestockPasture
from app.services import livestock_herd as herd, livestock_import
from app.services.livestock_herd import HerdError
from app.web import livestock as web_livestock
from tests.test_coffee_sales import env  # noqa: F401

TODAY = date(2026, 12, 9)


@pytest.fixture
def farm(env, monkeypatch):
    f = env.db.query(Farm).one()
    f.activities = "agricultura,pecuaria"
    env.db.commit()
    monkeypatch.setattr(web_livestock, "validate_csrf", lambda request, token: None)
    monkeypatch.setattr(web_livestock, "today_in_app_timezone", lambda: TODAY)
    return f


def _pasture(env, farm, name="Pasto do Córrego", area=10, cap=2.0):
    p = herd.save_pasture(env.db, farm, herd.pasture_data({"name": name, "area_ha": str(area), "capacity_ua_ha": str(cap), "grass": "Mombaça"}))
    env.db.commit()
    return p


def _animal(env, farm, **kw):
    data = {"sex": "F", "birth_date": "2021-01-10", "tag": "0482"}
    data.update(kw)
    a = herd.create_animal(env.db, farm, data, env.user.id, TODAY)
    env.db.commit()
    return a


def test_category_follows_age_sex_and_signals():
    def a(**kw):
        base = dict(sex="F", birth_date=None, has_calved=False, is_breeder=False, category_hint=None)
        base.update(kw)
        return SimpleNamespace(**base)
    assert herd.category(a(birth_date=date(2026, 6, 1)), TODAY) == "bezerro"
    assert herd.category(a(birth_date=date(2024, 6, 1)), TODAY) == "novilha"
    assert herd.category(a(birth_date=date(2024, 6, 1), has_calved=True), TODAY) == "vaca"
    assert herd.category(a(sex="M", birth_date=date(2025, 6, 1)), TODAY) == "garrote"
    assert herd.category(a(sex="M", birth_date=date(2023, 6, 1)), TODAY) == "boi"
    assert herd.category(a(sex="M", birth_date=date(2023, 6, 1), is_breeder=True), TODAY) == "touro"
    assert herd.category(a(sex="M", category_hint="garrote"), TODAY) == "garrote"
    assert herd.age_months(date(2025, 12, 10), TODAY) == 11


def test_pasture_rules(env, farm):
    _pasture(env, farm)
    with pytest.raises(HerdError, match="Já existe um pasto"):
        herd.save_pasture(env.db, farm, herd.pasture_data({"name": "pasto do córrego", "area_ha": "5"}))
    with pytest.raises(HerdError, match="área"):
        herd.save_pasture(env.db, farm, herd.pasture_data({"name": "Piquete 2"}))
    with pytest.raises(HerdError, match="desenho"):
        herd.pasture_data({"name": "X", "area_ha": "2", "boundary_geojson": "{bad"})
    geo = {"type": "Polygon", "coordinates": [[[-42, -20], [-42.01, -20], [-42.01, -20.01], [-42, -20]]]}
    p = herd.save_pasture(env.db, farm, herd.pasture_data({"name": "Piquete 3", "area_ha": "18,40", "capacity_ua_ha": "2,2", "boundary_geojson": geo}))
    assert float(p.area_ha) == 18.4 and float(p.capacity_ua_ha) == 2.2 and json.loads(p.boundary_geojson)["type"] == "Polygon"


def test_animal_tag_is_unique_in_the_herd(env, farm):
    _animal(env, farm)
    with pytest.raises(HerdError, match="brinco 0482"):
        herd.create_animal(env.db, farm, {"sex": "M", "birth_date": "2025-01-01", "tag": "0482"}, env.user.id, TODAY)
    with pytest.raises(HerdError, match="nascimento"):
        herd.create_animal(env.db, farm, {"sex": "M", "tag": "9"}, env.user.id, TODAY)
    entry = env.db.query(LivestockMovement).one()
    assert entry.kind == "entrada" and entry.head_count == 1


def test_move_lot_previews_then_writes(env, farm):
    a_pz = _pasture(env, farm, "Córrego", area=10, cap=2.0)
    b_pz = _pasture(env, farm, "Piquete 3", area=1.5, cap=2.0)
    lot = herd.save_lot(env.db, farm, {"name": "Recria 1", "pasture_id": a_pz.id}, TODAY)
    for i in range(5):
        herd.create_animal(env.db, farm, {"sex": "M", "birth_date": "2025-06-01", "tag": f"11{i}", "lot_id": lot.id}, env.user.id, TODAY)
    env.db.commit()
    assert all(a.pasture_id == a_pz.id for a in env.db.query(LivestockAnimal).all())
    payload = {"kind": "troca_pasto", "lot_id": lot.id, "to_pasture_id": b_pz.id, "date": "2026-12-09"}
    preview = herd.movement(env.db, farm, payload, env.user.id, TODAY, confirm=False)
    assert any("Córrego" in l["label"] and "entra em descanso" in l["value"] for l in preview["lines"])
    assert preview["warnings"] and "Piquete 3" in preview["warnings"][0]  # 3,5 UA em 1,5 ha > 2,0
    assert env.db.query(LivestockMovement).filter_by(kind="troca_pasto").count() == 0
    herd.movement(env.db, farm, payload, env.user.id, TODAY, confirm=True)
    env.db.commit()
    env.db.refresh(lot)
    assert lot.pasture_id == b_pz.id and lot.pasture_since == TODAY
    assert all(a.pasture_id == b_pz.id for a in env.db.query(LivestockAnimal).all())
    rows = {r["name"]: r for r in herd.pasture_rows(env.db, farm, TODAY)}
    assert rows["Córrego"]["status"] == "Descanso" and rows["Piquete 3"]["over"] is True


def test_birth_death_and_balance(env, farm):
    pz = _pasture(env, farm)
    mother = _animal(env, farm, pasture_id=pz.id)
    assert herd.category(mother, TODAY) == "novilha"
    res = herd.movement(env.db, farm, {"kind": "nascimento", "mother_id": mother.id, "sex": "M"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    env.db.refresh(mother)
    calf = env.db.get(LivestockAnimal, res["animal_id"])
    assert mother.has_calved and herd.category(mother, TODAY) == "vaca"
    assert calf.mother_id == mother.id and calf.pasture_id == pz.id and herd.category(calf, TODAY) == "bezerro"
    with pytest.raises(HerdError, match="causa"):
        herd.movement(env.db, farm, {"kind": "morte", "animal_ids": [calf.id]}, env.user.id, TODAY, confirm=True)
    herd.movement(env.db, farm, {"kind": "morte", "animal_ids": [calf.id], "cause": "Raio"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    assert env.db.get(LivestockAnimal, calf.id).status == "morto"
    bal = {b["label"]: b for b in herd.balance(env.db, farm, TODAY)}
    assert bal["Bezerros"]["ins"] == 1 and bal["Bezerros"]["outs"] == 1 and bal["Bezerros"]["now"] == 0
    detail = herd.animal_detail(env.db, farm, mother.id, TODAY)
    assert detail["children"][0]["id"] == calf.id
    assert [t["kind"] for t in detail["timeline"]] == ["entrada"]



def test_month_movements_and_past_month_balance(env, farm):
    assert herd.parse_month("2026-11", TODAY) == date(2026, 11, 1)
    assert herd.parse_month("2027-03", TODAY) == date(2026, 12, 1)
    assert herd.parse_month("xx", TODAY) == date(2026, 12, 1)
    pz = _pasture(env, farm)
    mother = _animal(env, farm, pasture_id=pz.id)
    herd.movement(env.db, farm, {"kind": "nascimento", "mother_id": mother.id, "sex": "F"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    cur = herd.month_movements(env.db, farm, TODAY, date(2026, 12, 1))
    assert cur["month_label"] == "Dezembro de 2026" and cur["month_next"] is None and cur["month_prev"] == "2026-11"
    assert cur["group_counts"]["entrada"] >= 1 and cur["movements"][0]["group"] == "entrada"
    assert cur["movements"][0]["day"].startswith("Hoje")
    total = [r for r in cur["balance"] if r.get("total")][0]
    assert total["now"] == total["start"] + total["ins"] - total["outs"]
    nov = herd.month_movements(env.db, farm, TODAY, date(2026, 11, 1))
    assert nov["movements"] == [] and nov["month_next"] == "2026-12"
    nov_total = [r for r in nov["balance"] if r.get("total")][0]
    assert nov_total["now"] == total["start"]


def test_transfer_to_another_livestock_farm(env, farm):
    other = Farm(name="Retiro do Gado", location="MG", total_area=100, organization_id=farm.organization_id, activities="pecuaria")
    env.db.add(other)
    env.db.commit()
    a = _animal(env, farm)
    with pytest.raises(HerdError):
        herd.movement(env.db, farm, {"kind": "transferencia", "animal_ids": [a.id]}, env.user.id, TODAY, confirm=False)
    prev = herd.movement(env.db, farm, {"kind": "transferencia", "animal_ids": [a.id], "to_farm_id": other.id}, env.user.id, TODAY, confirm=False)
    assert "GTA" in prev["warnings"][0]
    herd.movement(env.db, farm, {"kind": "transferencia", "animal_ids": [a.id], "to_farm_id": other.id, "gta_number": "MG 1"}, env.user.id, TODAY, confirm=True)
    env.db.commit()
    assert env.db.get(LivestockAnimal, a.id).farm_id == other.id
    assert env.db.query(LivestockMovement).filter_by(farm_id=other.id, kind="entrada").count() == 1


def test_import_reads_flags_and_confirms(env, farm):
    pz = _pasture(env, farm, "Retiro")
    _animal(env, farm, tag="0911", sex="M", birth_date="2023-01-01")
    csv_text = "Brinco;Sexo;Nascimento;Categoria;Raça;Lote;Pasto;Mãe\n" \
               "1260;M;03/2024;;Nelore;Engorda 2;Retiro;\n" \
               "0911;M;2023;;Nelore;Engorda 2;Retiro;\n" \
               "1301;;2024;;Nelore;Engorda 2;Retiro;\n" \
               "1315;M;2024;;Nelore;Engorda 2;Retirinho;\n" \
               ";F;;vaca;Nelore;Engorda 2;Retiro;\n"
    data = livestock_import.read(env.db, farm, "rebanho.csv", csv_text.encode("utf-8"), TODAY)
    by_tag = {r["tag"]: r for r in data["rows"]}
    assert data["total"] == 5 and data["new_lots"] == ["Engorda 2"]
    assert by_tag["0911"]["skip"] and by_tag["0911"]["issues"][0]["code"] == "tag_exists"
    assert [i["code"] for i in by_tag["1301"]["issues"]] == ["sex"]
    assert by_tag["1315"]["pasture_suggestion"] == pz.id
    assert by_tag["1260"]["birth"] == "2024-03-15" and by_tag["1260"]["approx"]
    rows = data["rows"]
    with pytest.raises(HerdError, match="sexo"):
        livestock_import.confirm(env.db, farm, {"rows": rows}, env.user.id, TODAY, apply=False)
    by_tag["1301"]["sex"] = "M"
    by_tag["1315"]["pasture_id"] = pz.id
    prev = livestock_import.confirm(env.db, farm, {"rows": rows}, env.user.id, TODAY, apply=False)
    assert prev["count"] == 4 and prev["skipped"] == 1
    assert any(l["label"] == "Lotes novos" for l in prev["lines"])
    assert env.db.query(LivestockAnimal).count() == 1
    done = livestock_import.confirm(env.db, farm, {"rows": rows, "filename": "rebanho.csv"}, env.user.id, TODAY, apply=True)
    env.db.commit()
    assert done["count"] == 4
    lot = env.db.query(LivestockLot).filter_by(name="Engorda 2").one()
    assert lot.pasture_id == pz.id
    cow = env.db.query(LivestockAnimal).filter(LivestockAnimal.tag.is_(None)).one()
    assert herd.category(cow, TODAY) == "vaca"
    assert env.db.query(LivestockMovement).filter_by(kind="entrada").order_by(LivestockMovement.id.desc()).first().head_count == 4


def test_import_xlsx_and_template(env, farm):
    from openpyxl import Workbook
    wb = Workbook()
    ws = wb.active
    ws.append(["Brinco", "Sexo", "Nascimento"])
    ws.append([482, "F", date(2020, 9, 12)])
    buf = io.BytesIO()
    wb.save(buf)
    data = livestock_import.read(env.db, farm, "gado.xlsx", buf.getvalue(), TODAY)
    assert data["rows"][0]["tag"] == "482" and data["rows"][0]["birth"] == "2020-09-12" and not data["rows"][0]["issues"]
    assert "Brinco;Sexo" in livestock_import.template_csv()
    with pytest.raises(HerdError, match="Excel"):
        livestock_import.read(env.db, farm, "gado.pdf", b"x", TODAY)


def _json_request(env, url, payload):
    parsed = urlsplit(url)

    async def body():
        return payload
    return SimpleNamespace(url=parsed, query_params=QueryParams(parsed.query), session=env.session, headers={"X-CSRF-Token": "x"}, json=body)


def test_actions_and_pages_render(env, farm):
    pz = _pasture(env, farm)
    resp = asyncio.run(web_livestock.livestock_save_lot(_json_request(env, "/pecuaria/lotes", {"name": "Matrizes A", "pasture_id": pz.id}), db=env.db, user=env.user))
    assert json.loads(resp.body)["ok"]
    lot = env.db.query(LivestockLot).one()
    resp = asyncio.run(web_livestock.livestock_save_animal(_json_request(env, "/pecuaria/animais", {"tag": "0482", "sex": "F", "birth_date": "2020-09-12", "lot_id": lot.id, "has_calved": True}), db=env.db, user=env.user))
    body = json.loads(resp.body)
    assert body["ok"] and env.db.get(LivestockAnimal, body["id"]).pasture_id == pz.id
    bad = asyncio.run(web_livestock.livestock_movement(_json_request(env, "/pecuaria/movimentos", {"kind": "morte", "animal_ids": [body["id"]]}), db=env.db, user=env.user))
    assert bad.status_code == 400 and "causa" in json.loads(bad.body)["error"]
    prev = asyncio.run(web_livestock.livestock_movement(_json_request(env, "/pecuaria/movimentos", {"kind": "nascimento", "mother_id": body["id"], "sex": "F"}), db=env.db, user=env.user))
    assert json.loads(prev.body)["lines"] and env.db.query(LivestockAnimal).count() == 1

    for fn, url, text in (
        (web_livestock.livestock_home, "/pecuaria", "Rebanho por categoria"),
        (web_livestock.livestock_pastures, "/pecuaria/pastos", "Pastos e piquetes"),
        (web_livestock.livestock_animals, "/pecuaria/animais", "Movimentações e saldo"),
        (web_livestock.livestock_import_page, "/pecuaria/entrada", "Baixar planilha modelo"),
    ):
        page = fn(env.request(url), db=env.db, user=env.user)
        html = page.body.decode("utf-8")
        assert page.status_code == 200 and text in html, url
        assert farm.name in html
    ficha = web_livestock.livestock_animal(body["id"], env.request(f"/pecuaria/animais/{body['id']}"), db=env.db, user=env.user)
    html = ficha.body.decode("utf-8")
    assert ficha.status_code == 200 and "Brinco 0482" in html and "Registrar parto" in html and "Registrar peso" in html


def test_pages_without_livestock_farm_redirect(env, monkeypatch):
    farm = env.db.query(Farm).one()
    farm.activities = "agricultura"
    env.db.commit()
    resp = web_livestock.livestock_pastures(env.request("/pecuaria/pastos"), db=env.db, user=env.user)
    assert resp.status_code == 303 and resp.headers["location"] == "/fazendas"


def test_category_chosen_by_the_farmer_stays_fixed(env, farm):
    a = _animal(env, farm, sex="M", birth_date="2025-06-10", tag="0777", category_mode="manual", category_hint="boi")
    assert a.category_fixed and herd.category(a, TODAY) == "boi"
    with pytest.raises(HerdError, match="combinando com o sexo"):
        _animal(env, farm, sex="M", birth_date="2025-06-10", tag="0778", category_mode="manual", category_hint="vaca")
    herd.update_animal(env.db, farm, a.id, {"sex": "M", "birth_date": "2025-06-10", "tag": "0777"}, TODAY)
    assert not a.category_fixed and herd.category(a, TODAY) == "garrote"
