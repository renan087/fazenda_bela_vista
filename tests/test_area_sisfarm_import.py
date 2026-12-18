"""Trazer do SiSFarm: a fazenda cadastrada vira imóvel do SiSGeo e o rebanho vira grupos da relação de semoventes."""

import json
from datetime import date, timedelta

from app.models.area_livestock import AreaLivestockGroup
from app.models.area_record import AreaProperty
from app.models.farm import Farm
from app.models.livestock import LivestockAnimal
from app.models.organization import Organization
from test_area_analysis import area_app  # noqa: F401
from test_area_livestock import Sheet

SQUARE = {"type": "Polygon", "coordinates": [[[-46.99, -18.94], [-46.98, -18.94], [-46.98, -18.93], [-46.99, -18.93], [-46.99, -18.94]]]}


def _farms(db):
    db.add(Organization(id=2, name="Outra", slug="outra-org"))
    bela = Farm(organization_id=1, name="fazenda bela vista", location="Patrocínio - MG", total_area=120.5, car_registration_number="MG-3148103-8A2F",
                ccir_number="950.041.234.567-8", itr_registration_number="1.234.567-8", property_registration_number="12.345",
                registry_office="Cartório de Patrocínio", boundary_geojson=json.dumps({"type": "Feature", "geometry": SQUARE}),
                car_legal_reserve_ha=24.1, car_app_ha=3.5, activities="agricultura,pecuaria")
    sitio = Farm(organization_id=1, name="Sítio São José", location="Serra do Salitre - MG", total_area=32, activities="agricultura")
    alheia = Farm(organization_id=2, name="Fazenda de Outro", location="Coromandel - MG", total_area=10)
    db.add_all([bela, sitio, alheia])
    db.flush()
    today = date.today()
    animals = [("F", 60, True, "Nelore")] * 3 + [("F", 20, False, "nelore")] * 2 + [("F", 4, False, None), ("M", 4, False, None), ("M", 30, True, "Nelore")]
    for sex, months, flag, breed in animals:
        db.add(LivestockAnimal(organization_id=1, farm_id=bela.id, sex=sex, birth_date=today - timedelta(days=int(months * 30.5)), breed=breed,
                               has_calved=flag and sex == "F", is_breeder=flag and sex == "M"))
    db.add(LivestockAnimal(organization_id=1, farm_id=bela.id, sex="F", birth_date=today - timedelta(days=2000), has_calved=True, breed="Nelore", status="vendido"))
    db.commit()
    return bela, sitio, alheia


def test_farm_becomes_property(area_app):  # noqa: F811
    sheet = Sheet(area_app)
    db = sheet.db()
    bela, sitio, alheia = _farms(db)
    page = sheet.app.get("/sisgeo/imoveis/novo")
    assert '"sisfarm": 2' in page.text  # só as fazendas da própria empresa
    lista = sheet.app.get("/sisgeo/sisfarm/fazendas").json()["data"]
    assert [f["name"] for f in lista] == ["Fazenda Bela Vista", "Sítio São José"]
    assert lista[0]["has"] == {"car": True, "perimeter": True, "ccir": True, "registration": True} and lista[0]["property"] is None
    assert lista[1]["has"]["perimeter"] is False
    assert sheet.app.get(f"/sisgeo/sisfarm/fazendas/{alheia.id}").status_code == 422

    d = sheet.app.get(f"/sisgeo/sisfarm/fazendas/{bela.id}").json()["data"]
    assert d["name"] == "Fazenda Bela Vista" and d["ccir_number"] == "9500412345678" and d["car_number"] == "MG-3148103-8A2F"
    assert d["legal_reserve_ha"] == 24.1 and d["activities"] == "agricultura,pecuaria" and d["perimeter"]["area_ha"] > 0

    r = sheet.app.post("/sisgeo/imoveis/salvar", data={"csrf_token": sheet.csrf, "name": d["name"], "client_id": sheet.client, "location": "Patrocínio, MG",
                                                       "car_number": d["car_number"], "geometry": json.dumps(d["perimeter"]["geometry"]), "geometry_from": "sisfarm",
                                                       "sisfarm_farm_id": str(bela.id)})
    assert r.status_code == 200, r.text
    prop = db.query(AreaProperty).filter(AreaProperty.name == "Fazenda Bela Vista").one()
    assert prop.sisfarm_farm_id == bela.id and prop.geometry_source == "Do SiSFarm"
    lista = sheet.app.get("/sisgeo/sisfarm/fazendas").json()["data"]
    assert lista[0]["property"]["id"] == prop.id  # já virou imóvel: aparece com "Abrir"
    # fazenda de outra empresa não pode ser ligada
    r = sheet.app.post("/sisgeo/imoveis/salvar", data={"csrf_token": sheet.csrf, "name": "Teste", "location": "Patrocínio, MG", "sisfarm_farm_id": str(alheia.id)})
    assert r.status_code == 422


def test_herd_comes_grouped_and_is_added(area_app):  # noqa: F811
    sheet = Sheet(area_app)
    db = sheet.db()
    bela, sitio, alheia = _farms(db)
    sheet.app.post("/sisgeo/configuracoes/valor-animais/salvar", data={"csrf_token": sheet.csrf, "dados": json.dumps(
        {"Bovino": {"Matrizes": {"v": "4.200,00", "racas": [{"r": "Nelore", "v": "4.500,00"}]}, "Novilhas": {"v": "2.800,00", "racas": []}}})})
    page = sheet.app.get(sheet.url)
    opcoes = json.loads(page.text.split('id="smv-opcoes">', 1)[1].split("</script>", 1)[0])
    assert [f["name"] for f in opcoes["sisfarm"]] == ["Fazenda Bela Vista", "Sítio São José"]

    h = sheet.app.get(f"/sisgeo/sisfarm/fazendas/{bela.id}/rebanho").json()["data"]
    assert h["animals"] == 8  # o vendido não entra
    rows = {(g["category"], g["breed"]): g for g in h["groups"]}
    assert rows[("Matrizes", "Nelore")]["quantity"] == 3 and rows[("Matrizes", "Nelore")]["unit_value"] == 4500.0
    assert rows[("Matrizes", "Nelore")]["age_months"] in (59, 60)
    assert rows[("Novilhas", "Nelore")]["quantity"] == 2 and rows[("Novilhas", "Nelore")]["unit_value"] == 2800.0
    assert rows[("Bezerras", "Sem raça definida")]["unit_value"] == 0 and ("Bezerros", "Sem raça definida") in rows and ("Touros", "Nelore") in rows
    assert h["groups"][0]["category"] == "Matrizes"

    sheet.add({"place": "Fazenda Água Limpa", "species": "Bovino", "category": "Bois", "quantity": "5", "unit_value": "3.000,00"})
    grupos = [{"category": "Matrizes", "breed": "Nelore", "quantity": 3, "age_months": 60, "unit_value": "4.500,00"},
              {"category": "Novilhas", "breed": "Nelore", "quantity": 2, "age_months": 20, "unit_value": "2.800,00"}]
    sem_valor = sheet.post("/trazer", {"farm_id": bela.id, "place": "Fazenda Água Limpa", "groups": grupos + [{"category": "Bezerras", "breed": "Sem raça definida", "quantity": 1, "unit_value": ""}]})
    assert sem_valor.status_code == 422 and "Bezerras" in sem_valor.json()["message"]
    assert db.query(AreaLivestockGroup).count() == 1  # nada entrou pela metade

    r = sheet.post("/trazer", {"farm_id": bela.id, "place": "Fazenda Água Limpa", "groups": grupos})
    assert r.status_code == 200, r.text
    assert "2 grupos trazidos" in r.json()["message"]
    assert db.query(AreaLivestockGroup).count() == 3  # entrou junto com o que já estava
    r = sheet.post("/trazer", {"farm_id": bela.id, "place": "Fazenda Água Limpa", "replace": True, "groups": grupos[:1]})
    assert r.status_code == 200
    rows = db.query(AreaLivestockGroup).all()
    assert [(g.category, g.breed, g.quantity, float(g.unit_value), g.age_months) for g in rows] == [("Matrizes", "Nelore", 3, 4500.0, 60)]
    assert sheet.post("/trazer", {"farm_id": alheia.id, "place": "Fazenda Água Limpa", "groups": grupos}).status_code == 422
    assert sheet.post("/trazer", {"farm_id": bela.id, "place": "Fazenda Água Limpa", "groups": []}).status_code == 422
