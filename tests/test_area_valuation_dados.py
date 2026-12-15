"""Dados do laudo: cadastro × certidão, leitura da certidão da ficha, dados públicos e o laudo com os ônus. Dados fictícios."""

import json

from app.services import area_public_data as apd
from app.services import area_valuation as av
from app.services import certidao_reader as cr
from test_area_analysis import area_app  # noqa: F401
from test_area_cessions import Office
from test_area_livestock import _pdf_text
from test_certidao_reader import PROSA
from test_document_reader import make_pdf

SQUARE = {"type": "Polygon", "coordinates": [[[-43.71, -14.09], [-43.69, -14.09], [-43.69, -14.07], [-43.71, -14.07], [-43.71, -14.09]]]}


def _bld(lon, lat, m2):
    d = 0.0001
    return {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[lon, lat], [lon + d, lat], [lon + d, lat + d], [lon, lat + d], [lon, lat]]]},
            "properties": {"m2": m2}}


def test_coordinate_goes_to_the_biggest_group_of_buildings():
    blds = {"buildings": [_bld(-43.705, -14.085, 300), _bld(-43.7052, -14.0851, 200), _bld(-43.692, -14.072, 80), _bld(-43.60, -14.0, 999)]}
    lon, lat = apd.building_center(blds, SQUARE)
    assert -43.7056 < lon < -43.704 and -14.0856 < lat < -14.0845  # a sede; a de fora do perímetro não conta
    c = apd.coordinate(None, SQUARE, blds)
    assert c["fonte"] == "sede" and c["label"].endswith("O") and " S · " in c["label"]


def test_without_buildings_the_point_is_the_road_entrance_30_m_inside(monkeypatch):
    road = {"geometry": {"type": "LineString", "coordinates": [[-43.72, -14.09], [-43.72, -14.07]]}, "properties": {"revestimento": "Leito natural"}}
    monkeypatch.setattr(apd, "_wfs", lambda *a, **k: [road])
    c = apd.coordinate(object(), SQUARE, None)
    assert c["fonte"] == "entrada" and apd.inside(c["lon"], c["lat"], SQUARE)
    assert apd.edge_dist((c["lon"], c["lat"]), SQUARE) >= 30 and apd.dist_m((c["lon"], c["lat"]), (-43.71, c["lat"])) < 60


def test_reserve_access_and_soil_text():
    assert apd.legal_reserve(False, "Caatinga")[0] == "20% · fora da Amazônia Legal"
    assert apd.legal_reserve(True, "Amazônia")[0].startswith("80%") and apd.legal_reserve(True, "Cerrado")[0].startswith("35%")
    assert apd.access_class(6100) == "Muito boa" and apd.access_class(800) == "Ótima" and apd.access_class(60000) == "Má"
    assert apd.dms(-43.7014, -14.0878) == "14°05′16″ S · 43°42′05″ O"


def test_clean_dados_keeps_onus_and_drops_old_currency_values():
    d = av._clean_dados({"onus": [{"ref": "R-3", "tipo": "Hipoteca", "valor": "Cz$ 9.960,00", "valor_num": 9960, "situacao": "x"}, {"ref": "R-9"}],
                         "rl_averbada": True, "coordenada": "14°05′16″ S"})
    assert d["onus"] == [{**d["onus"][0]}] and len(d["onus"]) == 1
    assert d["onus"][0]["valor_num"] == 0 and d["onus"][0]["situacao"] == "vigor" and d["rl_averbada"] is True


def test_reads_the_certidao_of_the_file_compares_with_the_cadastro_and_goes_to_the_report(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(cr, "_haiku", lambda snippet: [])
    monkeypatch.setattr(apd, "lookup", lambda *a, **k: {"coordenada": {"label": "14°05′16″ S · 43°42′05″ O", "fonte": "sede", "tip": "x"}, "bacia": "Rio Claro · São Francisco",
                                                         "solo": "Latossolo", "bioma": "Caatinga", "acesso": "Muito boa · asfalto a 6,1 km", "reserva": "20%"})
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"), geometry=json.dumps(SQUARE))
    o.app.post(f"/sisgeo/imoveis/{prop}/documentos/guardar", data={"csrf_token": o.csrf, "tipo": "matricula:10001", "campos": "{}"},
               files={"arquivo": ("m.pdf", make_pdf(PROSA), "application/pdf")})
    pre = o.app.get(f"/sisgeo/imoveis/{prop}/avaliacao/dados").json()["data"]
    assert pre["certidoes"][0]["kind"] == "matricula:10001" and pre["leitura"] is None
    assert pre["proprietarios"][0]["name"] == "Paulo Exemplo"

    bad = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/dados/ler", data={"csrf_token": o.csrf}, files={"certidao": ("x.txt", b"oi", "text/plain")})
    assert bad.status_code == 422 and "PDF" in bad.json()["message"]
    out = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/dados/ler", data={"csrf_token": o.csrf, "tipo": "matricula:10001"}).json()
    assert out["ok"], out
    cmp = {c["key"]: c["situacao"] for c in out["data"]["comparacao"]}
    assert cmp["nome"] == "ok" and cmp["matricula"] == "ok" and cmp["area"] == "dv"  # cadastro 229,39 × certidão 229,4120
    onus = out["data"]["leitura"]["onus"]
    assert {x["ref"]: x["situacao"] for x in onus}["R-24"] == "vencida"
    again = o.app.get(f"/sisgeo/imoveis/{prop}/avaliacao/dados").json()["data"]
    assert again["leitura"]["matricula"] == "10.001" and again["publicos"]["bacia"].startswith("Rio Claro")

    dados = {"roteiro": "Saindo da cidade pela BA-161 por 23 km.", "salvar_roteiro": True, "coordenada": "14°05′16″ S · 43°42′05″ O", "bacia": "Rio Claro · São Francisco",
             "rl_averbada": True, "rl_ref": "AV-9", "geo_averbado": False, "livro_folha": "Livro 2-AB · fl. 114", "onus": onus, "certidao": "Inteiro teor · versão 1",
             "dominio": "Pleno, com ônus"}
    r = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "dados", "valor": json.dumps(dados)})
    assert r.status_code == 200 and r.json()["data"]["valuation"]["dados"]["onus"]
    db = next(o.app.app.dependency_overrides[__import__("app.db.session", fromlist=["get_db"]).get_db]())
    from app.models.area_record import AreaProperty

    assert db.get(AreaProperty, prop).access_route == "Saindo da cidade pela BA-161 por 23 km."
    o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "classes",
                                                                  "valor": json.dumps([{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])})
    o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "ideal_ha", "valor": "9500"})
    em = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Garantia de crédito rural", "anexos": "[]"}).json()
    _, text = _pdf_text(o.app.get(em["data"]["url"]).content)
    assert "Vencida, sem baixa" in text and "Banco do Nordeste" in text and "Rio Claro" in text and "Sim · AV-9" in text and "Livro 2-AB" in text
    assert "livre de ônus" not in text
