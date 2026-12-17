"""Produção agropecuária do SiSGeo (pecuária): evolução do rebanho, receita pelas planilhas, produções que dividem animais e pastos no mesmo ano."""

import copy
import json

import pytest

from app.services import area_production as ap
from test_area_analysis import ADMIN, area_app  # noqa: F401

MATRIZES = {"place": "Fazenda Água Limpa", "species": "Bovino", "category": "Matrizes", "quantity": "100", "breed": "nelore", "age_months": "48",
            "unit_value": "4.500,00", "all_mine": True, "pledgeable": True, "lien": "nao"}


class Prod:
    def __init__(self, app):
        self.app = app
        self.csrf = app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
        self.client = app.post("/sisgeo/clientes/salvar", data={"csrf_token": self.csrf, "name": "João da Silva", "document": "123.456.789-09"}).json()["id"]
        app.post("/sisgeo/imoveis/salvar", data={"csrf_token": self.csrf, "dados": "{}", "name": "Fazenda Água Limpa", "client_id": self.client, "location": "Piatã, BA"})
        self.url = f"/sisgeo/clientes/{self.client}/producao"

    def post(self, path, dados=None, **extra):
        data = {"csrf_token": self.csrf, **extra}
        if dados is not None:
            data["dados"] = json.dumps(dados)
        return self.app.post(self.url + path, data=data)

    def animals(self, **group):
        reply = self.app.post(f"/sisgeo/clientes/{self.client}/semoventes/salvar", data={"csrf_token": self.csrf, "dados": json.dumps({**MATRIZES, **group})})
        assert reply.status_code == 200, reply.text


@pytest.fixture
def prod(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (400.0, 180.0))  # 400 ha de pasto que sustentam 180 UA
    return Prod(area_app)


def test_herd_evolution_and_revenue_match_the_sheet():
    ev = ap.evolve("cc", 90)
    assert (round(ev["ua"], 1), round(ev["heads"]), ev["groups"]) == (171.0, 257, {"fa": 90, "fb": 44, "ma": 37, "mb": 53})
    calc = ap.calculate("cc", 90, ap.DEFAULT_SHEET, 2026, ev)
    assert (round(calc["gross"]), round(calc["cost"]), round(calc["net"])) == (316043, 121495, 194548)
    assert ap.ua(500) == 1.11  # UA trunca em 2 casas
    leite = ap.per_unit("leite", ap.DEFAULT_SHEET, 2026)
    assert (round(leite["gross"]), round(leite["cost"]), round(leite["net"])) == (11391, 4585, 6806)


def test_levels_and_labour_change_the_sheet():
    sheet = ap.DEFAULT_SHEET
    net = {lv: ap.per_unit("leite", sheet, 2026, ap.model_for(sheet, "leite", lv))["net"] for lv in ap.LEVELS}
    assert net["b"] < net["m"] < net["a"]  # 9 a 11 kg x 25 a 30 kg de leite por vaca/dia
    low = ap.evolve("leite", 100, ap.model_for(sheet, "leite", "b"))
    high = ap.evolve("leite", 100, ap.model_for(sheet, "leite", "a"))
    milk = lambda ev: next(s["q"] for s in ev["sales"] if s["t"].startswith("Leite"))
    assert milk(high) > 3 * milk(low)
    m = ap.model_for(sheet, "cc", "m")
    fam = ap.calculate("cc", 37, sheet, 2026, None, m, "fam")
    con = ap.calculate("cc", 37, sheet, 2026, None, m, "con")
    assert fam["gross"] == con["gross"] and round(con["cost"] - fam["cost"]) == round(fam["mob"]) > 0
    assert any(g["t"] == "Mão de obra contratada" for g in con["costs"]) and not any(g["t"] == "Mão de obra contratada" for g in fam["costs"])
    # textos certos para cada forma
    assert "bezerro" in ap.model_for(sheet, "cria", "a")["l"] and "kg de leite" in ap.model_for(sheet, "leite", "a")["l"]


def test_herd_group_maps_category_and_age():
    assert ap.herd_group("Matrizes", 48) == "fa"
    assert ap.herd_group("Garrotes", None) in ("ma", "mb")


def test_wizard_suggests_property_and_flags_missing_cows(prod):
    prod.animals()
    sim = prod.post("/simular", {"ano": 2026, "forma": "cc", "quantidade": 110, "inicio": "01/01/2026", "fim": "31/12/2026"}).json()["sim"]
    assert sim["cadastro_unidade"]["livres"] == 100 and sim["falta_unidade"] == 10
    im = sim["imoveis"][0]
    assert im["on"] and im["sugerido"] and round(im["cap"]) == 180
    assert sim["receita"]["bruta"] > 0 and sim["imoveis_resumo"]["n"] == 1
    # área mínima: UA da produção ÷ lotação média (180 UA em 400 ha = 0,45 UA/ha); passando do pasto, diz quanto falta
    r = sim["imoveis_resumo"]
    assert round(r["uaha"], 2) == 0.45 and round(r["precisa_ha"], 1) == round(sim["rebanho"]["ua"] / 0.45, 1)
    big = prod.post("/simular", {"ano": 2026, "forma": "cc", "quantidade": 300, "inicio": "01/01/2026", "fim": "31/12/2026"}).json()["sim"]
    rb = big["imoveis_resumo"]
    assert rb["falta_ua"] > 0 and round(rb["falta_ha"], 1) == round(rb["falta_ua"] / 0.45, 1) and big["imoveis"][0]["cheio"]
    assert rb["max_n"] == int(300 * rb["livre_ua"] / big["rebanho"]["ua"])


def test_productions_of_the_same_year_share_cows_and_pasture(prod):
    prod.animals()
    first = prod.post("/salvar", {"ano": 2026, "forma": "cc", "quantidade": 60, "inicio": "01/01/2026", "fim": "31/12/2026"})
    assert first.status_code == 200, first.text
    page = prod.app.get(first.json()["url"])
    assert page.status_code == 200 and "sisgeo_producao.js" in page.text
    sim = prod.post("/simular", {"ano": 2026, "forma": "cria", "quantidade": 50, "inicio": "01/01/2026", "fim": "31/12/2026"}).json()["sim"]
    assert sim["cadastro_unidade"] == {"total": 100, "livres": 40, "usadas": 60}
    assert sim["falta_unidade"] == 10 and len(sim["outras"]) == 1
    assert sim["imoveis"][0]["outras_ua"] > 0 and sim["imoveis"][0]["livre_ua"] < 180
    # outro ano não divide nada
    other = prod.post("/simular", {"ano": 2025, "forma": "cria", "quantidade": 50, "inicio": "01/01/2025", "fim": "31/12/2025"}).json()["sim"]
    assert other["cadastro_unidade"]["livres"] == 100 and other["outras"] == []


def test_save_needs_a_phase_and_a_property_then_lists_and_deletes(prod):
    bad = prod.post("/salvar", {"ano": 2026, "forma": "", "quantidade": 60})
    assert bad.status_code == 422 and "fase" in bad.json()["message"]
    none = prod.post("/salvar", {"ano": 2026, "forma": "cc", "quantidade": 60, "inicio": "01/01/2026", "fim": "31/12/2026", "imoveis": []})
    assert none.status_code == 422
    saved = prod.post("/salvar", {"ano": 2026, "forma": "cria", "quantidade": 40, "inicio": "01/01/2026", "fim": "31/12/2026"}).json()
    lista = prod.app.get(prod.url)
    assert lista.status_code == 200 and "Cria" in lista.text and "Produção" in lista.text
    out = prod.post(f"/{saved['id']}/excluir")
    assert out.status_code == 200 and out.json()["url"].endswith("/producao")
    assert prod.app.get(f"{prod.url}/{saved['id']}").status_code in (303, 404)


def test_client_menu_shows_production_group(prod):
    html = prod.app.get(f"/sisgeo/clientes/{prod.client}/semoventes?de=cliente").text
    assert f"/sisgeo/clientes/{prod.client}/producao" in html and "Agricultura" in html


def test_sheet_prices_are_saved_and_recalculate(prod):
    page = prod.app.get("/sisgeo/configuracoes/planilhas?ano=2026")
    assert page.status_code == 200 and "Planilhas" in page.text
    before = ap.per_unit("cria", ap.DEFAULT_SHEET, 2026)["gross"]
    reply = prod.app.post("/sisgeo/configuracoes/planilhas/salvar", data={"csrf_token": prod.csrf, "dados": json.dumps({"ano": "2026", "precos": {"bez": 5000}, "ref": "dez/2026"})})
    assert reply.status_code == 200, reply.text
    cria = next(f for f in reply.json()["data"]["forms"] if f["key"] == "cria")
    assert cria["modelos"][1]["receita"] > before and reply.json()["data"]["ref"] == "dez/2026"
    cria = next(f for f in reply.json()["data"]["forms"] if f["key"] == "cria")
    assert [m["k"] for m in cria["modelos"]] == ["b", "m", "a"] and all(m["liquida_con"] < m["liquida"] for m in cria["modelos"])
    nova = prod.app.post("/sisgeo/configuracoes/planilhas/ano", data={"csrf_token": prod.csrf, "ano": "2027"})
    assert nova.status_code == 200 and "2027" in nova.json()["data"]["anos"]


def test_production_keeps_a_copy_of_the_model(prod):
    prod.animals()
    body = {"ano": 2026, "forma": "cc", "quantidade": 60, "inicio": "01/01/2026", "fim": "31/12/2026", "nivel": "a", "mao_obra": "con"}
    sim = prod.post("/simular", body).json()["sim"]
    md = sim["modelo"]
    assert md["nivel"] == "a" and md["curto"] == "Alta · contratada" and [v["k"] for v in md["niveis"]] == ["b", "m", "a"] and md["salario"] > 0
    saved = prod.post("/salvar", body).json()
    first = prod.app.get(f"{prod.url}/{saved['id']}")
    assert first.status_code == 200 and "Alta tecnologia" in first.text
    # a empresa muda o modelo: a produção gravada segue com a cópia; uma nova usa o modelo novo
    campos = {"nat": 90, "mD": 4, "boi": 21, "vaca": 14, "nov": 12, "ext": 220, "iatf": 120, "adm": 3, "sal": 32666, "cpv": 250}
    r = prod.app.post("/sisgeo/configuracoes/planilhas/modelo", data={"csrf_token": prod.csrf, "dados": json.dumps(
        {"ano": "2026", "forma": "cc", "nivel": "a", "t": "Alta com IATF", "l": "Natalidade de 90%", "s": "IATF", "campos": campos})})
    assert r.status_code == 200, r.text
    cc = next(f for f in r.json()["data"]["forms"] if f["key"] == "cc")
    assert cc["modelos"][2]["t"] == "Alta com IATF" and cc["modelos"][2]["editado"]
    again = prod.post("/simular", {**body, "ano": 2027}).json()["sim"]
    assert again["modelo"]["t"] == "Alta com IATF"
    page = prod.app.get(f"{prod.url}/{saved['id']}")
    assert "Alta tecnologia" in page.text and "Alta com IATF" not in page.text
    bad = prod.app.post("/sisgeo/configuracoes/planilhas/modelo", data={"csrf_token": prod.csrf, "dados": json.dumps(
        {"ano": "2026", "forma": "cc", "nivel": "a", "t": "X", "campos": {**campos, "nat": 150}})})
    assert bad.status_code == 422 and "natalidade" in bad.json()["message"]
    back = prod.app.post("/sisgeo/configuracoes/planilhas/modelo", data={"csrf_token": prod.csrf, "dados": json.dumps({"ano": "2026", "forma": "cc", "nivel": "a", "padrao": True})})
    assert next(f for f in back.json()["data"]["forms"] if f["key"] == "cc")["modelos"][2]["t"] == "Alta tecnologia"


def test_one_cow_still_has_revenue():
    """Com 1 vaca a venda do ano é fração de animal; a receita não pode sumir."""
    sheet = copy.deepcopy(ap.DEFAULT_SHEET)
    for key in ("cria", "cr", "cc", "repr"):
        one = ap.calculate(key, 1, sheet, 2026)
        ten = ap.calculate(key, 10, sheet, 2026)
        assert one["gross"] > 0
        assert round(one["gross"] * 10) == round(ten["gross"])


def test_pasture_that_shrank_flags_productions_and_high_level_warns(prod, monkeypatch):
    saved = prod.post("/salvar", {"ano": 2026, "forma": "cc", "quantidade": 60, "inicio": "01/01/2026", "fim": "31/12/2026"})
    assert saved.status_code == 200, saved.text
    assert not ap.overview(*_db_scope(prod), prod.client)["nao_cabe"]
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (400.0, 40.0))  # o pasto piorou: agora sustenta 40 UA
    ov = ap.overview(*_db_scope(prod), prod.client)
    assert ov["nao_cabe"][0]["cap"] == 40.0 and ov["items"][0]["nao_cabe"] and ov["resumo"]["avisos"] >= 1
    monkeypatch.setattr(ap, "_pasture_extensive", lambda db, scope, prop_id: True)
    alta = prod.post("/simular", {"ano": 2026, "forma": "cria", "quantidade": 10, "nivel": "a"}).json()["sim"]
    media = prod.post("/simular", {"ano": 2026, "forma": "cria", "quantidade": 10, "nivel": "m"}).json()["sim"]
    assert alta["nivel_pasto"] == ["Fazenda Água Limpa"] and media["nivel_pasto"] == []


def _db_scope(prod):
    from app.db.session import get_db

    return next(prod.app.app.dependency_overrides[get_db]()), 1
