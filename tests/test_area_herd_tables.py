"""Tabelas da empresa no SiSGeo: apascentamento por sistema de exploração e plantel mínimo (Configurações › Pastos e rebanho)."""

import json

import pytest

from app.services import area_herd_tables as ht
from app.services import area_production as ap
from test_area_analysis import area_app  # noqa: F401
from test_area_production import Prod, _db_scope


@pytest.fixture
def prod(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (400.0, 180.0))
    return Prod(area_app)


def save(prod, dados):
    return prod.app.post("/sisgeo/configuracoes/pastos-rebanho/salvar", data={"csrf_token": prod.csrf, "dados": json.dumps(dados)})


def test_hectares_per_head_round_up_to_five_hundredths():
    assert ht.ha_per_head(1.83, 1.5) == 1.25 and ht.ha_per_head(1.18, 1.5) == 0.8 and ht.ha_per_head(1.83, 3.0) == 0.65
    assert ht.clean_system("x", "cc") == "ext" and ht.clean_system("semi", "cc") == "semi" and ht.clean_system("ext", "conf") == "int"


def test_page_starts_with_sisgeo_values_then_saves_and_resets(prod):
    page = prod.app.get("/sisgeo/configuracoes/pastos-rebanho")
    assert page.status_code == 200 and "Pastos e rebanho" in page.text
    db, scope = _db_scope(prod)
    cc = next(f for f in ht.page_data(db, scope)["formas"] if f["k"] == "cc")
    cr = next(f for f in ht.page_data(db, scope)["formas"] if f["k"] == "cr")
    assert cr["a"]["o"] == "s" and cc["a"]["o"] == "e"  # o padrão já traz as formas da tabela da empresa e as do SiSGeo
    assert cc["a"]["ua"] == 1.83 and cc["a"]["uaha"] == {"ext": 1.5, "semi": 2.5, "int": 3.0}
    ok = save(prod, {"apasc": {"cc": {"ua": 1.9, "uaha": {"ext": 1.2, "semi": 2.5, "int": 3.0}}},
                     "plantel": {"cc": {**cc["p"]["g"], "mb": {"p": 0.35, "r": "R"}}}})
    assert ok.status_code == 200, ok.text
    cc = next(f for f in ok.json()["data"]["formas"] if f["k"] == "cc")
    assert cc["a"]["o"] == "e" and cc["a"]["ua"] == 1.9 and cc["p"]["o"] == "e" and cc["p"]["g"]["mb"] == {"p": 0.35, "r": "R"}
    cr = next(f for f in ok.json()["data"]["formas"] if f["k"] == "cr")
    assert cr["a"]["o"] == "s"  # só a forma mexida muda
    lk = ht.lookup(db, scope, "cc", "ext")
    assert lk["ua"] == 1.9 and lk["uaha"] == 1.2 and lk["ha"] == 1.6
    back = save(prod, {"padrao": {"apasc": ["cc"], "plantel": ["cc"]}})
    cc = next(f for f in back.json()["data"]["formas"] if f["k"] == "cc")
    assert cc["a"]["ua"] == 1.83 and cc["p"]["g"]["mb"] != {"p": 0.35, "r": "R"}


def test_invalid_values_are_refused(prod):
    bad = save(prod, {"apasc": {"cc": {"ua": 1.83, "uaha": {"ext": 3.0, "semi": 2.5, "int": 3.0}}}})
    assert bad.status_code == 422 and bad.json()["message"]
    assert save(prod, {"apasc": {"cc": {"ua": 9, "uaha": {"ext": 1.5, "semi": 2.5, "int": 3.0}}}}).status_code == 422


def test_minimum_herd_and_traditional_client(prod):
    db, scope = _db_scope(prod)
    rows = {r["k"]: r for r in ht.minimum(db, scope, "cc", 60, False)}
    assert rows["fa"]["pede"] == 60 and rows["fa"]["obrigatorio"]
    trad = {r["k"]: r for r in ht.minimum(db, scope, "cc", 60, True)}
    assert any(r["dispensado"] and not r["obrigatorio"] for r in trad.values()) or all(r["r"] != "T" for r in rows.values())


def test_production_with_system_uses_the_company_table_in_hectares(prod, monkeypatch):
    prod.animals()
    monkeypatch.setattr(ap, "_pasture_method", lambda db, scope, prop_id: "tab")
    base = {"ano": 2026, "forma": "cc", "quantidade": 60, "inicio": "01/01/2026", "fim": "31/12/2026"}
    ext = prod.post("/simular", {**base, "sistema": "ext"}).json()["sim"]
    semi = prod.post("/simular", {**base, "sistema": "semi"}).json()["sim"]
    assert ext["sistema"]["k"] == "ext" and ext["tabela"]["ha"] == 1.25 and ext["tabela"]["precisa_ha"] == 75.0
    assert semi["tabela"]["ha"] == 0.75 and semi["imoveis"][0]["cap"] > ext["imoveis"][0]["cap"]
    saved = prod.post("/salvar", {**base, "sistema": "semi", "tradicional": True})
    assert saved.status_code == 200, saved.text
    db, scope = _db_scope(prod)
    from app.models.area_production import AreaProduction

    p = db.get(AreaProduction, saved.json()["id"])
    assert ap.prod_system(p) == "semi" and p.model["trad"] is True


def test_cows_for_breeding_form_sells_cows():
    ev = ap.evolve("ccv", 60, ap.prod_model_default("ccv") if hasattr(ap, "prod_model_default") else None)
    sold = {s["t"] if isinstance(s, dict) else s[0] for s in ev.get("sales", ev.get("vendas", []))}
    assert any("Vacas para cria" in str(x) for x in sold) or "Vacas para cria" in json.dumps(ev, ensure_ascii=False)


def test_list_checks_table_method_pasture_in_hectares(prod, monkeypatch):
    """Imóvel pela tabela da empresa: a lista confere hectares, não UA (antes dizia 'não cabe' com o pasto sobrando)."""
    monkeypatch.setattr(ap, "_pasture_method", lambda db, scope, prop_id: "tab")
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (100.0, 60.0))
    base = {"ano": ap.today().year, "forma": "cc", "quantidade": 60, "inicio": f"01/01/{ap.today().year}", "fim": f"31/12/{ap.today().year}", "sistema": "ext"}
    saved = prod.post("/salvar", base)
    assert saved.status_code == 200, saved.text
    ov = ap.overview(*_db_scope(prod), prod.client)
    assert not ov["nao_cabe"] and not ov["items"][0].get("nao_cabe")  # 75 ha de 100: cabe, mesmo com mais UA que 60
    assert ov["resumo"]["cap_ha"] == 100.0 and 74 < ov["resumo"]["uso_ha"] <= 75.01
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (50.0, 60.0))  # pasto diminuiu para 50 ha
    ov = ap.overview(*_db_scope(prod), prod.client)
    assert ov["nao_cabe"][0]["un"] == "ha" and ov["nao_cabe"][0]["cap"] == 50.0
