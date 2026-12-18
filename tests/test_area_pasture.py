"""Capacidade de apascentamento do SiSGeo: método da Embrapa, capim sugerido, teto da região, rebanho em UA e laudo de 3 páginas."""

import json

import pypdfium2
import pytest

from app.services import area_pasture as ap
from app.services import area_production
from test_area_analysis import ADMIN, area_app  # noqa: F401

CLIMA = {"tem": True, "chuva": 780.0, "meses_secos": 7, "seca_dias": 215, "aguas_dias": 150, "seca_rotulo": "abril a outubro", "periodo": "1991 a 2020"}
AREAS = [{"key": "pastagem", "ha": 248.6, "padrao": "Pastagem"}, {"key": "campo_nativo", "ha": 164.0, "padrao": "Campo nativo"}]


def test_embrapa_method_matches_the_approved_example():
    ctx = ap.context({}, {"tetos": ap.DEFAULT_CEILING}, CLIMA)
    rows = [("bri", "bom", 128.4), ("buf", "medio", 96.0), ("buf", "bom", 24.2), ("nat", "bom", 164.0)]
    total = sum(ap.calc({"cap": c, "est": e, "ad": "nao", "ha": ha}, ctx)["ua"] for c, e, ha in rows)
    assert round(total) == 180
    sede = ap.calc({"cap": "bri", "est": "bom", "ad": "nao", "ha": 128.4}, ctx)
    assert round(sede["ano"], 2) == 0.95 and round(sede["fc"], 3) == 0.975  # Marandu pede 800 mm e chove 780
    assert ap.ua_of(195) == 0.43 and ap.ua_of(750) == 1.66


def test_catalog_and_ceiling():
    ctx = ap.context({}, {"tetos": ap.DEFAULT_CEILING}, CLIMA)
    cat = ap.catalog({"cap": "bri", "est": "bom", "ad": "ano", "ha": 10}, ctx)
    assert cat[0]["k"] == "mom" and cat[0]["melhor"] and cat[0]["ua"] == 1.5  # passa do teto do extensivo e fica em 1,5
    sem_adubo = ap.catalog({"cap": "bri", "est": "bom", "ad": "nao", "ha": 10}, ctx)
    assert next(c for c in sem_adubo if c["k"] == "mom")["aviso"] == "Sem adubo não se mantém"
    semi = ap.context({"sis": "semi"}, {"tetos": ap.DEFAULT_CEILING}, CLIMA)
    assert semi["c_ag"] < ctx["c_ag"] and semi["teto"] == 2.0  # com suplemento o gado come menos capim
    tec = ap.calc({"cap": "bri", "est": "bom", "ad": "nao", "ha": 10, "tec": True, "tv": 1.2}, ctx)
    assert tec["ano"] == 1.2 and round(tec["ua"]) == 12


class Cap:
    def __init__(self, app):
        self.app = app
        self.csrf = app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
        self.client = app.post("/sisgeo/clientes/salvar", data={"csrf_token": self.csrf, "name": "João da Silva", "document": "123.456.789-09"}).json()["id"]
        app.post("/sisgeo/imoveis/salvar", data={"csrf_token": self.csrf, "dados": "{}", "name": "Fazenda Água Limpa", "client_id": self.client, "location": "Guanambi, BA"})
        self.url = f"/sisgeo/clientes/{self.client}/capacidade"

    def post(self, path, **data):
        return self.app.post(f"{self.url}/1/{path}", data={"csrf_token": self.csrf, **{k: json.dumps(v) if isinstance(v, dict) else v for k, v in data.items()}})


@pytest.fixture
def cap(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(ap, "_pastures", lambda db, scope, prop: ([dict(a) for a in AREAS], {"tem": True, "data": "12/12/2026"}))
    monkeypatch.setattr(ap, "_climate", lambda db, scope, prop: dict(CLIMA))
    return Cap(area_app)


def test_page_suggests_grass_and_counts_declared_herd(cap):
    reply = cap.app.post(f"/sisgeo/clientes/{cap.client}/semoventes/salvar", data={"csrf_token": cap.csrf, "dados": json.dumps({
        "place": "Fazenda Água Limpa", "species": "Bovino", "category": "Matrizes", "quantity": "80", "breed": "nelore", "age_months": "48",
        "unit_value": "4.500,00", "all_mine": True, "pledgeable": True, "lien": "nao"})})
    assert reply.status_code == 200, reply.text
    page = cap.app.get(cap.url)
    assert page.status_code == 200 and "sisgeo_capacidade.js" in page.text
    data = ap.page_data(next(cap.app.app.dependency_overrides[__import__("app.db.session", fromlist=["get_db"]).get_db]()), 1, cap.client)
    c = data["cap"]
    pasto = c["pastos"][0]
    assert pasto["sug"] and pasto["cap"] == "bri" and c["pastos"][1]["cap"] == "nat"
    assert c["rebanho"]["ua"] == round(80 * 0.73, 2) and c["rebanho"]["cabecas"] == 80
    assert c["total"]["ano"] > c["rebanho"]["ua"] and c["cabe"][0]["ano"] > 0


def test_edit_confirm_settings_and_ceiling(cap):
    saved = cap.post("pasto", dados={"key": "pastagem", "nome": "Pasto da sede", "cap": "buf", "est": "medio", "ad": "nao", "tec": False})
    assert saved.status_code == 200, saved.text
    p = saved.json()["data"]["cap"]["pastos"][0]
    assert (p["nome"], p["cap"], p["sug"]) == ("Pasto da sede", "buf", False)
    bad = cap.post("pasto", dados={"key": "pastagem", "cap": "buf", "est": "bom", "ad": "nao", "tec": True, "tv": "0"})
    assert bad.status_code == 422
    conf = cap.post("confirmar", pasto="campo_nativo")
    assert conf.status_code == 200 and not conf.json()["data"]["cap"]["pastos"][1]["sug"]
    calc = cap.post("calculo", dados={"cen": "tot", "sis": "semi"})
    assert calc.json()["data"]["cap"]["ctx"]["cen"] == "tot"
    wrong = cap.post("tetos", dados={"ext": "3", "semi": "2", "int": "4"})
    assert wrong.status_code == 422
    ok = cap.post("tetos", dados={"ext": "1,2", "semi": "2", "int": "3", "regiao": "Guanambi e microrregião"})
    assert ok.status_code == 200 and ok.json()["data"]["cap"]["tetos"]["tetos"]["ext"] == 1.2


def test_report_has_three_pages_without_bank_terms(cap):
    reply = cap.app.get(f"{cap.url}/1/laudo.pdf")
    assert reply.status_code == 200 and reply.headers["content-type"] == "application/pdf"
    pdf = pypdfium2.PdfDocument(reply.content)
    text = "\n".join(page.get_textpage().get_text_range() for page in pdf).lower()
    assert len(pdf) == 3 and "capacidade para" in text
    assert "laudo nº la-" in text  # número da aba Laudos das Configurações
    assert "banco" not in text and "agente financeiro" not in text and "simulador" not in text


def test_production_uses_pasture_capacity(cap):
    db = next(cap.app.app.dependency_overrides[__import__("app.db.session", fromlist=["get_db"]).get_db]())
    ha, ua = area_production._pasture(db, 1, 1)
    assert ha == round(sum(a["ha"] for a in AREAS), 1) and 240 < ua < 255  # Marandu sugerido no pasto bom + pasto nativo


def test_productions_of_the_year_occupy_the_pasture(cap):
    from app.db.session import get_db

    url = f"/sisgeo/clientes/{cap.client}/producao/salvar"
    saved = cap.app.post(url, data={"csrf_token": cap.csrf, "dados": json.dumps({"ano": 2026, "forma": "cria", "quantidade": 30, "inicio": "01/01/2026", "fim": "31/12/2026"})})
    assert saved.status_code == 200, saved.text
    db = next(cap.app.app.dependency_overrides[get_db]())
    c = ap.page_data(db, 1, cap.client, None, 2026)["cap"]
    p = c["producoes"]
    assert c["ocupa"] == "producoes" and len(p["linhas"]) == 1 and p["linhas"][0]["t"] == "Cria"
    assert round(c["ocupado"], 1) == round(p["ua"], 1) > 0 and round(c["folga"], 1) == round(c["total"]["ano"] - p["ua"], 1)
    assert all(g["forma"] in area_production.FORM_BY_KEY for g in c["cabe"])
    cria = next(g for g in c["cabe"] if g["forma"] == "cria")
    assert round(cria["ua"], 2) == round(area_production.evolve("cria", 100)["ua"] / 100, 2)  # mesma régua da Produção
    vazio = ap.page_data(db, 1, cap.client, None, 2025)
    assert vazio["ano"] == 2026 and 2026 in vazio["anos"]  # ano sem produção cai no atual
    page = cap.app.get(cap.url + "?ano=2026")
    assert page.status_code == 200


def test_report_includes_productions_only_when_asked(cap):
    url = f"/sisgeo/clientes/{cap.client}/producao/salvar"
    saved = cap.app.post(url, data={"csrf_token": cap.csrf, "dados": json.dumps({"ano": 2026, "forma": "cria", "quantidade": 30, "inicio": "01/01/2026", "fim": "31/12/2026"})})
    assert saved.status_code == 200, saved.text

    def text(query):
        reply = cap.app.get(f"{cap.url}/1/laudo.pdf{query}")
        assert reply.status_code == 200
        pdf = pypdfium2.PdfDocument(reply.content)
        return "\n".join(page.get_textpage().get_text_range() for page in pdf)

    sem = text("?ano=2026")
    com = text("?ano=2026&producoes=1")
    assert "PRODUÇÕES DE 2026 NESTE IMÓVEL" not in sem
    assert "PRODUÇÕES DE 2026 NESTE IMÓVEL" in com and "Cria" in com and "Média · familiar" in com
    assert "banco" not in com.lower() and "simulador" not in com.lower()


def test_report_by_stocking_method_is_in_hectares(cap):
    saved = cap.app.post(f"/sisgeo/clientes/{cap.client}/producao/salvar", data={"csrf_token": cap.csrf, "dados": json.dumps(
        {"ano": 2026, "forma": "cria", "quantidade": 30, "inicio": "01/01/2026", "fim": "31/12/2026", "sistema": "ext"})})
    assert saved.status_code == 200, saved.text
    met = cap.post("calculo", dados={"cen": "emb", "sis": "ext", "met": "tab"})
    assert met.status_code == 200 and met.json()["data"]["cap"]["metodo"] == "tab"
    reply = cap.app.get(f"{cap.url}/1/laudo.pdf?ano=2026")
    pdf = pypdfium2.PdfDocument(reply.content)
    text = "\n".join(page.get_textpage().get_text_range() for page in pdf)
    assert len(pdf) == 3 and "QUADRO EM HECTARES" in text and "Lotação por sistema de exploração" in text
    assert "ocupam 24,0 ha" in text  # 30 vacas × 0,80 ha por vaca no extensivo
    low = text.lower()
    assert "tabela" not in low and "natureza do resultado" not in low and "banco" not in low


def av_ua(c):
    return sum(p["r_ua"] for p in c["pastos"] if p.get("av"))


def test_crop_from_the_valuation_feeds_the_herd_in_the_dry_season(cap):
    from test_area_valuation import _save

    _save(cap, 1, "classes", [{"key": "lavoura", "name": "Lavoura de cana", "area": 2, "classe": "II", "acesso": "Ótima"},
                              {"key": "manual1", "name": "Capineira", "area": 0.8, "classe": "III", "acesso": "Ótima"},
                              {"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"},
                              {"key": "reserva", "name": "Reserva legal e mata", "area": 30, "classe": "VIII", "acesso": "Ótima"}])
    before = cap.post("calculo", dados={"cen": "emb", "sis": "ext"}).json()["data"]["cap"]
    usos = {u["key"]: u for u in before["usos"]}
    assert usos["lavoura"]["pode"] and not usos["pastagem"]["pode"] and not usos["reserva"]["pode"]
    bad = cap.post("alimento", dados=json.dumps([{"key": "reserva", "modo": "apoio", "forr": "cana", "ha": "30"}]))
    assert bad.status_code == 422
    big = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "cana", "ha": "3"}]))
    assert big.status_code == 422
    ok = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "cana", "ha": "2,0000"},
                                               {"key": "manual1", "modo": "pasto", "ha": "0,8"}]))
    assert ok.status_code == 200, ok.text
    c = ok.json()["data"]["cap"]
    cana = c["apoio"][0]
    assert round(cana["ua_se"], 1) == round(2 * 25000 * 0.8 / (11.25 * 215), 1)  # 16,5 UA na seca
    assert c["total"]["apoio_se"] == cana["ua_se"] and c["total"]["se"] > before["total"]["se"] + cana["ua_se"]
    # só na seca (padrão): reforça a seca e não soma na capacidade do ano
    assert cana["seca"] and cana["ua"] == 0 and c["total"]["apoio"] == 0
    assert round(c["total"]["ano"], 4) == round(before["total"]["ano"] + av_ua(c), 4)
    av = [p for p in c["pastos"] if p["key"] == "av_manual1"][0]
    assert av["ha"] == 0.8 and av["av"]
    from test_area_livestock import _pdf_text

    pdf = cap.app.get(f"{cap.url}/1/laudo.pdf")
    assert pdf.status_code == 200 and "capacidade_apascentamento_" in pdf.headers.get("content-disposition", "")
    _, text = _pdf_text(pdf.content)
    assert "Forragem de apoio" in text and "Cana-de-açúcar" in text and "Capacidade de apascentamento" in text and "só na seca" in text
    # o ano todo: a mesma comida dividida pelos 365 dias, com o mesmo número no ano e na seca
    ctx = c["ctx"]
    den_ano, den_se = ctx["c_ag"] * ctx["aguas"] + ctx["c_se"] * ctx["seca"], ctx["c_se"] * ctx["seca"]
    ano = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "cana", "ha": "2,0000", "seca": False},
                                                {"key": "manual1", "modo": "pasto", "ha": "0,8"}]))
    assert ano.status_code == 200, ano.text
    ca = ano.json()["data"]["cap"]
    a = ca["apoio"][0]
    assert not a["seca"] and round(a["ua"], 4) == round(a["ua_se"], 4) == round(2 * 25000 * 0.8 / den_ano, 4)
    assert round(ca["total"]["ano"], 4) == round(c["total"]["ano"] + a["ua"], 4)
    _, text = _pdf_text(cap.app.get(f"{cap.url}/1/laudo.pdf").content)
    assert "complemento o ano todo" in text
    # número do técnico na lavoura: vale na unidade da chave (só na seca: UA por ha na seca)
    tec = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "milheto", "ha": "2,0000", "tec": True, "tv": "4,00"}]))
    assert tec.status_code == 200, tec.text
    a = tec.json()["data"]["cap"]["apoio"][0]
    assert a["tec"] and a["forr_nome"] == "Milheto" and round(a["ua_se"], 2) == 8.0 and a["ua"] == 0
    assert round(a["uaha_calc"], 4) == round(8000 * 0.8 / den_se, 4)
    tec = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "milheto", "ha": "2,0000", "tec": True, "tv": "4,00", "seca": False}]))
    a = tec.json()["data"]["cap"]["apoio"][0]
    assert round(a["ua"], 2) == round(a["ua_se"], 2) == 8.0 and round(a["uaha_calc"], 4) == round(8000 * 0.8 / den_ano, 4)
    sem = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "outra", "ha": "2", "tv": ""}]))
    assert sem.status_code == 422 and "técnico" in sem.text
    outra = cap.post("alimento", dados=json.dumps([{"key": "lavoura", "modo": "apoio", "forr": "outra", "ha": "1", "tv": "2,50"},
                                                  {"key": "manual1", "modo": "pasto", "ha": "0,8"}]))
    assert outra.status_code == 200, outra.text
    a = outra.json()["data"]["cap"]["apoio"][0]
    assert a["tec"] and a["forr_nome"] == "Outra forragem" and round(a["ua_se"], 2) == 2.5
    pdf = cap.app.get(f"{cap.url}/1/laudo.pdf")
    _, text = _pdf_text(pdf.content)
    assert "Outra forragem" in text and "técnico" in text
    edit = cap.post("pasto", dados={"key": "av_manual1", "nome": "Capineira", "cap": "mom", "est": "bom", "ad": "ano", "tec": False})
    assert edit.status_code == 200, edit.text
    out = cap.post("alimento", dados="[]").json()["data"]["cap"]
    assert not out["apoio"] and all(not p["key"].startswith("av_") for p in out["pastos"])
