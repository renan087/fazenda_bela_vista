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

    # passo 2: a área diferente foi corrigida no próprio formulário e vai para o cadastro ao salvar
    dados["cadastro"] = {"area": "229,4120"}
    assert o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "dados", "valor": json.dumps(dados)}).status_code == 200
    db.expire_all()
    assert db.get(AreaProperty, prop).declared_area_ha == 229.412
    cmp = {c["key"]: c["situacao"] for c in o.app.get(f"/sisgeo/imoveis/{prop}/avaliacao/dados").json()["data"]["comparacao"]}
    assert cmp["area"] == "ok"
    dados["cadastro"] = {"area": "abc"}
    ruim = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "dados", "valor": json.dumps(dados)})
    assert ruim.status_code in (400, 422)
    db.expire_all()
    assert db.get(AreaProperty, prop).declared_area_ha == 229.412
    dados.pop("cadastro")
    o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "classes",
                                                                  "valor": json.dumps([{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])})
    o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/salvar", data={"csrf_token": o.csrf, "parte": "ideal_ha", "valor": "9500"})
    em = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Garantia de crédito rural", "anexos": "[]"}).json()
    _, text = _pdf_text(o.app.get(em["data"]["url"]).content)
    assert "Vencida, sem baixa" in text and "Banco do Nordeste" in text and "Rio Claro" in text and "Sim · AV-9" in text and "Livro 2-AB" in text
    assert "livre de ônus" not in text


# ---- roteiro pela Routes API (Google simulado; nenhuma chamada real)
import json as _json  # noqa: E402
import logging as _logging  # noqa: E402

import httpx as _httpx  # noqa: E402

_FAKE_KEY = "chave-de-teste-123"
_PRO_OU_ENTERPRISE = ("intermediates", "routeModifiers", "extraComputations", "optimizeWaypointOrder", "requestedReferenceRoutes",
                      "departureTime", "trafficModel", "transitPreferences", "vehicleInfo")


class _Cliente:
    """Google simulado (a rede real fica bloqueada nos testes): monta o pedido como o httpx e responde pelo handler."""
    def __init__(self, handler):
        self.handler = handler

    def post(self, url, json=None, headers=None, timeout=None):
        return self.handler(_httpx.Request("POST", url, json=json, headers=headers))

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _cliente(handler):
    return _Cliente(handler)


def test_rota_usa_routes_api_essentials_com_a_chave_so_no_cabecalho():
    from app.services import area_public_data as apd
    seen = {}

    def handler(req: _httpx.Request) -> _httpx.Response:
        seen["url"], seen["h"], seen["body"] = str(req.url), dict(req.headers), _json.loads(req.content)
        return _httpx.Response(200, json={"routes": [{"distanceMeters": 23400, "duration": "1680s", "legs": [{"steps": [
            {"distanceMeters": 120, "navigationInstruction": {"instructions": "Siga para o norte"}},
            {"distanceMeters": 18000, "navigationInstruction": {"instructions": "Vire à direita na BA-161"}},
            {"distanceMeters": 5200, "navigationInstruction": {"instructions": "Pegue a estrada de terra\nà esquerda"}}]}]}]})

    with _cliente(handler) as c:
        r = apd.route(_FAKE_KEY, (-43.7, -14.3), (-43.6, -14.1), "Carinhanha (BA)", client=c)
    assert seen["url"] == "https://routes.googleapis.com/directions/v2:computeRoutes" and _FAKE_KEY not in seen["url"]
    assert seen["h"]["x-goog-api-key"] == _FAKE_KEY
    assert seen["h"]["x-goog-fieldmask"] == apd.ROUTES_FIELDS and "travelAdvisory" not in apd.ROUTES_FIELDS and "polyline" not in apd.ROUTES_FIELDS
    b = seen["body"]
    assert b["travelMode"] == "DRIVE" and b["routingPreference"] == "TRAFFIC_UNAWARE" and b["computeAlternativeRoutes"] is False
    assert not any(k in b for k in _PRO_OU_ENTERPRISE)
    assert b["origin"]["location"]["latLng"] == {"latitude": -14.3, "longitude": -43.7}
    assert r == {"text": "Saindo do centro de Carinhanha (BA). 1) Siga para o norte por 0,1 km; 2) Vire à direita na BA-161 (no km 0,1 do percurso) e siga por 18,0 km; "
                         "3) Pegue a estrada de terra (à esquerda) (no km 18,1 do percurso) e siga por 5,2 km, até a porteira. Total: 23,4 km, cerca de 28 min.",
                 "km": "23,4 km", "min": 28}


def test_rota_fora_do_ar_ou_sem_cota_volta_ao_roteiro_manual_sem_vazar_a_chave(caplog):
    from app.services import area_public_data as apd
    caplog.set_level(_logging.DEBUG)
    for handler in (lambda req: _httpx.Response(429, json={"error": {"message": f"quota key={_FAKE_KEY}"}}),
                    lambda req: _httpx.Response(403, text="API key not valid"),
                    lambda req: _httpx.Response(200, json={}),
                    lambda req: (_ for _ in ()).throw(_httpx.ConnectError(f"falhou {req.headers['x-goog-api-key']}"))):
        with _cliente(handler) as c:
            assert apd.route(_FAKE_KEY, (-43.7, -14.3), (-43.6, -14.1), "X", client=c) is None
    assert "rota do Google" in caplog.text and _FAKE_KEY not in caplog.text
    assert apd.route("", (-43.7, -14.3), (-43.6, -14.1), "X", client=_cliente(lambda req: 1 / 0)) is None  # sem chave: nem chama


def test_laudo_usa_so_a_chave_da_routes_api(monkeypatch):
    from app.core import config
    from app.services import area_valuation_dados as avd

    class S:
        google_routes_api_key = " routes-key "
        google_maps_api_key = "maps-key"
    monkeypatch.setattr(config, "get_settings", lambda: S())
    got = {}

    class P:
        geometry = {"type": "Polygon", "coordinates": [[[-43.7, -14.3], [-43.69, -14.3], [-43.69, -14.29], [-43.7, -14.3]]]}
        location = "Carinhanha, BA"
        access_route = ""
    monkeypatch.setattr(avd, "_buildings", lambda *a: None)
    avd._public(None, None, P(), None, lookup=lambda *a, **k: got.update(k) or {})
    assert got["google_key"] == "routes-key" and got["has_route"] is False


def test_cache_antigo_sem_rota_busca_so_a_rota_uma_vez_por_dia(monkeypatch):
    from datetime import date as dt

    from app.core import config
    from app.services import area_public_data as apd
    from app.services import area_valuation_dados as avd
    from app.services import sisgeo_saved

    class S:
        google_routes_api_key = "k"
    monkeypatch.setattr(config, "get_settings", lambda: S())
    calls = []
    monkeypatch.setattr(apd, "route_from_city", lambda key, loc, lon, lat, client=None: calls.append(loc) or {"text": "Saindo do centro de X. 1) ...", "km": "5,0 km", "min": 8})

    class P:
        geometry = {"type": "Polygon", "coordinates": [[[-43.7, -14.3], [-43.69, -14.3], [-43.69, -14.29], [-43.7, -14.3]]]}
        location = "Fazenda Boa, zona rural, Carinhanha - BA"
        access_route = ""

    class V:
        data = {"publicos": {"key": sisgeo_saved.geometry_key(P.geometry), "dados": {"coordenada": {"lon": -43.69, "lat": -14.29}, "solo": "x"}}}

    class DB:
        def commit(self):
            pass
    v = V()
    out = avd._public(DB(), None, P(), v, lookup=lambda *a, **k: 1 / 0)  # não refaz o resto
    assert out["rota"]["text"].startswith("Saindo") and out["solo"] == "x" and len(calls) == 1
    assert v.data["publicos"]["rota_em"] == dt.today().isoformat()
    v.data["publicos"]["dados"]["rota"] = None  # Google falhou hoje: não tenta de novo no mesmo dia
    avd._public(DB(), None, P(), v, lookup=lambda *a, **k: 1 / 0)
    assert len(calls) == 1
    # rota guardada no texto antigo ("vire à esquerda"... sem km nem coordenada): é refeita uma vez, mesmo no mesmo dia
    v.data["publicos"]["dados"]["rota"] = {"text": "Saindo de X: vire à esquerda por 0,6 km, até a porteira.", "km": "5,0 km", "min": 8}
    out = avd._public(DB(), None, P(), v, lookup=lambda *a, **k: 1 / 0)
    assert len(calls) == 2 and out["rota"]["text"].startswith("Saindo do centro de")
    avd._public(DB(), None, P(), v, lookup=lambda *a, **k: 1 / 0)
    assert len(calls) == 2


def test_municipio_achado_no_meio_do_endereco():
    from app.services import area_public_data as apd
    hit = apd._city_seat("Fazenda Boa, zona rural, Carinhanha - BA")
    assert hit and hit[1] == "Carinhanha (BA)"
    assert apd._city_seat("Carinhanha, BA")[1] == "Carinhanha, BA"


def test_municipio_com_uf_escrita_de_outro_jeito_confere():
    from types import SimpleNamespace

    from app.services import area_valuation_dados as avd

    def situacao(cad: str, cert: str) -> str:
        prop = SimpleNamespace(name="Fazenda Água Limpa", location=cad, registration="4321", registry_office="", declared_area_ha=48.5, area_ha=48.5)
        rows = avd.compare(prop, {"municipio": cert, "matricula": "4.321", "area_ha": 48.5, "denominacao": "Fazenda Água Limpa"})
        return next(r["situacao"] for r in rows if r["key"] == "municipio")

    for cad in ("Piatã, BA", "Piatã - BA", "Piatã/BA", "Piatã (BA)", "Piatã"):
        assert situacao(cad, "Piatã (BA)") == "ok", cad
    assert situacao("Piatã, BA", "Piatã (MG)") == "dv"
    assert situacao("Piatã, BA", "Abaíra (BA)") == "dv"


def test_rota_diz_qual_entrada_pelo_km_e_pela_coordenada_quando_o_google_nao_sabe_o_nome():
    """"Vire à esquerda" sozinho não ajuda no campo: entra o ponto do percurso (km) e, sem nome, a coordenada da entrada."""
    from app.services import area_public_data as apd
    steps = [
        {"distanceMeters": 180, "navigationInstruction": {"instructions": "Siga para o leste na Praça da Matriz em direção à Rua Rui Barbosa", "maneuver": "DEPART"}},
        {"distanceMeters": 120, "navigationInstruction": {"instructions": "Vire à esquerda na Rua Rui Barbosa"}},
        {"distanceMeters": 11500, "navigationInstruction": {"instructions": "Vire à direita na BR-116\nPassando por Posto Serra Azul"}},
        {"distanceMeters": 5900, "navigationInstruction": {"instructions": "Vire à esquerda"}, "startLocation": {"latLng": {"latitude": -14.75, "longitude": -40.52}}},
    ]
    t = apd.route_text(steps, "Piatã (BA)", 17700, 22)
    assert t.startswith("Saindo do centro de Piatã (BA). 1) Siga para o leste na Praça da Matriz")
    assert "Pela Rua Rui Barbosa (0,1 km), vire à direita na BR-116 (passando por Posto Serra Azul) (no km 0,3 do percurso) e siga por 11,5 km" in t
    assert "3) Vire à esquerda (no km 11,8 do percurso; entrada em 14°45′00″ S · 40°31′12″ O) e siga por 5,9 km, até a porteira." in t
    assert "BR-116 (passando por Posto Serra Azul) (no km 0,3 do percurso)" in t and "entrada em" not in t.split("3)")[0]
    assert t.endswith("Total: 17,7 km, cerca de 22 min.") and len(t) <= 800


def test_leitura_com_avanco_de_verdade_pagina_por_pagina(area_app, monkeypatch):  # noqa: F811
    """Com progresso=1 a resposta vem em linhas: recebido → páginas lidas (feitas de total) → regras → fim com o resultado."""
    import io

    from test_certidao_escaneada import TEXTO, _imagem

    monkeypatch.setattr(cr, "_haiku", lambda snippet: [])
    monkeypatch.setattr(cr, "_haiku_ready", lambda: True)
    import itertools
    conta = itertools.count()
    monkeypatch.setattr(cr, "_haiku_pagina", lambda jpg: TEXTO if next(conta) == 0 else f"Folha de continuação número {next(conta)} sem atos novos.")
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"), geometry=json.dumps(SQUARE))
    img = _imagem().convert("RGB")
    buf = io.BytesIO()
    img.save(buf, "PDF", save_all=True, append_images=[img, img], resolution=200)
    res = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/dados/ler", data={"csrf_token": o.csrf, "progresso": "1"},
                     files={"certidao": ("c.pdf", buf.getvalue(), "application/pdf")})
    assert res.status_code == 200 and res.headers["content-type"].startswith("application/x-ndjson")
    evs = [json.loads(x) for x in res.text.splitlines() if x.strip()]
    fases = [e["fase"] for e in evs]
    assert fases[0] == "recebido" and fases[-1] == "fim" and "regras" in fases
    pags = [(e["feitas"], e["total"]) for e in evs if e["fase"] == "paginas"]
    assert pags[0] == (0, 3) and pags[-1] == (3, 3) and [f for f, _ in pags] == sorted(f for f, _ in pags)
    assert fases.index("regras") > fases.index("paginas")
    fim = evs[-1]
    assert fim["ok"], fim
    assert fim["ok"] and fim["data"]["leitura"]["matricula"] == "4.321" and fim["data"]["leitura"]["leitura_imagem"] == "ia"

    ruim = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/dados/ler", data={"csrf_token": o.csrf, "progresso": "1"},
                      files={"certidao": ("x.txt", b"oi", "text/plain")})
    ult = json.loads(ruim.text.strip().splitlines()[-1])
    assert ult["fase"] == "fim" and not ult["ok"] and "PDF" in ult["message"]


def test_certidao_enviada_na_leitura_vai_para_a_ficha_quando_marcada(area_app, monkeypatch):  # noqa: F811
    from test_certidao_escaneada import TEXTO, _png

    monkeypatch.setattr(cr, "_haiku", lambda snippet: [])
    o = Office(area_app)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"), geometry=json.dumps(SQUARE))
    url = f"/sisgeo/imoveis/{prop}/avaliacao/dados/ler"

    sem = o.app.post(url, data={"csrf_token": o.csrf}, files={"certidao": ("m.pdf", make_pdf(PROSA), "application/pdf")}).json()
    assert sem["ok"] and sem["data"]["certidoes"] == [] and sem["data"]["leitura"]["fonte"]["origem"] == "enviada"

    com = o.app.post(url, data={"csrf_token": o.csrf, "guardar": "1"}, files={"certidao": ("m.pdf", make_pdf(PROSA), "application/pdf")}).json()
    fonte = com["data"]["leitura"]["fonte"]
    assert fonte["guardada_agora"] and fonte["kind"] == "matricula:10001" and fonte["version"] == 1
    assert [c["kind"] for c in com["data"]["certidoes"]] == ["matricula:10001"]
    docs = o.app.get(f"/sisgeo/imoveis/{prop}/documentos").json()["data"]
    assert any(it["kind"] == "matricula:10001" and it.get("version") == 1 for it in docs["items"])

    # foto: vira PDF na ficha, e a versão anterior fica no histórico
    monkeypatch.setattr(cr, "_haiku_ready", lambda: True)
    monkeypatch.setattr(cr, "_haiku_pagina", lambda jpg: TEXTO.replace("4.321", "10.001").replace("R-1/M4.321", "R-1/M10.001"))
    foto = o.app.post(url, data={"csrf_token": o.csrf, "guardar": "1"}, files={"certidao": ("c.png", _png(), "image/png")}).json()
    assert foto["ok"], foto
    assert foto["data"]["leitura"]["fonte"]["version"] == 2
    pdf = o.app.get(f"/sisgeo/imoveis/{prop}/documentos").json()["data"]
    assert any(it["kind"] == "matricula:10001" and it.get("version") == 2 for it in pdf["items"])
