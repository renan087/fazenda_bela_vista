"""Testes unitários do cruzamento geoespacial CAR/perímetro -> SIGEF/INCRA (WFS público)."""
from __future__ import annotations

from pathlib import Path

import httpx

from app.services import sigef_lookup


FARM_POLY = {
    "type": "Polygon",
    "coordinates": [[
        [-42.860, -14.260],
        [-42.850, -14.260],
        [-42.850, -14.250],
        [-42.860, -14.250],
        [-42.860, -14.260],
    ]],
}

# Vizinho que está no bbox ou encosta fora, sem sobreposição real com FARM_POLY
NEIGHBOR_POLY = {
    "type": "Polygon",
    "coordinates": [[
        [-42.849, -14.260],
        [-42.840, -14.260],
        [-42.840, -14.250],
        [-42.849, -14.250],
        [-42.849, -14.260],
    ]],
}


def test_format_incra_code_and_clean_matricula():
    assert sigef_lookup.format_incra_code("9501309168463") == "950.130.916.846-3"
    assert sigef_lookup.format_incra_code("950.130.916.846-3") == "950.130.916.846-3"
    assert sigef_lookup.format_incra_code("12345") == "12345"
    assert sigef_lookup._clean_matricula("Matricula: 2.128") == "2.128"
    assert sigef_lookup._clean_matricula("Mat. 54107") == "54107"
    assert sigef_lookup._clean_matricula("54107") == "54107"


def test_lookup_sigef_filters_neighbors_and_extracts_ccir_and_matricula():
    class FakeResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {
                            "parcela_codigo": "684cddd3-ca11-496a-bb85-18e653f24d79",
                            "codigo_imovel": "9501309168463",
                            "registro_matricula": "Matricula: 54107",
                            "registro_cns": "15.463-3",
                            "status": "REGISTRADA",
                            "natureza": "Particular",
                            "nome_area": "FAZENDA TAMBORIL - Gleba 01",
                            "data_aprovacao": "2024-06-03T11:35:13.038Z",
                            "data_registro": "2024-08-28Z",
                            "area_hectares": 119.5,
                        },
                        "geometry": FARM_POLY,
                    },
                    {
                        "type": "Feature",
                        "properties": {
                            "parcela_codigo": "00000000-0000-0000-0000-000000000000",
                            "codigo_imovel": "9999999999999",
                            "registro_matricula": "99999",
                            "status": "REGISTRADA",
                            "area_hectares": 100.0,
                        },
                        "geometry": NEIGHBOR_POLY,
                    },
                ],
            }

    class FakeClient:
        def get(self, url, params=None):
            assert url == sigef_lookup.SIGEF_WFS_URL
            assert params["typeNames"] == sigef_lookup.SIGEF_LAYER
            return FakeResp()

    res = sigef_lookup.lookup_sigef(FARM_POLY, client=FakeClient())
    assert res["available"] is True
    assert res["status"] == "encontrado"
    assert len(res["parcelas"]) == 1  # vizinho fora do perímetro foi descartado
    p = res["parcelas"][0]
    assert p["codigo_imovel"] == "9501309168463"
    assert p["codigo_imovel_formatado"] == "950.130.916.846-3"
    assert p["registro_matricula"] == "54107"
    assert p["registro_cns"] == "15.463-3"
    assert p["data_aprovacao"] == "2024-06-03"
    assert p["data_registro"] == "2024-08-28"
    assert p["sobreposicao_pct"] >= 95.0
    assert p["relacao"] == "correspondente"
    assert p["sigef_url"].endswith("684cddd3-ca11-496a-bb85-18e653f24d79/")
    assert res["ccir_codigos"] == ["950.130.916.846-3"]
    assert res["matriculas"] == ["54107"]


def test_lookup_sigef_returns_nao_certificado_when_empty():
    class EmptyResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"type": "FeatureCollection", "features": []}

    class FakeClient:
        def get(self, _url, params=None):
            return EmptyResp()

    res = sigef_lookup.lookup_sigef(FARM_POLY, client=FakeClient())
    assert res["available"] is True
    assert res["status"] == "nao_certificado"
    assert res["parcelas"] == []
    assert res["ccir_codigos"] == []


def test_lookup_sigef_degrades_gracefully_on_network_error():
    class DownClient:
        def get(self, _url, params=None):
            raise httpx.ConnectTimeout("timeout")

    res = sigef_lookup.lookup_sigef(FARM_POLY, client=DownClient())
    assert res["available"] is False
    assert res["status"] == "indisponivel"
    assert res["parcelas"] == []


def _lookup_with(payload):
    class Client:
        params = None

        def get(self, _url, params=None):
            Client.params = params
            return type("R", (), {"raise_for_status": lambda self: None, "json": lambda self: payload})()

    return sigef_lookup.lookup_sigef(FARM_POLY, client=Client()), Client.params


def test_lookup_sigef_asks_for_every_parcel_and_tells_when_the_list_is_cut():
    """Com o limite antigo (50), uma área de 1.180 ha em SP vinha com 48 das 81 parcelas, sem aviso."""
    parcel = {"type": "Feature", "properties": {"codigo_imovel": "9501309168463", "area_hectares": 119.5}, "geometry": FARM_POLY}
    whole, params = _lookup_with({"features": [parcel], "numberMatched": 1})
    assert int(params["count"]) >= 1000
    assert whole["incompleto"] is False
    assert _lookup_with({"features": [parcel], "numberMatched": 9000})[0]["incompleto"] is True
    assert _lookup_with({"features": [parcel], "numberMatched": "unknown"})[0]["incompleto"] is False


def test_restrictions_tab_loads_the_incra_registry_module():
    root = Path(__file__).resolve().parents[1] / "app"
    page = (root / "templates/area_analysis.html").read_text(encoding="utf-8")
    tab = (root / "static/js/area_analysis.js").read_text(encoding="utf-8")
    module = (root / "static/js/sisgeo_sigef.js").read_text(encoding="utf-8")
    assert "css/sisgeo_sigef.css" in page
    assert page.index("/static/js/sisgeo_sigef.js") < page.index("/static/js/area_analysis.js")
    assert "sigef.mostra(" in tab
    # A consulta é própria: a tela sempre manda a lista de bases, e aí /sisgeo/restricoes não traz o SIGEF.
    assert "post('/sisgeo/sigef'" in module and "Isto não é uma restrição" in module


def _parcel(name, code, ha, pct, cert, **extra):
    return {"nome_area": name, "codigo_imovel": code, "codigo_imovel_formatado": code, "parcela_codigo": f"p-{name}", "registro_matricula": "2614",
            "registro_cns": "01.142-9;01.142-9", "status": "REGISTRADA", "sobreposicao_ha": ha, "sobreposicao_pct": pct, "area_certificada_ha": cert, **extra}


def test_parcels_become_properties_and_border_neighbours_stay_apart():
    groups = sigef_lookup.group_parcels([
        _parcel("FAZENDA ÓRION - GLEBA-B", "1", 5.03, 99.8, 5.04), _parcel("FAZENDA ÓRION - GLEBA A", "1", 0.15, 2.9, 45.1, status="CERTIFICADA"),
        _parcel("Fazenda Taquaral - Parte 4", "2", 0.15, 3.0, 50.5)])
    assert groups["nome"] == groups["dono"]["nome"] == "Fazenda Órion"
    assert [p["parte"] for p in groups["dono"]["parcelas"]] == ["Gleba B", "Gleba A"]
    assert groups["dono"]["cns"] == ["01.142-9"] and groups["dono"]["pct"] == 100.0
    assert groups["dono"]["situacao"] == "Certificada e registrada em parte"
    assert groups["imoveis"] == [] and [g["nome"] for g in groups["divisa"]] == ["Fazenda Taquaral"]


def test_name_is_only_suggested_when_one_property_covers_the_area():
    many = [_parcel("Sítio Real", "1", 40, 40, 40), _parcel("Sítio Sol", "2", 30, 30, 30)]
    assert sigef_lookup.group_parcels(many)["nome"] == ""
    assert sigef_lookup.group_parcels([_parcel("Gleba 01", "1", 90, 90, 90)])["nome"] == ""  # parte, não nome de fazenda
    assert sigef_lookup.group_parcels([_parcel("", "1", 90, 90, 90)])["nome"] == ""
    assert sigef_lookup.group_parcels([])["dono"] is None


def test_registry_fields_leave_out_the_parcel_that_only_touches_the_border():
    """Caso real (Fazenda Órion, Gleba B): a Gleba A tem o mesmo código do INCRA, mas só encosta na área analisada."""
    groups = sigef_lookup.group_parcels([
        _parcel("FAZENDA ÓRION - GLEBA B", "950.289.162.787-2", 5.03, 99.8, 5.04, registro_matricula="2750", registro_cns="00.745-0", cobertura_parcela_pct=99.8),
        _parcel("FAZENDA ÓRION - GLEBA A", "950.289.162.787-2", 0.15, 2.9, 45.13, registro_matricula="2749", registro_cns="00.745-0", cobertura_parcela_pct=0.3)])
    assert groups["cadastro"]["ccir"] == "950.289.162.787-2"
    assert groups["cadastro"]["matricula"] == "2750"
    assert "Planalto" in groups["cadastro"]["cartorio"]
    assert "CNS 00.745-0" in groups["cadastro"]["cartorio"]
    # gleba pequena, mas toda dentro da área: a matrícula dela é do imóvel
    both = sigef_lookup.group_parcels([_parcel("A", "1", 98, 98, 98, registro_matricula="10"), _parcel("B", "1", 2, 2, 2, registro_matricula="11", cobertura_parcela_pct=100)])
    assert both["cadastro"]["matricula"] == "10, 11"
    many = [_parcel("Sítio Real", "1", 40, 40, 40), _parcel("Sítio Sol", "2", 30, 30, 30)]
    assert set(sigef_lookup.group_parcels(many)["cadastro"].values()) == {""}


def test_registrations_that_do_not_fit_are_counted_and_never_cut():
    codes = [str(10000 + n) for n in range(40)]
    text = sigef_lookup._fits(codes, 120)
    shown, rest = text.split(" e mais ")
    assert len(text) <= 120 and shown.split(", ") == codes[:len(codes) - int(rest)]
    assert sigef_lookup._fits(["2614"], 120) == "2614" and sigef_lookup._fits([], 120) == ""
