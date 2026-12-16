"""Motor padrão do SiSGeo pela variável SISGEO_DEFAULT_ENGINE e reservas automáticas de cada motor."""

import json

import pytest

from app.core.config import get_settings
from app.services import area_analysis, area_check
from tests.test_area_analysis import ADMIN, SQUARE, area_app  # noqa: F401  (fixture da página)


@pytest.mark.parametrize("value,expected", [("1", 1), ("2", 2), ("3", 3), (" 4 ", 4), ("5", 5), ("6", 6), ("7", 7), ("", 5), ("9", 5), ("motor 4", 5)])
def test_default_engine_from_settings(monkeypatch, value, expected):
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", value)
    assert area_check.default_engine() == expected


def test_route_uses_default_engine_and_url_still_wins(area_app, monkeypatch):  # noqa: F811
    seen = []
    monkeypatch.setattr(area_check, "check_land_use", lambda g, version=1, *a: seen.append(version) or {"ok": 1})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    form = {"csrf_token": csrf, "geometry": json.dumps(SQUARE)}
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "4")
    assert area_app.post("/sisgeo/conferir", data=form).status_code == 200
    assert area_app.post("/sisgeo/conferir", data={**form, "motor": "5"}).status_code == 200
    assert seen == [4, 5]


def test_engine_5_by_url_is_admin_only(area_app, monkeypatch):  # noqa: F811
    """O motor 5 pode esgotar a memória do servidor Web: quem não é super admin fica com o motor padrão."""
    seen = []
    monkeypatch.setattr(area_check, "check_land_use", lambda g, version=1, *a: seen.append(version) or {"engine": {}})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    made = area_app.post("/sisgeo/acessos/criar",
                         data={"csrf_token": csrf, "name": "Convidado", "email": "convidado_motor@exemplo.com"}).json()
    csrf = area_app.post("/test-session", params={"email": made["login"]}).json()["csrf_token"]
    form = {"csrf_token": csrf, "geometry": json.dumps(SQUARE)}
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "4")
    for motor in ("5", "3"):
        assert area_app.post("/sisgeo/conferir", data={**form, "motor": motor}).status_code == 200
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "6")  # o 6 nunca roda no Web para quem não é super admin
    assert area_app.post("/sisgeo/conferir", data=form).status_code == 200
    assert seen == [4, 3, 4]


@pytest.mark.parametrize("version,broken,chain", [
    (7, {7}, [7, 6]), (7, {7, 6}, [7, 6, 5]), (7, {7, 6, 5, 4}, [7, 6, 5, 4, 1]),
    (6, {6}, [6, 5]), (6, {6, 5, 4}, [6, 5, 4, 1]), (5, {5}, [5, 4]), (5, {5, 4}, [5, 4, 1]), (4, {4}, [4, 1]), (3, {3}, [3, 1]), (2, {2}, [2, 1]),
])
def test_every_engine_has_a_fallback(monkeypatch, version, broken, chain):
    tried = []

    def fake(geometry, v, *args):
        tried.append(v)
        if v in broken:
            raise RuntimeError("Earth Engine fora do ar")
        return {"engine": {}, "engine_version": v}

    monkeypatch.setattr(area_check, "_check_land_use", fake)
    monkeypatch.setattr(area_analysis, "_ee_credentials", lambda: {"client_email": "conta@x"})
    out = area_check.check_land_use(SQUARE, version=version)
    assert tried == chain and out["engine_version"] == chain[-1]
    assert out["engine"] == {"reserva": True, "reserva_de": version}


def test_invalid_perimeter_does_not_trigger_fallback(monkeypatch):
    tried = []

    def fake(geometry, v, *args):
        tried.append(v)
        raise area_analysis.AreaAnalysisError("Perímetro inválido.")

    monkeypatch.setattr(area_check, "_check_land_use", fake)
    with pytest.raises(area_analysis.AreaAnalysisError):
        area_check.check_land_use(SQUARE, version=3)
    assert tried == [3]
