"""Análise de área (em teste): perímetro, uso do solo por satélite e KML."""

import base64
import io
import json
import math
import os
import struct
import time
import zipfile
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware
from starlette.staticfiles import StaticFiles

from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, User
import app.models.area_record  # noqa: F401  (tabelas de imóveis, clientes e laudos salvos)
import app.models.area_report  # noqa: F401
from app.services import area_analysis as aa
from app.web import routes

# Quadrado de ~1 km x 1 km perto de Malhada/BA.

@pytest.fixture(autouse=True)
def _no_mapbiomas_account(monkeypatch):
    """O .env local pode ter a conta do MapBiomas: os testes nunca consultam a API de verdade."""
    monkeypatch.setattr(get_settings(), "mapbiomas_alerta_email", None)
    monkeypatch.setattr(get_settings(), "mapbiomas_alerta_password", None)


@pytest.fixture(autouse=True)
def _fresh_read_cache():
    aa._READ_CACHE.clear()
    yield
    aa._READ_CACHE.clear()

SQUARE = {"type": "Polygon", "coordinates": [[[-43.46, -13.95], [-43.4508, -13.95], [-43.4508, -13.9409], [-43.46, -13.9409], [-43.46, -13.95]]]}


def test_area_uses_ellipsoid_and_subtracts_holes():
    shape = aa.normalize_geometry(SQUARE)
    assert 99.0 < aa.geometry_area_ha(shape) < 101.5
    hole = [[-43.458, -13.948], [-43.456, -13.948], [-43.456, -13.946], [-43.458, -13.946], [-43.458, -13.948]]
    with_hole = aa.normalize_geometry({"type": "Polygon", "coordinates": [SQUARE["coordinates"][0], hole]})
    assert aa.geometry_area_ha(with_hole) < aa.geometry_area_ha(shape) - 4


def test_rejects_projected_coordinates_lines_and_huge_areas():
    with pytest.raises(aa.AreaAnalysisError, match="latitude e longitude"):
        aa.normalize_geometry({"type": "Polygon", "coordinates": [[[650000, 8450000], [651000, 8450000], [651000, 8451000]]]})
    with pytest.raises(aa.AreaAnalysisError, match="nenhum polígono"):
        aa.normalize_geometry({"type": "LineString", "coordinates": [[-43, -13], [-42, -13]]})
    big = {"type": "Polygon", "coordinates": [[[-44, -14], [-43, -14], [-43, -13], [-44, -13], [-44, -14]]]}
    with pytest.raises(aa.AreaAnalysisError, match="limite"):
        aa.describe_perimeter(big, source="x")


def _kml(coords: str) -> bytes:
    return f'<?xml version="1.0"?><kml xmlns="http://www.opengis.net/kml/2.2"><Placemark><Polygon><outerBoundaryIs><LinearRing><coordinates>{coords}</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark></kml>'.encode()


def test_reads_kml_kmz_geojson_and_zipped_shapefile():
    coords = " ".join(f"{x},{y},0" for x, y in SQUARE["coordinates"][0])
    from_kml = aa.describe_perimeter(aa.parse_upload("area.kml", _kml(coords)), source="arquivo")
    assert 99 < from_kml["area_ha"] < 101.5

    kmz = io.BytesIO()
    with zipfile.ZipFile(kmz, "w") as z:
        z.writestr("doc.kml", _kml(coords))
    assert aa.describe_perimeter(aa.parse_upload("area.kmz", kmz.getvalue()), source="x")["area_ha"] == from_kml["area_ha"]

    geo = json.dumps({"type": "FeatureCollection", "features": [{"type": "Feature", "geometry": SQUARE, "properties": {}}]}).encode()
    assert aa.describe_perimeter(aa.parse_upload("area.geojson", geo), source="x")["area_ha"] == from_kml["area_ha"]

    ring = list(reversed(SQUARE["coordinates"][0]))  # shapefile: anel externo em sentido horário
    content = struct.pack("<i", 5) + struct.pack("<4d", -43.46, -13.95, -43.4508, -13.9409) + struct.pack("<ii", 1, len(ring)) + struct.pack("<i", 0)
    content += b"".join(struct.pack("<dd", x, y) for x, y in ring)
    record = struct.pack(">ii", 1, len(content) // 2) + content
    header = struct.pack(">i", 9994) + b"\0" * 20 + struct.pack(">i", (100 + len(record)) // 2) + struct.pack("<ii", 1000, 5) + b"\0" * 64
    shp = io.BytesIO()
    with zipfile.ZipFile(shp, "w") as z:
        z.writestr("fazenda/area.shp", header + record)
    assert aa.describe_perimeter(aa.parse_upload("area.zip", shp.getvalue()), source="x")["area_ha"] == from_kml["area_ha"]

    with pytest.raises(aa.AreaAnalysisError, match="Formato não aceito"):
        aa.parse_upload("area.pdf", b"%PDF")
    with pytest.raises(aa.AreaAnalysisError, match="compactado em .zip"):
        aa.parse_upload("area.shp", b"x" * 200)


def test_land_use_splits_hectares_by_class_inside_the_perimeter(monkeypatch):
    step = 1.0 / 12000.0

    def fake_window(west, south, east, north):
        import math
        col0, row0 = math.floor(west / step), math.floor(-north / step)
        width, height = math.ceil(east / step) - col0, math.ceil(-south / step) - row0
        grid = bytearray(width * height)
        for y in range(height):
            for x in range(width):
                # metade esquerda capim (30), quarto de mata (10), quarto de lavoura (40)
                grid[y * width + x] = 30 if x < width / 2 else (10 if y < height / 2 else 40)
        return grid, width, height, col0 * step, -row0 * step, step

    monkeypatch.setattr(aa, "_read_window", fake_window)
    result = aa.analyze_land_use(SQUARE)
    by_key = {c["key"]: c for c in result["classes"]}
    assert list(by_key)[0] == "pastagem" and set(by_key) == {"pastagem", "vegetacao", "lavoura"}
    assert 47 < by_key["pastagem"]["share"] < 53
    assert 22 < by_key["vegetacao"]["share"] < 28
    assert abs(sum(c["hectares"] for c in result["classes"]) - result["area_ha"]) < 0.05
    assert all(o["image"].startswith("data:image/png;base64,") for o in result["overlays"])
    assert "ESA WorldCover" in result["source"]


def test_land_use_reports_download_failure_in_plain_language(monkeypatch):
    def broken(*args):
        raise httpx.ConnectError("sem rede")

    monkeypatch.setattr(aa, "_read_window", broken)
    with pytest.raises(aa.AreaAnalysisError, match="Tente de novo"):
        aa.analyze_land_use(SQUARE)


def _fake_npy(values: bytes) -> bytes:
    header = "{'descr': [('classification_2023', '|u1')], 'fortran_order': False, 'shape': (%d,), }" % len(values)
    header = header + " " * (63 - (10 + len(header)) % 64) + "\n"
    return b"\x93NUMPY\x01\x00" + struct.pack("<H", len(header)) + header.encode() + values


def test_mapbiomas_is_used_when_earth_engine_is_configured(monkeypatch):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})
    monkeypatch.setattr(aa, "_mapbiomas_band", lambda asset, email: ("projects/x/img2024", "classification", 2024, "10"))

    def pixels(asset, band, width, height, left, top, step):
        assert asset == "projects/x/img2024" and band == "classification" and step == aa.MAPBIOMAS_STEP
        # metade esquerda pastagem (15), direita soja (39)
        return _fake_npy(bytes(15 if x < width / 2 else 39 for _ in range(height) for x in range(width)))

    monkeypatch.setattr(aa, "_ee_get_pixels", pixels)
    monkeypatch.setattr(aa, "_read_window", lambda *a: pytest.fail("não deveria usar a ESA"))
    result = aa.analyze_land_use(SQUARE)
    by_key = {c["key"]: c for c in result["classes"]}
    assert set(by_key) == {"pastagem", "lavoura"}
    assert by_key["pastagem"]["name"] == "Pastagem" and 44 < by_key["pastagem"]["share"] < 56
    assert result["source_key"] == "mapbiomas" and result["image_year"] == 2024
    assert "MapBiomas Coleção 10 (2024)" in result["source"]


def test_picks_newest_collection_and_year_from_the_official_image_collection(monkeypatch):
    aa._mapbiomas_band.cache_clear()
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})
    monkeypatch.setattr(aa, "_ee_headers", lambda creds: {})
    images = [
        {"name": "c9-2023", "properties": {"collection_id": 9.0, "year": 2023, "version": "v1"}},
        {"name": "c10-2024", "properties": {"collection_id": 10.0, "year": 2024, "version": "v1"}},
        {"name": "c10-2020", "properties": {"collection_id": 10.0, "year": 2020, "version": "v1"}},
    ]

    def fake_get(url, headers=None, params=None, timeout=None):
        body = {"type": "IMAGE_COLLECTION"} if not url.endswith(":listAssets") else {"assets": images}
        return httpx.Response(200, json=body, request=httpx.Request("GET", url))

    monkeypatch.setattr(aa.httpx, "get", fake_get)
    assert aa._mapbiomas_band("projects/m/lulc/v1", "sa@x.iam") == ("c10-2024", "classification", 2024, "10")
    aa._mapbiomas_band.cache_clear()


def test_falls_back_to_worldcover_when_earth_engine_fails(monkeypatch):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})

    def down(*args):
        raise httpx.HTTPStatusError("403", request=httpx.Request("GET", "https://x"), response=httpx.Response(403))

    monkeypatch.setattr(aa, "_mapbiomas_band", down)
    monkeypatch.setattr(aa, "_read_window", lambda west, south, east, north: (bytearray([30] * 4), 2, 2, west, north, max(east - west, north - south) / 2 + 1e-6))
    result = aa.analyze_land_use(SQUARE)
    assert result["source_key"] == "worldcover" and result["classes"][0]["name"] == "Pastagem ou campo"
    assert "confundir" in result["note"]


def test_npy_reader_handles_wider_pixel_types():
    header = "{'descr': '<u2', 'fortran_order': False, 'shape': (3,), }"
    header = header + " " * (63 - (10 + len(header)) % 64) + "\n"
    data = b"\x93NUMPY\x01\x00" + struct.pack("<H", len(header)) + header.encode() + struct.pack("<3H", 15, 300, 3)
    assert aa._parse_npy(data, 3, 1) == bytearray([15, 0, 3])


def test_kml_export_carries_perimeter_and_summary():
    kml = aa.analysis_to_kml("Fazenda <Teste>", SQUARE, [{"name": "Pastagem ou campo", "hectares": 60.5, "share": 60.4}]).decode()
    assert "Fazenda &lt;Teste&gt;" in kml and "<Polygon>" in kml
    assert "Pastagem ou campo: 60,50 ha (60,4%)" in kml


# --------------------------------------------------------------------------- rotas

ADMIN = "dono@analise.example.test"
OTHER = "equipe@analise.example.test"


class LocalTestClient(TestClient):
    send = httpx.Client.send


@pytest.fixture
def area_app(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    monkeypatch.setattr(get_settings(), "super_admin_email", ADMIN)
    with sessions() as db:
        db.add(Organization(id=1, name="Org", slug="org-analise"))
        db.add(User(id=1, organization_id=1, email=ADMIN, name="Dono", hashed_password="x", is_admin=True))
        db.add(User(id=2, organization_id=1, email=OTHER, name="Equipe", hashed_password="x"))
        db.commit()

    def db_dependency():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-analise")
    app.dependency_overrides[get_db] = db_dependency
    app.include_router(routes.router)
    app.mount("/static", StaticFiles(directory="app/static"), name="static")

    @app.post("/test-session")
    def set_test_session(request: Request, email: str):
        from app.services.sisgeo_access import password_created

        with sessions() as db:  # quem entra nestes testes já criou a própria senha (o primeiro acesso está em test_sisgeo_login.py)
            user = db.query(User).filter(User.email == email).first()
            if user:
                password_created(user)
                db.commit()
        request.session.clear()
        request.session["user_email"] = email
        return {"csrf_token": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        client.sessions = sessions
        yield client
    engine.dispose()


def _inline_runner(source, target, stage, timeout):
    """Monta o laudo neste processo (os testes trocam o satélite por um falso, o que não passaria para outro processo)."""
    from sisgeo_worker import laudo

    try:
        return laudo.main([str(source), str(target), str(stage)])
    except Exception:
        return 1


def _laudo(client, **kwargs):
    """Pede o laudo como a tela: entra na fila, a fila monta e a tela baixa o PDF. Pedido recusado volta como veio."""
    from app.services import area_report_jobs

    res = client.post("/sisgeo/laudo", **kwargs)
    if res.status_code != 202:
        return res
    area_report_jobs.tick(client.sessions, runner=_inline_runner)
    job = res.json()["pedido"]["id"]
    done = client.get(f"/sisgeo/laudo/pedido/{job}/pdf")
    return done if done.status_code == 200 else client.get(f"/sisgeo/laudo/pedido/{job}")


def test_page_and_api_are_only_for_the_super_admin_while_in_test(area_app):
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.get("/sisgeo").status_code in (302, 303)
    denied = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "desenho", "geometry": json.dumps(SQUARE)})
    assert denied.status_code == 403

    area_app.post("/test-session", params={"email": ADMIN})
    page = area_app.get("/sisgeo?mapa=1")
    assert page.status_code == 200
    assert "De onde vem o perímetro?" in page.text and "Em breve" in page.text
    # ao entrar, só o mapa; a janela de nova análise abre pelo menu (?nova=1) ou com um imóvel escolhido
    assert 'data-aa-geo ' in page.text and page.text.count('data-aa-coord-opt=') == 4  # coordenada do ponteiro: 3 formatos e desligar
    assert 'class="aa is-idle"' in page.text and 'aria-labelledby="aa-entry-title" hidden>' in page.text
    for query in ("?nova=1", "?imovel=1", "?laudo=1"):
        opened = area_app.get(f"/sisgeo{query}").text
        assert 'class="aa is-idle"' not in opened and 'aa-glass is-arriving is-load"' in opened and 'aria-labelledby="aa-entry-title">' in opened


def test_drawn_perimeter_analysis_and_kml_download(area_app, monkeypatch):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    perimeter = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "desenho", "geometry": json.dumps(SQUARE)})
    assert perimeter.status_code == 200
    data = perimeter.json()["data"]
    assert data["geometry"]["type"] == "MultiPolygon" and 99 < data["area_ha"] < 101.5

    bad = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "arquivo"}, files={"arquivo": ("area.pdf", b"%PDF", "application/pdf")})
    assert bad.status_code == 422 and "Formato não aceito" in bad.json()["message"]

    monkeypatch.setattr(aa, "analyze_land_use", lambda geometry, corrections=None: {"area_ha": 100.0, "classes": []})
    run = area_app.post("/sisgeo/analisar", data={"csrf_token": csrf, "geometry": json.dumps(data["geometry"])})
    assert run.status_code == 200 and run.json()["data"]["area_ha"] == 100.0

    kml = area_app.post("/sisgeo/kml", data={"csrf_token": csrf, "geometry": json.dumps(data["geometry"]), "label": "Área de teste", "classes": "[]"})
    assert kml.status_code == 200
    assert 'filename="analise-area-de-teste.kml"' in kml.headers["content-disposition"]
    assert "<Polygon>" in kml.text


# --------------------------------------------------------------------------- mapa de fundo (Google Map Tiles)

def test_map_tiles_budget_counts_per_day_and_falls_back(area_app, monkeypatch):
    from app.services import map_tiles

    settings = get_settings()
    monkeypatch.setattr(settings, "google_map_tiles_api_key", "chave-tiles")
    monkeypatch.setattr(settings, "google_map_tiles_daily_limit", 100)
    monkeypatch.setattr(settings, "google_map_tiles_monthly_limit", 1000)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]

    page = area_app.get("/sisgeo?mapa=1")
    assert "chave-tiles" in page.text and "Google Satélite" in page.text and "Cores" in page.text

    first = area_app.post("/sisgeo/mapa-uso", data={"csrf_token": csrf, "tiles": "60"}).json()["data"]
    assert first["enabled"] and first["used_today"] == 60 and "key" not in first
    over = area_app.post("/sisgeo/mapa-uso", data={"csrf_token": csrf, "tiles": "999999"}).json()["data"]
    assert over["used_today"] == 60 + map_tiles.MAX_REPORT and not over["enabled"] and over["reason"] == "limite_dia"
    assert "chave-tiles" not in area_app.get("/sisgeo?mapa=1").text  # sem chave na página quando o limite estourou

    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/mapa-uso", data={"csrf_token": csrf, "tiles": "5"}).status_code == 403


def test_map_tiles_blocked_by_google_and_missing_key(area_app, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "google_map_tiles_api_key", None)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert area_app.post("/sisgeo/mapa-uso", data={"csrf_token": csrf, "tiles": "0"}).json()["data"]["reason"] == "sem_chave"

    monkeypatch.setattr(settings, "google_map_tiles_api_key", "chave-tiles")
    data = area_app.post("/sisgeo/mapa-uso", data={"csrf_token": csrf, "tiles": "3", "blocked": "1"}).json()["data"]
    assert data["reason"] == "cota_google" and not data["enabled"]


# --------------------------------------------------------------------------- relevo

def _npy_int16(values: list[int]) -> bytes:
    header = "{'descr': [('elevation', '<i2')], 'fortran_order': False, 'shape': (%d,), }" % len(values)
    header = header + " " * (63 - (10 + len(header)) % 64) + "\n"
    return b"\x93NUMPY\x01\x00" + struct.pack("<H", len(header)) + header.encode() + struct.pack("<%dh" % len(values), *values)


def test_relief_classifies_slope_by_embrapa_ranges_and_aptitude(monkeypatch):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})

    def dem(asset, band, width, height, left, top, step):
        assert band == "elevation" and "NASADEM" in asset
        # sobe 3 m a cada pixel (~30 m) para leste: ~10% de declividade (relevo ondulado)
        return _npy_int16([500 + 3 * x for _ in range(height) for x in range(width)])

    monkeypatch.setattr(aa, "_ee_get_pixels", dem)
    result = aa.analyze_relief(SQUARE)
    assert [c["key"] for c in result["classes"]] == ["ondulado"]
    assert 9 < result["summary"]["mean_slope"] < 11
    apt = {a["key"]: a for a in result["aptitude"]}
    assert apt["restrita"]["share"] == 100.0 and apt["apta"]["hectares"] == 0
    assert result["legal"]["app_ha"] == 0 and "NASADEM" in result["source"]
    assert result["summary"]["elevation_min"] >= 500


def test_relief_needs_earth_engine_and_route_answers(area_app, monkeypatch):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)
    with pytest.raises(aa.AreaAnalysisError, match="Earth Engine"):
        aa.analyze_relief(SQUARE)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    response = area_app.post("/sisgeo/relevo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert response.status_code == 422 and "Earth Engine" in response.json()["message"]
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/relevo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403


# --------------------------------------------------------------------------- textura do solo

from app.services import area_soil  # noqa: E402


def _fake_soil(monkeypatch, *, fractions=True):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})
    monkeypatch.setattr(aa, "_ee_headers", lambda creds: {})

    def images(collection_id, headers):
        assert "collection4/mapbiomas_brazil_collection4_soil_psd_" in collection_id
        if "fraction" in collection_id and not fractions:
            raise RuntimeError("sem frações")
        kind = collection_id.rsplit("_soil_psd_", 1)[1].replace("_v1", "")
        return [f"{collection_id}/{kind}_{d}_v1" for d in ("000_010", "010_020", "020_030", "000_030", "030_060")]

    monkeypatch.setattr(area_soil, "_images", images)
    monkeypatch.setattr(area_soil, "_band", lambda image, headers: "b1")
    asked = []

    def pixels(image, band, width, height, left, top, step):
        asked.append(image.rsplit("/", 1)[1])
        if "textural_group" in image:  # metade oeste argilosa (3), metade leste média (6)
            return _npy_int16([3 if x < width // 2 else 6 for _ in range(height) for x in range(width)])
        value = {"sand": 30, "silt": 20, "clay": 50}[image.rsplit("/", 1)[1].split("_")[0]]
        return _npy_int16([value] * (width * height))

    monkeypatch.setattr(aa, "_ee_get_pixels", pixels)
    return asked


def test_soil_texture_groups_and_mean_composition(monkeypatch):
    asked = _fake_soil(monkeypatch)
    result = area_soil.analyze_soil(SQUARE)
    assert "textural_group_000_030_v1" in asked and "clay_fraction_020_030_v1" in asked and "clay_fraction_000_030_v1" not in asked
    keys = [c["key"] for c in result["classes"]]
    assert keys == ["argilosa", "media"] and abs(sum(c["share"] for c in result["classes"]) - 100) < 0.2
    assert 40 < result["classes"][0]["share"] < 60
    assert result["mix"] == {"sand": 30, "silt": 20, "clay": 50}
    assert len(result["by_depth"]) == 3 and result["unit"] == "%" and result["scale_factor"] == 1.0
    assert result["is_estimate"] is True and "laboratório" in result["note"] and "laboratório" in result["hint"]
    assert result["collection"] == "4" and "MapBiomas Solo" in result["source"] and result["depth"] == "0 a 30 cm"
    assert {o["key"] for o in result["overlays"]} == set(keys)


def test_soil_works_without_fractions_and_route_answers(area_app, monkeypatch):
    _fake_soil(monkeypatch, fractions=False)
    result = area_soil.analyze_soil(SQUARE)
    assert result["mix"] is None and result["by_depth"] == [] and result["classes"]
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    response = area_app.post("/sisgeo/solo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert response.status_code == 422 and "Earth Engine" in response.json()["message"]
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/solo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403


def test_soil_fallback_on_403_and_total_unavailability(monkeypatch):
    import httpx

    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})
    monkeypatch.setattr(aa, "_ee_headers", lambda creds: {})
    calls = []

    def images_403_c4(collection_id, headers):
        calls.append(collection_id)
        if "collection4" in collection_id:
            req = httpx.Request("GET", "https://earthengine.googleapis.com/v1/x")
            resp = httpx.Response(403, request=req)
            raise httpx.HTTPStatusError("403 Forbidden", request=req, response=resp)
        assert "collection3/mapbiomas_brazil_collection3_soil_" in collection_id
        kind = collection_id.rsplit("_soil_", 1)[1].replace("_v1", "")
        return [f"{collection_id}/{kind}_{d}_v1" for d in ("000_010", "010_020", "020_030", "000_030")]

    monkeypatch.setattr(area_soil, "_images", images_403_c4)
    monkeypatch.setattr(area_soil, "_band", lambda image, headers: "b1")
    monkeypatch.setattr(
        aa,
        "_ee_get_pixels",
        lambda image, band, w, h, left, top, step: _npy_int16(
            [6] * (w * h) if "textural_group" in image else [{"sand": 60, "silt": 18, "clay": 22}[image.rsplit("/", 1)[1].split("_")[0]]] * (w * h)
        ),
    )
    res = area_soil.analyze_soil(SQUARE)
    assert res["collection"] == "3" and res["mix"] == {"sand": 60, "silt": 18, "clay": 22}
    assert any("collection4" in c for c in calls) and any("collection3" in c for c in calls)

    # Indisponibilidade total (403/503 em todas as coleções)
    def images_all_fail(collection_id, headers):
        raise RuntimeError("offline")

    monkeypatch.setattr(area_soil, "_images", images_all_fail)
    try:
        area_soil.analyze_soil(SQUARE)
        assert False, "deveria falhar com AreaAnalysisError"
    except aa.AreaAnalysisError as exc:
        assert "mapa de solos" in str(exc)


def test_soil_missing_bands_incomplete_depths_and_g_per_kg_scale(monkeypatch):
    import httpx

    # 1. Ausência de bandas em _band()
    def fake_get_empty_bands(url, headers=None, timeout=30):
        req = httpx.Request("GET", url)
        return httpx.Response(200, json={"bands": []}, request=req)

    monkeypatch.setattr(httpx, "get", fake_get_empty_bands)
    try:
        area_soil._band("projects/x/assets/img", {})
        assert False, "deveria rejeitar imagem sem banda"
    except RuntimeError as exc:
        assert "sem banda" in str(exc)

    # 2. Dados incompletos (falta clay:020_030) + escala em g/kg (0-1000) + pixels nodata (0 e 255)
    inside = bytes([1, 1, 1, 1])
    groups = [6.0, 6.0, 6.0, 0.0]  # 4º pixel sem código válido de solo
    # Camada 000_010 em g/kg (650, 150, 200 -> 65%, 15%, 20%), com nodata 0/0/0 e 255/255/255
    # Camada 010_020 em g/kg (550, 150, 300 -> 55%, 15%, 30%)
    # Camada 020_030 incompleta (sem clay) -> deve ser ignorada sem contaminar a média!
    fractions = {
        "sand:000_010": [650.0, 650.0, 0.0, 255.0],
        "silt:000_010": [150.0, 150.0, 0.0, 255.0],
        "clay:000_010": [200.0, 200.0, 0.0, 255.0],
        "sand:010_020": [550.0, 550.0, -9999.0, 255.0],
        "silt:010_020": [150.0, 150.0, -9999.0, 255.0],
        "clay:010_020": [300.0, 300.0, -9999.0, 255.0],
        "sand:020_030": [900.0, 900.0, 900.0, 900.0],
        "silt:020_030": [50.0, 50.0, 50.0, 50.0],
        # clay:020_030 ausente!
    }
    summary = area_soil.summarize(groups, inside, 2, 2, -14.0, fractions, 100.0)
    assert summary["available_depths"] == ["000_010", "010_020"]
    assert summary["scale_factor"] == 0.1
    assert summary["mix"] == {"sand": 60, "silt": 15, "clay": 25}
    assert summary["by_depth"][0]["sand"] == 65 and summary["by_depth"][1]["clay"] == 30


# --------------------------------------------------------------------------- clima

from app.services import area_climate  # noqa: E402

# Série mensal fictícia de um lugar semiárido (valores como o Earth Engine guarda: temperatura e
# evapotranspiração em décimos).
_RAIN = [120, 105, 130, 60, 15, 5, 3, 2, 10, 45, 110, 140]
_PET = [150, 135, 140, 125, 115, 105, 115, 140, 165, 175, 155, 150]


def _climate_rows():
    from datetime import datetime, timezone

    rows = [["id", "longitude", "latitude", "time", "aet", "def", "pdsi", "pet", "pr", "tmmn", "tmmx"]]
    for year in range(1985, 2024):
        for m in range(12):
            ms = int(datetime(year, m + 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
            rain = _RAIN[m] + (500 if year < 1991 else 0)  # fora do período: não pode entrar na média
            rows.append([f"{year}{m + 1:02d}", -43.4, -13.9, ms, 0, max(0, _PET[m] - _RAIN[m]) * 10, 0, _PET[m] * 10, rain, 190 + m, 310 + m])
    return rows


def test_climate_monthly_normals_dry_season_and_type():
    r = area_climate.summarize(_climate_rows())
    s = r["summary"]
    assert s["rain_year"] == sum(_RAIN) and s["deficit_year"] == sum(max(0, p - q) for p, q in zip(_PET, _RAIN))
    assert r["months"][0]["tmax"] == 31.0 and r["months"][6]["pet"] == 115
    assert s["type"] == "Clima semiárido" and r["dry"]["months"] == 6 and r["dry"]["label"] == "maio a outubro"
    assert r["wet"]["label"] == "novembro a abril" and r["hottest"]["month"] == "dezembro"
    assert r["hint"].startswith("Chuva concentrada de novembro a abril")


def test_climate_query_and_route(area_app, monkeypatch):
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k", "project_id": "p1"})
    monkeypatch.setattr(aa, "_ee_project", lambda creds: "p1")  # independe do EARTHENGINE_PROJECT do .env local
    monkeypatch.setattr(aa, "_ee_headers", lambda creds: {})
    seen = {}

    class Resp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"result": _climate_rows()}

    def post(url, headers=None, json=None, timeout=None):
        seen["url"], seen["expr"] = url, json["expression"]
        return Resp()

    monkeypatch.setattr(area_climate.httpx, "post", post)
    data = area_climate.analyze_climate(SQUARE)
    assert seen["url"].endswith("/projects/p1/value:compute")
    call = seen["expr"]["values"]["0"]["functionInvocationValue"]
    assert call["functionName"] == "ImageCollection.getRegion" and data["summary"]["rain_year"] == sum(_RAIN)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    response = area_app.post("/sisgeo/clima", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert response.status_code == 200 and response.json()["data"]["period"] == "1991 a 2020"
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)
    response = area_app.post("/sisgeo/clima", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert response.status_code == 422 and "Earth Engine" in response.json()["message"]
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/clima", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403


# --------------------------------------------------------------------------- laudo em PDF

import app.models.area_report  # noqa: E402,F401  (tabela dos laudos no create_all)
from app.services import area_report as ar  # noqa: E402


def _overlay(color: str = "#F2C230") -> str:
    from PIL import Image

    image = Image.new("RGBA", (4, 4), (242, 194, 48, 255))
    return aa._overlay_png(image.getchannel("A"), color)


def _laudo_payload(relevo: bool = True, imovel: str = "Fazenda Teste") -> dict:
    shape = aa.normalize_geometry(SQUARE)
    bounds = [[-13.95, -43.46], [-13.9409, -43.4508]]
    payload = {
        "form": {"imovel": imovel, "proprietario": "Ana", "tecnico": "Maria Souza", "registro": "CREA-BA 1/D", "modulo_fiscal": "50",
                 "observacoes": "Vistoria feita.", "incluir_relevo": relevo},
        "perimeter": {"geometry": shape, "location": "Malhada, BA", "car_number": "BA-2920205-ABC", "car_status": "AT", "source": "CAR (SICAR)"},
        "uso": {"classes": [{"key": "pastagem", "name": "Pastagem", "detail": "Capim", "color": "#F2C230", "hectares": 70.0, "share": 70.0},
                            {"key": "vegetacao", "name": "Vegetação nativa", "detail": "Mata", "color": "#2F8F4E", "hectares": 30.0, "share": 30.0}],
                "overlays": [{"key": "pastagem", "image": _overlay()}], "overlay_bounds": bounds,
                "source": "MapBiomas Coleção 10 (2024) · Projeto MapBiomas", "source_key": "mapbiomas", "image_year": 2024},
        "relevo": None,
    }
    if relevo:
        payload["relevo"] = {
            "classes": [{"key": "plano", "hectares": 60.0, "share": 60.0}, {"key": "ondulado", "hectares": 40.0, "share": 40.0}],
            "overlays": [], "overlay_bounds": bounds,
            "aptitude": [{"key": "apta", "name": "Mecanizável", "detail": "Até 8%", "hectares": 60.0, "share": 60.0},
                         {"key": "restrita", "name": "Com cuidado", "detail": "8 a 20%", "hectares": 40.0, "share": 40.0},
                         {"key": "inapta", "name": "Não mecanizável", "detail": "Acima de 20%", "hectares": 0.0, "share": 0.0}],
            "summary": {"elevation_min": 440, "elevation_max": 470, "elevation_mean": 455, "mean_slope": 6.1},
            "legal": {"restricted_ha": 2.5, "app_ha": 0.0}, "source": "NASADEM · NASA",
        }
    return payload


def _pages(pdf: bytes) -> list[str]:
    import pypdfium2 as pdfium

    doc = pdfium.PdfDocument(pdf)
    return [doc[i].get_textpage().get_text_range() for i in range(len(doc))]


def test_report_summary_and_pdf_with_and_without_relief():
    meta = {"number": "2026-0001", "code": "ABCD-2345", "issued": "11/12/2026", "issued_long": "11 de dezembro de 2026",
            "month_label": "Dezembro de 2026", "verify_url": "https://exemplo/laudo/ABCD-2345"}
    payload = _laudo_payload()
    summary = ar.build_summary(payload)
    assert summary["car_status"] == "Ativo" and summary["uf"] == "BA" and summary["native_share"] > 29
    states = {title: state for state, title, _ in ar.conclusions(summary)}
    assert states["Vegetação nativa acima da Reserva Legal mínima"] == "ok"
    assert states["Há área com restrição de encosta"] == "warn"
    assert ar.synthesis(summary).startswith("Imóvel com predominância de pastagem em relevo plano a ondulado")

    pdf = ar.build_pdf(summary, meta, uso=payload["uso"], relevo=payload["relevo"], geometry=payload["perimeter"]["geometry"], fetcher=lambda z, t: {})
    pages = _pages(pdf)
    assert pdf.startswith(b"%PDF") and len(pages) == 5
    assert "Uso e ocupação" in pages[0] and "BA-2920205-ABC" in pages[0]
    assert "Resumo executivo" in pages[1] and "módulos fiscais" in pages[1]
    assert "Relevo e aptidão" in pages[3] and "2,50 ha" in pages[3]
    assert "ABCD-2345" in pages[4] and "Vistoria feita." in pages[4]

    no_relief = _laudo_payload(relevo=False)
    summary = ar.build_summary(no_relief)
    pdf = ar.build_pdf(summary, meta, uso=no_relief["uso"], relevo=None, geometry=no_relief["perimeter"]["geometry"], fetcher=lambda z, t: {})
    assert len(_pages(pdf)) == 4

    with pytest.raises(ar.AreaReportError, match="nome do imóvel"):
        ar.build_summary(_laudo_payload(imovel=" "))


def test_report_route_numbers_reports_and_public_page_verifies(area_app, monkeypatch):
    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert _laudo(area_app, data={"csrf_token": csrf, "dados": "{}"}).status_code == 403

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    first = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())})
    assert first.status_code == 200 and first.content.startswith(b"%PDF")
    year = first.headers["x-laudo"].split("-")[0]
    assert first.headers["x-laudo"] == f"{year}-0001" and "fazenda-teste.pdf" in first.headers["content-disposition"]
    second = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload(relevo=False))})
    assert second.headers["x-laudo"] == f"{year}-0002"

    missing = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload(imovel=""))})
    assert missing.status_code == 422 and "nome do imóvel" in missing.json()["message"]

    from app.models.area_report import AreaReport

    db = next(area_app.app.dependency_overrides[get_db]())
    code = db.query(AreaReport).order_by(AreaReport.id).first().code
    area_app.cookies.clear()
    page = area_app.get(f"/laudo/{code.lower()}")
    assert page.status_code == 200 and "é autêntico" in page.text and "Fazenda Teste" in page.text and "Vistoria" not in page.text
    assert area_app.get("/laudo/XXXX-0000").status_code == 404


def test_report_route_accepts_big_multipart_payload_like_the_browser(area_app, monkeypatch):
    """O navegador manda FormData (multipart) com as imagens do mapa: o campo passa fácil de 1 MB, limite padrão do Starlette."""
    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    payload = _laudo_payload()
    payload["uso"]["revisao_source"] = "x" * 1_500_000  # imagens grandes de uma área maior
    res = _laudo(area_app, files={"csrf_token": (None, csrf), "dados": (None, json.dumps(payload))})
    assert res.status_code == 200 and res.content.startswith(b"%PDF")


def test_report_embeds_satellite_jpeg_as_is_and_only_once(tmp_path):
    """O satélite entra no PDF como veio da Esri (sem reabrir a imagem) e cada imagem é guardada uma vez só."""
    from PIL import Image

    tile = tmp_path / "tile.jpg"
    Image.new("RGB", (256, 256), (40, 90, 50)).save(tile, format="JPEG", quality=70)
    raw = tile.read_bytes()
    calls = []

    def fetcher(z, tiles):
        calls.append(len(tiles))
        return {t: tile for t in tiles}

    meta = {"number": "2026-0001", "code": "ABCD-2345", "issued": "x", "issued_long": "x", "month_label": "x", "verify_url": "https://x/laudo/ABCD-2345"}
    payload = _laudo_payload()
    summary = ar.build_summary(payload)
    pdf = ar.build_pdf(summary, meta, uso=payload["uso"], relevo=payload["relevo"], geometry=payload["perimeter"]["geometry"], fetcher=fetcher)
    from reportlab import rl_config
    from reportlab.pdfbase.pdfutils import asciiBase85Encode

    stored = asciiBase85Encode(raw)[:-2].encode() if rl_config.useA85 else raw  # sem o fim "~>", que pode vir colado
    assert len(calls) == 4 and pdf.count(stored) == 1  # capa, resumo, uso e relevo: o mesmo arquivo, embutido uma vez
    assert "Esri World Imagery" in _pages(pdf)[2]


def test_satellite_tiles_are_kept_on_disk(tmp_path, monkeypatch):
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (256, 256), (10, 20, 30)).save(buffer, format="PNG")
    asked = []

    class Client:
        def get(self, url):
            asked.append(url)
            return type("R", (), {"status_code": 200, "content": buffer.getvalue()})()

    monkeypatch.setattr(ar, "TILE_CACHE_DIR", tmp_path)
    first = ar._fetch_tile(Client(), 3, 9, 4)  # x fora da volta do mundo: 9 % 8 = 1
    assert first == tmp_path / "3" / "1" / "4.jpg" and first.read_bytes().startswith(b"\xff\xd8")  # PNG guardado como JPEG
    assert ar._fetch_tile(Client(), 3, 1, 4) == first and len(asked) == 1  # a segunda vez vem do disco
    old = time.time() - (ar.TILE_CACHE_DAYS + 1) * 86400
    os.utime(first, (old, old))
    ar._fetch_tile(Client(), 3, 1, 4)
    assert len(asked) == 2  # vencida: baixa de novo


# --------------------------------------------------------------------------- restrições ambientais

from app.services import area_restrictions as rs  # noqa: E402


def _inner(dx0: float, dx1: float) -> dict:
    """Polígono dentro do quadrado de teste, ocupando a faixa [dx0, dx1] da largura."""
    w, e, s, n = -43.46, -43.4508, -13.95, -13.9409
    x0, x1 = w + (e - w) * dx0, w + (e - w) * dx1
    return {"type": "Polygon", "coordinates": [[[x0, s], [x1, s], [x1, n], [x0, n], [x0, s]]]}


def _fake_sources(monkeypatch, *, down: tuple = ()):
    def arcgis(client, check, geometry):
        if check["key"] in down:
            raise RuntimeError("fora do ar")
        if check["key"] == "embargo_ibama":
            return [{"geometry": _inner(0, 0.25), "properties": {"num_tad": "123", "serie_tad": "C", "dat_embargo": 1700000000000,
                                                                 "tipo_area": "Desmatamento", "cpf_cnpj_embargado": "000"}}]
        if check["key"] == "uc_estadual":
            return [{"geometry": _inner(0.5, 1.5), "properties": {"nome": "APA DO RIO", "categoria": "Área de Proteção Ambiental", "grupo": "US"}}]
        if check["key"] == "floresta_publica":
            return [{"geometry": _inner(0, 1), "properties": {"nome": "Parque", "protecao": "PROTECAO INTEGRAL"}}]
        return []

    def nearby(client, check, bounds):
        return [{"properties": {"terrai_nom": "Vizinha"}}] if check["key"] == "terra_indigena" else []

    def prodes(client, ws, bounds):
        if ws != "prodes-caatinga-nb":
            return []
        return [{"geometry": _inner(0.8, 0.9), "properties": {"year": 2015, "main_class": "desmatamento"}},
                {"geometry": _inner(0.9, 1.0), "properties": {"year": 2005, "main_class": "desmatamento"}}]

    monkeypatch.setattr(rs, "_arcgis", arcgis)
    monkeypatch.setattr(rs, "_arcgis_nearby", nearby)
    monkeypatch.setattr(rs, "_prodes", prodes)
    monkeypatch.setattr(rs, "_bioma", lambda client, bounds: "Caatinga")


def test_restrictions_measure_overlap_and_rate_each_base(monkeypatch):
    _fake_sources(monkeypatch, down=("assentamento",))
    result = rs.analyze_restrictions(SQUARE, client=object())
    by = {c["key"]: c for c in result["checks"]}
    assert result["bioma"] == "Caatinga"
    assert by["embargo_ibama"]["status"] == "block" and 23 < by["embargo_ibama"]["hectares"] < 27
    assert by["embargo_ibama"]["items"][0]["title"] == "Termo de embargo 123-C"
    assert "000" not in json.dumps(by["embargo_ibama"])  # CPF do embargado nunca sai
    assert by["uc_estadual"]["status"] == "warn" and 45 < by["uc_estadual"]["hectares"] < 55  # APA: uso sustentável, só a parte dentro
    assert by["floresta_publica"]["status"] == "ok"  # destinada: já tem linha própria
    assert by["terra_indigena"]["status"] == "ok" and "Vizinha" in by["terra_indigena"]["summary"]
    assert by["assentamento"]["status"] == "error"
    assert by["prodes"]["status"] == "warn" and [i["title"] for i in by["prodes"]["items"]] == ["Desmatamento de 2015"]
    assert 8 < by["prodes"]["before_ha"] < 12
    assert result["counts"] == {"block": 1, "warn": 2, "error": 1, "ok": 4}
    assert {o["key"] for o in result["overlays"]} == {"embargo_ibama", "uc_estadual", "prodes:2015", "prodes:antigo"}
    colors = {o["key"]: o["color"] for o in result["overlays"]}
    assert colors["prodes:antigo"] == rs.OLD_COLOR and colors["prodes:2015"] == by["prodes"]["items"][0]["color"]
    assert by["prodes"]["items"][0]["year"] == 2015 and by["prodes"]["before_years"] == [2005, 2005]
    ramp = rs.prodes_colors([2010, 2015, 2020])
    assert ramp[2010] == "#F6D06A" and ramp[2020] == "#A32B12" and ramp[2015] == "#E8892E"




def test_corrections_move_hectares_to_the_chosen_class(monkeypatch):
    """Corrigir: a área desenhada muda de classe; a mais recente vale na sobreposição; só mede quando não tem classe."""
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)
    calls = []

    def window(west, south, east, north):
        calls.append(1)
        return bytearray([30] * 400), 20, 20, west, north, max(east - west, north - south) / 20 + 1e-9

    monkeypatch.setattr(aa, "_read_window", window)
    w, e, s, n = -43.46, -43.4508, -13.95, -13.9409
    left = _inner(0, 0.5)
    base = aa.analyze_land_use(SQUARE)
    total = base["area_ha"]
    measured = aa.analyze_land_use(SQUARE, [{"geometry": left}])
    assert measured["classes"] == base["classes"]  # sem classe: só mede
    assert measured["corrections"][0]["before"][0]["key"] == "pastagem"
    assert abs(measured["corrections"][0]["hectares"] - total / 2) < total * 0.06
    fixed = aa.analyze_land_use(SQUARE, json.dumps([
        {"geometry": left, "to": "lavoura", "reason": "vistoria"},
        {"geometry": _inner(0, 0.25), "to": "vegetacao"},
    ]))
    by = {c["key"]: c["hectares"] for c in fixed["classes"]}
    assert abs(by["vegetacao"] - total / 4) < total * 0.06 and abs(by["lavoura"] - total / 4) < total * 0.06
    assert fixed["corrections"][0]["reason"] == "vistoria" and fixed["corrections"][0]["to_name"] == "Lavoura anual"
    assert fixed["corrections"][1]["before"][0]["key"] == "lavoura"  # a segunda vê o resultado da primeira
    assert len(calls) == 1  # a leitura do satélite foi reaproveitada
    with pytest.raises(aa.AreaAnalysisError):
        aa.analyze_land_use(SQUARE, [{"geometry": left, "to": "marte"}])
    summary = ar.build_summary({"form": {"imovel": "Faz"}, "perimeter": {"geometry": SQUARE}, "uso": fixed})
    assert summary["correcoes"][0] == {"hectares": fixed["corrections"][0]["hectares"], "from": "Pastagem ou campo", "to": "Lavoura anual", "reason": "vistoria"}
    assert any(t == "Uso do solo conferido pelo técnico" for _, t, _ in ar.conclusions(summary))

def test_restriction_layers_are_cut_to_the_perimeter(monkeypatch):
    """A mancha da base pública pode passar do perímetro; no mapa só aparece a parte de dentro."""
    _fake_sources(monkeypatch)
    w, e, s, n = -43.46, -43.4508, -13.95, -13.9409
    triangle = {"type": "Polygon", "coordinates": [[[w, s], [e, s], [w, n], [w, s]]]}
    result = rs.analyze_restrictions(triangle, client=object())
    layer = next(o for o in result["overlays"] if o["key"] == "uc_estadual")  # cobre de 50% a 150% da largura
    from PIL import Image

    image = Image.open(io.BytesIO(base64.b64decode(layer["image"].split(",", 1)[1]))).convert("RGBA")
    alpha = image.getchannel("A")
    (b_south, b_west), (b_north, b_east) = result["overlay_bounds"]

    def at(lon, lat):
        x = (lon - b_west) / (b_east - b_west) * image.width
        y = (b_north - lat) / (b_north - b_south) * image.height
        return alpha.getpixel((int(x), int(y)))

    assert at(w + (e - w) * 0.9, s + (n - s) * 0.8) == 0  # dentro da APA, fora do triângulo
    assert at(w + (e - w) * 0.6, s + (n - s) * 0.2) > 0  # dentro da APA e do triângulo

def test_restrictions_route_and_report_page(area_app, monkeypatch):
    _fake_sources(monkeypatch)
    monkeypatch.setattr(rs, "_client", lambda: type("C", (), {"close": lambda self: None})())
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    res = area_app.post("/sisgeo/restricoes", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert res.status_code == 200
    data = res.json()["data"]
    assert data["counts"]["block"] == 1

    payload = _laudo_payload()
    payload["form"]["incluir_restricoes"] = True
    payload["restricoes"] = data
    summary = ar.build_summary(payload)
    states = {title: state for state, title, _ in ar.conclusions(summary)}
    assert states["Restrição ambiental que impede"] == "block"
    meta = {"number": "2026-0002", "code": "WXYZ-2345", "issued": "11/12/2026", "issued_long": "11 de dezembro de 2026",
            "month_label": "Dezembro de 2026", "verify_url": "https://exemplo/laudo/WXYZ-2345"}
    pdf = ar.build_pdf(summary, meta, uso=payload["uso"], relevo=payload["relevo"], geometry=payload["perimeter"]["geometry"],
                       fetcher=lambda z, t: {}, restricoes=data)
    pages = _pages(pdf)
    assert len(pages) == 7  # com a página do desmatamento
    assert "Restrições ambientais" in pages[4] and "Termo de embargo 123-C" in pages[4] and "Caatinga" in pages[1]


def test_report_never_lists_a_silent_base_as_clear():
    def laudo(*statuses):
        payload = _laudo_payload()
        payload["form"]["incluir_restricoes"] = True
        payload["restricoes"] = {"checks": [{"key": f"b{i}", "name": f"Base {i}", "status": st, "tag": "", "summary": "", "hectares": 0}
                                            for i, st in enumerate(statuses)]}
        summary = ar.build_summary(payload)
        return {title: (state, detail) for state, title, detail in ar.conclusions(summary)}, ar.synthesis(summary)

    items, text = laudo("ok", "ok", "error")
    assert items["Nada consta em 2 de 3 bases ambientais"] == ("ok", "Base 0, Base 1.")
    assert items["Bases sem resposta na consulta"] == ("warn", "Base 2: refazer a consulta.")
    assert "que responderam" in text and "1 base ficou sem resposta" in text

    items, text = laudo("error", "error")
    assert not any("Nada consta" in title for title in items) and "Nada consta" not in text
    assert "não responderam" in text

    items, text = laudo("ok", "ok")
    assert items["Nada consta nas bases ambientais consultadas"] == ("ok", "Base 0, Base 1.") and "sem resposta" not in text


# --------------------------------------------------------------------------- benfeitorias

from app.services import area_buildings as ab  # noqa: E402


def _house(cx: float, cy: float, half: float = 0.0001) -> dict:
    return {"type": "Polygon", "coordinates": [[[cx - half, cy - half], [cx + half, cy - half], [cx + half, cy + half], [cx - half, cy + half], [cx - half, cy - half]]]}


def _fake_buildings(bounds):
    w, s, e, n = bounds
    mid_x, mid_y = (w + e) / 2, (s + n) / 2
    return [
        {"geometry": _house(mid_x, mid_y), "properties": {"confidence": 0.9, "area_in_meters": 150.0}},
        {"geometry": _house(mid_x + 0.001, mid_y), "properties": {"confidence": 0.8, "area_in_meters": 640.0}},
        {"geometry": _house(mid_x - 0.001, mid_y, 0.0004), "properties": {"confidence": 0.95, "area_in_meters": 2400.0}},
        {"geometry": _house(mid_x, mid_y + 0.001), "properties": {"confidence": 0.5, "area_in_meters": 90.0}},  # baixa confiança
        {"geometry": _house(e + 0.01, mid_y), "properties": {"confidence": 0.99, "area_in_meters": 300.0}},  # fora do perímetro
    ]


def test_buildings_keep_confident_ones_inside_the_perimeter():
    result = ab.analyze_buildings(SQUARE, fetch=_fake_buildings)
    assert result["count"] == 3 and result["count_label"] == "3 construções"
    assert result["area_m2"] == 3190.0 and result["area_label"] == "3.190 m²"
    assert [z["count"] for z in result["sizes"]] == [1, 1, 1]
    assert result["largest"][0]["area_label"] == "2.400 m²"
    assert len(result["buildings"]) == 3 and result["overlay"].startswith("data:image/png")
    assert ab.analyze_buildings(SQUARE, fetch=lambda b: [])["count_label"] == "0 construções"


def test_buildings_temporal_25d_deduplicates_and_reports_height_and_reference_year():
    w, s, e, n = aa.geometry_bounds(aa.normalize_geometry(SQUARE))
    mid_x, mid_y = (w + e) / 2, (s + n) / 2
    step = 0.0001  # ~11 m por pixel na grade simulada 2.5D
    tw = int((e - w) / step) + 2
    th = int((n - s) / step) + 2
    data = bytearray(tw * th)

    def mark_25d(lon, lat, height_m):
        px = int((lon - w) / step)
        py = int((n - lat) / step)
        q = min(127, max(0, round(height_m * 4.0)))
        for dy in (0, 1):
            for dx in (0, 1):
                if 0 <= px + dx < tw and 0 <= py + dy < th:
                    data[(py + dy) * tw + (px + dx)] = 128 | q

    # 1) Edificação já existente no Open Buildings v3 (mid_x, mid_y): NÃO deve duplicar, mas recebe altura 5,5 m
    mark_25d(mid_x, mid_y, 5.5)
    # 2) Edificação nova só presente no 2.5D Temporal (longe das 3 do v3): DEVE ser adicionada com altura 7,0 m
    mark_25d(w + 0.0015, n - 0.0015, 7.0)

    temporal_payload = {"data": bytes(data), "width": tw, "height": th, "left": w, "top": n, "step": step, "reference_year": 2023}
    res = ab.analyze_buildings(SQUARE, fetch=_fake_buildings, include_temporal=True, fetch_temporal=lambda _b: temporal_payload)
    assert res["temporal_25d_used"] is True
    assert res["reference_year"] == 2023
    assert res["temporal_25d_deduped"] == 1  # a sobreposta ao v3 foi deduplicada!
    assert res["temporal_25d_added"] == 1    # apenas a edificação nova foi acrescentada
    assert res["count"] == 4
    assert res["height_summary"]["max_m"] == 7.0
    assert any(b["properties"]["source"] == "open_buildings_v3" and b["properties"]["height_m"] == 5.5 for b in res["buildings"])
    assert any(b["properties"]["source"] == "open_buildings_25d_temporal" and b["properties"]["height_m"] == 7.0 for b in res["buildings"])
    # Nunca classifica automaticamente como "casa" ou "galpão" pelo nome da faixa
    assert all("casa" not in z["name"].lower() and "galp" not in z["name"].lower() for z in res["sizes"])

    # Degradação graciosa: se o 2.5D Temporal falhar, o resultado v3 continua íntegro
    res_fb = ab.analyze_buildings(SQUARE, fetch=_fake_buildings, include_temporal=True,
                                  fetch_temporal=lambda _b: (_ for _ in ()).throw(RuntimeError("2.5D fora")))
    assert res_fb["count"] == 3 and res_fb["temporal_25d_used"] is False


def test_buildings_route_and_report(area_app, monkeypatch):
    monkeypatch.setattr(ab, "_fetch", _fake_buildings)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    data = area_app.post("/sisgeo/benfeitorias", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).json()["data"]
    assert data["count"] == 3

    def down(bounds):
        raise httpx.ConnectError("fora do ar")

    monkeypatch.setattr(ab, "_fetch", down)
    bad = area_app.post("/sisgeo/benfeitorias", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert bad.status_code == 422 and "construções" in bad.json()["message"]
    summary = ar.build_summary({"form": {"imovel": "Faz"}, "perimeter": {"geometry": SQUARE},
                                "uso": {"classes": [{"key": "pastagem", "name": "Pastagem", "hectares": 100, "share": 100}]}, "benfeitorias": data})
    assert summary["benfeitorias"]["count"] == 3 and summary["benfeitorias"]["area_label"] == "3.190 m²"
    assert any(t == "Benfeitorias vistas no satélite" for _, t, _ in ar.conclusions(summary))
    off = ar.build_summary({"form": {"imovel": "Faz", "incluir_benfeitorias": False}, "perimeter": {"geometry": SQUARE},
                            "uso": {"classes": [{"key": "pastagem", "name": "Pastagem", "hectares": 100, "share": 100}]}, "benfeitorias": data})
    assert off["benfeitorias"] is None


def test_restrictions_only_query_the_chosen_bases(area_app, monkeypatch):
    _fake_sources(monkeypatch)
    asked = []
    original = rs._arcgis
    monkeypatch.setattr(rs, "_arcgis", lambda client, check, geometry: asked.append(check["key"]) or original(client, check, geometry))
    result = rs.analyze_restrictions(SQUARE, client=object(), only={"embargo_ibama", "prodes"})
    assert [c["key"] for c in result["checks"]] == ["prodes", "embargo_ibama"] and asked == ["embargo_ibama"]
    assert result["selected"] == ["prodes", "embargo_ibama"]
    no_prodes = rs.analyze_restrictions(SQUARE, client=object(), only={"uc_estadual"})
    assert [c["key"] for c in no_prodes["checks"]] == ["uc_estadual"]
    assert rs.parse_only("") is None and rs.parse_only(" prodes ,x") == {"prodes"}
    with pytest.raises(aa.AreaAnalysisError):
        rs.parse_only("nada")
    assert [b["key"] for b in rs.bases()][0] == "prodes" and len(rs.bases()) == 8
    monkeypatch.setattr(rs, "_client", lambda: type("C", (), {"close": lambda self: None})())
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    data = area_app.post("/sisgeo/restricoes", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE), "bases": "terra_indigena"}).json()["data"]
    assert [c["key"] for c in data["checks"]] == ["terra_indigena"]
    page = area_app.get("/sisgeo?mapa=1")
    assert "data-restr-bases" in page.text and "Desmatamento (PRODES)" in page.text


def test_restriction_legend_by_year_or_single_color():
    overlays = [{"key": "embargo_ibama", "color": "#B42318"}, {"key": "prodes:2012", "color": "#F6D06A"},
                {"key": "prodes:2020", "color": "#A32B12"}, {"key": "prodes:antigo", "color": "#8C9690"}]
    legend = ar.restr_legend({"overlays": overlays})
    assert [n for n, _ in legend] == ["Impede", "PRODES 2012", "PRODES 2020", "Desmatamento até 2008"]
    single = ar.restr_legend({"overlays": overlays, "prodes_color": "#1F5FA8"})
    assert ("Desmatamento após 2008", "#1F5FA8") in single and not any(n.startswith("PRODES 20") for n, _ in single)
    many = [{"key": f"prodes:{y}", "color": "#E8892E"} for y in range(2010, 2022)]
    names = [n for n, _ in ar.restr_legend({"overlays": many})]
    assert names[0] == "PRODES 2010 a 2014" and names[-1] == "PRODES 2021" and len(names) == 8


def test_overlay_is_clipped_to_the_exact_perimeter_without_changing_hectares():
    from PIL import Image

    # 4×4 pixels de 30 m todos pintados; o imóvel é só um triângulo dentro deles
    step = aa.MAPBIOMAS_STEP
    left, top = -43.0, -13.0
    tri = {"type": "MultiPolygon", "coordinates": [[[[left, top], [left + 4 * step, top], [left, top - 4 * step], [left, top]]]]}
    out = aa.clip_layer(Image.new("L", (4, 4), 255), tri, left, top, step)
    assert out.size == (4 * aa.OVERLAY_MAX_SCALE, 4 * aa.OVERLAY_MAX_SCALE)  # desenhado em resolução maior que a grade
    w, h = out.size
    assert out.getpixel((w // 8, h // 8)) == 255  # dentro do triângulo
    assert out.getpixel((w - 2, h - 2)) == 0  # pixel da borda, mas fora do contorno: não pinta


# --------------------------------------------------------------------------- conferência (motor SiSFarm × Dynamic World)

from app.services import area_check  # noqa: E402

VEG = (aa.GROUP_INDEX["vegetacao"] + 1) * 16
PAS = (aa.GROUP_INDEX["pastagem"] + 1) * 16
LAV = (aa.GROUP_INDEX["lavoura"] + 1) * 16


POM = area_check.POMAR * 16


def _fake_check(monkeypatch, *, dw_agrees=True, engine_conf=13, block=LAV, signs=None):
    """MapBiomas: tudo pastagem, com um bloco de vegetação (x/y 20–25).

    Motor SiSFarm: mata no bloco x/y 5–8 (pastagem no MapBiomas), lavoura no bloco de vegetação,
    mata num pixel isolado (x 30, y 5) e pastagem no resto. Dynamic World concorda (ou não) com o motor.
    block: o que o motor vê no bloco de vegetação; signs(x, y) → bits dos sinais de cultivo (pixel de 10 m).
    """
    step = aa.MAPBIOMAS_STEP
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"client_email": "sa@x.iam", "private_key": "k"})
    monkeypatch.setattr(area_check, "_mb_source", lambda: ("projects/x/mb", "classification_2024"))
    aa._READ_CACHE.clear()

    def read(west, south, east, north):
        col0, col1 = math.floor(west / step), math.ceil(east / step)
        row0, row1 = math.floor(-north / step), math.ceil(-south / step)
        width, height = col1 - col0, row1 - row0
        grid = bytearray([15]) * (width * height)
        for y in range(20, 26):
            for x in range(20, 26):
                grid[y * width + x] = 3
        return grid, width, height, col0 * step, -row0 * step, step, 2024, "10"

    monkeypatch.setattr(aa, "_read_mapbiomas", read)

    def zone(x, y):
        cx, cy = x // 3, y // 3
        if 5 <= cx < 9 and 5 <= cy < 9 or (cx == 30 and cy == 5):
            return "mata"
        if 20 <= cx < 26 and 20 <= cy < 26:
            return "lavoura"
        return "pasto"

    def engine(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        assert mb_image == "projects/x/mb"
        code = {"mata": VEG, "lavoura": block, "pasto": PAS}
        return bytearray(code[zone(i % width, i // width)] + engine_conf for i in range(width * height))

    def dw(year, width, height, left, top, fine, bounds):
        open_code = 0 * 36 + 2 * 6 + 3  # sem lenhosa, pasto e lavoura
        woody_code = 4 * 36 + 1 * 6
        out = bytearray(width * height)
        for i in range(width * height):
            z = zone(i % width, i // width)
            out[i] = woody_code if (z == "mata") == dw_agrees else open_code
        return out

    def evidence(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        return bytearray(signs(i % width, i // width) if signs else 0 for i in range(width * height))

    monkeypatch.setattr(area_check, "_fetch_engine", engine)
    monkeypatch.setattr(area_check, "_fetch_dw", dw)
    monkeypatch.setattr(area_check, "_fetch_evidence", evidence)


ORCHARD = area_check.EV_IRRIGATED | area_check.EV_HISTORY


def test_orchard_is_not_native_forest(monkeypatch):
    """Pomar (verde na seca + área já aberta) que o MapBiomas chamou de mata vira sugestão de lavoura (pomar);
    o motor vendo "mata" sobre pastagem com jeito de pomar não vira sugestão de mata."""
    in_block = lambda x, y: 20 <= x // 3 < 26 and 20 <= y // 3 < 26  # noqa: E731
    in_mata = lambda x, y: 5 <= x // 3 < 9 and 5 <= y // 3 < 9  # noqa: E731
    _fake_check(monkeypatch, block=POM, signs=lambda x, y: ORCHARD if in_block(x, y) or in_mata(x, y) else 0)
    result = area_check.check_land_use(SQUARE)
    s = result["suggestions"]
    assert [(x["from"], x["to"], x["kind"], x["confidence"]) for x in s] == [("vegetacao", "lavoura_perene", "pomar", "alta")]
    assert s[0]["to_name"] == "Lavoura perene" and "talhão de bordas retas" in s[0]["reason"] and "já foi aberta" in s[0]["reason"]
    assert any(c["key"] == "lavoura_perene" for c in result["engine"]["classes"])
    # sem os sinais de cultivo, o mesmo bloco volta a ser lavoura comum e a mata sobre o pasto volta a ser sugerida
    _fake_check(monkeypatch, block=POM)
    kinds = [(x["kind"], x["confidence"]) for x in area_check.check_land_use(SQUARE)["suggestions"]]
    assert kinds == [("nativa", "alta")] or ("nativa", "alta") in kinds


def test_orchard_from_signs_alone_needs_a_straight_edged_plot(monkeypatch):
    # o motor vê mata no bloco; só os sinais de cultivo apontam pomar
    square = lambda x, y: ORCHARD if 20 <= x // 3 < 26 and 20 <= y // 3 < 26 else 0  # noqa: E731
    _fake_check(monkeypatch, block=VEG, signs=square)
    s = [x for x in area_check.check_land_use(SQUARE)["suggestions"] if x["kind"] == "pomar"]
    assert len(s) == 1 and s[0]["confidence"] == "media" and "motor do SiSFarm também" not in s[0]["reason"]
    triangle = lambda x, y: ORCHARD if 20 <= x // 3 < 26 and 20 <= y // 3 < 26 and (x // 3 - 20) + (y // 3 - 20) < 6 else 0  # noqa: E731
    _fake_check(monkeypatch, block=VEG, signs=triangle)
    assert not [x for x in area_check.check_land_use(SQUARE)["suggestions"] if x["kind"] == "pomar"]


def test_rectangularity_of_plots():
    assert area_check.rectangularity([(x, y) for x in range(10) for y in range(5)]) == 1.0
    tilted = [(x, x + d) for x in range(20) for d in range(4)]  # talhão inclinado continua sendo talhão
    assert area_check.rectangularity(tilted) > RECT_TILTED
    blob = [(x, y) for x in range(12) for y in range(12) if (x - 6) ** 2 + (y - 6) ** 2 < 30 and (x * 7 + y * 3) % 5]
    assert area_check.rectangularity(blob) < area_check.RECT_MIN


RECT_TILTED = 0.7


def test_thin_strip_on_a_border_is_not_suggested():
    """Tira de 2 pixels na divisa é erro de borda; com 3 de largura (tem miolo), vira sugestão."""
    w, h = 20, 10
    grid = bytes([15]) * (w * h)  # pastagem
    dw = bytes([4 * 36 + 6]) * (w * h)  # lenhosa
    inside = bytes([1]) * (w * h)

    def run(rows):
        engine = bytes(VEG + 13 if (2 <= i % w < 18 and i // w in rows) else PAS + 13 for i in range(w * h))
        return area_check.cross(grid, engine, dw, inside, w, h, -43.0, -13.0, 0.0003, 200.0, factor=1)["suggestions"]

    assert run({4, 5}) == []
    assert [x["kind"] for x in run({4, 5, 6})] == ["nativa"]


def test_evidence_expression_reads_dry_season_and_history():
    expr = area_check._evidence_expression(2024, (-43.73, -14.1, -43.67, -14.07), "projects/x/mb", "classification_2024")
    calls = [v["functionInvocationValue"] for v in expr["values"].values()]
    bands = [c["arguments"]["bandSelectors"]["constantValue"] for c in calls if c["functionName"] == "Image.select"]
    assert ["classification_1985"] in bands and ["classification_2024"] in bands
    assert [c for c in calls if c["functionName"] == "Filter.calendarRange" and c["arguments"]["start"]["constantValue"] == 6]


def test_engine_and_dw_suggest_both_directions_with_high_confidence(monkeypatch):
    _fake_check(monkeypatch)
    result = area_check.check_land_use(SQUARE)
    s = result["suggestions"]
    assert [(x["from"], x["to"], x["confidence"]) for x in s] == [("vegetacao", "lavoura", "alta"), ("pastagem", "vegetacao", "alta")]
    assert s[1]["reason"] == "Na imagem parece mata."
    eng = result["engine"]
    assert eng["classes"][0]["key"] == "pastagem" and 0 < eng["agreement_pct"] < 100 and eng["classified_pct"] > 99
    assert eng["overlay"].startswith("data:image/png;base64,") and len(eng["overlay_bounds"]) == 2
    # aceitar a sugestão move exatamente as células apontadas (16 de 30 m), e só elas
    base = aa.analyze_land_use(SQUARE)
    fixed = aa.analyze_land_use(SQUARE, [{"geometry": s[1]["geometry"], "to": "vegetacao", "reason": s[1]["reason"]}])
    veg = lambda r: next(c["hectares"] for c in r["classes"] if c["key"] == "vegetacao")  # noqa: E731
    assert abs(round(veg(fixed) - veg(base), 2) - s[1]["hectares"]) < 0.02
    assert [b["key"] for b in fixed["corrections"][0]["before"]] == ["pastagem"]


def test_engine_alone_gives_medium_confidence_and_low_confidence_is_ignored(monkeypatch):
    _fake_check(monkeypatch, dw_agrees=False)
    s = area_check.check_land_use(SQUARE)["suggestions"]
    assert {x["confidence"] for x in s} == {"media"} and s[0]["reason"].startswith("Na imagem parece")
    _fake_check(monkeypatch, engine_conf=5)  # motor em dúvida (< 60%): nada é sugerido
    result = area_check.check_land_use(SQUARE)
    assert result["suggestions"] == [] and result["engine"]["classified_pct"] == 0


def test_engine_without_sentinel1_falls_back_to_optical_only(monkeypatch):
    bounds = (-43.5, -13.97, -43.44, -13.92)
    for version in (1, 2):
        expr = area_check._engine_expression(2024, bounds, "projects/x/mb", "classification_2024", version, radar=False)
        calls = [v["functionInvocationValue"] for v in expr["values"].values()]
        assert not any(c["arguments"].get("id", {}).get("constantValue") == area_check.S1_ASSET for c in calls)
        train = next(c for c in calls if c["functionName"] == "Classifier.train")
        props = train["arguments"]["inputProperties"]["constantValue"]
        assert "vh" not in props and "vv" not in props and "vh_sd" not in props and "ndvi_seca" in props
    # Sem cena do Sentinel-1 (ex.: partes de MG), o Earth Engine diz "no bands": refaz só com o Sentinel-2.
    calls = []

    def compute(expression, width, height, left, top, step, what):
        names = json.dumps(expression)
        calls.append("VH_median" in names)
        if "VH_median" in names:
            raise area_check.aa.AreaAnalysisError("Image.select: Band pattern 'VH_median' was applied to an Image with no bands.")
        return bytearray(width * height)

    monkeypatch.setattr(area_check, "_compute", compute)
    out = area_check._fetch_engine(2024, 4, 4, -43.5, -13.92, 0.001, bounds, "projects/x/mb", "classification_2024")
    assert calls == [True, False] and out.no_radar and len(out) == 16

    def other(*args):
        raise area_check.aa.AreaAnalysisError("cota estourada")

    monkeypatch.setattr(area_check, "_compute", other)
    with pytest.raises(area_check.aa.AreaAnalysisError):
        area_check._fetch_engine(2024, 4, 4, -43.5, -13.92, 0.001, bounds, "projects/x/mb", "classification_2024")
    # A conferência segue e avisa na fonte que o radar ficou de fora.
    _fake_check(monkeypatch)
    assert area_check.check_land_use(SQUARE)["engine"]["radar"] is True
    fake = area_check._fetch_engine

    def no_radar(*args, **kwargs):
        out = area_check._Pixels(fake(*args, **kwargs))
        out.no_radar = True
        return out

    monkeypatch.setattr(area_check, "_fetch_engine", no_radar)
    result = area_check.check_land_use(SQUARE)
    assert result["engine"]["radar"] is False and "sem radar Sentinel-1" in result["source"]


def test_engine_v4_sources_fallback_and_eecu(monkeypatch):
    bounds = (-43.5, -13.97, -43.44, -13.92)
    calls = lambda expr: [v["functionInvocationValue"] for v in expr["values"].values()]  # noqa: E731
    props = lambda expr: next(c for c in calls(expr) if c["functionName"] == "Classifier.train")["arguments"]["inputProperties"]["constantValue"]  # noqa: E731
    base = area_check._engine_expression(2025, bounds, "projects/x/mb", "classification_2025", 4)
    assert props(base) == area_check.FEATURES  # motor 4 sem fontes = mesmas variáveis do motor 3
    full = area_check._engine_expression(2025, bounds, "projects/x/mb", "classification_2025", 4, sources=frozenset(area_check.V4_SOURCES))
    names = props(full)
    assert "emb00" in names and "emb63" in names and "irrigacao" in names and "ciclos" in names and len(names) == len(area_check.FEATURES) + 66
    ids = [c["arguments"].get("id", {}).get("constantValue") for c in calls(full)]
    assert area_check.EMB_ASSET in ids and area_check.MB11_ASSET not in ids and "projects/x/mb" in ids  # Coleção 11 fora do padrão
    opt = area_check._engine_expression(2025, bounds, "projects/x/mb", "classification_2025", 4, sources=frozenset({"mb11"}))
    ids = [c["arguments"].get("id", {}).get("constantValue") for c in calls(opt)]
    assert area_check.MB11_ASSET in ids and "projects/x/mb" not in ids
    bands = [c["arguments"]["bandSelectors"]["constantValue"] for c in calls(full) if c["functionName"] == "Image.select"]
    assert ["classification_2024"] in bands  # AlphaEarth/irrigação: último ano disponível (2024), não 2025
    # Plano B: o Earth Engine aponta a fonte que faltou; o motor tira só ela e segue.
    seen = []

    def compute(expression, width, height, left, top, step, what):
        text = json.dumps(expression)
        seen.append(("emb" if area_check.EMB_ASSET in text else "") + ("radar" if "VH_median" in text else ""))
        if area_check.EMB_ASSET in text:
            raise area_check.aa.AreaAnalysisError("Image.select: Band pattern 'A00' was applied to an Image with no bands.")
        if "VH_median" in text:
            raise area_check.aa.AreaAnalysisError("Band pattern 'VH_median' was applied to an Image with no bands.")
        return bytearray(width * height)

    monkeypatch.setattr(area_check, "_compute", compute)
    out = area_check._fetch_engine(2024, 2, 2, -43.5, -13.92, 0.001, bounds, "projects/x/mb", "classification_2024", 4,
                                   sources=frozenset({"emb", "agro"}))
    assert seen == ["embradar", "radar", ""] and set(out.dropped) == {"emb", "radar"} and out.no_radar
    # Soma do consumo (EECU·s) pelos perfis do Earth Engine.
    monkeypatch.setattr(area_check.aa, "_ee_credentials", lambda: {"client_email": "a", "private_key": "k"})
    monkeypatch.setattr(area_check.aa, "_ee_project", lambda creds: "p1")
    monkeypatch.setattr(area_check.aa, "_ee_headers", lambda creds: {})

    class Resp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"result": " EECU·s PeakMem Count  Description\n583.842 188k 588 Algorithm reduce\n  0.470 67k 7 (plumbing)\n"}

    monkeypatch.setattr(area_check.httpx, "post", lambda *a, **k: Resp())
    assert area_check._profile_eecu(["X"]) == 584.3 and area_check._profile_eecu([]) is None


def test_engine_v4_resolve_turns_weak_divergences_into_doubts():
    w, h = 20, 10
    inside = bytes([1]) * (w * h)
    block = lambda i: 2 <= i % w < 18 and 2 <= i // w < 8  # noqa: E731  bloco de 16 × 6 células
    run = lambda grid, engine, dw, ev=None, **k: area_check.cross(grid, engine, dw, inside, w, h, -43.0, -13.0, 0.0003, 200.0,  # noqa: E731
                                                                 factor=1, evidence=ev, open_orchards=True, **k)
    # Pomar só pelos sinais (pasto no MapBiomas, motor vê pasto): v3 sugere; v4 manda para a IA.
    pas, open_dw = bytes([15]) * (w * h), bytes([0]) * (w * h)
    stable = bytes(area_check.EV_STABLE | area_check.EV_HISTORY if block(i) else 0 for i in range(w * h))
    eng_pas = bytes([PAS + 13]) * (w * h)
    assert [x["kind"] for x in run(pas, eng_pas, open_dw, stable)["suggestions"]] == ["pomar"]
    r = run(pas, eng_pas, open_dw, stable, resolve=True)
    assert r["suggestions"] == [] and [(d["kind"], d["status"]) for d in r["doubts"]] == [("pomar", "ia")]
    # Mata dentro do eucalipto (Mucuri): v3 não vê; v4 aponta floresta plantada → nativa como dúvida.
    silv = bytes([9]) * (w * h)
    woody = bytes([4 * 36 + 6]) * (w * h)
    eng_veg = bytes(VEG + 13 if block(i) else (aa.GROUP_INDEX["silvicultura"] + 1) * 16 + 13 for i in range(w * h))
    assert run(silv, eng_veg, woody)["suggestions"] == []
    d = run(silv, eng_veg, woody, resolve=True)["doubts"]
    assert [(x["from"], x["to"], x["kind"]) for x in d] == [("silvicultura", "vegetacao", "nativa")]
    # Mata que o motor e o Dynamic World confirmam continua sugestão direta.
    eng_mata = bytes(VEG + 13 if block(i) else PAS + 13 for i in range(w * h))
    r = run(pas, eng_mata, woody, resolve=True)
    assert [x["kind"] for x in r["suggestions"]] == ["nativa"] and r["doubts"] == []
    # Divergência sem regra (motor vê lavoura no pasto): só dúvida, nunca sugestão.
    eng_lav = bytes(LAV + 13 if block(i) else PAS + 13 for i in range(w * h))
    r = run(pas, eng_lav, open_dw, resolve=True)
    assert r["suggestions"] == [] and [(x["kind"], x["to"]) for x in r["doubts"]] == [("divergencia", "lavoura")]
    # Imagem insuficiente (motor sem voto confiável): nada vai para sugestão.
    r = run(pas, bytes(w * h), open_dw, stable, resolve=True)
    assert r["engine"]["imagem_insuficiente"] and r["suggestions"] == []
    assert [(x["kind"], x["status"]) for x in r["doubts"]] == [("cobertura", "ia"), ("pomar", "incerto")]


def test_engine_expression_trains_on_stable_mapbiomas_pixels():
    expr = area_check._engine_expression(2024, (-43.5, -13.97, -43.44, -13.92), "projects/x/mb", "classification_2024")
    calls = [v["functionInvocationValue"] for v in expr["values"].values()]
    names = [c["functionName"] for c in calls]
    for name in ("Classifier.smileRandomForest", "Classifier.train", "Image.stratifiedSample", "Image.classify", "Image.remap"):
        assert name in names
    bands = [c["arguments"]["bandSelectors"]["constantValue"] for c in calls if c["functionName"] == "Image.select"]
    assert ["classification_2020"] in bands and ["classification_2023"] in bands and ["VH_median", "VV_median"] in bands
    # treino por consenso: o Dynamic World (árvore + arbusto) precisa confirmar o rótulo do MapBiomas
    assert ["shrub_and_scrub_mean"] in bands and "Image.gte" in names and "Image.lt" in names
    mask = [c for c in calls if c["functionName"] == "Image.updateMask"]
    assert len(mask) == 1
    remap = next(c for c in calls if c["functionName"] == "Image.remap" and "defaultValue" not in c["arguments"])
    assert 21 not in remap["arguments"]["from"]["constantValue"]  # mosaico fica fora do treino
    to = dict(zip(remap["arguments"]["from"]["constantValue"], remap["arguments"]["to"]["constantValue"]))
    assert to[47] == to[48] == area_check.POMAR and to[39] == aa.GROUP_INDEX["lavoura"] + 1  # citros e manga: pomar; soja: lavoura
    assert "Image.where" not in names  # sem rótulos de pomar inventados (confundiam a Caatinga de beira de rio)
    region = next(c for c in calls if c["functionName"] == "GeometryConstructors.Polygon")
    ring = region["arguments"]["coordinates"]["constantValue"][0]
    assert ring[0][0] < -43.5 - 0.02  # treina numa janela maior que o imóvel


def test_check_route(area_app, monkeypatch):
    _fake_check(monkeypatch)
    real_eng = area_check._fetch_engine
    monkeypatch.setattr(area_check, "_fetch_engine",
                        lambda *a, version=1, sources=frozenset(), **k: real_eng(*a, version=1))
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    body = area_app.post("/sisgeo/conferir", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE), "motor": "1"}).json()
    assert body["ok"] and len(body["data"]["suggestions"]) == 2 and body["data"]["engine"]["agreement_pct"]
    seen = []
    real = area_check.check_land_use
    monkeypatch.setattr(area_check, "check_land_use", lambda g, version=1, *a: seen.append(version) or real(g, version, *a))
    assert area_app.post("/sisgeo/conferir", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).json()["ok"]
    assert seen == [5]  # o motor 5 é o motor principal padrão do SiSGeo
    assert area_app.post("/sisgeo/conferir", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE), "motor": "4"}).json()["ok"]
    assert seen == [5, 4]  # motores anteriores preservados
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/conferir", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403


def test_engine_4_falls_back_to_engine_1(monkeypatch):
    """Se o motor 4 quebrar no Earth Engine, a conferência sai pelo motor 1 marcada como reserva."""
    _fake_check(monkeypatch)
    real = area_check._fetch_engine

    def flaky(*a, version=1, **k):
        if version == 4:
            raise RuntimeError("Earth Engine fora do ar")
        return real(*a, version=version, **k)

    monkeypatch.setattr(area_check, "_fetch_engine", flaky)
    out = area_check.check_land_use(SQUARE, version=4)
    assert out["engine"]["reserva"] and len(out["suggestions"]) == 2
    monkeypatch.setattr(area_check, "_fetch_engine", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("fora")))
    with pytest.raises(RuntimeError):
        area_check.check_land_use(SQUARE, version=1)  # o motor 1 não tem reserva: o erro chega à rota (502)


def test_legend_separates_annual_and_perennial_crops(monkeypatch):
    """Soja/milho/cana (MapBiomas 39, 19, 20) = Lavoura anual; café/citros/outras perenes (46, 47, 48) = Lavoura perene."""
    key = lambda code: aa.GROUPS[aa._MB_TO_GROUP[code]]["key"]  # noqa: E731
    assert {key(c) for c in (18, 19, 20, 39, 40, 41, 62)} == {"lavoura"}
    assert {key(c) for c in (35, 36, 46, 47, 48)} == {"lavoura_perene"}
    _fake_check(monkeypatch)
    step = aa.MAPBIOMAS_STEP

    def read(west, south, east, north):
        col0, col1 = math.floor(west / step), math.ceil(east / step)
        row0, row1 = math.floor(-north / step), math.ceil(-south / step)
        width, height = col1 - col0, row1 - row0
        grid = bytearray(39 if (i % width) < width // 2 else 47 for i in range(width * height))
        return grid, width, height, col0 * step, -row0 * step, step, 2024, "10"

    monkeypatch.setattr(aa, "_read_mapbiomas", read)
    aa._READ_CACHE.clear()
    classes = {c["key"]: c for c in aa.analyze_land_use(SQUARE)["classes"]}
    assert classes["lavoura"]["name"] == "Lavoura anual" and classes["lavoura_perene"]["name"] == "Lavoura perene"
    assert classes["lavoura"]["color"] != classes["lavoura_perene"]["color"]
    assert 40 < classes["lavoura"]["share"] < 60 and 40 < classes["lavoura_perene"]["share"] < 60


def test_clients_and_properties_are_registered_and_open_on_the_map(area_app, monkeypatch):
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana"}).status_code == 403
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]

    bad = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana", "document": "123"})
    assert bad.status_code == 422 and "CPF" in bad.json()["message"]
    client = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza", "document": "123.456.789-09"}).json()
    assert client["ok"] and client["data"]["clients"][0]["document_label"] == "123.456.789-09"
    cid = client["id"]

    assert area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": " "}).status_code == 422
    kml = (b'<kml xmlns="http://www.opengis.net/kml/2.2"><Placemark><Polygon><outerBoundaryIs><LinearRing><coordinates>'
           + " ".join(f"{x},{y}" for x, y in SQUARE["coordinates"][0]).encode() + b"</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark></kml>")
    saved = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Fazenda Boa Vista", "client_id": str(cid), "location": "Malhada · BA"},
                          files={"arquivo": ("mapa.kml", kml, "application/vnd.google-earth.kml+xml")}).json()
    prop = saved["data"]["properties"][0]
    assert prop["has_geometry"] and prop["client_name"] == "Ana Souza" and 99 < prop["area_ha"] < 101.5

    bare = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Sítio Sem Mapa"}).json()
    bare_id = next(p["id"] for p in bare["data"]["properties"] if p["name"] == "Sítio Sem Mapa")
    none = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "imovel", "imovel_id": str(bare_id)})
    assert none.status_code == 422 and "ainda não tem perímetro" in none.json()["message"]

    opened = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "imovel", "imovel_id": str(prop["id"])}).json()["data"]
    assert opened["label"] == "Fazenda Boa Vista" and opened["property_id"] == prop["id"] and opened["client_id"] == cid

    page = area_app.get("/sisgeo?mapa=1").text
    assert 'data-aa-mode="imovel"' in page and "Fazenda Boa Vista · Ana Souza" in page and "(sem perímetro)" in page
    listing = area_app.get("/sisgeo/imoveis")
    assert listing.status_code == 200 and "Fazendas cadastradas" in listing.text and "Fazenda Boa Vista" in listing.text

    gone = area_app.post(f"/sisgeo/clientes/{cid}/excluir", data={"csrf_token": csrf}).json()
    assert gone["ok"] and gone["data"]["properties"][0]["client_id"] in (None, cid) and not gone["data"]["clients"]


def test_ccir_and_ibama_pdfs_are_attached_replaced_and_downloaded_by_the_owner(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza", "document": "123.456.789-09"}).json()["id"]
    pid = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Fazenda Boa Vista", "client_id": str(cid)}).json()["id"]
    for content in (b"%PDF-1.4 primeiro", b"%PDF-1.4 segundo"):
        pdf = {"arquivo": ("certidao.pdf", content, "application/pdf")}
        sent = area_app.post(f"/sisgeo/imoveis/{pid}/ccir/upload", data={"csrf_token": csrf}, files=pdf)
        assert sent.status_code == 200 and sent.json()["data"]["uploaded_at"]
        assert area_app.get(f"/sisgeo/imoveis/{pid}/ccir/pdf").content == content
        sent = area_app.post("/sisgeo/ibama/cne/upload", data={"csrf_token": csrf, "client_id": str(cid)}, files=pdf)
        assert sent.status_code == 200 and sent.json()["data"]["has_pdf"]
        assert area_app.get(f"/sisgeo/clientes/{cid}/ibama/cne/pdf").content == content
    assert '"ccir_doc"' in area_app.get("/sisgeo/imoveis").text
    refused = area_app.post(f"/sisgeo/imoveis/{pid}/ccir/upload", data={"csrf_token": csrf}, files={"arquivo": ("foto.png", b"PNG", "image/png")})
    assert refused.status_code == 422 and "PDF" in refused.json()["message"]
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post(f"/sisgeo/imoveis/{pid}/ccir/upload", data={"csrf_token": csrf}, files=pdf).status_code == 403
    assert area_app.get(f"/sisgeo/imoveis/{pid}/ccir/pdf").status_code == 403


def test_itr_certificate_is_attached_replaced_and_downloaded_by_the_owner(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    pid = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Fazenda Boa Vista", "itr_number": "2P39A1SE"}).json()["id"]
    from test_document_reader import CND_ITR, make_pdf

    real = make_pdf(CND_ITR)
    for content in (b"%PDF-1.4 primeiro", real):
        pdf = {"arquivo": ("certidao.pdf", content, "application/pdf")}
        sent = area_app.post(f"/sisgeo/imoveis/{pid}/cnd-itr/upload", data={"csrf_token": csrf}, files=pdf)
        assert sent.status_code == 200
        assert area_app.get(f"/sisgeo/imoveis/{pid}/cnd-itr/pdf").content == content
    assert sent.json()["data"]["doc_number"] == "A1B2.3C4D.5E6F.7081" and sent.json()["data"]["year_ref"] == "03/05/2027"
    assert sent.json()["data"]["file_name"] == "cnd_itr_2P39A1SE.pdf"  # os CIB novos têm letras
    assert '"cnd_itr_doc"' in area_app.get("/sisgeo/imoveis").text
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post(f"/sisgeo/imoveis/{pid}/cnd-itr/upload", data={"csrf_token": csrf}, files=pdf).status_code == 403
    assert area_app.get(f"/sisgeo/imoveis/{pid}/cnd-itr/pdf").status_code == 403


def test_sisgeo_header_is_on_every_page_but_the_map_and_the_files_have_no_technical_text(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    pid = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Fazenda Boa Vista"}).json()["id"]
    for path in ("/sisgeo/clientes", "/sisgeo/imoveis", "/sisgeo/imoveis/novo", "/sisgeo/laudos", "/sisgeo/acessos", f"/sisgeo/imoveis/{pid}/glebas"):
        page = area_app.get(path).text
        assert page.count('class="tp"') == 1 and "data-tp-busca" in page and "data-ax-rec" in page, path
        assert page.count("<h1") <= 1, path
    new_map = area_app.get("/sisgeo?mapa=1").text
    assert 'class="tp"' not in new_map and "data-ax-rec" in new_map
    for name in ("area_records.js", "sisgeo_certidoes.js"):  # a tela fala a língua do cliente
        js = open(f"app/static/js/{name}", encoding="utf-8").read()
        assert not any(term in js for term in ("Infosimples", "PAMGIA", "LGPD", "em cache", "0 créditos"))


def test_client_has_a_page_with_only_their_own_properties(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]

    def save(path, **data):
        return area_app.post(path, data={"csrf_token": csrf, **data}).json()["id"]

    ana, rui = save("/sisgeo/clientes/salvar", name="Ana Prado"), save("/sisgeo/clientes/salvar", name="Rui Lemos")
    farm = save("/sisgeo/imoveis/salvar", name="Fazenda da Ana", client_id=str(ana))
    save("/sisgeo/imoveis/salvar", name="Fazenda do Rui", client_id=str(rui))
    save("/sisgeo/imoveis/salvar", name="Fazenda Sem Dono")
    page = area_app.get(f"/sisgeo/clientes/{ana}/imoveis")
    data = json.loads(page.text.split('id="ri-data">', 1)[1].split("</script>", 1)[0])
    assert [p["id"] for p in data["properties"]] == [farm] and data["owner"]["name"] == "Ana Prado"
    assert "Fazenda do Rui" not in page.text and "Fazenda Sem Dono" not in page.text
    assert "data-ri-f-client" not in page.text  # página própria, não a lista geral filtrada
    assert f'href="/sisgeo/clientes?ficha={ana}"' in page.text and f"/sisgeo/imoveis/novo?cliente={ana}" in page.text
    # laudos: a mesma página, só com os dele
    from app.models.area_record import AreaSavedReport

    db = next(area_app.app.dependency_overrides[get_db]())
    for number, owner, farm_name in (("2026-0001", ana, "Fazenda da Ana"), ("2026-0002", rui, "Fazenda do Rui")):
        db.add(AreaSavedReport(organization_id=1, created_by=ADMIN, client_id=owner, number=number, property_name=farm_name, pdf=b"%PDF"))
    db.commit()
    reports = area_app.get(f"/sisgeo/clientes/{ana}/laudos")
    listed = json.loads(reports.text.split('id="ri-data">', 1)[1].split("</script>", 1)[0])["reports"]
    assert [r["number"] for r in listed] == ["2026-0001"] and "2026-0002" not in reports.text
    assert "Só os laudos de Ana Prado" in reports.text and "data-ri-f-client" not in reports.text
    assert area_app.get("/sisgeo/clientes/9999/laudos", follow_redirects=False).headers["location"] == "/sisgeo/clientes"
    # semoventes: já é só do cliente; vindo da ficha, o menu continua em Clientes e a volta é para ela
    herd = area_app.get(f"/sisgeo/clientes/{ana}/semoventes?de=cliente").text
    assert "Fazenda da Ana" in herd and "Fazenda do Rui" not in herd and f'href="/sisgeo/clientes?ficha={ana}"' in herd
    assert area_app.get("/sisgeo/clientes/9999/imoveis", follow_redirects=False).headers["location"] == "/sisgeo/clientes"
    assert f"/sisgeo/clientes/{ana}/imoveis?imovel={farm}" in area_app.get(f"/sisgeo/imoveis/{farm}/glebas?de=cliente").text
    assert f'"/sisgeo/imoveis?imovel={farm}"' in area_app.get(f"/sisgeo/imoveis/{farm}/glebas").text


def test_property_registry_fields_are_saved_and_edited_by_parts(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza", "document": "123.456.789-09"}).json()["id"]
    page = area_app.get(f"/sisgeo/imoveis/novo?cliente={cid}")
    assert page.status_code == 200 and "Novo imóvel" in page.text and "Ana Souza" in page.text

    data = {"csrf_token": csrf, "name": "Fazenda Água Limpa", "client_id": str(cid), "location": "Piatã, BA", "car_number": "BA-2924306-ABC", "declared_area_ha": "1.186,40",
            "ccir_number": "000.1", "itr_number": "0.2", "registration": "1.234", "registry_office": "Registro de Piatã", "legal_reserve_ha": "37,30", "app_ha": "",
            "activities": "pecuaria,agricultura,invalida", "geometry": json.dumps(SQUARE), "geometry_from": "car"}
    saved = area_app.post("/sisgeo/imoveis/salvar", data=data).json()
    prop = saved["data"]["properties"][0]
    assert saved["id"] == prop["id"] and prop["has_geometry"] and prop["geometry_source"] == "CAR (SICAR)" and 99 < prop["area_ha"] < 101.5
    assert (prop["total_area_ha"], prop["legal_reserve_ha"], prop["app_ha"]) == (1186.4, 37.3, None)
    assert prop["activities"] == "agricultura,pecuaria" and prop["activities_label"] == "Café e lavoura e Pecuária de corte"

    # a gaveta de registros manda só os campos dela: o resto do cadastro fica como estava, e vazio apaga
    edited = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "id": str(prop["id"]), "ccir_number": "000.9", "itr_number": ""}).json()["data"]["properties"][0]
    assert edited == {**prop, "ccir_number": "0009", "itr_number": ""}  # CCIR só com os números

    # salvar a análise de novo também não apaga os registros
    again = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE), "name": "Fazenda Água Limpa", "client_id": str(cid), "imovel_id": str(prop["id"])}).json()
    assert again["data"]["properties"][0]["registry_office"] == "Registro de Piatã"

    bad = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "id": str(prop["id"]), "legal_reserve_ha": "abc"})
    assert bad.status_code == 422 and "reserva legal" in bad.json()["message"]
    assert area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "id": str(prop["id"]), "name": " "}).status_code == 422
    center = area_app.get("/sisgeo/municipios", params={"uf": "BA", "cidade": "Piatã"}).json()["center"]
    assert -14 < center[0] < -12 and -43 < center[1] < -41


def test_report_shows_only_the_registry_data_left_on(area_app, monkeypatch):
    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    meta = {"number": "2026-0001", "code": "ABCD-2345", "issued": "13/12/2026", "issued_long": "13 de dezembro de 2026", "month_label": "Dezembro de 2026", "verify_url": "https://x"}
    payload = _laudo_payload()
    on = {"cliente": "João da Silva", "documento": "12345678909", "car_number": "BA-2920205-ABC", "ccir": "000.1", "matricula": "1.234", "cartorio": "Registro de Piatã", "reserva_legal_ha": 37.3}
    payload["form"]["cadastro"] = on

    def second_page(p):
        return _pages(ar.build_pdf(ar.build_summary(p), meta, uso=p["uso"], relevo=p["relevo"], geometry=p["perimeter"]["geometry"], fetcher=lambda z, t: {}))[1]

    text = second_page(payload)
    for expected in ("João da Silva · 123.456.789-09", "BA-2920205-ABC", "000.1", "1.234", "Registro de Piatã", "37,30 ha", "informados no cadastro do imóvel"):
        assert expected in text
    payload["form"]["cadastro"] = {"cliente": "João da Silva"}
    text = second_page(payload)
    assert "João da Silva" in text and "123.456" not in text and "BA-2920205-ABC" not in text

    # o CPF sai no PDF, mas não fica no resumo que a página pública de verificação usa
    from app.models.area_report import AreaReport

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    payload["form"].update({"cadastro": on, "salvar": True, "cadastrar_imovel": True, "dados_imovel": {"ccir_number": "000.1", "legal_reserve_ha": 37.3, "notes": "x"}})
    assert _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(payload)}).status_code == 200
    db = next(area_app.app.dependency_overrides[get_db]())
    assert "cadastro" not in db.query(AreaReport).one().summary
    page = area_app.get("/sisgeo/imoveis").text
    prop = json.loads(page.split('id="ri-data">')[1].split("</script>")[0])["properties"][0]
    assert prop["ccir_number"] == "0001" and prop["legal_reserve_ha"] == 37.3 and prop["notes"] == ""


def test_report_waits_in_the_queue_and_is_built_one_at_a_time(area_app, monkeypatch):
    """O pedido responde na hora com a posição; a fila monta um laudo por vez, em ordem, e a tela acompanha."""
    from app.services import area_report_jobs as rj

    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    data = {"csrf_token": csrf, "dados": json.dumps(_laudo_payload())}
    asked = [area_app.post("/sisgeo/laudo", data=data) for _ in range(3)]
    assert all(r.status_code == 202 for r in asked)
    jobs = [r.json()["pedido"] for r in asked]
    assert [j["posicao"] for j in jobs] == [1, 2, 3] and jobs[2]["estimativa_s"] > jobs[0]["estimativa_s"]
    assert jobs[0]["status"] == "na_fila" and jobs[0]["imovel"] == "Fazenda Teste"
    limit = area_app.post("/sisgeo/laudo", data=data)
    assert limit.status_code == 429 and "fila" in limit.json()["message"]

    running, peak, order = 0, 0, []

    def runner(source, target, stage, timeout):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        order.append(json.loads(source.read_text())["meta"]["number"])
        try:
            return _inline_runner(source, target, stage, timeout)
        finally:
            running -= 1

    assert rj.tick(area_app.sessions, runner=runner) == 3
    year = order[0].split("-")[0]
    assert peak == 1 and order == [f"{year}-0001", f"{year}-0002", f"{year}-0003"]
    status = area_app.get(f"/sisgeo/laudo/pedido/{jobs[1]['id']}").json()["pedido"]
    assert status["status"] == "pronto" and status["numero"] == f"{year}-0002" and status["progresso"] == 100
    pdf = area_app.get(f"/sisgeo/laudo/pedido/{jobs[1]['id']}/pdf")
    assert pdf.content.startswith(b"%PDF") and pdf.headers["x-laudo"] == f"{year}-0002"

    # pedido de outra pessoa não aparece
    other = area_app.post("/test-session", params={"email": OTHER}).json()
    assert area_app.get(f"/sisgeo/laudo/pedido/{jobs[1]['id']}").status_code in (403, 404)


def test_report_failure_keeps_the_data_and_retry_uses_the_same_number(area_app, monkeypatch):
    from app.models.area_report_job import AreaReportJob
    from app.services import area_report_jobs as rj

    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    job = area_app.post("/sisgeo/laudo", data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())}).json()["pedido"]["id"]
    rj.tick(area_app.sessions, runner=lambda *a: 1)  # o processo cai duas vezes: uma nova tentativa sozinha, depois erro
    failed = area_app.get(f"/sisgeo/laudo/pedido/{job}").json()["pedido"]
    assert failed["status"] == "erro" and failed["pode_tentar"] and "tentar de novo" in failed["mensagem"]
    number = failed["numero"]
    assert area_app.get(f"/sisgeo/laudo/pedido/{job}/pdf").status_code == 404
    assert area_app.post(f"/sisgeo/laudo/pedido/{job}/cancelar", data={"csrf_token": csrf}).status_code == 409

    again = area_app.post(f"/sisgeo/laudo/pedido/{job}/tentar", data={"csrf_token": csrf}).json()
    assert again["ok"] and again["pedido"]["status"] == "na_fila"
    rj.tick(area_app.sessions, runner=_inline_runner)
    done = area_app.get(f"/sisgeo/laudo/pedido/{job}").json()["pedido"]
    assert done["status"] == "pronto" and done["numero"] == number
    with area_app.sessions() as db:
        row = db.get(AreaReportJob, job)
        assert row.payload is None and row.elapsed_s is not None  # os dados saem quando o laudo fica pronto


def test_report_can_be_canceled_only_before_it_starts(area_app, monkeypatch):
    from app.services import area_report_jobs as rj

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    job = area_app.post("/sisgeo/laudo", data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())}).json()["pedido"]["id"]
    assert area_app.post(f"/sisgeo/laudo/pedido/{job}/cancelar", data={"csrf_token": "x"}).status_code == 403
    assert area_app.post(f"/sisgeo/laudo/pedido/{job}/cancelar", data={"csrf_token": csrf}).json()["ok"]
    assert area_app.get(f"/sisgeo/laudo/pedido/{job}").json()["pedido"]["status"] == "cancelado"
    assert rj.tick(area_app.sessions, runner=lambda *a: 1 / 0) == 0  # nada para montar


def test_stuck_report_returns_to_the_queue_after_a_restart(area_app):
    from datetime import datetime, timedelta, timezone

    from app.models.area_report_job import AreaReportJob
    from app.services import area_report_jobs as rj

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    job = area_app.post("/sisgeo/laudo", data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())}).json()["pedido"]["id"]
    assert rj.claim_next(area_app.sessions) == job
    with area_app.sessions() as db:
        db.get(AreaReportJob, job).deadline_at = datetime.now(timezone.utc) - timedelta(minutes=5)
        db.commit()
    rj.recover(area_app.sessions)
    assert area_app.get(f"/sisgeo/laudo/pedido/{job}").json()["pedido"]["status"] == "na_fila"


def test_report_is_saved_by_farm_and_client_and_reopens(area_app, monkeypatch):
    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza"}).json()["id"]

    plain = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())})
    assert plain.status_code == 200 and "x-laudo-salvo" not in plain.headers

    payload = _laudo_payload()
    payload["form"].update({"salvar": True, "cliente_id": str(cid), "cadastrar_imovel": True})
    kept = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(payload)})
    assert kept.status_code == 200 and kept.headers["x-laudo-salvo"] and kept.headers["x-imovel"]
    rid, pid = kept.headers["x-laudo-salvo"], kept.headers["x-imovel"]

    again = _laudo_payload(relevo=False)
    again["form"].update({"salvar": True, "imovel_id": pid})
    second = _laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(again)})
    assert second.headers.get("x-imovel") == pid  # mesmo imóvel, sem cadastrar outro

    page = area_app.get("/sisgeo/laudos")
    data = json.loads(page.text.split('<script type="application/json" id="ri-data">')[1].split("</script>")[0])
    assert len(data["reports"]) == 2 and len(data["properties"]) == 1
    assert {r["client_name"] for r in data["reports"]} == {"Ana Souza"} and data["properties"][0]["reports"] == 2
    assert data["properties"][0]["has_geometry"] and data["properties"][0]["car_number"] == "BA-2920205-ABC"

    pdf = area_app.get(f"/sisgeo/laudos/{rid}/pdf")
    assert pdf.status_code == 200 and pdf.content.startswith(b"%PDF") and "attachment" in pdf.headers["content-disposition"]
    assert "inline" in area_app.get(f"/sisgeo/laudos/{rid}/pdf?ver=1").headers["content-disposition"]
    reopened = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "laudo", "laudo_id": rid}).json()["data"]
    assert reopened["label"] == "Fazenda Teste" and str(reopened["property_id"]) == pid and reopened["client_id"] == cid

    assert area_app.post(f"/sisgeo/laudos/{rid}/excluir", data={"csrf_token": csrf}).json()["ok"]
    assert area_app.get(f"/sisgeo/laudos/{rid}/pdf").status_code == 404


def test_analysis_is_saved_with_client_without_report(area_app):
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    shape = json.dumps(aa.normalize_geometry(SQUARE))

    bad = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": "{}", "name": "X"})
    assert bad.status_code == 422
    assert area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": " "}).status_code == 422

    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza", "phone": "(77) 99999-1234"}).json()["id"]
    first = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": "Fazenda do CAR", "client_id": str(cid),
                                                       "car_number": "BA-2907103-XYZ", "location": "Carinhanha · BA", "source": "CAR (SICAR)"}).json()
    prop = first["data"]["properties"][0]
    assert first["ok"] and prop["id"] == first["id"] and prop["client_name"] == "Ana Souza" and prop["has_geometry"]
    assert prop["car_number"] == "BA-2907103-XYZ" and 99 < prop["area_ha"] < 101.5

    other = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Bruno"}).json()["id"]
    again = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": "Fazenda do CAR", "client_id": str(other),
                                                       "imovel_id": str(first["id"])}).json()
    assert again["id"] == first["id"] and len(again["data"]["properties"]) == 1
    assert again["data"]["properties"][0]["client_name"] == "Bruno" and again["data"]["properties"][0]["car_number"] == "BA-2907103-XYZ"



def test_sisgeo_only_access_is_created_by_admin_and_opens_only_sisgeo(area_app):
    import re as _re

    from app.core.deps import get_current_user_api
    from app.core.security import create_access_token, verify_password
    from app.services import sisgeo_access
    from app.services.user_preferences import merge_user_preferences

    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.get("/sisgeo/acessos").status_code in (302, 303)
    assert area_app.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Teste", "email": "t@x.com"}).status_code == 403

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    page = area_app.get("/sisgeo/acessos")
    assert page.status_code == 200 and "Quem entra por aqui usa só o SiSGeo" in page.text
    assert 'href="/sisgeo/acessos"' in area_app.get("/sisgeo/imoveis").text
    bad = area_app.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Teste", "email": OTHER})
    assert bad.status_code == 422 and "já tem acesso" in bad.json()["message"]
    made = area_app.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Visitante Geo", "email": " Geo@Exemplo.com "}).json()
    assert made["ok"] and made["login"] == "geo@exemplo.com" and _re.fullmatch(r"geo[2-9]{4}", made["password"])
    assert made["users"][0]["name"] == "Visitante Geo" and made["users"][0]["active"]

    db = next(area_app.app.dependency_overrides[routes.get_db]())
    guest = db.query(User).filter(User.email == "geo@exemplo.com").one()
    assert verify_password(made["password"], guest.hashed_password) and guest.organization_id == 1 and not guest.is_admin
    assert sisgeo_access.is_sisgeo_only(guest)
    _, prefs = merge_user_preferences(guest, {"density": "compact"})  # mudar preferências não tira a trava
    guest.preferences_json = prefs
    assert sisgeo_access.is_sisgeo_only(guest)
    db.commit()
    with pytest.raises(routes.HTTPException) as api_block:
        get_current_user_api(create_access_token(guest.email), db)
    assert api_block.value.status_code == 403
    db.close()

    csrf = area_app.post("/test-session", params={"email": "geo@exemplo.com"}).json()["csrf_token"]
    assert area_app.get("/sisgeo").headers["location"] == "/sisgeo/clientes"
    home = area_app.get("/sisgeo/clientes")
    assert home.status_code == 200 and 'href="/logout?porta=sisgeo"' in home.text and "Voltar ao SiSFarm" not in home.text
    # No perfil do menu, quem só tem o SiSGeo vê o modo escuro e Sair, sem páginas que não abrem para ele.
    assert "data-sf-theme-toggle" in home.text and 'href="/meu-perfil"' not in home.text and 'href="/minha-assinatura"' not in home.text
    assert 'href="/sisgeo/acessos"' not in home.text
    assert area_app.get("/sisgeo/laudos").status_code == 200
    assert area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Cliente do visitante"}).json()["ok"]
    for path in ("/dashboard", "/perfil", "/sisgeo-falsa"):
        out = area_app.get(path)
        if out.status_code in (302, 303):
            assert out.headers["location"] == "/sisgeo"
    assert area_app.get("/dashboard").headers.get("location") == "/sisgeo"
    assert area_app.get("/sisgeo/acessos").status_code in (302, 303)
    assert sisgeo_access.path_allowed("/sisgeo/laudos") and not sisgeo_access.path_allowed("/sisgeo-x")
    assert not sisgeo_access.path_allowed("/dashboard") and sisgeo_access.path_allowed("/logout")

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    uid = made["id"]
    reset = area_app.post(f"/sisgeo/acessos/{uid}/senha", data={"csrf_token": csrf}).json()
    assert reset["ok"] and reset["password"].startswith("geo")
    blocked = area_app.post(f"/sisgeo/acessos/{uid}/bloquear", data={"csrf_token": csrf}).json()
    assert blocked["users"][0]["active"] is False
    assert area_app.post("/sisgeo/acessos/1/bloquear", data={"csrf_token": csrf}).status_code == 422  # o dono não é acesso provisório


def test_each_sisgeo_user_sees_only_what_they_created(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    guest = area_app.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Visitante", "email": "geo@exemplo.com"}).json()
    shape = json.dumps(aa.normalize_geometry(SQUARE))
    mine_c = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Cliente do dono"}).json()["id"]
    mine_p = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": "Fazenda do dono", "client_id": str(mine_c)}).json()["id"]

    csrf = area_app.post("/test-session", params={"email": guest["login"]}).json()["csrf_token"]
    page = area_app.get("/sisgeo/imoveis").text
    assert "Fazenda do Dono" not in page and "Cliente do dono" not in page
    assert "Fazenda do Dono" not in area_app.get("/sisgeo?mapa=1").text
    # não consegue usar, ligar nem apagar o que é do outro
    assert area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "imovel", "imovel_id": str(mine_p)}).status_code == 422
    assert area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": "X", "client_id": str(mine_c)}).status_code == 422
    linked = area_app.post("/sisgeo/salvar", data={"csrf_token": csrf, "geometry": shape, "name": "Fazenda do visitante"}).json()
    assert [p["name"] for p in linked["data"]["properties"]] == ["Fazenda do Visitante"] and linked["data"]["clients"] == []
    area_app.post(f"/sisgeo/imoveis/{mine_p}/excluir", data={"csrf_token": csrf})
    area_app.post(f"/sisgeo/clientes/{mine_c}/excluir", data={"csrf_token": csrf})

    area_app.post("/test-session", params={"email": ADMIN})
    page = area_app.get("/sisgeo/imoveis").text
    assert "Fazenda do Dono" in page and "Cliente do dono" in page and "Fazenda do Visitante" not in page


def test_property_form_lists_municipalities_by_state(area_app):
    area_app.post("/test-session", params={"email": OTHER})
    assert area_app.get("/sisgeo/municipios", params={"uf": "BA"}).status_code == 403
    area_app.post("/test-session", params={"email": ADMIN})
    out = area_app.get("/sisgeo/municipios", params={"uf": "ba"}).json()
    assert out["ok"] and out["uf"] == "BA" and "Carinhanha" in out["municipalities"] and len(out["municipalities"]) > 400
    assert area_app.get("/sisgeo/municipios", params={"uf": "XX"}).json()["municipalities"] == []


def test_engine_v2_adds_two_year_phenology_and_stable_green_sign(monkeypatch):
    bounds = (-43.5, -13.97, -43.44, -13.92)
    v1 = area_check._engine_expression(2024, bounds, "projects/x/mb", "classification_2024")
    v2 = area_check._engine_expression(2024, bounds, "projects/x/mb", "classification_2024", 2)
    calls1 = [v["functionInvocationValue"] for v in v1["values"].values()]
    calls2 = [v["functionInvocationValue"] for v in v2["values"].values()]
    assert "Collection.map" not in [c["functionName"] for c in calls1]  # versão 1 continua igual
    mapped = next(c for c in calls2 if c["functionName"] == "Collection.map")
    fn = mapped["arguments"]["baseAlgorithm"]["functionDefinitionValue"]
    assert fn["argumentNames"] == ["img"] and fn["body"] in v2["values"]
    dates = [c["arguments"]["start"]["constantValue"] for c in calls2 if c["functionName"] == "DateRange"]
    assert "2023-01-01" in dates  # série de 2 anos
    train = next(c for c in calls2 if c["functionName"] == "Classifier.train")
    assert train["arguments"]["inputProperties"]["constantValue"] == area_check.FEATURES_V2
    assert next(c for c in calls1 if c["functionName"] == "Classifier.train")["arguments"]["inputProperties"]["constantValue"] == area_check.FEATURES
    ev = area_check._evidence_expression(2024, bounds, "projects/x/mb", "classification_2024", 2)
    consts = [c["arguments"].get("value", {}).get("constantValue") for c in (v["functionInvocationValue"] for v in ev["values"].values())
              if c["functionName"] == "Image.constant"]
    assert area_check.EV_STABLE in consts and area_check.STABLE_P10 in consts

    # Pasto do MapBiomas em que o motor vê pomar: vira sugestão de pomar com "verde o ano todo" + área já aberta
    # (o pomar novo que não fica tão verde na seca), e não vira só com a área já aberta.
    _fake_check(monkeypatch)
    plot = lambda x, y: 33 <= x < 57 and 33 <= y < 57  # noqa: E731  (pixels de 10 m; células 11–18 são pasto no MapBiomas)
    seen = {}

    def engine(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        seen["engine"] = version
        return bytearray((POM if plot(i % width, i // width) else PAS) + 13 for i in range(width * height))

    def signs(bits):
        def evidence(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
            seen["evidence"] = version
            return bytearray(bits if plot(i % width, i // width) else 0 for i in range(width * height))
        return evidence

    monkeypatch.setattr(area_check, "_fetch_engine", engine)
    monkeypatch.setattr(area_check, "_fetch_evidence", signs(area_check.EV_HISTORY))
    assert not [x for x in area_check.check_land_use(SQUARE, version=2)["suggestions"] if x["kind"] == "pomar"]
    monkeypatch.setattr(area_check, "_fetch_evidence", signs(area_check.EV_STABLE | area_check.EV_HISTORY))
    out = area_check.check_land_use(SQUARE, version=2)
    assert seen == {"engine": 2, "evidence": 2}
    assert out["engine_version"] == 2 and "série de 2 anos" in out["source"] and out["elapsed_s"] >= 0
    pomar = [x for x in out["suggestions"] if x["kind"] == "pomar"]
    assert pomar and pomar[0]["from"] == "pastagem" and pomar[0]["confidence"] == "alta"
    assert area_check.check_land_use(SQUARE, version=9)["engine_version"] == 1



def test_engine_v3_flags_straight_plot_green_all_year_over_pasture(monkeypatch):
    _fake_check(monkeypatch)
    plot = lambda x, y: 33 <= x < 57 and 33 <= y < 57  # noqa: E731  (talhão reto sobre pasto do MapBiomas)
    seen = {}

    def engine(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        seen["engine"] = version
        return bytearray(PAS + 13 for _ in range(width * height))  # o motor não vê pomar

    def evidence(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        seen["evidence"] = version
        bits = area_check.EV_STABLE | area_check.EV_HISTORY
        return bytearray(bits if plot(i % width, i // width) else 0 for i in range(width * height))

    monkeypatch.setattr(area_check, "_fetch_engine", engine)
    monkeypatch.setattr(area_check, "_fetch_evidence", evidence)
    assert not [x for x in area_check.check_land_use(SQUARE)["suggestions"] if x["kind"] == "pomar"]
    out = area_check.check_land_use(SQUARE, version=3)
    assert seen == {"engine": 1, "evidence": 3} and out["engine_version"] == 3
    pomar = [x for x in out["suggestions"] if x["kind"] == "pomar"]
    assert len(pomar) == 1 and pomar[0]["from"] == "pastagem" and pomar[0]["confidence"] == "media"
    assert "verde o ano todo" in pomar[0]["reason"] and "bordas retas" in pomar[0]["reason"]
    expr = area_check._evidence_expression(2024, (-43.5, -13.97, -43.44, -13.92), "projects/x/mb", "classification_2024", 3)
    names = [v["functionInvocationValue"]["functionName"] for v in expr["values"].values()]
    assert "Collection.map" in names and names.count("ImageCollection.reduce") >= 1 and "Reducer.combine" in names


def test_engine_v3_calibration_reports_series_numbers_per_patch(monkeypatch):
    _fake_check(monkeypatch)
    calls = []

    def band(year, width, height, left, top, fine, bounds, name, years):
        calls.append((name, years))
        value = {"ndvi_p10": 0.2, "ndvi_p90": 0.7, "solo_frac": 0.3}[name]  # pasto de sequeiro
        green = {"ndvi_p10": 0.4, "ndvi_p90": 0.55, "solo_frac": 0.0}[name]  # mata do MapBiomas (células 20–25)
        return bytearray(round(250 * (green if 60 <= i % width < 78 and 60 <= i // width < 78 else value)) for i in range(width * height))

    monkeypatch.setattr(area_check, "_fetch_pheno_band", band)
    assert "diag" not in area_check.check_land_use(SQUARE, version=3)
    assert "diag" not in area_check.check_land_use(SQUARE, version=1, diag=True)
    out = area_check.check_land_use(SQUARE, version=3, diag=True)["diag"]
    assert sorted(calls) == [("ndvi_p10", 1), ("ndvi_p90", 1), ("solo_frac", 1)] and out["anos"] == 1
    pasto = next(p for p in out["manchas"] if p["classe"] == "pastagem")
    mata = next(p for p in out["manchas"] if p["classe"] == "vegetacao")
    assert pasto["ha"] > mata["ha"] > 2 and mata["retangular"] > 0.9
    assert pasto["ndvi_p10_med"] == 0.2 and pasto["amplitude_med"] == 0.5 and pasto["verde_ano_todo_pct"] == 0
    assert mata["solo_frac_med"] == 0 and mata["verde_ano_todo_pct"] == 100


def test_engine_v3_signs_only_cells_do_not_swallow_engine_backed_orchards(monkeypatch):
    # Talhão reto que o motor vê como pomar (sobre pasto) encostado num talhão só de sinais, irregular: o primeiro
    # continua sugerido; o segundo cai sozinho e aparece em pomar_descartadas.
    _fake_check(monkeypatch)
    backed = lambda x, y: 33 <= x < 57 and 33 <= y < 57  # noqa: E731
    signs_only = lambda x, y: 57 <= x < 100 and 33 <= y < 33 + (100 - x)  # noqa: E731  (encostado, em triângulo)
    bits_ok = area_check.EV_IRRIGATED | area_check.EV_HISTORY
    bits_stable = area_check.EV_STABLE | area_check.EV_HISTORY

    def engine(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        return bytearray((POM if backed(i % width, i // width) else PAS) + 13 for i in range(width * height))

    def evidence(year, width, height, left, top, fine, bounds, mb_image, mb_band, version=1):
        out = bytearray(width * height)
        for i in range(width * height):
            x, y = i % width, i // width
            out[i] = bits_ok if backed(x, y) else bits_stable if signs_only(x, y) else 0
        return out

    monkeypatch.setattr(area_check, "_fetch_engine", engine)
    monkeypatch.setattr(area_check, "_fetch_evidence", evidence)
    out = area_check.check_land_use(SQUARE, version=3)
    pomar = [x for x in out["suggestions"] if x["kind"] == "pomar"]
    assert len(pomar) == 1 and pomar[0]["confidence"] == "alta" and 5 < pomar[0]["hectares"] < 7.5
    assert out["engine"]["pomar_descartadas"] and out["engine"]["pomar_descartadas"][0]["retangular"] < area_check.RECT_MIN


def test_engine_v5_expression_sampling_fallbacks_and_super_admin_gate(area_app, monkeypatch):
    bounds = (-43.73, -14.10, -43.67, -14.07)
    calls = lambda expr: [v["functionInvocationValue"] for v in expr["values"].values()]  # noqa: E731

    # 1) Expressão padrão do Motor 5: AlphaEarth 64D + irrigação/ciclos + CanopyHeight 10 m + SVM RBF + Cosseno
    v5_rbf = area_check._engine_expression(2025, bounds, "projects/x/mb", "classification_2025", 5,
                                           sources=frozenset(area_check.V5_SOURCES))
    c_rbf = calls(v5_rbf)
    fn_names = [c["functionName"] for c in c_rbf]
    assert "Classifier.libsvm" in fn_names and "Classifier.minimumDistance" in fn_names
    assert "Classifier.smileRandomForest" not in fn_names
    assert "Image.reduceNeighborhood" not in fn_names  # sem kernel sobre CanopyHeight de 1 m (evita erro 503)
    svm_call = next(c for c in c_rbf if c["functionName"] == "Classifier.libsvm")
    assert svm_call["arguments"]["kernelType"]["constantValue"] == "RBF"
    cos_call = next(c for c in c_rbf if c["functionName"] == "Classifier.minimumDistance")
    assert cos_call["arguments"]["metric"]["constantValue"] == "cosine"
    train_calls = [c for c in c_rbf if c["functionName"] == "Classifier.train"]
    assert len(train_calls) == 2
    input_props = train_calls[0]["arguments"]["inputProperties"]["constantValue"]
    assert len(input_props) == 67 and input_props[0] == "emb00" and "irrigacao" in input_props and "dossel" in input_props
    ids = [c["arguments"].get("id", {}).get("constantValue") for c in c_rbf]
    assert area_check.EMB_ASSET in ids and area_check.CH_ASSET in ids and area_check.MB_AGRO_IRRIGATION in ids

    # 2) Variante experimental SVM Linear (?fontes=svm_lin)
    v5_lin = area_check._engine_expression(2024, bounds, "projects/x/mb", "classification_2024", 5,
                                           sources=frozenset({*area_check.V5_SOURCES, "svm_lin"}))
    svm_lin_call = next(c for c in calls(v5_lin) if c["functionName"] == "Classifier.libsvm")
    assert svm_lin_call["arguments"]["kernelType"]["constantValue"] == "LINEAR"

    # 3) Amostragem adaptativa para imóveis pequenos, alongados e grandes
    small_m, small_scale, small_pts, small_ts = area_check._v5_sampling_params((-43.50, -14.00, -43.49, -13.99))
    assert small_m == area_check.TRAIN_MARGIN_DEG and small_scale == 10 and small_pts == area_check.V5_TRAIN_POINTS and small_ts == 8
    elong_m, elong_scale, _, elong_ts = area_check._v5_sampling_params((-43.80, -14.01, -43.62, -14.00))
    assert 0.015 <= elong_m < area_check.TRAIN_MARGIN_DEG and elong_scale in (10, 20) and elong_ts >= 8
    huge_m, huge_scale, huge_pts, huge_ts = area_check._v5_sampling_params((-44.00, -14.30, -43.75, -14.05))
    assert huge_m >= 0.015 and huge_scale == 30 and huge_pts == 220 and huge_ts == 12

    # 4) Plano B do Motor 5 quando falta CanopyHeight ou AlphaEarth (recua para composições ópticas/radar)
    seen = []

    def compute(expression, width, height, left, top, step, what):
        text = json.dumps(expression)
        seen.append(("ch" if area_check.CH_ASSET in text else "") + ("emb" if area_check.EMB_ASSET in text else ""))
        if area_check.CH_ASSET in text:
            raise area_check.aa.AreaAnalysisError("ImageCollection.load: ImageCollection asset 'CanopyHeight' not found")
        if area_check.EMB_ASSET in text:
            raise area_check.aa.AreaAnalysisError("Image.select: Band pattern 'A00' was applied to an Image with no bands.")
        assert "ndvi_seca" in text  # recuou automaticamente para composições Sentinel-2/Sentinel-1
        return bytearray(width * height)

    monkeypatch.setattr(area_check, "_compute", compute)
    out = area_check._fetch_engine(2024, 2, 2, -43.73, -14.07, 0.001, bounds, "projects/x/mb", "classification_2024", 5,
                                   sources=frozenset(area_check.V5_SOURCES))
    assert seen == ["chemb", "emb", ""] and set(out.dropped) == {"ch", "emb"}

    # 5) Metadados de concordância discreta (nunca probabilidade calibrada) + MultiPolygon
    _fake_check(monkeypatch)
    real_engine = area_check._fetch_engine

    def v5_engine(year, width, height, left, top, fine, b, mb_image, mb_band, version=1, sources=frozenset()):
        base = real_engine(year, width, height, left, top, fine, b, mb_image, mb_band, version=1)
        if version != 5:
            return base
        assert "emb" in sources and "ch" in sources
        # Alterna concordância (score 13) e divergência (score 6) para medir classifier_agreement_pct
        return bytearray((v // 16) * 16 + (area_check.V5_AGREE_SCORE if i % 4 else area_check.V5_DISAGREE_SCORE)
                         for i, v in enumerate(base))

    monkeypatch.setattr(area_check, "_fetch_engine", v5_engine)
    multi = {
        "type": "MultiPolygon",
        "coordinates": [
            SQUARE["coordinates"],
            [[[-43.449, -13.95], [-43.445, -13.95], [-43.445, -13.946], [-43.449, -13.946], [-43.449, -13.95]]],
        ],
    }
    res5 = area_check.check_land_use(multi, version=5, sources=["svm_lin"])
    assert res5["engine_version"] == 5
    assert res5["engine"]["classifier"] == "svm_lin"
    assert res5["engine"]["auxiliary_classifier"] == "cosine_minimum_distance"
    assert res5["engine"]["calibrated_probability"] is False
    assert res5["engine"]["agreement_metric"] == "concordancia_discreta_entre_classificadores"
    assert set(res5["engine"]["fontes"]) == {"agro", "ch", "emb"}
    assert 70.0 <= res5["engine"]["classifier_agreement_pct"] <= 80.0
    assert "SVM Linear + concordância por cosseno" in res5["source"]
    assert "AlphaEarth" in res5["source"] and "Canopy Height" in res5["source"]

    # 6) Motor 5 é o motor principal para TODOS os usuários do SiSGeo; flags (?fontes=...) continuam só para super admin
    recorded = []
    real_check = area_check.check_land_use
    monkeypatch.setattr(area_check, "check_land_use",
                        lambda g, version=1, *a: recorded.append((version, a[1] if len(a) > 1 else None)) or real_check(g, version, *a))

    csrf_admin = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    r_admin = area_app.post("/sisgeo/conferir",
                            data={"csrf_token": csrf_admin, "geometry": json.dumps(SQUARE), "motor": "5", "fontes": "svm_lin"})
    assert r_admin.status_code == 200 and r_admin.json()["data"]["engine_version"] == 5
    assert recorded[-1] == (5, ["svm_lin"])

    # Usuário provisório SiSGeo (não super admin) recebe Motor 5 por padrão, mas sem flags de diagnóstico (?fontes= ignorado)
    made = area_app.post("/sisgeo/acessos/criar",
                         data={"csrf_token": csrf_admin, "name": "Convidado V5", "email": "convidado_v5@exemplo.com"}).json()
    csrf_guest = area_app.post("/test-session", params={"email": made["login"]}).json()["csrf_token"]
    r_guest = area_app.post("/sisgeo/conferir",
                            data={"csrf_token": csrf_guest, "geometry": json.dumps(SQUARE), "fontes": "svm_lin"})
    assert r_guest.status_code == 200 and r_guest.json()["data"]["engine_version"] == 5
    assert recorded[-1] == (5, None)

    # Fallback automático do Motor 5 -> Motor 4 (e Motor 1) em caso de falha inesperada
    def flaky_v5(*a, version=1, **k):
        if version == 5:
            raise RuntimeError("falha transitória V5")
        return real_engine(*a, version=1)

    monkeypatch.setattr(area_check, "_fetch_engine", flaky_v5)
    fb = area_check.check_land_use(SQUARE, version=5)
    assert fb["engine_version"] == 4 and fb["engine"]["reserva"] is True and fb["engine"]["reserva_de"] == 5


def test_engine_v5_consolidated_10m_mutually_exclusive_and_vision_merge(monkeypatch):
    """Etapa 4 e 5: consolidação 10 m mutuamente exclusiva somando exatamente o perímetro,
    com limiares diferenciados por classe, fusão dos polígonos CBERS 2 m e prioridade para confirmações do usuário."""
    _fake_check(monkeypatch)
    # 1) Simula visão CBERS 2 m retornando um polígono sobre o canto superior esquerdo do quadrado (pasto no MapBiomas)
    w, e, s, n = -43.46, -43.4508, -13.95, -13.9409
    orchard_poly = {
        "type": "MultiPolygon",
        "coordinates": [[[[w + 0.001, n - 0.001], [w + 0.004, n - 0.001], [w + 0.004, n - 0.004], [w + 0.001, n - 0.004], [w + 0.001, n - 0.001]]]],
    }
    fake_vision = {
        "status": "ok",
        "available": True,
        "scene_id": "CBERS4A_FAKE",
        "scene_date": "2026-10-19",
        "license": "CC-BY 4.0",
        "attribution": "Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)",
        "candidates": [{
            "id": "cv1",
            "hectares": 10.8,
            "tier": "alta_confianca",
            "score": 0.94,
            "fft_log_z": 7.2,
            "fft_conc": 0.42,
            "coherence": 0.61,
            "row_spacing_m": 7.0,
            "stable_green_frac": 0.95,
            "center": [n - 0.0025, w + 0.0025],
            "geometry": orchard_poly,
        }],
        "inconclusive": [{
            "id": "cv_inc1",
            "hectares": 2.4,
            "tier": "inconclusivo",
            "score": 0.52,
            "center": [s + 0.002, e - 0.002],
            "bbox_px": [10, 10, 80, 80],
            "geometry": {
                "type": "MultiPolygon",
                "coordinates": [[[[e - 0.003, s + 0.003], [e - 0.001, s + 0.003], [e - 0.001, s + 0.001], [e - 0.003, s + 0.001], [e - 0.003, s + 0.003]]]],
            },
        }],
        "rejected": [],
    }
    from app.services import area_vision as av
    monkeypatch.setattr(av, "analyze_cbers_vision", lambda *a, **k: fake_vision)
    real_eng = area_check._fetch_engine
    monkeypatch.setattr(area_check, "_fetch_engine",
                        lambda *a, version=1, sources=frozenset(), **k: real_eng(*a, version=1))

    res = area_check.check_land_use(SQUARE, version=5)
    assert res["vision"]["status"] == "ok" and "CBERS-4A" in res["source"]
    # O polígono de visão virou sugestão de alta confiança de lavoura perene e a mancha limítrofe virou dúvida
    assert any(sg["source_origin"] == "visao_cbers_2m" and sg["to"] == "lavoura_perene" and sg["confidence"] == "alta"
               for sg in res["suggestions"] if sg.get("source_origin"))
    assert any(db.get("source_origin") == "visao_cbers_2m" and db["status"] == "ia" for db in res["doubts"])

    cons = res["consolidated"]
    assert cons["mutually_exclusive"] is True
    assert cons["total_ha"] == cons["perimeter_area_ha"]
    assert round(sum(c["hectares"] for c in cons["classes"]), 2) == cons["perimeter_area_ha"]
    assert round(sum(cons["by_status_ha"].values()), 2) == cons["perimeter_area_ha"]
    by_key = {c["key"]: c["hectares"] for c in cons["classes"]}
    assert by_key.get("lavoura_perene", 0) > 8.0
    assert cons["by_status_ha"]["sugestao_alta_confianca"] > 8.0
    assert cons["by_status_ha"]["duvida_pendente"] > 0.0
    assert cons["overlay"].startswith("data:image/png;base64,")
    assert cons["min_ha_by_class"]["agua"] == 0.05 and cons["min_ha_by_class"]["construcoes"] == 0.05

    # 2) Correção confirmada pelo usuário vence sobre base/sugestão e aparece separada em confirmado_usuario
    perim = aa.describe_perimeter(SQUARE, source="")
    w0, s0, e0, n0 = aa.geometry_bounds(perim["geometry"])
    grid, gw, gh, left, top, step, _yr, _col = aa._cached_read(w0, s0, e0, n0, aa._read_mapbiomas)
    fw, fh = gw * 3, gh * 3
    eng_bytes = bytes([PAS + 13] * (fw * fh))
    dw_bytes = bytes([0] * (fw * fh))
    user_corr = [{"geometry": orchard_poly, "to": "agua"}]
    cons_u = area_check.build_consolidated_10m(
        grid, eng_bytes, dw_bytes, perim["geometry"], gw, gh, left, top, step, perim["area_ha"], 3,
        res["suggestions"], res["doubts"], confirmed_corrections=user_corr,
    )
    assert cons_u["total_ha"] == cons_u["perimeter_area_ha"]
    assert cons_u["by_status_ha"]["confirmado_usuario"] > 8.0
    assert any(c["key"] == "agua" and c["hectares"] > 8.0 for c in cons_u["classes"])


def test_report_credits_motor5_review_and_building_height():
    """Laudo: créditos das imagens da revisão só quando o técnico confirmou correções; altura estimada sem inferir o uso."""
    payload = _laudo_payload()
    payload["uso"]["revisao_source"] = "Motor SiSFarm v5 · AlphaEarth (CC BY 4.0) · Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)"
    payload["benfeitorias"] = {"count": 9, "count_label": "9 construções", "area_m2": 2161.5, "area_label": "2.162 m²", "sizes": [],
                               "source": "Google Open Buildings v3 e Open Buildings 2.5D Temporal 2023", "reference_year": 2023,
                               "height_summary": {"measured_count": 9, "mean_m": 5.7, "max_m": 8.2}}
    summary = ar.build_summary(payload)
    assert "CBERS-4A" in summary["revisao_source"]
    assert summary["benfeitorias"]["altura"] == "Altura estimada: média 5,7 m, máxima 8,2 m (referência 2023)"
    assert summary["benfeitorias"]["fonte_25d"]
    payload["benfeitorias"]["height_summary"] = {"measured_count": 0, "mean_m": None, "max_m": None}
    assert ar.build_summary(payload)["benfeitorias"]["altura"] == ""


def test_page_uses_motor5_consolidated_as_unconfirmed_preview():
    """A tela usa o consolidado do motor 5 como prévia; o laudo continua no mapa confirmado."""
    js = Path("app/static/js/area_analysis.js").read_text(encoding="utf-8")
    assert "data.consolidated" in js and "chkDraft(cons)" in js
    assert "uso: { ...pick(views.uso.data" in js  # laudo = só o confirmado, nunca a prévia
    assert "x.confidence === 'alta').map" in js and "confidence: 'ia'" in js  # IA nunca vem marcada
    assert "by_depth" in js and "height_summary" in js


def test_engine_v5_isolates_vision_failure_without_falling_back_to_v4(monkeypatch):
    """Falha na visão CBERS 2 m (ex.: dependência ausente ou erro de rede) não pode derrubar o Motor 5 para o Motor 4."""
    _fake_check(monkeypatch)
    from app.services import area_vision as av

    def broken_vision(*_a, **_k):
        raise RuntimeError("falha inesperada na visão 2 m")

    monkeypatch.setattr(av, "analyze_cbers_vision", broken_vision)
    real_eng = area_check._fetch_engine
    monkeypatch.setattr(
        area_check, "_fetch_engine",
        lambda *a, version=1, sources=frozenset(), **k: real_eng(*a, version=1),
    )

    res = area_check.check_land_use(SQUARE, version=5)
    assert res["engine_version"] == 5
    assert not res["engine"].get("reserva")
    assert res["vision"]["status"] == "indisponivel"
    assert res["vision"]["available"] is False
    assert "RuntimeError" in res["vision"]["reason"]
    assert res["consolidated"]["total_ha"] == res["consolidated"]["perimeter_area_ha"]


def test_confirmed_analysis_matches_motor5_consolidated_10m_and_respects_selection(area_app, monkeypatch):
    """Ponto 1: ao confirmar sugestões em /sisgeo/analisar, o resultado parte da base 10 m do Motor 5,
    batendo com `consolidated` quando todas as sugestões de alta confiança são confirmadas e ignorando as desmarcadas."""
    area_check.clear_consolidated_cache()
    _fake_check(monkeypatch)
    w, e, s, n = -43.46, -43.4508, -13.95, -13.9409
    orchard_poly = {
        "type": "MultiPolygon",
        "coordinates": [[[[w + 0.001, n - 0.001], [w + 0.004, n - 0.001], [w + 0.004, n - 0.004], [w + 0.001, n - 0.004], [w + 0.001, n - 0.001]]]],
    }
    orchard_ha = round(aa.geometry_area_ha(orchard_poly), 2)
    fake_vision = {
        "status": "ok",
        "available": True,
        "scene_id": "CBERS4A_FAKE",
        "scene_date": "2026-10-19",
        "license": "CC-BY 4.0",
        "attribution": "Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)",
        "candidates": [{
            "id": "cv1",
            "hectares": orchard_ha,
            "tier": "alta_confianca",
            "score": 0.94,
            "center": [n - 0.0025, w + 0.0025],
            "geometry": orchard_poly,
        }],
        "inconclusive": [],
        "rejected": [],
    }
    from app.services import area_vision as av
    monkeypatch.setattr(av, "analyze_cbers_vision", lambda *a, **k: fake_vision)
    real_eng = area_check._fetch_engine
    monkeypatch.setattr(
        area_check, "_fetch_engine",
        lambda *a, version=1, sources=frozenset(), **k: real_eng(*a, version=1),
    )

    v5 = area_check.check_land_use(SQUARE, version=5)
    cons_by_key = {c["key"]: c["hectares"] for c in v5["consolidated"]["classes"]}
    high_suggs = [sg for sg in v5["suggestions"] if sg["confidence"] == "alta"]
    assert high_suggs

    # 1) Confirmando TODAS as sugestões de alta confiança: resultado de /sisgeo/analisar bate 100% com `consolidated`
    all_fixes = [{"geometry": sg["geometry"], "to": sg["to"], "reason": sg["reason"]} for sg in high_suggs]
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    resp = area_app.post("/sisgeo/analisar", data={
        "csrf_token": csrf,
        "geometry": json.dumps(SQUARE),
        "correcoes": json.dumps(all_fixes),
    })
    assert resp.status_code == 200
    confirmed_all = resp.json()["data"]
    conf_by_key = {c["key"]: c["hectares"] for c in confirmed_all["classes"]}
    assert conf_by_key == cons_by_key
    assert round(sum(conf_by_key.values()), 2) == v5["consolidated"]["perimeter_area_ha"]

    # 2) Desmarcando o pomar (confirmando só as outras sugestões): pomar NÃO entra no confirmado!
    without_orchard = [
        {"geometry": sg["geometry"], "to": sg["to"], "reason": sg["reason"]}
        for sg in high_suggs
        if sg.get("source_origin") != "visao_cbers_2m"
    ]
    assert without_orchard
    confirmed_partial = aa.analyze_land_use(SQUARE, without_orchard)
    partial_by_key = {c["key"]: c["hectares"] for c in confirmed_partial["classes"]}
    assert partial_by_key.get("lavoura_perene", 0.0) < conf_by_key.get("lavoura_perene", 0.0) - 5.0
    area_check.clear_consolidated_cache()


def test_engine_v5_compute_error_triggers_v5_v4_v1_fallback(monkeypatch):
    """Ponto 2: falhas do Earth Engine em _compute (queda, timeout, limite 429) viram _EngineComputeError
    e devem acionar a reserva V5 -> V4 -> V1 em vez de abortar direto; falta de credencial continua falhando rápido."""
    _fake_check(monkeypatch)
    real_eng = area_check._fetch_engine

    # 1) Queda/timeout do Earth Engine no V5 cai para o Motor 4
    def v5_timeout(*a, version=1, **k):
        if version == 5:
            raise area_check._EngineComputeError("Não consegui conferir com o satélite (motor SiSFarm) agora. Motivo: ReadTimeout")
        return real_eng(*a, version=1)

    monkeypatch.setattr(area_check, "_fetch_engine", v5_timeout)
    r4 = area_check.check_land_use(SQUARE, version=5)
    assert r4["engine_version"] == 4 and r4["engine"]["reserva"] is True and r4["engine"]["reserva_de"] == 5

    # 2) Limite/queda no V5 e no V4 cai para o Motor 1
    def v5_v4_quota(*a, version=1, **k):
        if version in (5, 4):
            raise area_check._EngineComputeError("Não consegui conferir com o satélite (motor SiSFarm) agora. Motivo: 429 Too Many Requests")
        return real_eng(*a, version=1)

    monkeypatch.setattr(area_check, "_fetch_engine", v5_v4_quota)
    r1 = area_check.check_land_use(SQUARE, version=5)
    assert r1["engine_version"] == 1 and r1["engine"]["reserva"] is True and r1["engine"]["reserva_de"] == 5

    # 3) _compute em si converte httpx.TimeoutException em _EngineComputeError (subclasse de AreaAnalysisError)
    monkeypatch.setattr(aa, "_ee_credentials", lambda: {"project_id": "demo"})
    monkeypatch.setattr(aa, "_ee_headers", lambda _c: {"Authorization": "Bearer x"})
    monkeypatch.setattr(area_check.httpx, "post", lambda *a, **k: (_ for _ in ()).throw(httpx.ReadTimeout("timeout")))
    with pytest.raises(area_check._EngineComputeError) as exc_info:
        area_check._compute({"values": {}}, 10, 10, -43.46, -13.94, 0.0001, "motor SiSFarm")
    assert isinstance(exc_info.value, aa.AreaAnalysisError)

    # 4) Falta de credenciais (AreaAnalysisError puro) NÃO aciona reserva
    calls = []
    monkeypatch.setattr(aa, "_ee_credentials", lambda: None)
    monkeypatch.setattr(area_check, "_check_land_use", lambda *a, **k: (calls.append(a[1]), (_ for _ in ()).throw(aa.AreaAnalysisError("sem credencial")))[1])
    with pytest.raises(aa.AreaAnalysisError, match="sem credencial"):
        area_check.check_land_use(SQUARE, version=5)
    assert calls == [5]


def test_review_only_starts_from_the_button():
    """A análise do SiSGeo tem custo: só começa quando a pessoa clica, nunca junto com a análise básica."""
    root = Path(__file__).resolve().parents[1] / "app"
    js = (root / "static/js/area_analysis.js").read_text(encoding="utf-8")
    calls = [line.strip() for line in js.splitlines() if "loadCheck" in line]
    assert calls == ["const loadCheck = async () => {", "loadCheck();"]
    assert "const mgStart = () => {\n    loadCheck();" in js
    html = (root / "templates/area_analysis.html").read_text(encoding="utf-8")
    assert "data-aa-mg hidden" in html and "data-aa-mg-box" in html


def test_ruler_measures_on_the_real_shape_of_the_earth(area_app):
    """A régua do mapa usa o elipsoide WGS84: confere com as distâncias de referência publicadas (erro menor que 1 mm)."""
    import json as _json
    import shutil
    import subprocess

    area_app.post("/test-session", params={"email": ADMIN})
    page = area_app.get("/sisgeo?mapa=1").text
    assert "data-aa-ruler" in page and page.index("geodesia.js") < page.index("area_analysis.js")
    node = shutil.which("node")
    if not node:
        pytest.skip("sem node para rodar o JavaScript")
    code = """require('./app/static/js/geodesia.js');const g=globalThis.sfGeodesia,P=(lat,lng)=>({lat,lng});
    console.log(JSON.stringify([g.distance(P(-37.95103341666667,144.42486788888888),P(-37.65282113888889,143.92649552777777)),
      g.distance(P(0,0),P(1,0)),g.distance(P(0,0),P(0,1)),g.distance(P(0,179.5),P(0,-179.5)),g.distance(P(-15,-41),P(-15,-41)),
      g.area([P(0,0),P(0,1),P(1,1),P(1,0)]),g.length([P(0,0),P(0,1),P(1,1)],true)>g.length([P(0,0),P(0,1),P(1,1)])]))"""
    got = _json.loads(subprocess.run([node, "-e", code], capture_output=True, text=True, check=True).stdout)
    assert got[:5] == pytest.approx([54972.271, 110574.389, 111319.491, 111319.491, 0], abs=0.001)
    assert got[5] == pytest.approx(12_308_778_361, rel=5e-5) and got[6] is True


def test_utm_matches_reference_values():
    """UTM do botão de coordenada: confere com a projeção integrada numericamente, sem a série usada no mapa."""
    import json as _json
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("sem node para rodar o JavaScript")
    code = """require('./app/static/js/geodesia.js');const g=globalThis.sfGeodesia,P=(lat,lng)=>({lat,lng});
    console.log(JSON.stringify([g.utm(P(43.642567,-79.387139)),g.utm(P(-20.5,-46.2)),g.utm(P(0,-54)),g.utm(P(-15,-51)),g.distance(P(0,-51),P(-15,-51)),g.utm(P(-85,0))]))"""
    tower, mg, equator, center, arc, pole = _json.loads(subprocess.run([node, "-e", code], capture_output=True, text=True, check=True).stdout)
    assert (tower["zone"], tower["band"], mg["zone"], mg["band"]) == (17, "T", 23, "K")
    assert [tower["e"], tower["n"], mg["e"], mg["n"]] == pytest.approx([630084.3008, 4833438.5857, 374867.8759, 7732728.1670], abs=0.001)
    assert equator["e"] == pytest.approx(166021.443, abs=0.001) and equator["zone"] == 22
    assert (center["zone"], center["band"]) == (22, "L") and center["e"] == pytest.approx(500000, abs=0.001)
    assert center["n"] == pytest.approx(10_000_000 - 0.9996 * arc, abs=0.001) and pole is None


def test_3d_view_is_open_to_everyone_and_never_uses_google_photos(area_app):
    """O botão 3D aparece para todos. As regras do Google proíbem modelos 3D com as fotos dele: no 3D é sempre Esri."""
    area_app.post("/test-session", params={"email": ADMIN})
    page = area_app.get("/sisgeo?mapa=1").text
    assert "data-aa-3d " in page and page.index("area_3d.js") < page.index("area_analysis.js")
    root = Path(__file__).resolve().parents[1] / "app/static/js"
    view = (root / "area_3d.js").read_text(encoding="utf-8")
    assert "googleapis" not in view and "World_Imagery" in view
    assert view.count("integrity: 'sha256-") == 2  # biblioteca de fora só entra com a versão conferida
    # desenhar, corrigir e medir voltam antes para o mapa plano
    assert (root / "area_analysis.js").read_text(encoding="utf-8").count("v3.leave(true);") == 3


def test_phone_result_sheet_folds_in_steps_and_leaves_an_arrow():
    """No celular: metade → resumo → escondido, só com a seta para abrir de novo."""
    from pathlib import Path

    html = Path("app/templates/area_analysis.html").read_text(encoding="utf-8")
    js = Path("app/static/js/area_analysis.js").read_text(encoding="utf-8")
    assert ".aa.is-brief .aa-result{height:" in html
    assert ".aa-peek-tx{display:none}" in html
    assert "level() === 'brief') ? 'hidden' : 'brief'" in js


def test_phone_actions_gathered_in_menu_and_tools_sheet():
    """No celular: ações (com o Laudo) no “⋯” e ferramentas do mapa em “Mapa e ferramentas”."""
    from pathlib import Path

    html = Path("app/templates/area_analysis.html").read_text(encoding="utf-8")
    menu = html[html.index('id="aa-actions"'):html.index("data-aa-more aria-expanded")]
    for attr in ("data-aa-kml", "data-aa-fix ", "data-aa-save ", "data-aa-laudo", "data-aa-new", "data-aa-src-btn"):
        assert attr in menu
    kit = html[html.index('id="aa-kit"'):html.index("<aside class=\"aa-result")]
    for attr in ("data-aa-opacity ", "data-aa-ruler ", "data-aa-coord-btn", "data-aa-3d ", "data-aa-base-btn"):
        assert attr in kit
    assert html.count("data-aa-laudo>") == 1
    assert "@media (max-width:1023px){\n .aa-m{display:inline}" in html  # vale também para o tablet em pé


def test_map_footer_and_layers_button_beside_the_ruler():
    """O botão de camadas fica logo à esquerda da régua; o rodapé traz escala, câmera, coordenada e altitude."""
    from pathlib import Path

    html = Path("app/templates/area_analysis.html").read_text(encoding="utf-8")
    tools = html[html.index('<div class="aa-tools">'):html.index("<aside class=\"aa-result")]
    layers, ruler = tools.index("data-aa-base-btn"), tools.index("data-aa-ruler ")
    assert layers < ruler and "data-aa-coord-btn" not in tools[layers:ruler]
    bar = html[html.index("data-aa-rodape"):html.index("data-aa-rodape") + 1200]
    for attr in ("data-aa-glogo", "data-rp-cred", "data-rp-esc", "data-rp-cam", "data-rp-ll", "data-rp-alt"):
        assert attr in bar
    assert html.index("sisgeo_rodape.js") < html.index("area_analysis.js?v=")


def _incra(*parcels, **extra):
    base = {"codigo_imovel": "9501229090501", "codigo_imovel_formatado": "950.122.909.050-1", "registro_matricula": "2614", "registro_cns": "01.142-9", "status": "REGISTRADA",
            "data_aprovacao": "2019-10-21", "data_registro": "2022-08-08", "area_certificada_ha": 100.0}
    return {"available": True, "parcelas": [{**base, **p} for p in parcels], "area_certificada_coberta_pct": 99.9, "consulted_at": "2026-12-13T12:00:00+00:00", **extra}


def test_report_shows_the_incra_registry():
    meta = {"number": "2026-0001", "code": "ABCD-2345", "issued": "13/12/2026", "issued_long": "13 de dezembro de 2026", "month_label": "Dezembro de 2026", "verify_url": "https://exemplo/laudo/ABCD-2345"}

    def pages(incra):
        payload = {**_laudo_payload(relevo=False, imovel="fAzenDa bELa vIsta"), "incra": incra}
        return _pages(ar.build_pdf(ar.build_summary(payload), meta, uso=payload["uso"], relevo=None, geometry=payload["perimeter"]["geometry"], fetcher=lambda z, t: {}))

    owner = pages(_incra({"nome_area": "FAZENDA SÃO LUIZ - Parte 1", "sobreposicao_ha": 99.9, "sobreposicao_pct": 99.9},
                         {"nome_area": "Sítio Vizinho", "codigo_imovel": "2", "sobreposicao_ha": 0.5, "sobreposicao_pct": 0.5}))
    assert len(owner) == 5 and "Fazenda Bela Vista" in owner[0]
    for text in ("Fazenda São Luiz", "950.122.909.050-1", "2614", "01.142-9", "21/10/2019", "08/08/2022", "Sítio Vizinho (0,50 ha)", "13/12/2026 às 09:00"):
        assert text in owner[3], text
    many = pages(_incra(*({"nome_area": f"SÍTIO {i:02d} DA SERRA", "codigo_imovel": str(i), "sobreposicao_ha": 2.0, "sobreposicao_pct": 2.0, "area_certificada_ha": 2.0} for i in range(45))))
    assert "45 imóveis dentro desta área" in many[3] and "Sítio 00 da Serra" in many[3] and "e mais " in many[3]
    none = pages(_incra())
    assert len(none) == 4 and "Nenhum imóvel com medição certificada" in none[3]
    down = pages({"available": False})
    assert len(down) == 4 and "não respondeu na emissão" in down[3]
    assert "Registro no INCRA" not in pages(None)[3]


def test_report_route_takes_the_incra_registry_from_the_server(area_app, monkeypatch):
    from app.services import sigef_lookup

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    monkeypatch.setattr(sigef_lookup, "lookup_sigef", lambda geometry: _incra({"nome_area": "FAZENDA SÃO LUIZ", "sobreposicao_ha": 99.9, "sobreposicao_pct": 99.9}))
    payload = _laudo_payload(relevo=False)
    payload["incra"] = _incra({"nome_area": "INVENTADA", "sobreposicao_ha": 99.9, "sobreposicao_pct": 99.9})
    assert len(_pages(_laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(payload)}).content)) == 4  # desligado
    payload["form"]["incluir_incra"] = True
    text = " ".join(_pages(_laudo(area_app, data={"csrf_token": csrf, "dados": json.dumps(payload)}).content))
    assert "Fazenda São Luiz" in text and "inventada" not in text.lower()


def _own_addresses(monkeypatch):
    """A busca usa a base própria do repositório; nenhum teste pode chamar outro site."""
    from app.services import address_search

    def fetch(path):
        raise AssertionError(f"consulta externa: {path}")

    monkeypatch.setattr(address_search, "_fetch", fetch)
    return address_search


def test_address_search_groups_street_by_number_range(monkeypatch):
    search = _own_addresses(monkeypatch)
    out = search.search("av olivia 1200", "Vitória da Conquista", "BA")
    first = out["items"][0]
    assert first["street"] == "Avenida Olívia Flores" and out["number"] == "1200"  # quem começa com o termo vem antes de Bolívia
    assert [(r["cep"], r["from"], r["to"]) for r in first["ranges"]] == [("45028-100", 0, 667), ("45028-610", 668, 3499), ("45031-000", 3500, None)]
    assert search.parse_range("de 499 a 909 - lado ímpar") == {"from": 499, "to": 909, "side": "impar", "label": "de 499 a 909, ímpar"}
    assert search.parse_range("s/n") is None

    typed = search.search("olivia flores, vitoria da conquista", "Planalto", "BA")  # a cidade escrita vale mais que a de partida
    assert typed["city"] == "Vitória da Conquista" and typed["items"][0]["street"]
    assert search.search("olivia flores")["need_city"] is True


def test_address_search_handles_city_wide_cep(monkeypatch):
    search = _own_addresses(monkeypatch)
    by_cep = search.search("45190-000")["items"][0]
    assert (by_cep["street"], by_cep["city"], by_cep["ranges"][0]["cep"]) == ("", "Planalto", "45190-000")
    farm = search.search("Fazenda Boa Esperança", "Planalto", "BA")  # não confunde com a cidade Esperança, PB
    assert farm["city"] == "Planalto" and farm["items"][0]["ranges"][0]["cep"] == "45190-000"
    assert search.search("planalto", "Vitória da Conquista", "BA")["items"][0]["city"] == "Planalto"
    monkeypatch.setattr(search, "_fetch", lambda path: {"erro": "true"})  # CEP fora da base: pergunta lá fora
    assert search.search("99999999")["items"] == []


def test_address_search_covers_the_whole_country(monkeypatch):
    """Em cidade de CEP único, a rua digitada aparece nas cidades mais perto e nas maiores do Brasil."""
    search = _own_addresses(monkeypatch)
    out = search.search("rua bolivia 120", "Planalto", "BA", brazil=True)
    found = [(i["street"], i["city"], i["state"]) for i in out["items"]]
    assert found[0] == ("Rua Bolívia", "Vitória da Conquista", "BA") and out["items"][0]["ranges"][0]["cep"] == "45023-180"
    assert ("Rua Bolívia", "São Paulo", "SP") in found and len({i[2] for i in found}) >= 5 and len(found) <= search.MAX_BRAZIL
    assert found[-1] == ("", "Planalto", "BA") and (out["typed"], out["number"]) == ("rua bolivia", "120")
    assert search.search("rua chile", brazil=True)["items"][0]["city"] == "São Paulo"  # sem cidade de partida: as maiores primeiro

    alone = search.search("Rua Bolívia, 120", "Planalto", "BA")  # cidade escolhida pela pessoa: só ela
    assert [i["city"] for i in alone["items"]] == ["Planalto"] and (alone["typed"], alone["number"]) == ("Rua Bolívia", "120")
    written = search.search("olivia flores, planalto", "Vitória da Conquista", "BA", brazil=True)
    assert [i["city"] for i in written["items"]] == ["Planalto"]


def test_address_base_spells_names_and_finds_by_pieces(monkeypatch):
    search = _own_addresses(monkeypatch)
    streets = [i["street"] for i in search.by_street("sao jose", "Poções", "BA")]
    assert "Rua São José" in streets  # no Censo vem "RUA SAO JOSE"
    assert search.by_street("flores oliv", "Vitória da Conquista", "BA")[0]["street"] == "Avenida Olívia Flores"
    assert search.by_street("' OR 1=1 --", "Planalto", "BA")[0]["street"] == ""
    assert search.city_cep("Planalto", "BA") == "45190-000" and search.city_cep("Vitória da Conquista", "BA") == ""


def test_address_route_widens_only_when_asked(area_app, monkeypatch):
    _own_addresses(monkeypatch)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Bento", "city": "Planalto", "state": "BA"})
    assert area_app.get("/sisgeo/enderecos").json()["city"] == "Planalto"
    wide = area_app.get("/sisgeo/enderecos", params={"q": "olivia flores", "ampliar": 1}).json()
    assert wide["city"] == "Planalto" and wide["items"][0]["city"] == "Vitória da Conquista"
    fixed = area_app.get("/sisgeo/enderecos", params={"q": "olivia flores", "cidade": "Planalto, BA"}).json()
    assert [i["city"] for i in fixed["items"]] == ["Planalto"]


def test_client_address_is_optional_and_kept_when_not_sent(area_app, monkeypatch):
    search = _own_addresses(monkeypatch)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    plain = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Sem Endereço"}).json()
    assert next(c for c in plain["data"]["clients"] if c["id"] == plain["id"])["address_label"] == ""

    data = {"csrf_token": csrf, "name": "José Ribeiro", "postal_code": "45028610", "street": "Avenida Olívia Flores", "number": "1200", "complement": "Sala 3",
            "district": "Candeias", "city": "Vitória da Conquista", "state": "ba", "reference": "Perto da praça"}
    assert area_app.post("/sisgeo/clientes/salvar", data={**data, "postal_code": "450"}).status_code == 422
    saved = area_app.post("/sisgeo/clientes/salvar", data=data).json()
    client = next(c for c in saved["data"]["clients"] if c["id"] == saved["id"])
    assert client["address_label"] == "Avenida Olívia Flores, 1200, Sala 3 · Candeias · Vitória da Conquista, BA · CEP 45028-610" and client["reference"] == "Perto da praça"

    again = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "id": saved["id"], "name": "José C. Ribeiro"}).json()
    assert next(c for c in again["data"]["clients"] if c["id"] == saved["id"])["street"] == "Avenida Olívia Flores"

    found = area_app.get("/sisgeo/enderecos", params={"q": "olivia"}).json()  # parte da cidade do último cliente
    assert found["city"] == "Vitória da Conquista" and found["items"]
    assert area_app.get("/sisgeo/enderecos/cidades", params={"q": "vitoria da con"}).json()["items"][0]["state"] == "BA"
    assert area_app.get("/sisgeo/enderecos/cep-da-cidade", params={"cidade": "Planalto, BA"}).json()["cep"] == "45190-000"

    def down(*args):
        raise search.AddressServiceDown

    monkeypatch.setattr(search, "_query", down)
    off = area_app.get("/sisgeo/enderecos", params={"q": "olivia"})
    assert off.status_code == 502 and "digite à mão" in off.json()["message"]


def test_sisgeo_starts_at_the_clients_page_and_old_tab_address_still_works(area_app):
    """Tudo parte do cliente: a entrada abre em Clientes e a antiga aba de Imóveis leva para lá."""
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert area_app.get("/sisgeo").headers["location"] == "/sisgeo/clientes"
    assert area_app.get("/sisgeo?nova=1").status_code == 200  # o mapa continua em Nova análise
    page = area_app.get("/sisgeo/clientes").text
    assert "Comece pelo cliente" in page and 'data-view="clientes"' in page
    assert page.index('href="/sisgeo/clientes" aria-current="page"') < page.index('href="/sisgeo?nova=1"')  # primeiro item do menu

    cid = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza"}).json()["data"]["clients"][0]["id"]
    assert "Ana Souza" in area_app.get("/sisgeo/clientes").text
    for old, new in {"?aba=clientes": "", f"?aba=clientes&ficha={cid}": f"?ficha={cid}", "?aba=clientes&novo=cliente": "?novo=1",
                     "?aba=clientes&ficha=//mau.com": ""}.items():
        assert area_app.get("/sisgeo/imoveis" + old).headers["location"] == "/sisgeo/clientes" + new
    listing = area_app.get("/sisgeo/imoveis").text
    assert "data-ri-tab" not in listing and "data-ri-new-client" not in listing

    area_app.post("/test-session", params={"email": OTHER})
    assert area_app.get("/sisgeo/clientes").headers["location"] != "/sisgeo/clientes"


def test_client_identity_document_is_optional_and_follows_the_type(area_app):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    save = lambda **kw: area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana Souza", **kw})
    mine = lambda out: next(c for c in out["data"]["clients"] if c["id"] == out["id"])
    out = save().json()
    assert mine(out)["id_doc_type"] == "" and mine(out)["id_doc_expiry"] == ""
    cnh = {"id_doc_type": "cnh", "id_doc_number": "01234567890", "id_doc_expiry": "10/05/2031", "id_doc_rg": "1234567", "id_doc_issuer": "ssp/ba"}
    saved = mine(save(id=out["id"], **cnh).json())
    assert (saved["id_doc_number"], saved["id_doc_expiry"], saved["id_doc_rg"], saved["id_doc_issuer"], saved["id_doc_issuer_state"]) == ("01234567890", "10/05/2031", "1234567", "SSP", "BA")
    # quem salva sem esses campos não apaga o que já estava guardado
    assert mine(save(id=out["id"]).json())["id_doc_number"] == "01234567890"
    # RG não tem validade nem identidade da CNH; sem tipo, nada fica guardado
    rg = mine(save(id=out["id"], **{**cnh, "id_doc_type": "rg"}).json())
    assert rg["id_doc_expiry"] == "" and rg["id_doc_rg"] == "" and rg["id_doc_issuer"] == "SSP"
    assert mine(save(id=out["id"], **{**cnh, "id_doc_type": ""}).json())["id_doc_number"] == ""
    bad = save(id=out["id"], **{**cnh, "id_doc_expiry": "31/02/2031"})
    assert bad.status_code == 422 and "validade" in bad.json()["message"]


def test_car_perimeter_uses_what_the_browser_fetched_from_sicar(area_app, monkeypatch):
    # Os servidores do CAR só respondem a acessos do Brasil; o navegador busca e o servidor confere.
    import app.web.routes as web_routes

    car = "BA-2923407-8F6216CB30324ED98718CBE6B4089E05"
    wfs = {"features": [{"geometry": SQUARE, "properties": {"cod_imovel": car, "municipio": "Palmas de Monte Alto", "uf": "BA", "area": 100.1, "status_imovel": "AT"}}]}
    calls = []
    monkeypatch.setattr(web_routes, "lookup_public_car", lambda numero: calls.append(numero) or (_ for _ in ()).throw(web_routes.CarPublicLookupError("O site do CAR não respondeu agora.")))
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]

    ok = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "car", "car": "BA-2923407-8F62.16CB.3032.4ED9.8718.CBE6.B408.9E05", "car_dados": json.dumps(wfs)})
    assert ok.status_code == 200 and not calls
    data = ok.json()["data"]
    assert data["car_number"] == car and data["car_status"] == "ATIVO" and 99 < data["area_ha"] < 101.5

    # resposta de outro imóvel não vale: o servidor ignora e tenta sozinho
    wfs["features"][0]["properties"]["cod_imovel"] = "BA-2923407-OUTRO0000000000000000000000000000"
    other = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "car", "car": car, "car_dados": json.dumps(wfs)})
    assert other.status_code == 422 and calls == [car]
    # o SICAR respondeu ao navegador que não existe: avisa na hora, sem o servidor tentar de novo
    none = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "car", "car": car, "car_dados": json.dumps({"features": []})})
    assert none.status_code == 422 and "Nenhum imóvel" in none.json()["message"] and calls == [car]


def test_perimeter_from_the_zip_downloaded_on_the_car_portal(area_app):
    from tests.test_car_public_lookup import portal_car_zip

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    res = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "arquivo"}, files={"arquivo": ("SHAPE_7411355.zip", portal_car_zip(), "application/zip")})
    assert res.status_code == 200
    data = res.json()["data"]
    assert data["from_car_file"] is True and data["legal_reserve_ha"] == 20.5 and data["app_ha"] == 3.25
    assert data["car_status"] == "ATIVO" and data["legal_reserve_rings"] == [] and data["area_ha"] > 0


def test_saved_property_with_car_and_no_map_uses_what_the_browser_fetched(area_app, monkeypatch):
    import app.web.routes as web_routes

    car = "BA-2923407-8F6216CB30324ED98718CBE6B4089E05"
    wfs = {"features": [{"geometry": SQUARE, "properties": {"cod_imovel": car, "municipio": "Palmas de Monte Alto", "uf": "BA", "status_imovel": "AT"}}]}
    calls = []
    monkeypatch.setattr(web_routes, "lookup_public_car", lambda numero: calls.append(numero) or (_ for _ in ()).throw(web_routes.CarPublicLookupError("O site do CAR não respondeu agora.")))
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    saved = area_app.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Sítio do CAR", "car_number": car}).json()
    prop = next(p for p in saved["data"]["properties"] if p["car_number"] == car)
    assert prop["car_number"] == car and not prop["has_geometry"]

    opened = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "imovel", "imovel_id": str(prop["id"]), "car_dados": json.dumps(wfs)})
    assert opened.status_code == 200 and not calls and opened.json()["data"]["car_status"] == "ATIVO"
    # o perímetro ficou gravado no imóvel: na próxima vez não precisa do CAR
    again = area_app.post("/sisgeo/perimetro", data={"csrf_token": csrf, "mode": "imovel", "imovel_id": str(prop["id"])})
    assert again.status_code == 200 and not calls and again.json()["data"]["source"] == "Imóvel cadastrado"


class _FakeStorage:
    def __init__(self):
        self.files = {}

    def key(self, name):
        return f"temp/{name}"

    def put(self, key, data):
        self.files[key] = data

    def get(self, key):
        return self.files[key]

    def url(self, key, method):
        return f"https://r2.example.test/{key}?{method}"

    def delete(self, key):
        self.files.pop(key, None)


class _FakeWorkflow:
    """Faz o papel do Render: roda a tarefa "laudo" do executor, lendo e gravando no armazenamento de mentira."""

    def __init__(self, storage, fail=False):
        self.storage, self.fail, self.runs = storage, fail, {}

    def submit(self, payload, key):
        from types import SimpleNamespace

        from sisgeo_worker import laudo

        files = self.storage.files
        name = lambda url: url.split("https://r2.example.test/", 1)[-1].split("?")[0]  # noqa: E731
        ok = lambda content=b"": SimpleNamespace(content=content, raise_for_status=lambda: None)  # noqa: E731
        client = SimpleNamespace(get=lambda url: ok(files[name(url)]),
                                 put=lambda url, content: files.__setitem__(name(url), content) or ok())
        if self.fail:
            client = SimpleNamespace(get=lambda url: 1 / 0, put=None)
        self.runs[key] = laudo.run_remote(payload, client)
        return key

    def poll(self, ref):
        from app.services.sisgeo_executors import Poll

        return Poll("terminou", self.runs[ref])

    def cancel(self, ref):
        return True


def test_big_report_goes_to_the_workflow_through_the_file_storage(area_app, monkeypatch):
    """Imóvel acima de 2.000 ha vai ao Render: os dados e o PDF passam pelo armazenamento, e nada fica lá depois."""
    from app.services import area_report_jobs as rj

    monkeypatch.setattr(ar, "esri_fetcher", lambda z, tiles: {})
    monkeypatch.setattr(rj, "REMOTE_POLL_S", 0)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    asked = [area_app.post("/sisgeo/laudo", data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())}).json()["pedido"]["id"]
             for _ in range(2)]
    assert rj.claim_next(area_app.sessions, "render", remote_on=True) is None  # imóvel pequeno e fila curta: fica aqui
    monkeypatch.setenv("SISGEO_LAUDO_GRANDE_HA", "0.01")  # o imóvel do teste passa a contar como grande

    assert rj.claim_next(area_app.sessions, "render", remote_on=False) is None  # Workflow desligado: nada vai para lá
    first = rj.claim_next(area_app.sessions, "render", remote_on=True)
    assert first == asked[0]
    storage = _FakeStorage()
    rj.process_remote(area_app.sessions, first, _FakeWorkflow(storage), storage)
    done = area_app.get(f"/sisgeo/laudo/pedido/{first}").json()["pedido"]
    assert done["status"] == "pronto" and done["numero"]
    assert area_app.get(f"/sisgeo/laudo/pedido/{first}/pdf").content.startswith(b"%PDF")
    assert storage.files == {}  # entrada e PDF apagados do armazenamento

    # com o Workflow ligado, o próprio serviço não pega o laudo grande na primeira tentativa
    assert rj.claim_next(area_app.sessions, "site", remote_on=True) is None
    second = rj.claim_next(area_app.sessions, "render", remote_on=True)
    assert second == asked[1]
    rj.process_remote(area_app.sessions, second, _FakeWorkflow(storage, fail=True), storage)
    retry = area_app.get(f"/sisgeo/laudo/pedido/{second}").json()["pedido"]
    assert retry["status"] == "na_fila"  # falhou no Render: volta para a fila
    assert rj.claim_next(area_app.sessions, "render", remote_on=True) is None  # e não volta ao Render
    rj.tick(area_app.sessions, runner=_inline_runner, remote_on=True)
    assert area_app.get(f"/sisgeo/laudo/pedido/{second}").json()["pedido"]["status"] == "pronto"


def test_long_queue_sends_reports_to_the_workflow(area_app, monkeypatch):
    from app.services import area_report_jobs as rj

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    for _ in range(2):
        area_app.post("/sisgeo/laudo", data={"csrf_token": csrf, "dados": json.dumps(_laudo_payload())})
    assert rj.claim_next(area_app.sessions, "render", remote_on=True) is None  # fila curta e imóvel pequeno: fica aqui
    monkeypatch.setenv("SISGEO_LAUDO_GRANDE_FILA", "1")
    assert rj.claim_next(area_app.sessions, "render", remote_on=True)  # mais de 1 esperando: o Render ajuda


def test_workflow_needs_the_switch_the_key_and_the_storage(monkeypatch):
    from app.core.config import get_settings
    from app.services import area_report_jobs as rj, media_storage

    monkeypatch.delenv("SISGEO_LAUDO_WORKFLOW", raising=False)
    assert rj.workflow() is None
    monkeypatch.setenv("SISGEO_LAUDO_WORKFLOW", "1")
    monkeypatch.setattr(get_settings(), "render_api_key", "rnd_x")
    monkeypatch.setattr(media_storage, "r2_configured", lambda: False)
    assert rj.workflow() is None
    monkeypatch.setattr(media_storage, "r2_configured", lambda: True)
    executor = rj.workflow()
    assert executor is not None and executor._task.endswith("/laudo")
