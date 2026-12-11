"""Análise de área (em teste): perímetro, uso do solo por satélite e KML."""

import io
import json
import struct
import zipfile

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
from app.services import area_analysis as aa
from app.web import routes

# Quadrado de ~1 km x 1 km perto de Malhada/BA.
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
        request.session.clear()
        request.session["user_email"] = email
        return {"csrf_token": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        yield client
    engine.dispose()


def test_page_and_api_are_only_for_the_super_admin_while_in_test(area_app):
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.get("/analise-area").status_code in (302, 303)
    denied = area_app.post("/analise-area/perimetro", data={"csrf_token": csrf, "mode": "desenho", "geometry": json.dumps(SQUARE)})
    assert denied.status_code == 403

    area_app.post("/test-session", params={"email": ADMIN})
    page = area_app.get("/analise-area")
    assert page.status_code == 200
    assert "De onde vem o perímetro?" in page.text and "Em breve" in page.text


def test_drawn_perimeter_analysis_and_kml_download(area_app, monkeypatch):
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    perimeter = area_app.post("/analise-area/perimetro", data={"csrf_token": csrf, "mode": "desenho", "geometry": json.dumps(SQUARE)})
    assert perimeter.status_code == 200
    data = perimeter.json()["data"]
    assert data["geometry"]["type"] == "MultiPolygon" and 99 < data["area_ha"] < 101.5

    bad = area_app.post("/analise-area/perimetro", data={"csrf_token": csrf, "mode": "arquivo"}, files={"arquivo": ("area.pdf", b"%PDF", "application/pdf")})
    assert bad.status_code == 422 and "Formato não aceito" in bad.json()["message"]

    monkeypatch.setattr(aa, "analyze_land_use", lambda geometry: {"area_ha": 100.0, "classes": []})
    run = area_app.post("/analise-area/analisar", data={"csrf_token": csrf, "geometry": json.dumps(data["geometry"])})
    assert run.status_code == 200 and run.json()["data"]["area_ha"] == 100.0

    kml = area_app.post("/analise-area/kml", data={"csrf_token": csrf, "geometry": json.dumps(data["geometry"]), "label": "Área de teste", "classes": "[]"})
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

    page = area_app.get("/analise-area")
    assert "chave-tiles" in page.text and "Google Satélite" in page.text and "Transparência" in page.text

    first = area_app.post("/analise-area/mapa-uso", data={"csrf_token": csrf, "tiles": "60"}).json()["data"]
    assert first["enabled"] and first["used_today"] == 60 and "key" not in first
    over = area_app.post("/analise-area/mapa-uso", data={"csrf_token": csrf, "tiles": "999999"}).json()["data"]
    assert over["used_today"] == 60 + map_tiles.MAX_REPORT and not over["enabled"] and over["reason"] == "limite_dia"
    assert "chave-tiles" not in area_app.get("/analise-area").text  # sem chave na página quando o limite estourou

    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/analise-area/mapa-uso", data={"csrf_token": csrf, "tiles": "5"}).status_code == 403


def test_map_tiles_blocked_by_google_and_missing_key(area_app, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "google_map_tiles_api_key", None)
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert area_app.post("/analise-area/mapa-uso", data={"csrf_token": csrf, "tiles": "0"}).json()["data"]["reason"] == "sem_chave"

    monkeypatch.setattr(settings, "google_map_tiles_api_key", "chave-tiles")
    data = area_app.post("/analise-area/mapa-uso", data={"csrf_token": csrf, "tiles": "3", "blocked": "1"}).json()["data"]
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
    response = area_app.post("/analise-area/relevo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)})
    assert response.status_code == 422 and "Earth Engine" in response.json()["message"]
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert area_app.post("/analise-area/relevo", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403
