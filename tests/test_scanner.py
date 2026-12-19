import io
import json

import httpx
import pypdfium2 as pdfium
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from PIL import Image, ImageDraw
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.csrf import ensure_csrf_token
from app.core.deps import get_current_user_web
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, ScannerScan, User
from app.routers.scanner import router
from app.services import scanner_catalog as sc
from app.services import scanner_scans as ss
from app.services.sisgeo_access import path_allowed
from tests.test_document_reader import CCIR


class LocalTestClient(TestClient):
    send = httpx.Client.send  # o conftest bloqueia HTTP de rede; o TestClient é local


def page(text: bool = True, fmt: str = "JPEG", size=(850, 1100), dpi=100) -> bytes:
    img = Image.new("L", size, 255)
    if text:
        draw = ImageDraw.Draw(img)
        for y in range(80, 900, 30):
            draw.rectangle((60, y, 780, y + 8), fill=20)
    else:  # verso vazio com um pouco de sujeira do scanner
        draw = ImageDraw.Draw(img)
        draw.point([(10, 10), (400, 500), (700, 900)], fill=120)
    out = io.BytesIO()
    img.save(out, fmt, dpi=(dpi, dpi))
    return out.getvalue()


# --------------------------------------------------------------------------- catálogo

def test_catalog_is_consistent():
    ids = [m.id for b in sc.brands() for m in b.models]
    assert len(ids) == len(set(ids))
    for brand in sc.brands():
        assert brand.usb_vendor_ids and all(len(v) == 4 for v in brand.usb_vendor_ids)
        assert set(brand.driver_page) == {"windows", "mac"}
        for model in brand.models:
            for system in sc.SYSTEMS:
                assert set(model.protocols[system]) <= sc.PROTOCOLS, model.id
            if model.mac_alternative:
                assert sc.find_model(model.mac_alternative)
    names = {b.id for b in sc.brands()}
    assert {"kodak", "hp", "epson", "canon", "brother", "fujitsu", "avision"} <= names


def test_catalog_by_system_and_search():
    win = sc.catalog("windows", "i940")
    assert [b["id"] for b in win["brands"]] == ["kodak"]
    i940 = next(m for m in win["brands"][0]["models"] if m["id"] == "kodak-i940")
    assert i940["supported"] and i940["protocols"][0] == "twain"
    mac = sc.model_info(*sc.find_model("kodak-i940"), "macOS")
    assert not mac["supported"] and "i940M" in mac["warnings"][0]
    hp = sc.catalog("mac", "smart tank 517")["brands"][0]["models"][0]
    assert hp["id"] == "hp-smart-tank-517" and hp["protocols"] == ["ica", "escl"]
    with pytest.raises(sc.ScannerCatalogError):
        sc.catalog("linux-x")


# --------------------------------------------------------------------------- detecção

def test_detects_kodak_i940_by_twain_and_wia_as_one_scanner():
    got = sc.identify([
        {"source": "wia", "name": "KODAK Scanner: i940", "address": "wia-1"},
        {"source": "twain", "name": "KODAK Scanner: i940", "manufacturer": "Kodak Alaris", "address": "twain-1"},
    ], "windows")
    assert len(got["devices"]) == 1 and not got["choose_from_list"]
    dev = got["selected"]
    assert dev["model"]["id"] == "kodak-i940" and dev["confidence"] == 0.9
    assert dev["route"]["source"] == "twain" and [r["source"] for r in dev["routes"]] == ["twain", "wia"]


def test_detects_hp_smart_tank_517_by_driver_series_name_and_network():
    got = sc.identify([{"source": "wia", "name": "HP Smart Tank 510 series"}], "windows")
    assert got["selected"]["model"]["id"] == "hp-smart-tank-517"
    net = sc.identify([{"source": "escl", "name": "HP Smart Tank 510 series [3F2A1B]", "address": "http://192.168.0.20:8080/eSCL"}], "mac")
    assert net["selected"]["model"]["id"] == "hp-smart-tank-517" and net["selected"]["route"]["source"] == "escl"


def test_other_hp_falls_back_to_the_family():
    got = sc.identify([{"source": "wia", "name": "HP OfficeJet Pro 9010 series"}], "windows")
    assert got["selected"]["model"]["id"] == "hp-outros" and got["selected"]["confidence"] == 0.6


def test_usb_without_driver_asks_to_install_and_shows_the_list():
    got = sc.identify([{"source": "usb", "usb_vendor_id": "0x29CC", "usb_product_id": "4321", "name": "i940"}], "windows")
    dev = got["devices"][0]
    assert got["choose_from_list"] and got["selected"] is None
    assert dev["needs_driver"] and dev["model"]["id"] == "kodak-i940"
    assert "alarisworld" in dev["warnings"][-1]


def test_unknown_scanner_that_works_is_still_used():
    got = sc.identify([{"source": "twain", "name": "Scanner Genérico XYZ"}], "windows")
    assert got["selected"]["model"] is None and got["selected"]["usable"]


def test_nothing_found_and_wrong_protocol_for_the_system():
    assert sc.identify([], "mac")["choose_from_list"]
    assert sc.identify([{"source": "wia", "name": "HP Smart Tank 510 series"}], "mac")["choose_from_list"]
    with pytest.raises(sc.ScannerCatalogError):
        sc.identify([{"source": "bluetooth", "name": "x"}], "windows")


# --------------------------------------------------------------------------- PDF

def test_builds_pdf_dropping_blank_back_pages_and_keeping_size():
    pdf, count, blanks = ss.build_pdf([ss.Page(page()), ss.Page(page(False)), ss.Page(page(fmt="PNG"))])
    assert (count, blanks) == (2, 1)
    doc = pdfium.PdfDocument(pdf)
    assert len(doc) == 2 and [round(v) for v in doc[0].get_size()] == [612, 792]  # 850x1100 px a 100 DPI = carta


def test_jpeg_goes_into_the_pdf_without_recompressing():
    original = page()
    pdf, _, _ = ss.build_pdf([ss.Page(original)])
    assert original in pdf and len(pdf) < len(original) + 2048


def test_keeps_blank_pages_when_asked_and_accepts_a_ready_pdf():
    _, count, blanks = ss.build_pdf([ss.Page(page(False)), ss.Page(page())], remove_blank=False)
    assert (count, blanks) == (2, 0)
    pdf, _, _ = ss.build_pdf([ss.Page(page())])
    assert ss.build_pdf([ss.Page(pdf)])[1] == 1


@pytest.mark.parametrize("pages, message", [
    ([], "Nenhuma página"),
    ([ss.Page(b"nada disso")], "Formato"),
    ([ss.Page(page(False))], "em branco"),
])
def test_clear_errors(pages, message):
    with pytest.raises(ss.ScanError, match=message):
        ss.build_pdf(pages)


def test_scanned_pages_go_through_the_document_reader(monkeypatch):
    monkeypatch.setattr("app.services.certidao_reader.text_pages", lambda data, ct: (CCIR.splitlines(), "ocr"))
    fields, method, warning = ss.read_scan(ss.build_pdf([ss.Page(page())])[0])
    assert fields["kind"] == "ccir" and method == "ocr" and not warning


# --------------------------------------------------------------------------- rotas

@pytest.fixture
def client(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, autoflush=False)
    with sessions() as db:
        db.add_all([Organization(id=1, name="Org 1", slug="org-1"), Organization(id=2, name="Org 2", slug="org-2")])
        db.add_all([User(id=n, name=f"Pessoa {n}", email=f"p{n}@example.test", hashed_password="x",
                         organization_id=n, is_admin=True) for n in (1, 2)])
        db.commit()
    monkeypatch.setattr(ss, "read_scan", lambda pdf, kind=None: ({"kind": "ccir", "number": "123"}, "texto", ""))
    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="scanner-test")
    app.include_router(router)
    who = {"id": 1}

    @app.get("/csrf")
    def csrf(request: Request):
        return {"token": ensure_csrf_token(request)}

    def db_dependency():
        with sessions() as db:
            yield db

    def current_user():
        with sessions() as db:
            return db.get(User, who["id"])

    app.dependency_overrides[get_db] = db_dependency
    app.dependency_overrides[get_current_user_web] = current_user
    with LocalTestClient(app) as http:
        http.headers["X-CSRF-Token"] = http.get("/csrf").json()["token"]
        yield http, sessions, who


def test_scan_flow_draft_preview_confirm(client):
    http, sessions, who = client
    files = [("paginas", ("p1.jpg", page(), "image/jpeg")), ("paginas", ("p2.jpg", page(False), "image/jpeg"))]
    resp = http.post("/api/scanner/digitalizacoes", files=files,
                     data={"modelo": "kodak-i940", "scanner": "KODAK Scanner: i940", "origem": "twain", "destino": "sisgeo"})
    scan = resp.json()["scan"]
    assert resp.status_code == 200 and scan["status"] == "rascunho" and scan["pages"] == 1 and scan["blank_pages_removed"] == 1
    assert scan["scanner"]["label"] == "Kodak Alaris ScanMate i940" and scan["reading"]["kind"] == "ccir"

    pdf = http.get(scan["pdf_url"])
    assert pdf.headers["content-type"] == "application/pdf" and pdf.content.startswith(b"%PDF-")

    who["id"] = 2  # outra organização não vê
    assert http.get(f"/api/scanner/digitalizacoes/{scan['id']}").status_code == 404
    who["id"] = 1

    done = http.post(f"/api/scanner/digitalizacoes/{scan['id']}/confirmar", json={"fields": {"number": "999"}}).json()
    assert done["scan"]["status"] == "confirmado" and done["scan"]["confirmed"] == {"number": "999"}
    again = http.post(f"/api/scanner/digitalizacoes/{scan['id']}/confirmar", json={"fields": {}})
    assert again.status_code == 400 and "já foi confirmada" in again.json()["message"]
    with sessions() as db:
        row = db.get(ScannerScan, scan["id"])
        assert row.organization_id == 1 and json.loads(row.confirmed_json) == {"number": "999"}


def test_discard_and_csrf(client):
    http, sessions, _ = client
    resp = http.post("/api/scanner/digitalizacoes", files=[("paginas", ("p.jpg", page(), "image/jpeg"))])
    scan_id = resp.json()["scan"]["id"]
    assert http.delete(f"/api/scanner/digitalizacoes/{scan_id}").json() == {"ok": True}
    assert http.get(f"/api/scanner/digitalizacoes/{scan_id}").status_code == 404
    with sessions() as db:
        assert db.get(ScannerScan, scan_id).pdf is None
    del http.headers["X-CSRF-Token"]
    assert http.post("/api/scanner/digitalizacoes", files=[("paginas", ("p.jpg", page(), "image/jpeg"))]).status_code == 403


def test_catalog_and_identify_routes(client):
    http, _, _ = client
    assert http.get("/api/scanner/catalogo", params={"sistema": "mac", "q": "kodak"}).json()["brands"][0]["id"] == "kodak"
    assert http.get("/api/scanner/modelos/hp-smart-tank-517", params={"sistema": "windows"}).json()["model"]["supported"]
    assert http.get("/api/scanner/modelos/nao-existe").status_code == 404
    got = http.post("/api/scanner/identificar", json={"system": "windows", "devices": [{"source": "twain", "name": "KODAK Scanner: i940"}]}).json()
    assert got["selected"]["model"]["id"] == "kodak-i940"
    bad = http.post("/api/scanner/digitalizacoes", files=[("paginas", ("p.jpg", page(), "image/jpeg"))], data={"modelo": "xyz"})
    assert bad.status_code == 400 and "catálogo" in bad.json()["message"]


def test_sisgeo_only_users_can_use_the_scanner():
    assert path_allowed("/api/scanner/digitalizacoes")


def test_download_pdf_before_saving_applies_color_and_quality(client):
    """Baixar no passo 3: o PDF sai com a cor e a qualidade escolhidas e nada é gravado."""
    http, sessions, _ = client
    color = Image.new("RGB", (900, 1200), (200, 60, 40))
    buf = io.BytesIO()
    color.save(buf, "JPEG", quality=90, dpi=(300, 300))
    plan = json.dumps([{"f": 0, "p": None, "r": 0}])
    resp = http.post("/api/scanner/pdf/montar", files=[("paginas", ("p.jpg", buf.getvalue(), "image/jpeg"))],
                     data={"plano": plan, "cor": "cinza", "qualidade": "200", "nome": "Escritura pública"})
    assert resp.status_code == 200 and resp.headers["content-type"] == "application/pdf"
    assert resp.headers["content-disposition"] == 'attachment; filename="Escritura publica.pdf"'
    assert b"/DeviceGray" in resp.content and b"/Width 600" in resp.content  # 900 px a 300 dpi → 600 px a 200 dpi
    with sessions() as db:
        assert db.query(ScannerScan).count() == 0
    bad = http.post("/api/scanner/pdf/montar", files=[("paginas", ("p.jpg", buf.getvalue(), "image/jpeg"))], data={"plano": ""})
    assert bad.status_code == 400 and "Arrume as páginas" in bad.json()["message"]


def test_smaller_file_compression_shrinks_scanned_pages():
    """“Menor arquivo” recomprime até a página colorida de 300 dpi, que no “Normal” entra como veio do scanner."""
    img = Image.new("RGB", (1240, 1754), (244, 238, 220))
    draw = ImageDraw.Draw(img)
    for y in range(100, 1650, 40):
        draw.text((80, y), "Texto de teste de uma escritura ficticia " * 3, fill=(30, 30, 90))
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=95, dpi=(300, 300))
    pages = [ss.Page(data=buf.getvalue(), content_type="image/jpeg", filename="p.jpg")]
    plan = [{"f": 0, "p": None, "r": 0}]
    normal, _ = ss.build_from_plan(pages, plan, color="cor")
    smaller, _ = ss.build_from_plan(pages, plan, color="cor", compression="menor")
    assert len(normal) > len(buf.getvalue()) and len(smaller) < len(normal) * 0.7


def test_black_and_white_is_one_bit_smaller_than_color_and_keeps_faint_text():
    """Preto e branco sai em 1 bit (CCITT G4), bem menor que o colorido, e o texto claro não some."""
    img = Image.new("RGB", (1240, 1754), (236, 228, 205))  # papel amarelado
    draw = ImageDraw.Draw(img)
    for y in range(120, 1650, 36):
        draw.text((80, y), "Texto de teste de uma escritura ficticia " * 3, fill=(40, 40, 40))
    draw.rectangle((80, 1690, 600, 1700), fill=(150, 150, 150))  # traço claro, como letra fraca
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=92, dpi=(300, 300))
    pages = [ss.Page(data=buf.getvalue(), content_type="image/jpeg", filename="p.jpg")]
    plan = [{"f": 0, "p": None, "r": 0}]
    color, _ = ss.build_from_plan(pages, plan, color="cor", max_dpi=200, compression="menor")
    bw, count = ss.build_from_plan(pages, plan, color="pb", max_dpi=200, compression="menor")
    assert count == 1 and b"/CCITTFaxDecode" in bw and len(bw) < len(color) / 2
    page = pdfium.PdfDocument(bw)[0]
    assert round(page.get_width() / 72 * 200) == 827  # 1240 px a 300 dpi → 200 dpi, mesmo tamanho de folha
    shot = page.render(scale=200 / 72).to_pil().convert("L")
    assert shot.getpixel((267, 1130)) < 100 and shot.getpixel((800, 40)) > 200  # traço claro ficou, papel virou branco (posições a 200 dpi)


def test_unsaved_scan_expires_after_20_minutes(client):
    """Digitalização não guardada nem excluída some 20 minutos depois de criada; a guardada fica."""
    from datetime import timedelta

    http, sessions, _ = client
    old = http.post("/api/scanner/digitalizacoes", files=[("paginas", ("p.jpg", page(), "image/jpeg"))]).json()["scan"]
    kept = http.post("/api/scanner/digitalizacoes", files=[("paginas", ("p.jpg", page(), "image/jpeg"))]).json()["scan"]
    assert old["expires_at"]
    http.post(f"/api/scanner/digitalizacoes/{kept['id']}/confirmar", json={"fields": {}})
    with sessions() as db:
        for scan_id in (old["id"], kept["id"]):
            db.get(ScannerScan, scan_id).created_at -= timedelta(minutes=21)
        db.commit()
    gone = http.get(f"/api/scanner/digitalizacoes/{old['id']}")
    assert gone.status_code == 404 and "20 minutos" in gone.json()["detail"]
    with sessions() as db:
        assert ss.purge_old(db) == 1
        db.commit()
        assert db.get(ScannerScan, old["id"]) is None and db.get(ScannerScan, kept["id"]).status == "confirmado"
