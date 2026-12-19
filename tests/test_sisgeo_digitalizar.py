import io
import json

import pypdfium2 as pdfium
import pytest

from app.db.session import get_db
from app.models import ScannerScan
from app.models.area_record import AreaProperty
from app.routers.scanner import router as scanner_router
from app.routers.sisgeo_digitalizar import router as digitalizar_router
from app.services import scanner_cadastro
from app.services import scanner_scans as ss
from test_area_analysis import area_app  # noqa: F401
from test_area_cessions import Office
from test_document_reader import CCIR, MATRICULA, make_pdf
from test_scanner import page


def pages_pdf(*texts: str) -> bytes:
    from reportlab.pdfgen import canvas

    out = io.BytesIO()
    c = canvas.Canvas(out)
    for text in texts:
        c.drawString(40, 800, text)
        c.showPage()
    c.save()
    return out.getvalue()


def _pdf_pages(data: bytes) -> list:
    doc = pdfium.PdfDocument(data)
    return [(round(p.get_width()), round(p.get_height()), p.get_rotation()) for p in doc]


def test_pages_in_the_chosen_order_mixing_scanner_and_pdf():
    sent = pages_pdf("Primeira", "Segunda", "Terceira")
    files = [ss.Page(page(dpi=100)), ss.Page(sent)]
    pdf, count = ss.build_from_plan(files, [{"f": 1, "p": 2}, {"f": 0, "r": 90}, {"f": 1, "p": 0, "r": 180}])
    assert count == 3
    sizes = _pdf_pages(pdf)
    assert sizes[1][:2] == (792, 612)  # a folha do scanner (850×1100 a 100 dpi) virou deitada
    assert sizes[2][2] == 180 and sizes[0][2] == 0  # página do PDF gira sem perder o texto


def test_color_and_quality_only_change_scanner_pages():
    img = page(dpi=300, size=(2550, 3300))
    gray, _ = ss.build_from_plan([ss.Page(img)], [{"f": 0}], color="pb", max_dpi=200)
    doc = pdfium.PdfDocument(gray)
    assert round(doc[0].get_width()) == 612  # mesmo tamanho de folha, menos pontos
    same, _ = ss.build_from_plan([ss.Page(img)], [{"f": 0}])
    assert img in same  # sem mudança, o JPEG entra como veio


@pytest.mark.parametrize("plan, message", [
    ([], "Nenhuma página"), ([{"f": 3}], "ordem das páginas"), ([{"f": 0, "r": 45}], "ordem das páginas"),
    ([{"f": 1, "p": 9}], "não existe mais"),
])
def test_plan_errors(plan, message):
    with pytest.raises(ss.ScanError, match=message):
        ss.build_from_plan([ss.Page(page()), ss.Page(pages_pdf("Uma"))], plan)


def test_pdf_thumbs_and_errors():
    thumbs = ss.pdf_thumbs(pages_pdf("Um", "Dois"))
    assert len(thumbs) == 2 and all(t.startswith("data:image/jpeg;base64,") for t in thumbs)
    with pytest.raises(ss.ScanError, match="não é PDF"):
        ss.pdf_thumbs(page())
    big = ss.pdf_thumbs(pages_pdf("Um", "Dois"), width=900, only=1)
    assert len(big) == 1 and len(big[0]) > len(thumbs[1])
    with pytest.raises(ss.ScanError, match="não existe"):
        ss.pdf_thumbs(pages_pdf("Um"), only=3)


def test_one_file_with_two_documents_is_reported_by_page():
    escritura = "ESCRITURA PÚBLICA DE COMPRA E VENDA\nSAIBAM quantos virem esta escritura"
    parts = ss.document_parts([escritura, "continuação da escritura, sem título", CCIR])
    assert [(p["kind"], p["first"], p["last"]) for p in parts] == [("escritura", 1, 2), ("ccir", 3, 3)]
    assert ss.document_parts([CCIR, "verso"]) == [{"kind": "ccir", "title": "CCIR", "first": 1, "last": 2}]


def test_cadastro_changes_states():
    prop = AreaProperty(name="Fazenda", ccir_number="", registration="10.001", registry_office="Cartório de Carinhanha", declared_area_ha=42.3)
    assert scanner_cadastro.changes(prop, {"kind": "ccir", "number": "950.106.123.456-7"}) == [
        {"key": "ccir_number", "label": "Código do imóvel (CCIR)", "before": "", "after": "950.106.123.456-7", "state": "vazio"}]
    esc = {"kind": "escritura", "extra": {"matricula": "10001", "area_ha": "42,3000 ha"}}
    assert [c["state"] for c in scanner_cadastro.changes(prop, esc)] == ["igual", "igual"]
    mat = {"kind": "matricula", "number": "10.002", "extra": {"office": "1º Registro de Imóveis"}}
    assert [c["state"] for c in scanner_cadastro.changes(prop, mat)] == ["substitui", "substitui"]
    assert scanner_cadastro.apply(prop, mat, ["registry_office"]) == 1
    assert prop.registration == "10.001" and prop.registry_office == "1º Registro de Imóveis"
    assert scanner_cadastro.changes(prop, {"kind": "cnh", "number": "1"}) == []


def _scan(o, pdf: bytes, reading: dict) -> str:
    db = next(o.app.app.dependency_overrides[get_db]())
    import uuid

    sid = uuid.uuid4().hex
    db.add(ScannerScan(id=sid, organization_id=1, user_id=_user_id(db), status="rascunho", pdf=pdf, pdf_size=len(pdf), page_count=1,
                       kind=reading.get("kind", ""), reading_json=json.dumps({"fields": reading, "warning": ""}), created_at=ss._now()))
    db.commit()
    return sid


def _user_id(db) -> int:
    from app.models import User
    from test_area_analysis import ADMIN

    return db.query(User).filter(User.email == ADMIN).one().id


def _prop(o, pid) -> AreaProperty:
    db = next(o.app.app.dependency_overrides[get_db]())
    return db.get(AreaProperty, pid)


def test_attach_keeps_the_cadastro_unless_asked(area_app):  # noqa: F811
    area_app.app.include_router(scanner_router)
    area_app.app.include_router(digitalizar_router)
    o = Office(area_app)
    pid = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    before = _prop(o, pid)
    office, registration = before.registry_office, before.registration
    head = {"X-CSRF-Token": o.csrf}

    # matrícula guardada pelo Digitalizar com a chave desligada: o cadastro não muda
    sid = _scan(o, make_pdf(MATRICULA), {"kind": "matricula", "number": "10.001", "extra": {"office": "Outro Cartório"}})
    saved = area_app.post(f"/sisgeo/digitalizados/{sid}/guardar", json={"imovel_id": pid, "tipo": "matricula:10001"}, headers=head)
    assert saved.status_code == 200 and saved.json()["data"]["version"] == 1, saved.text
    seen = area_app.post(f"/sisgeo/digitalizados/{sid}/cadastro", json={"imovel_id": pid}, headers=head).json()["campos"]
    assert [(c["key"], c["state"]) for c in seen] == [("registration", "igual"), ("registry_office", "substitui")]
    done = area_app.post(f"/sisgeo/digitalizados/{sid}/cadastro", json={"imovel_id": pid, "aplicar": []}, headers=head).json()
    assert done == {"ok": True, "atualizados": 0}
    prop = _prop(o, pid)
    assert (prop.registry_office, prop.registration) == (office, registration)
    db = next(area_app.app.dependency_overrides[get_db]())
    row = db.get(ScannerScan, sid)
    assert row.status == "confirmado" and row.pdf is None
    again = area_app.post(f"/sisgeo/digitalizados/{sid}/cadastro", json={"imovel_id": pid, "aplicar": []}, headers=head)
    assert again.status_code == 400

    # CCIR com a chave ligada: só o campo marcado vai para a ficha
    sid = _scan(o, make_pdf(CCIR), {"kind": "ccir", "number": "950.106.123.456-7"})
    out = area_app.post(f"/sisgeo/digitalizados/{sid}/cadastro", json={"imovel_id": pid, "aplicar": ["ccir_number"]}, headers=head).json()
    assert out["atualizados"] == 1 and _prop(o, pid).ccir_number == "950.106.123.456-7"

    # sem chave CSRF, outro tipo e rascunho que não existe
    assert area_app.post(f"/sisgeo/digitalizados/{sid}/cadastro", json={"imovel_id": pid}).status_code in (400, 403)
    sid = _scan(o, make_pdf(CCIR), {"kind": "x", "number": "1"})
    bad = area_app.post(f"/sisgeo/digitalizados/{sid}/guardar", json={"imovel_id": pid, "tipo": "ccir"}, headers=head)
    assert bad.status_code == 422 and "janela do documento" in bad.json()["message"]
    assert area_app.post("/sisgeo/digitalizados/naoexiste/cadastro", json={"imovel_id": pid}, headers=head).status_code == 404


def test_pdf_pages_route(area_app):  # noqa: F811
    area_app.app.include_router(scanner_router)
    o = Office(area_app)
    files = {"arquivo": ("doc.pdf", io.BytesIO(pages_pdf("Um", "Dois", "Três")), "application/pdf")}
    out = area_app.post("/api/scanner/pdf/paginas", data={"csrf_token": o.csrf}, files=files).json()
    assert out["ok"] and out["pages"] == 3 and len(out["thumbs"]) == 3
    files = {"arquivo": ("foto.jpg", io.BytesIO(page()), "image/jpeg")}
    assert "não é PDF" in area_app.post("/api/scanner/pdf/paginas", data={"csrf_token": o.csrf}, files=files).json()["message"]
