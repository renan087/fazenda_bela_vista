from io import BytesIO
from threading import Event, Thread
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw
from reportlab.pdfgen import canvas
from reportlab.lib.utils import ImageReader
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
import zxingcpp

import app.models  # noqa: F401
from app.db.base import Base
from app.services import meudanfe_service as md, purchase_import as pi, purchase_local_scan as local, purchase_note_reader as reader


KEY = "31261112345678000195550010000183221123456782"
SCOPE = {"organization_id": 1, "farm_id": 2, "user_id": 3}


def _pdf(*keys, image=None):
    buffer = BytesIO()
    pdf = canvas.Canvas(buffer)
    for key in keys:
        formatted = " ".join(key[index:index + 4] for index in range(0, len(key), 4))
        pdf.drawString(32, 780, f"CHAVE DE ACESSO: {formatted}")
        pdf.showPage()
    if image:
        pdf.drawImage(ImageReader(image), 32, 665, width=500, height=95)
    pdf.save()
    return buffer.getvalue()


def _barcode_image():
    barcode = memoryview(zxingcpp.write_barcode(zxingcpp.BarcodeFormat.Code128, KEY, 800, 120))
    return Image.frombytes("L", barcode.shape[::-1], barcode.tobytes())


def _note():
    return pi.ExtractedPurchaseNote(
        is_purchase_document=True, overall_confidence="high",
        supplier="Cooperativa", invoice_number="18322", purchase_date="2026-11-20",
        items=[pi.ExtractedPurchaseItem(name="Ureia", packs=2, price_per_pack=200)],
    )


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'purchase-read.sqlite'}")
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


def _read(sessions, raw=None, **scope):
    with sessions() as db:
        return reader.read_purchase_note(
            db, filename="nota.pdf", content_type="application/pdf",
            raw_bytes=raw if raw is not None else _pdf(KEY), **{**SCOPE, **scope},
        )[0]


def test_local_text_and_code128_in_image_and_scanned_pdf():
    image = _barcode_image()
    with BytesIO() as png:
        image.save(png, format="PNG")
        for raw, is_pdf, method in (
            (_pdf(KEY), True, "pdf_text"),
            (png.getvalue(), False, "barcode"),
            (_pdf(image=image), True, "barcode"),
        ):
            found = local.scan_purchase_note(raw, is_pdf)
            assert found["keys"] == [KEY]
            assert found["stages"][-1][0:2] == [method, "found"]
    assert not local._keys(KEY[:-1] + "0")


def test_local_ocr_receives_header_only_and_checks_digit(monkeypatch):
    monkeypatch.setattr(local, "_barcode_keys", lambda image: set())
    calls = []

    def ocr(command, *, input, **kwargs):
        assert command[0] == "tesseract"
        assert kwargs["timeout"] == 2.5
        with Image.open(BytesIO(input)) as crop:
            calls.append(crop.size)
        return SimpleNamespace(stdout=f"{KEY[:-1]}0\n{KEY}\n".encode())

    monkeypatch.setattr(local.subprocess, "run", ocr)
    with BytesIO() as png:
        Image.new("L", (680, 400), 255).save(png, format="PNG")
        result = local._scan(png.getvalue(), False)
    assert result["keys"] == [KEY]
    assert result["stages"][-1][:2] == ("ocr", "found")
    assert calls == [(680, 200)]


def test_small_barcode_in_danfe_screenshot_is_read_before_ocr():
    with _barcode_image() as barcode, Image.new("L", (666, 585), 255) as image, BytesIO() as png:
        with barcode.resize((316, 28), Image.Resampling.LANCZOS) as small:
            image.paste(small, (350, 28))
        draw = ImageDraw.Draw(image)
        for y in range(16, 576, 20):
            draw.line((20, y, 648, y), fill=30)
        assert not local._barcode_keys(image)
        image.save(png, format="PNG")
        result = local.scan_purchase_note(png.getvalue(), False)
    assert result["keys"] == [KEY]
    assert [stage[:2] for stage in result["stages"]] == [["barcode", "found"]]


def test_ambiguous_file_never_reaches_lookup_or_ai(monkeypatch, sessions):
    second_base = KEY[:42] + ("9" if KEY[42] != "9" else "1")
    second = second_base + md._compute_mod11_dv(second_base)
    monkeypatch.setattr(md, "lookup_nfe_by_access_key", lambda *a, **k: pytest.fail("consulta indevida"))
    monkeypatch.setattr(pi, "interpret_purchase_document", lambda **k: pytest.fail("leitura indevida"))
    with pytest.raises(reader.PurchaseReadError, match="mais de uma nota"):
        _read(sessions, _pdf(KEY, second))


@pytest.mark.parametrize("status, reason", [
    (202, "SEARCHING"), (401, "HTTP_401"), (403, "HTTP_403"), (429, "RATE_LIMITED"), (502, "XML_HTTP_403"),
    (422, "ERROR"),
])
def test_pending_denied_or_rate_limited_lookup_never_calls_ai(monkeypatch, sessions, status, reason):
    monkeypatch.setattr(reader, "scan_purchase_note", lambda *a: {"keys": [KEY]})
    monkeypatch.setattr(pi, "interpret_purchase_document", lambda **k: pytest.fail("leitura indevida"))

    def lookup(db, key, **scope):
        assert key == KEY
        assert scope == SCOPE
        raise md.MeuDanfeError("detalhe interno", status_code=status, provider_status=reason)

    monkeypatch.setattr(md, "lookup_nfe_by_access_key", lookup)
    with pytest.raises(reader.PurchaseReadError) as error:
        _read(sessions)
    assert error.value.status_code == (status if status in {202, 401, 403, 429} else 503)
    assert "detalhe interno" not in str(error.value)


def test_complete_xml_avoids_ai_and_records_usage(monkeypatch, sessions):
    note = _note()
    monkeypatch.setattr(md, "lookup_nfe_by_access_key", lambda *a, **k:
                        SimpleNamespace(extracted=note, source="local_cache", duration_ms=12))
    monkeypatch.setattr(pi, "interpret_purchase_document", lambda **k: pytest.fail("leitura indevida"))
    assert _read(sessions) == note
    with sessions() as db:
        metrics = md.build_nfe_repository_admin_metrics(db)["attachment_reads"]
    assert metrics["attachments"] == 1
    assert metrics["avoided_ai"] == 1
    assert next(row for row in metrics["rows"] if row["label"] == "Repositório interno")["duration"] == 12


def test_repeated_reads_share_ai_result_only_in_same_authorized_context(monkeypatch, sessions):
    raw = _pdf(KEY)
    calls = []
    monkeypatch.setattr(reader, "scan_purchase_note", lambda *a: {"keys": [KEY]})

    def not_found(*args, **kwargs):
        raise md.MeuDanfeError("indisponível", status_code=404, provider_status="NOT_FOUND")

    def ai(**kwargs):
        calls.append(kwargs)
        return pi.PurchaseExtractionResult(_note(), "openai", "test-model", "local_text", estimated_cost_usd=.001)

    monkeypatch.setattr(md, "lookup_nfe_by_access_key", not_found)
    monkeypatch.setattr(pi, "interpret_purchase_document", ai)
    assert _read(sessions, raw) == _read(sessions, raw, user_id=5)
    assert _read(sessions, raw + b"\n") == _note()  # outro arquivo com a mesma NF-e
    assert len(calls) == 1
    assert _read(sessions, raw, farm_id=4) == _note()
    assert len(calls) == 2
    with sessions() as db:
        metrics = md.build_nfe_repository_admin_metrics(db)["attachment_reads"]
    assert metrics["avoided_ai"] == 2
    assert metrics["cost_usd"] == pytest.approx(.002)


def test_concurrent_identical_upload_does_not_start_another_ai_call(monkeypatch, sessions):
    started, release = Event(), Event()
    results = []
    raw = b"attachment"
    monkeypatch.setattr(reader, "scan_purchase_note", lambda *a: {"keys": []})

    def ai(**kwargs):
        started.set()
        assert release.wait(5)
        return pi.PurchaseExtractionResult(_note(), "openai", "test-model", "local_text")

    monkeypatch.setattr(pi, "interpret_purchase_document", ai)
    worker = Thread(target=lambda: results.append(_read(sessions, raw)))
    worker.start()
    try:
        assert started.wait(5)
        with pytest.raises(reader.PurchaseReadError) as error:
            _read(sessions, raw)
        assert error.value.status_code == 202
        assert local.scan_purchase_note(_pdf(KEY), True) is None
    finally:
        release.set()
        worker.join(5)
    assert results == [_note()]


def test_ai_cannot_fill_an_invoice_that_conflicts_with_the_detected_key(monkeypatch, sessions):
    monkeypatch.setattr(reader, "scan_purchase_note", lambda *a: {"keys": [KEY]})

    def not_found(*args, **kwargs):
        raise md.MeuDanfeError("indisponível", status_code=404, provider_status="NOT_FOUND")

    note = _note().model_copy(update={"invoice_number": "123"})
    monkeypatch.setattr(md, "lookup_nfe_by_access_key", not_found)
    monkeypatch.setattr(pi, "interpret_purchase_document", lambda **kwargs:
                        pi.PurchaseExtractionResult(note, "openai", "test-model", "local_text"))
    with pytest.raises(reader.PurchaseReadError, match="não confere com a chave"):
        _read(sessions)
