"""Leitor de documentos em PDF: textos no formato dos originais, com dados inventados."""
import asyncio
import io
import json
from datetime import date
from types import SimpleNamespace

from reportlab.pdfgen import canvas

from app.services import document_reader as dr

CND_ITR = """MINISTÉRIO DA FAZENDA
CERTIDÃO NEGATIVA DE DÉBITOS RELATIVOS AOS TRIBUTOS FEDERAIS E À DÍVIDA
ATIVA DA UNIÃO DE IMÓVEL RURAL
CIB: D.123.4ZM-N
Nome do Imóvel: FAZENDA MODELO
Emitida às 12:23:42 do dia 04/11/2026 <hora e data de Brasília>.
Válida até 03/05/2027.
Código de controle da certidão: A1B2.3C4D.5E6F.7081
Qualquer rasura ou emenda invalidará este documento."""
CCIR = """CERTIFICADO DE CADASTRO DE IMÓVEL RURAL - CCIR
EMISSÃO EXERCÍCIO 2026
CÓDIGO DO IMÓVEL RURAL DENOMINAÇÃO DO IMÓVEL RURAL
123.456.789.012-3 FAZENDA MODELO
DATA DE LANÇAMENTO NÚMERO DO CCIR DATA DE GERAÇÃO DO CCIR
18/05/2026 12345678901 20/07/2026"""


def make_pdf(text: str) -> bytes:
    out = io.BytesIO()
    page = canvas.Canvas(out)
    for i, line in enumerate(text.splitlines()):
        page.drawString(40, 800 - 16 * i, line)
    page.save()
    return out.getvalue()


def test_reads_control_code_and_validity_of_the_itr_certificate():
    got = dr.read_document(make_pdf(CND_ITR))
    assert (got.kind, got.number, got.valid_until, got.issued_on) == ("cnd_itr", "A1B2.3C4D.5E6F.7081", date(2027, 5, 3), date(2026, 11, 4))
    assert got.reference == "Código de controle A1B2.3C4D.5E6F.7081" and got.extra["cib"] == "D1234ZMN"


def test_reads_year_and_property_code_of_the_ccir():
    got = dr.read_document(make_pdf(CCIR))
    assert (got.kind, got.number, got.year, got.reference, got.valid_until) == ("ccir", "123.456.789.012-3", "2026", "Exercício 2026", None)


def test_unknown_wrong_kind_or_broken_files_come_back_empty():
    assert not dr.read_document(make_pdf("Recibo de entrega da declaração do ITR"))
    assert not dr.read_document(make_pdf(CCIR), "cnd_itr")
    assert not dr.read_document(b"%PDF-1.4 quebrado") and not dr.read_document(b"")
    assert dr.read_document(make_pdf(CND_ITR.replace("03/05/2027", "45/13/2027"))).valid_until is None


def test_a_new_document_only_needs_a_registered_reader(monkeypatch):
    monkeypatch.setattr(dr, "_READERS", dict(dr._READERS))

    @dr.reader("outorga", title="Outorga de água", marks=r"OUTORGA DE DIREITO DE USO")
    def _outorga(text):
        return {"number": dr.find(text, r"Processo\s*:\s*(\S+)"), "valid_until": dr.find_date(text, r"V[aá]lida at[eé]")}

    got = dr.read_document(make_pdf("OUTORGA DE DIREITO DE USO\nProcesso: 12-34\nVálida até 01/02/2030"))
    assert (got.kind, got.number, got.valid_until) == ("outorga", "12-34", date(2030, 2, 1))


def test_farm_attachment_form_gets_the_fields_without_saving_anything(monkeypatch):
    from starlette.datastructures import UploadFile

    from app.web import routes

    monkeypatch.setattr(routes, "validate_csrf", lambda *a: None)
    monkeypatch.setattr(routes, "_farm_for_write", lambda *a: (SimpleNamespace(id=1), None))

    def read(content):
        res = asyncio.run(routes.read_farm_document_action(1, None, "x", UploadFile(io.BytesIO(content), filename="a.pdf"), db=None, user=None))
        return json.loads(res.body)["data"]

    assert read(make_pdf(CND_ITR)) == {"doc_type": "ITR", "title": "Certidão do ITR", "reference": "Código de controle A1B2.3C4D.5E6F.7081", "valid_until": "2027-05-03"}
    assert read(make_pdf(CCIR)) == {"doc_type": "CCIR", "title": "CCIR", "reference": "Exercício 2026", "valid_until": ""}
    assert read(b"nao e pdf") == {"doc_type": "", "title": "", "reference": "", "valid_until": ""}

    monkeypatch.setattr(routes, "_farm_for_write", lambda *a: (None, "negado"))
    assert asyncio.run(routes.read_farm_document_action(1, None, "x", UploadFile(io.BytesIO(b""), filename="a.pdf"), db=None, user=None)) == "negado"
