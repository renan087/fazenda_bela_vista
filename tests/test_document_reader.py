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


MATRICULA = """REPÚBLICA FEDERATIVA DO BRASIL
CARTÓRIO DO REGISTRO DE IMÓVEIS DA COMARCA DE CARINHANHA - BA
CERTIDÃO DE INTEIRO TEOR
MATRÍCULA Nº 10.001 - FAZENDA EXEMPLO, com área de 150,4322 ha.
R-1-10.001 Compra e venda.
AV-18-10.001 Averbação da reserva legal.
R-32-10.001 Compra e venda.
Carinhanha, 02 de dezembro de 2026."""
RECIBO = """RECIBO DE INSCRIÇÃO DO IMÓVEL RURAL NO CAR
Registro no CAR: BA-2906907-0A1B.2C3D.4E5F.4071.829A.3B4C.5D6E.7F80 Data de Cadastro: 10/03/2021
Área Total do Imóvel: 229,3900 ha
Reserva Legal 45,8800 ha"""
DEMONSTRATIVO = """DEMONSTRATIVO DA SITUAÇÃO DAS INFORMAÇÕES DECLARADAS NO CAR
Registro no CAR: BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80
Situação do Cadastro: ATIVO
Data da consulta: 14/12/2026"""


def test_reads_registration_certificate_last_entry_area_and_date():
    got = dr.read_document(make_pdf(MATRICULA))
    assert (got.kind, got.number, got.issued_on) == ("matricula", "10.001", date(2026, 12, 2))
    assert got.extra["registro"] == "R-32" and got.extra["area_ha"] == "150,4322" and "REGISTRO DE IMÓVEIS" in got.extra["office"]


def test_reads_car_receipt_and_statement_with_the_full_car_number():
    rec = dr.read_document(make_pdf(RECIBO))
    assert (rec.kind, rec.number, rec.issued_on) == ("car_recibo", "BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80", date(2021, 3, 10))
    assert rec.extra["area_ha"] == "229,3900" and rec.extra["rl_ha"] == "45,8800"
    dem = dr.read_document(make_pdf(DEMONSTRATIVO))
    assert (dem.kind, dem.number, dem.extra["situacao"], dem.issued_on) == ("car_demonstrativo", "BA-2906907-0A1B2C3D4E5F4071829A3B4C5D6E7F80", "Ativo", date(2026, 12, 14))
