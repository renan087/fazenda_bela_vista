import pytest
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
    assert not dr.read_document(make_pdf("Lista de compras da semana: arroz, feijão e café"))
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


# ------------------------------------------------------------------ documentos do imóvel e do cliente (casos fictícios)

ESCRITURA = """CARTÓRIO DE NOTAS DE EXEMPLÓPOLIS/BA
LIVRO: 22 - E
FOLHA: 045
ESCRITURA PÚBLICA DE COMPRA E VENDA DE IMÓVEL RURAL
SAIBAM todos quantos virem este público instrumento, que aos dez dias de março de dois mil e vinte e seis (10/03/2026), nesta Cidade e Comarca de Exemplópolis, Estado da Bahia,
compareceram as partes: de um lado, como QUTORGANTE VENDEDOR: JOSÉ DA SILVA
EXEMPLO, brasileiro, CPF 000.000.001-91; de outro lado, como OUTORGADA COMPRADORA: MARIA DE SOUZA TESTE, brasileira.
O imóvel FAZENDA BOA ESPERANÇA, com área de 120,5000 ha, matrícula nº 4.321 do Registro de Imóveis, CCIR nº 950.123.456.789-0,
Certificado de Cadastro de Imóvel Rural apresentado, certidão negativa de débitos relativos aos tributos federais apresentada,
pelo preço certo e ajustado de R$ 1.250.000,00 (um milhão...)."""

DITR = """RECIBO DE ENTREGA DA DECLARAÇÃO DO IMPOSTO SOBRE A PROPRIEDADE TERRITORIAL RURAL
EXERCÍCIO 2026
CIB: 1.234.567-8  Nome do imóvel: FAZENDA EXEMPLO
Área total do imóvel (ha): 229,3900
Imposto devido: R$ 145,30
Número do recibo: 12.34.56.78.90-12
Recebida em 28/09/2026"""

ART = """ANOTAÇÃO DE RESPONSABILIDADE TÉCNICA - ART Lei nº 6.496/1977
CREA-BA  ART de Obra ou Serviço Nº BA20260012345
Registrada em: 05/11/2026"""

GEO = """SISTEMA DE GESTÃO FUNDIÁRIA - SIGEF
Denominação: FAZENDA EXEMPLO
Código da certificação: 1a2b3c4d-0000-4abc-9def-1234567890ab
Área: 229,3900 ha
Data da certificação: 12/08/2025"""

LICENCA = """INEMA - INSTITUTO DO MEIO AMBIENTE
LICENÇA AMBIENTAL POR ADESÃO E COMPROMISSO
Licença Nº 2026.001.000123/INEMA/LIC-00123
Emitida em 03/02/2026
Válida até 03/02/2030"""

OUTORGA = """AGÊNCIA NACIONAL DE ÁGUAS - ANA
OUTORGA DE DIREITO DE USO DE RECURSOS HÍDRICOS
Portaria nº 1.234/2026, publicada em 10/01/2026
Vazão: 50,0 m³/h  Válida até 10/01/2036"""

CONTRATO = """CONTRATO PARTICULAR DE ARRENDAMENTO RURAL
Área de 80,0000 ha, pelo valor anual de R$ 40.000,00, com prazo de vigência até 30/09/2029.
Exemplópolis, 01 de outubro de 2026."""

CND_CONJUNTA = """MINISTÉRIO DA FAZENDA
CERTIDÃO NEGATIVA DE DÉBITOS RELATIVOS AOS CRÉDITOS TRIBUTÁRIOS FEDERAIS E À DÍVIDA ATIVA DA UNIÃO
Nome: JOSÉ DA SILVA EXEMPLO
CPF: 000.000.001-91
Emitida às 10:11:12 do dia 02/12/2026 <hora e data de Brasília>.
Válida até 31/05/2027.
Código de controle da certidão: 1A2B.3C4D.5E6F.7A8B"""

IBAMA = """MINISTÉRIO DO MEIO AMBIENTE - IBAMA
CERTIDÃO NEGATIVA DE EMBARGOS
CPF/CNPJ: 000.000.001-91  Nome: JOSÉ DA SILVA EXEMPLO
NADA CONSTA NA LISTA DE EMBARGOS DO IBAMA
Número da Certidão: AB12CD34EF56
Emitido em: 13/12/2026  Validade até: 12/01/2027"""

CNH = """REPÚBLICA FEDERATIVA DO BRASIL
CARTEIRA NACIONAL DE HABILITAÇÃO
NOME: MARIA DE SOUZA TESTE
DATA, LOCAL E UF DE NASCIMENTO 01/02/1980, SALVADOR, BA
CPF 000.000.001-91  Nº REGISTRO 01234567890  VALIDADE 15/06/2031  CAT. HAB. AB
DATA EMISSÃO 15/06/2021"""

CIN = """REPÚBLICA FEDERATIVA DO BRASIL
CARTEIRA DE IDENTIDADE NACIONAL
NOME: MARIA DE SOUZA TESTE
CPF 000.000.001-91  DATA DE NASCIMENTO 01/02/1980
ÓRGÃO EXPEDIDOR: SSP/BA  DATA DE EMISSÃO 10/10/2024  VALIDADE 10/10/2034"""

RG = """REPÚBLICA FEDERATIVA DO BRASIL  CARTEIRA DE IDENTIDADE
REGISTRO GERAL 12.345.678-9  DATA DE EXPEDIÇÃO 20/05/2010
NOME: JOSÉ DA SILVA EXEMPLO
DATA DE NASCIMENTO 03/04/1970  CPF 000.000.001-91"""

CARTAO_CNPJ = """REPÚBLICA FEDERATIVA DO BRASIL
CADASTRO NACIONAL DA PESSOA JURÍDICA
COMPROVANTE DE INSCRIÇÃO E DE SITUAÇÃO CADASTRAL
NÚMERO DE INSCRIÇÃO 11.222.333/0001-81  DATA DE ABERTURA 01/03/2015
NOME EMPRESARIAL
AGROPECUARIA EXEMPLO LTDA
SITUAÇÃO CADASTRAL ATIVA
Emitido no dia 05/12/2026 às 10:00:00"""

COMPROVANTE_CPF = """Comprovante de Situação Cadastral no CPF
Nº do CPF: 000.000.001-91
Nome: JOSÉ DA SILVA EXEMPLO
Data de Nascimento: 03/04/1970
Situação Cadastral: REGULAR
Comprovante emitido às: 09:00:00 do dia 06/12/2026"""

CONTA_LUZ = """COELBA - NEOENERGIA
NOTA FISCAL / CONTA DE ENERGIA ELÉTRICA
Titular: MARIA DE SOUZA TESTE
Código do cliente: 7012345678  Mês de referência: NOV/2026
CEP: 45000-000  Data de emissão: 02/12/2026"""

CASAMENTO = """REPÚBLICA FEDERATIVA DO BRASIL  REGISTRO CIVIL DAS PESSOAS NATURAIS
CERTIDÃO DE CASAMENTO
MATRÍCULA 000000 01 55 2015 2 00008 094 0003264 25
Regime de bens: comunhão parcial de bens
Exemplópolis, 04 de maio de 2015."""


def test_reads_the_scanned_style_deed_even_with_ocr_slips():
    got = dr.read_text(ESCRITURA)
    assert got.kind == "escritura"  # vale o título, não o "CCIR" e a "certidão negativa" citados no meio
    assert got.number == "Livro 22-E, folha 045" and got.issued_on == date(2026, 3, 10)
    assert got.reference == "Escritura de compra e venda de imóvel rural — Livro 22-E, folha 045"
    x = got.extra
    assert (x["municipio"], x["matricula"], x["area_ha"], x["valor"]) == ("Exemplópolis", "4.321", "120,5000", "1.250.000,00")
    assert (x["outorgante"], x["outorgado"]) == ("JOSÉ DA SILVA EXEMPLO", "MARIA DE SOUZA TESTE")  # nome em 2 linhas e "QUTORGANTE"
    assert x["cartorio"].startswith("CARTÓRIO DE NOTAS")


def test_registration_certificate_that_cites_a_deed_stays_a_registration():
    text = MATRICULA.replace("R-1-10.001 Compra e venda.", "R-1-10.001 Por escritura pública de compra e venda lavrada no Livro 3.")
    assert dr.read_text(text).kind == "matricula"


@pytest.mark.parametrize("text, kind, number, other", [
    (DITR, "ditr", "12.34.56.78.90-12", {"cib": "12345678", "area_ha": "229,3900", "imposto": "145,30"}),
    (ART, "art", "BA20260012345", {"conselho": "CREA-BA"}),
    (GEO, "geo", "1a2b3c4d-0000-4abc-9def-1234567890ab", {"area_ha": "229,3900"}),
    (LICENCA, "licenca", "2026.001.000123/INEMA/LIC-00123", {"orgao": "INEMA"}),
    (OUTORGA, "outorga", "1.234/2026", {"orgao": "ANA", "vazao": "50,0 m³/h"}),
    (CONTRATO, "contrato", "", {"tipo": "arrendamento rural", "area_ha": "80,0000", "valor": "40.000,00"}),
    (CND_CONJUNTA, "cnd_cpf", "1A2B.3C4D.5E6F.7A8B", {"documento": "000.000.001-91", "nome": "JOSÉ DA SILVA EXEMPLO", "status": "negativa"}),
    (IBAMA, "ibama_cne", "AB12CD34EF56", {"status": "negativa", "documento": "000.000.001-91", "nome": "JOSÉ DA SILVA EXEMPLO"}),
    (CNH, "cnh", "01234567890", {"nome": "MARIA DE SOUZA TESTE", "cpf": "000.000.001-91", "nascimento": "01/02/1980", "categoria": "AB"}),
    (CIN, "cin", "000.000.001-91", {"nome": "MARIA DE SOUZA TESTE", "orgao": "SSP/BA"}),
    (RG, "rg", "12.345.678-9", {"nome": "JOSÉ DA SILVA EXEMPLO", "cpf": "000.000.001-91"}),
    (CARTAO_CNPJ, "cartao_cnpj", "11.222.333/0001-81", {"nome": "AGROPECUARIA EXEMPLO LTDA", "situacao": "ATIVA"}),
    (COMPROVANTE_CPF, "comprovante_cpf", "000.000.001-91", {"nome": "JOSÉ DA SILVA EXEMPLO", "situacao": "REGULAR"}),
    (CONTA_LUZ, "comprovante_residencia", "7012345678", {"empresa": "COELBA", "cep": "45000-000", "titular": "MARIA DE SOUZA TESTE"}),
    (CASAMENTO, "certidao_civil", "00000001552015200008094000326425", {"tipo": "casamento", "regime_bens": "comunhão parcial de bens"}),
])
def test_reads_property_and_client_documents(text, kind, number, other):
    got = dr.read_text(text)
    assert (got.kind, got.number) == (kind, number)
    for key, value in other.items():
        assert got.extra[key] == value, key


def test_dates_of_new_documents():
    assert dr.read_text(DITR).issued_on == date(2026, 9, 28) and dr.read_text(DITR).year == "2026"
    assert dr.read_text(LICENCA).valid_until == date(2030, 2, 3)
    assert dr.read_text(OUTORGA).valid_until == date(2036, 1, 10)
    assert dr.read_text(CONTRATO).valid_until == date(2029, 9, 30)
    assert dr.read_text(CNH).valid_until == date(2031, 6, 15)
    assert dr.read_text(CND_CONJUNTA).valid_until == date(2027, 5, 31)
    assert dr.read_text(GEO).issued_on == date(2025, 8, 12)
