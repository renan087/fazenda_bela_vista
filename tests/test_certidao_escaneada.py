"""Certidão escaneada (PDF só com imagem) e foto. Dados 100% fictícios: o repositório é público."""
import io
import os
import textwrap

import pytest
import reportlab
from PIL import Image, ImageDraw, ImageFont

from app.services import certidao_reader as cr
from app.services import ocr_macos

TEXTO = """REGISTRO DE IMÓVEIS DA COMARCA DE PIATÃ - BA
CERTIDÃO DE INTEIRO TEOR
MATRÍCULA Nº 4.321 LIVRO 2-C FOLHA 87
IMÓVEL: Uma área de terras rurais com 48,5000 ha (quarenta e oito hectares e cinquenta ares), denominada Fazenda Água Limpa, situada no município de Piatã - BA, confrontando ao norte com terras de Fazenda Boa Esperança; ao sul com o Córrego Fundo; ao leste com a Estrada Municipal; e ao oeste com Fazenda São José.
Proprietário: JOÃO DA SILVA, brasileiro, lavrador, CPF 111.222.333-96. Matrícula aberta em 12/03/1998.
R-1/M4.321 - Em 12/03/1998. COMPRA E VENDA. Adquirente: JOÃO DA SILVA. Preço R$ 20.000,00.
R-5/M4.321 - Em 10/06/2022. HIPOTECA CEDULAR DE 1º GRAU. Cédula Rural Hipotecária nº 40/00555-1, emitida em 10/06/2022, no valor de R$ 150.000,00, credor BANCO DO BRASIL S.A., vencimento em 10/06/2029.
CERTIFICO que sobre o imóvel consta o ônus do R-5. Piatã, 01 de dezembro de 2026."""


def _imagem() -> Image.Image:
    fonte = ImageFont.truetype(os.path.join(os.path.dirname(reportlab.__file__), "fonts", "Vera.ttf"), 28)
    linhas = [ln for p in TEXTO.split("\n") for ln in textwrap.wrap(p, 85)]
    img = Image.new("L", (1700, 2200), 255)
    d = ImageDraw.Draw(img)
    for i, ln in enumerate(linhas):
        d.text((60, 60 + 44 * i), ln, fill=0, font=fonte)
    return img


def _png() -> bytes:
    buf = io.BytesIO()
    _imagem().save(buf, "PNG")
    return buf.getvalue()


def _pdf_escaneado() -> bytes:
    buf = io.BytesIO()
    _imagem().convert("RGB").save(buf, "PDF", resolution=200)
    return buf.getvalue()


def _confere(r: dict) -> None:
    assert r["ocr"] is True
    assert r["matricula"] == "4.321"
    assert r["denominacao"] == "Fazenda Água Limpa"
    assert r["municipio"] == "Piatã (BA)"
    assert r["area_ha"] == 48.5
    assert any(o["credor"] == "Banco do Brasil" for o in r["onus"])


@pytest.fixture
def ocr_falso(monkeypatch):
    """Sem Tesseract, cai no leitor do macOS; aqui ele devolve o texto da certidão (vale em qualquer sistema)."""
    lidas = []
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: True)

    def ler(png: bytes) -> str:
        lidas.append(Image.open(io.BytesIO(png)).size)
        return TEXTO

    monkeypatch.setattr(ocr_macos, "ocr_png", ler)
    return lidas


def test_pdf_escaneado_sem_tesseract_usa_o_leitor_do_macos(ocr_falso):
    pdf = _pdf_escaneado()
    assert cr._pdf_pages(pdf) == [""]  # PDF só com imagem: não há texto
    _confere(cr.read_certidao(pdf, "application/pdf", ai=False))
    assert len(ocr_falso) == 1


@pytest.mark.parametrize("ctype", ["image/png", "image/jpeg"])
def test_foto_da_certidao(ocr_falso, ctype):
    img = _imagem()
    buf = io.BytesIO()
    img.save(buf, "PNG" if ctype == "image/png" else "JPEG")
    _confere(cr.read_certidao(buf.getvalue(), ctype, ai=False))


def test_sem_leitor_de_imagem_erro_claro_com_proximo_passo(monkeypatch):
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: False)
    with pytest.raises(cr.CertidaoError) as exc:
        cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False)
    msg = str(exc.value)
    assert "escaneada" in msg and "digite os dados nos próximos passos" in msg


def test_imagem_ilegivel_pede_foto_melhor(monkeypatch):
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: True)
    monkeypatch.setattr(ocr_macos, "ocr_png", lambda _png: "")
    with pytest.raises(cr.CertidaoError, match="foto reta"):
        cr.read_certidao(_png(), "image/png", ai=False)


@pytest.mark.skipif(not cr.ocr_available(), reason="sem leitor de imagem nesta máquina (Tesseract ou macOS)")
def test_ocr_de_verdade_le_a_certidao_escaneada():
    _confere(cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False))
    _confere(cr.read_certidao(_png(), "image/png", ai=False))
