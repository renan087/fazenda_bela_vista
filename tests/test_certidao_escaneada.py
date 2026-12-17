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


def _confere(r: dict, via: str = "ocr") -> None:
    assert r["ocr"] is True and r["leitura_imagem"] == via
    assert r["matricula"] == "4.321"
    assert r["denominacao"] == "Fazenda Água Limpa"
    assert r["municipio"] == "Piatã (BA)"
    assert r["area_ha"] == 48.5
    assert any(o["credor"] == "Banco do Brasil" for o in r["onus"])


@pytest.fixture
def ocr_falso(monkeypatch):
    """Sem Tesseract, cai no leitor do macOS; aqui ele devolve o texto da certidão (vale em qualquer sistema)."""
    lidas = []
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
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
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: False)
    with pytest.raises(cr.CertidaoError) as exc:
        cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False)
    msg = str(exc.value)
    assert "escaneada" in msg and "digite os dados nos próximos passos" in msg


def test_imagem_ilegivel_pede_foto_melhor(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: True)
    monkeypatch.setattr(ocr_macos, "ocr_png", lambda _png: "")
    with pytest.raises(cr.CertidaoError, match="foto reta"):
        cr.read_certidao(_png(), "image/png", ai=False)


@pytest.mark.skipif(not cr.ocr_available(), reason="sem leitor de imagem nesta máquina (Tesseract ou macOS)")
def test_ocr_de_verdade_le_a_certidao_escaneada(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    _confere(cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False))
    _confere(cr.read_certidao(_png(), "image/png", ai=False))


# ---- PDF imagem e foto vão para a Haiku; PDF com texto nunca

def _pdf_com_texto() -> bytes:
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.pdfgen import canvas

    pdfmetrics.registerFont(TTFont("Vera", os.path.join(os.path.dirname(reportlab.__file__), "fonts", "Vera.ttf")))
    buf = io.BytesIO()
    c = canvas.Canvas(buf)
    c.setFont("Vera", 7)
    y = 800
    for ln in [ln for p in TEXTO.split("\n") for ln in textwrap.wrap(p, 120)]:
        c.drawString(30, y, ln)
        y -= 12
    c.save()
    return buf.getvalue()


def test_pdf_escaneado_vai_para_a_haiku_pagina_por_pagina():
    vistas = []

    def haiku(jpg: bytes) -> str:
        img = Image.open(io.BytesIO(jpg))
        vistas.append((img.format, img.mode, max(img.size)))
        return TEXTO

    r = cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False, image_reader=haiku)
    _confere(r, "ia")
    assert vistas == [("JPEG", "L", vistas[0][2])] and vistas[0][2] <= 2000
    assert any("lida pela IA" in a for a in r["avisos"])


def test_foto_vai_para_a_haiku():
    _confere(cr.read_certidao(_png(), "image/png", ai=False, image_reader=lambda _jpg: TEXTO), "ia")


def test_pdf_com_texto_nunca_vai_para_a_haiku():
    def proibido(_jpg: bytes) -> str:
        raise AssertionError("PDF com texto não pode ir como imagem para a IA")

    r = cr.read_certidao(_pdf_com_texto(), "application/pdf", ai=False, image_reader=proibido)
    assert r["ocr"] is False and r["leitura_imagem"] == ""
    assert r["matricula"] == "4.321"


def test_haiku_falhou_cai_no_ocr_da_maquina(ocr_falso):
    def falha(_jpg: bytes) -> str:
        raise RuntimeError("sem rede")

    _confere(cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False, image_reader=falha), "ocr")


def test_haiku_falhou_sem_ocr_erro_claro(monkeypatch):
    monkeypatch.setattr(cr.shutil, "which", lambda _name: None)
    monkeypatch.setattr(ocr_macos, "available", lambda: False)
    with pytest.raises(cr.CertidaoError, match="digite os dados"):
        cr.read_certidao(_pdf_escaneado(), "application/pdf", ai=False, image_reader=lambda _jpg: "")


def test_pagina_que_a_haiku_nao_leu_vira_aviso():
    paginas = iter([TEXTO, ""])

    def haiku(_jpg: bytes) -> str:
        return next(paginas)

    buf = io.BytesIO()
    img = _imagem().convert("RGB")
    img.save(buf, "PDF", save_all=True, append_images=[img], resolution=200)
    r = cr.read_certidao(buf.getvalue(), "application/pdf", ai=False, image_reader=haiku)
    assert any("Não consegui ler a página" in a for a in r["avisos"])


def test_negrito_da_ia_sai_do_texto():
    r = cr.read_certidao(_png(), "image/png", ai=False, image_reader=lambda _jpg: TEXTO.replace("Fazenda Água Limpa", "**Fazenda Água Limpa**").replace("MATRÍCULA", "## MATRÍCULA"))
    _confere(r, "ia")
