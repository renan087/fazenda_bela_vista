"""Página-base dos PDFs do SiSFarm: cabeçalho, rodapé, numeração "x de y" e montagem.

Uso:
    info = DocumentInfo(kind="Relatório de Estoque", title="Estoque", ...)
    pdf_bytes = build_pdf(info, story)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from io import BytesIO

from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import BaseDocTemplate, Frame, PageTemplate

from .theme import PALETTE, PORTRAIT, PageSpec, fonts


@dataclass
class DocumentInfo:
    kind: str  # ex.: "Relatório de Estoque" (aparece no cabeçalho e rodapé)
    title: str  # título grande da primeira página
    property_name: str
    issued_at: datetime
    issued_by: str = ""
    responsible: str = ""
    period_label: str = ""
    code: str = ""  # código do documento, para referência de quem recebe
    subtitle: str = ""
    page: PageSpec = field(default_factory=lambda: PORTRAIT)
    keywords: str = ""


def draw_brand_mark(c: Canvas, x: float, y: float, size: float) -> None:
    """Símbolo do SiSFarm (sol e lavoura) desenhado em vetor: nítido e leve."""
    p = PALETTE
    s = size
    c.saveState()
    c.setFillColor(p.brand_deep)
    c.roundRect(x, y, s, s, s * 0.24, stroke=0, fill=1)
    c.setFillColor(p.sun)
    c.circle(x + s * 0.53, y + s * 0.60, s * 0.205, stroke=0, fill=1)
    pale = c.beginPath()
    pale.moveTo(x + s * 0.20, y + s * 0.40)
    pale.curveTo(x + s * 0.30, y + s * 0.53, x + s * 0.50, y + s * 0.55, x + s * 0.64, y + s * 0.45)
    pale.curveTo(x + s * 0.58, y + s * 0.33, x + s * 0.50, y + s * 0.25, x + s * 0.43, y + s * 0.21)
    pale.curveTo(x + s * 0.31, y + s * 0.24, x + s * 0.23, y + s * 0.31, x + s * 0.20, y + s * 0.40)
    pale.close()
    c.setFillColor(p.pale)
    c.drawPath(pale, stroke=0, fill=1)
    leaf = c.beginPath()
    leaf.moveTo(x + s * 0.45, y + s * 0.20)
    leaf.curveTo(x + s * 0.55, y + s * 0.38, x + s * 0.70, y + s * 0.47, x + s * 0.82, y + s * 0.45)
    leaf.curveTo(x + s * 0.82, y + s * 0.30, x + s * 0.68, y + s * 0.18, x + s * 0.45, y + s * 0.20)
    leaf.close()
    c.setFillColor(p.accent)
    c.drawPath(leaf, stroke=0, fill=1)
    c.restoreState()


def draw_wordmark(c: Canvas, x: float, y: float, size: float = 10) -> float:
    """Escreve "SiSFarm" (verde + tinta). Retorna a largura usada."""
    f = fonts()
    c.setFont(f.bold, size)
    c.setFillColor(PALETTE.brand)
    c.drawString(x, y, "SiS")
    w1 = c.stringWidth("SiS", f.bold, size)
    c.setFillColor(PALETTE.ink)
    c.drawString(x + w1, y, "Farm")
    return w1 + c.stringWidth("Farm", f.bold, size)


def _draw_chrome(c: Canvas, info: DocumentInfo, page_no: int, total: int) -> None:
    spec, p, f = info.page, PALETTE, fonts()
    left, right = spec.margin_x, spec.width - spec.margin_x
    # Cabeçalho: marca à esquerda, tipo de documento à direita. Sem fios nem faixas.
    top = spec.height - spec.header_y
    draw_brand_mark(c, left, top - 4, 15)
    draw_wordmark(c, left + 21, top, 10)
    c.setFont(f.regular, 7.8)
    c.setFillColor(p.muted)
    header_right = info.kind if page_no == 1 else f"{info.kind}  ·  {info.property_name}"
    c.drawRightString(right, top + 0.5, header_right)
    # Rodapé: um fio fino, procedência à esquerda e paginação à direita.
    base = spec.footer_y
    c.setStrokeColor(p.line)
    c.setLineWidth(0.5)
    c.line(left, base + 12, right, base + 12)
    c.setFont(f.regular, 7)
    c.setFillColor(p.muted)
    issued = info.issued_at.strftime("%d/%m/%Y às %H:%M")
    origin = f"Emitido pelo SiSFarm em {issued}"
    if info.issued_by:
        origin += f" por {info.issued_by}"
    c.drawString(left, base, origin)
    page_label = f"Página {page_no} de {total}"
    c.setFont(f.bold, 7)
    c.setFillColor(p.ink_2)
    c.drawRightString(right, base, page_label)
    if info.code:
        w = c.stringWidth(page_label, f.bold, 7)
        c.setFont(f.regular, 7)
        c.setFillColor(p.muted)
        c.drawRightString(right - w - 10, base, info.code)


def _canvas_class(info: DocumentInfo):
    class _NumberedCanvas(Canvas):
        """Guarda as páginas e só desenha cabeçalho/rodapé no fim, quando o total é conhecido."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._pages: list[dict] = []

        def showPage(self):  # noqa: N802 (API do reportlab)
            self._pages.append(dict(self.__dict__))
            self._startPage()

        def save(self):
            total = len(self._pages)
            for state in self._pages:
                self.__dict__.update(state)
                _draw_chrome(self, info, self._pageNumber, total)
                super().showPage()
            super().save()

    return _NumberedCanvas


def build_pdf(info: DocumentInfo, story: list) -> bytes:
    spec = info.page
    buffer = BytesIO()
    doc = BaseDocTemplate(
        buffer,
        pagesize=spec.size,
        leftMargin=spec.margin_x,
        rightMargin=spec.margin_x,
        topMargin=spec.margin_top,
        bottomMargin=spec.margin_bottom,
        title=f"{info.kind} — {info.property_name}",
        author=info.issued_by or "SiSFarm",
        subject=info.subtitle or info.kind,
        creator="SiSFarm",
        producer="SiSFarm",
        keywords=info.keywords,
        lang="pt-BR",
        pageCompression=1,
    )
    frame = Frame(doc.leftMargin, doc.bottomMargin, doc.width, doc.height, id="content",
                  leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
    doc.addPageTemplates([PageTemplate(id="page", frames=[frame])])
    doc.build(story, canvasmaker=_canvas_class(info))
    return buffer.getvalue()
