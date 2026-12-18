"""PDF da declaração de semoventes: folha A4 em pé, com os campos, os textos e as três assinaturas do modelo usado no banco.

O documento leva só o que o modelo pede, mais o credor e o contrato do animal preso em dívida. Avisos, conferências e resumos ficam na tela.
"""

from __future__ import annotations

import io
from decimal import Decimal
from typing import Any

from reportlab.lib.utils import simpleSplit
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfgen import canvas as pdfcanvas

from app.services.area_report import PAGE_H, PAGE_W, K, _Page, _register_fonts

INK, SUB, LINE, GREEN, DARK, SOFT = "#16201A", "#66716A", "#E3E8E2", "#446A36", "#294127", "#EEF3EB"
LEFT, RIGHT, TOP, BOTTOM = 38.0, 756.0, 42.0, 1089.0
WIDTH = RIGHT - LEFT
HEAD_H = 40.0
# (título, largura em %, alinhamento, negrito)
COLUMNS = [
    ("Qtde", 5.3, "right", True), ("Espécie", 9.1, "left", True), ("Raça", 7.6, "left", False), ("Finalidade", 9.6, "left", False), ("Grau mest.", 9.8, "left", False),
    ("Idade\nmeses", 6.0, "center", False), ("Penhorável", 8.8, "center", False), ("Cor", 7.0, "left", False), ("% de participação", 9.7, "center", False),
    ("Gravame", 7.4, "center", False), ("Valor unitário", 8.3, "right", False), ("Valor total", 11.4, "right", True),
]
NOTES = [
    ("Penhorável:", "informar código (1) para impenhorável e (2) para penhorável (preenchimento obrigatório)."),
    ("Gravame:", "informar se o gravame é interno (vinculado ao Banco) ou externo (vinculado a terceiros) (preenchimento obrigatório)."),
]
STATEMENT = ("Declaro para os devidos fins a posse dos semoventes acima relacionados, bem como que os mesmos, assinalados sem gravames (Não), "
             "encontram-se livres e desembaraçados de todos e quaisquer ônus reais, legais ou convencionais.")


def _width(text: str, size: float, weight: int) -> float:
    return pdfmetrics.stringWidth(text, f"Inter-{weight}", size)


def _cell(text: str, width: float, weight: int, size: float = 11.5) -> tuple[list[str], float]:
    """Quebra nas palavras; palavra maior que a coluna diminui a letra em vez de vazar."""
    words = text.split() or [""]
    while size > 7 and max(_width(word, size, weight) for word in words) > width:
        size -= 0.5
    return simpleSplit(text, f"Inter-{weight}", size, width) or [""], size


def _values(g: Any) -> list[str]:
    from app.services.area_livestock import LIENS, brl

    return [
        f"{g.quantity:,}".replace(",", "."), g.category if g.species == "Bovino" else f"{g.category} ({g.species.lower()})", g.breed or "-", g.purpose or "-", g.blood or "-",
        "-" if g.age_months is None else f"{g.age_months:02d}", "2" if g.pledgeable else "1", g.color or "-", f"{g.share}%", LIENS[g.lien], brl(g.unit_value), brl(g.quantity * g.unit_value),
    ]


def _debt(g: Any) -> str:
    """De que dívida o animal é garantia. Vai logo abaixo da linha dele."""
    if g.lien == "nao":
        return ""
    parts = ["Garantia de dívida neste banco" if g.lien == "interno" else "Garantia de dívida com terceiros"]
    if g.lien_holder:
        parts.append(f"Credor: {g.lien_holder}")
    if g.lien_contract:
        parts.append(f"Contrato: {g.lien_contract}")
    return "  ·  ".join(parts)


class _Sheet:
    """Escreve de cima para baixo e abre outra folha quando o próximo bloco não cabe."""

    def __init__(self, total: int, head: dict | None = None) -> None:
        self.total, self.head = total, head or {}
        self.buffer = io.BytesIO()
        self.c = pdfcanvas.Canvas(self.buffer, pagesize=(PAGE_W * K, PAGE_H * K))
        self.c.setTitle("Declaração de semoventes")
        self.p, self.y, self.pages = _Page(self.c), TOP, 1
        self._top()

    def _top(self) -> None:
        """Cabeçalho da empresa de assistência técnica em cada folha: logotipo (ou o nome) e, à direita, nome, CNPJ e cidade."""
        from PIL import Image

        name = self.head.get("name", "")
        drawn = False
        if self.head.get("logo"):
            try:
                img = Image.open(io.BytesIO(self.head["logo"])).convert("RGBA")
                scale = min(150 / img.width, 44 / img.height)
                w, h = img.width * scale, img.height * scale
                self.p.png(img, LEFT, TOP + (44 - h) / 2, w, h)
                drawn = True
            except Exception:  # logotipo ilegível: sai o nome da empresa
                drawn = False
        if not drawn and name:
            self.p.text(LEFT, TOP + 28, name, 15, 700, DARK)
        lines = [x for x in (name if drawn else "", " · ".join(x for x in (self.head.get("document", ""), self.head.get("city", "")) if x)) if x]
        for i, line in enumerate(lines):
            self.p.text(RIGHT, TOP + 18 + i * 14.5, line, 10.5, 400, SUB, align="right")
        if drawn or lines:
            self.y = TOP + max(44, 18 + 14.5 * (len(lines) - 1) + 6) + 18

    def room(self, height: float) -> bool:
        return self.y + height <= BOTTOM

    def new_page(self) -> None:
        self._number()
        self._contact()
        self.c.showPage()
        self.pages += 1
        self.y = TOP
        self._top()

    def _number(self) -> None:
        self.p.text(RIGHT, 1106, f"Folha {self.pages} de {self.total}", 10, 400, SUB, align="right")

    def _contact(self) -> None:
        if self.head.get("contact"):  # contato da empresa (aba Laudos das Configurações)
            self.p.text(LEFT, 1106, _cut(self.head["contact"], WIDTH - 110, 10, 400), 10, 400, SUB)

    def finish(self) -> bytes:
        if self.pages > 1:
            self._number()
        self._contact()
        self.c.save()
        return self.buffer.getvalue()

    def eyebrow(self, x: float, y: float, text: str) -> float:
        return self.p.text(x, y, text, 11, 600, SUB, spacing=0.77, upper=True)


def _cut(text: str, width: float, size: float, weight: int) -> str:
    if _width(text, size, weight) <= width:
        return text
    while text and _width(text + "…", size, weight) > width:
        text = text[:-1]
    return text.rstrip(" ·,") + "…"


def _one_line(name: str, detail: str, width: float) -> tuple[str, float, str, float]:
    """Imóvel, matrícula e município na mesma linha: a letra diminui e, no limite, o nome ganha reticências."""
    size, small = 16.0, 14.0
    while size > 11 and _width(name, size, 700) + _width(detail, small, 400) > width:
        size, small = size - 0.5, max(10.5, small - 0.5)
    name = _cut(name, max(width - _width(detail, small, 400), width * 0.4), size, 700)
    return name, size, _cut(detail, width - _width(name, size, 700), small, 400), small


def _table_head(s: _Sheet, place: tuple[str, str], again: bool) -> None:
    x = LEFT + s.eyebrow(LEFT, s.y + 16, "Localização") + 12
    detail = (f"  ·  {place[1]}" if place[1] else "") + ("  (continuação)" if again else "")
    name, size, detail, small = _one_line(place[0], detail, RIGHT - x)
    s.p.text(x, s.y + 16, name, size, 700, INK)
    if detail:
        s.p.text(x + _width(name, size, 700), s.y + 16, detail, small, 400, INK)
    s.y += 28
    # uma forma só, cortada embaixo: cantos redondos em cima e retos onde a tabela começa
    s.c.saveState()
    clip = s.c.beginPath()
    clip.rect((LEFT - 1) * K, (PAGE_H - s.y - HEAD_H) * K, (WIDTH + 2) * K, (HEAD_H + 1) * K)
    s.c.clipPath(clip, stroke=0, fill=0)
    s.p.rect(LEFT, s.y, WIDTH, HEAD_H + 10, DARK, radius=8)
    s.c.restoreState()
    x = LEFT
    for title, share, align, _bold in COLUMNS:
        w = WIDTH * share / 100
        lines = [part for row in title.split("\n") for part in simpleSplit(row, "Inter-600", 10.5, w - 6)]
        top = s.y + (HEAD_H - 12.6 * len(lines)) / 2 + 10
        for i, line in enumerate(lines):
            _aligned(s, x, w, top + i * 12.6, line, 10.5, 600, "#FFFFFF", align, title)
        x += w
    s.y += HEAD_H


def _aligned(s: _Sheet, x: float, w: float, y: float, text: str, size: float, weight: int, color: str, align: str, title: str) -> None:
    edge = 9 if title == "Qtde" else 8 if title == "Valor total" else 3
    at = {"left": x + 3, "center": x + w / 2, "right": x + w - edge}[align]
    s.p.text(at, y, text, size, weight, color, align=align)


# recuo da coluna Espécie, para a dívida ficar embaixo do animal
_DEBT_X, _DEBT_SIZE, _DEBT_LINE = LEFT + WIDTH * 0.053 + 3, 11.0, 14.0


def _row(s: _Sheet, cells: list[tuple[list[str], float]], height: float, debt: list[str]) -> None:
    x = LEFT
    note_h = _DEBT_LINE * len(debt) + 6 if debt else 0.0
    height -= note_h
    for (title, share, align, bold), (lines, size) in zip(COLUMNS, cells):
        w = WIDTH * share / 100
        leading = size * 1.2
        top = s.y + (height - leading * len(lines)) / 2 + size * 0.97
        for i, line in enumerate(lines):
            _aligned(s, x, w, top + i * leading, line, size, 600 if bold else 400, INK, align, title)
        x += w
    for i, line in enumerate(debt):
        s.p.text(_DEBT_X, s.y + height + 7 + i * _DEBT_LINE, line, _DEBT_SIZE, 600, "#3F4A43")
    s.y += height + note_h
    s.p.line(LEFT, s.y, RIGHT, s.y, LINE)


def _sum_line(s: _Sheet, label: str, animals: int, total: Decimal, strong: bool) -> None:
    from app.services.area_livestock import brl

    height, size, weight = (44, 15, 700) if strong else (36, 13, 600)
    if strong:
        s.p.rect(LEFT, s.y, WIDTH, height, SOFT)
        s.p.line(LEFT, s.y, RIGHT, s.y, GREEN)
    base = s.y + height / 2 + size * 0.36
    value = f"R$ {brl(total)}"
    s.p.text(LEFT + 12, base, label, size, weight, INK)
    s.p.text(RIGHT - 8, base, value, size, 700, INK, align="right")
    s.p.text(RIGHT - 8 - max(124, _width(value, size, 700)) - 24, base, f"{animals:,}".replace(",", ".") + (" animal" if animals == 1 else " animais"), size, weight, INK, align="right")
    s.y += height


def _group(s: _Sheet, place: tuple[str, str], groups: list, label: str) -> None:
    rows = []
    for g in groups:
        cells = []
        for (title, share, _align, bold), text in zip(COLUMNS, _values(g)):
            gap = 12 if title in ("Qtde", "Valor total") else 6
            cells.append(_cell(text, WIDTH * share / 100 - gap, 600 if bold else 400))
        text = _debt(g)
        debt = _cell(text, RIGHT - 8 - _DEBT_X, 600, _DEBT_SIZE)[0] if text else []
        rows.append((cells, max(31.0, max(len(lines) * size * 1.2 for lines, size in cells) + 10) + (_DEBT_LINE * len(debt) + 6 if debt else 0), debt))
    strong = label == "Total"
    foot = 44 if strong else 36
    if not s.room(28 + HEAD_H + rows[0][1] + (foot if len(rows) == 1 else 0)):
        s.new_page()
    _table_head(s, place, False)
    for i, (cells, height, debt) in enumerate(rows):
        # a última linha nunca fica sozinha, longe da soma
        if not s.room(height + (foot if i == len(rows) - 1 else 0)):
            s.new_page()
            _table_head(s, place, True)
        _row(s, cells, height, debt)
    _sum_line(s, label, sum(g.quantity for g in groups), sum((g.quantity * g.unit_value for g in groups), Decimal(0)), strong)


def _rich(s: _Sheet, x: float, y: float, parts: list[tuple[str, int]], width: float, size: float, color: str, leading: float, draw: bool = True) -> float:
    """Parágrafo com trechos em negrito. Devolve a altura."""
    cx, line, space = x, 0, _width(" ", size, 400)
    for text, weight in parts:
        for word in text.split():
            w = _width(word, size, weight)
            if cx > x and cx + w > x + width:
                cx, line = x, line + 1
            if draw:
                s.p.text(cx, y + line * leading, word, size, weight, INK if weight > 400 else color)
            cx += w + space
    return (line + 1) * leading


def _signatures(s: _Sheet, signer: list[str]) -> None:
    """Assinaturas no pé da folha, como no modelo."""
    w, gap = (WIDTH - 56) / 3, 28
    blocks = [[(text, i == 0) for i, text in enumerate(t for t in signer if t)] or [("Responsável técnico", True)],
              [("Assinatura do cadastrado", True)], [("Validamos as informações deste documento", True), ("(comissionado do segmento gerencial)", False)]]
    y = BOTTOM - _SIGN_H
    for i, block in enumerate(blocks):
        x = LEFT + i * (w + gap)
        s.p.line(x, y, x + w, y, INK)
        at = y + 20
        for text, bold in block:
            size, weight = (13, 600) if bold else (12, 400)
            for line in simpleSplit(text, f"Inter-{weight}", size, w)[:2]:
                s.p.text(x, at, line, size, weight, INK if bold else "#5B6660")
                at += 17.5


_SIGN_H = 96.0


def build(**data: Any) -> bytes:
    _register_fonts()
    pages, pdf = _draw(1, **data)
    return pdf if pages == 1 else _draw(pages, **data)[1]  # só na segunda passada se sabe o "de quantas folhas"


def _draw(total: int, *, name: str, document: str, document_kind: str, places: list[tuple[tuple[str, str], list]], brand: str, brand_png: bytes | None, signer: list[str], head: dict | None = None) -> tuple[int, bytes]:
    from PIL import Image

    s = _Sheet(total, head)
    s.p.text(LEFT, s.y + 27, "Declaração de semoventes", 30, 800, INK, spacing=-0.75)
    s.y += 48
    s.p.rect(LEFT, s.y, WIDTH, 2, INK)
    s.y += 20
    s.eyebrow(LEFT, s.y + 11, "Nome do produtor")
    lines, size = _cell(name, WIDTH - 230, 700, 17)
    for i, line in enumerate(lines):
        s.p.text(LEFT, s.y + 34 + i * 21, line, size, 700, INK)
    if document:
        right = max(LEFT + max(_width(line, size, 700) for line in lines) + 72, LEFT + 210)
        s.eyebrow(right, s.y + 11, document_kind)
        s.p.text(right, s.y + 34, document, 17, 700, INK)
    s.y += 42 + 21 * (len(lines) - 1) + 18

    several = len(places) > 1
    for place, groups in places:
        _group(s, place, groups, "Subtotal" if several else "Total")
        s.y += 18
    if several:
        if not s.room(44):
            s.new_page()
        every = [g for _, groups in places for g in groups]
        _sum_line(s, "Total", sum(g.quantity for g in every), sum((g.quantity * g.unit_value for g in every), Decimal(0)), True)
        s.y += 18

    statement = [(STATEMENT, 400)]
    if brand:
        onde, _, quais = brand.partition(" · só em ")  # "Vale para" só algumas categorias
        statement += [(f"Os animais das categorias {quais} apresentam marca localizada na" if quais else "Todos os animais apresentam marca localizada na", 400), (f"{onde}.", 600)]
    statement_h = _rich(s, 0, 0, statement, WIDTH - 16, 14, INK, 21, draw=False)
    # legenda, declaração, ferro e assinaturas ficam juntos, na mesma folha
    if not s.room(64 + 18 + statement_h + 18 + (74 + 60 if brand_png else 60) + _SIGN_H):
        s.new_page()
    s.eyebrow(LEFT, s.y + 11, "Legenda")
    y = s.y + 31
    for title, text in NOTES:
        y += _rich(s, LEFT, y, [(title, 600), (text, 400)], WIDTH, 12, "#3F4A43", 17.4) + 3
    s.y = y - 12 + 18
    s.p.rect(LEFT, s.y, 2, statement_h, "#B8925A")
    _rich(s, LEFT + 16, s.y + 15, statement, WIDTH - 16, 14, INK, 21)
    s.y += statement_h + 18
    if brand_png:
        width = s.eyebrow(LEFT, s.y + 41, "Marcados com o ferro")
        x = LEFT + width + 16
        s.p.color(stroke="#C9D2C6")
        s.c.setLineWidth(K)
        s.c.roundRect(x * K, (PAGE_H - s.y - 74) * K, 104 * K, 74 * K, 10 * K, stroke=1, fill=0)
        image = Image.open(io.BytesIO(brand_png))
        scale = min(92 / image.width, 62 / image.height)
        w, h = image.width * scale, image.height * scale
        s.p.png(image, x + (104 - w) / 2, s.y + (74 - h) / 2, w, h)
    _signatures(s, signer)
    return s.pages, s.finish()
