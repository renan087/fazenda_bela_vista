"""Blocos reutilizáveis dos PDFs: título, dados do documento, indicadores, seções e tabelas."""
from __future__ import annotations

from dataclasses import dataclass, field
from xml.sax.saxutils import escape

from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.platypus import CondPageBreak, Flowable, KeepTogether, Paragraph, Spacer, Table, TableStyle

from .theme import PALETTE, fonts, styles, tone_color

# ---------------------------------------------------------------- formatação pt-BR


def fmt_number(value: float | int | None, decimals: int = 0) -> str:
    if value is None:
        return "—"
    text = f"{float(value):,.{decimals}f}"
    return text.replace(",", "§").replace(".", ",").replace("§", ".")


def fmt_money(value: float | None, decimals: int = 2) -> str:
    if value is None:
        return "—"
    sign = "−" if value < 0 else ""
    return f"{sign}R$ {fmt_number(abs(value), decimals)}"


def fmt_compact_money(value: float) -> str:
    if abs(value) >= 1_000_000:
        return f"R$ {fmt_number(value / 1_000_000, 1)} mi"
    if abs(value) >= 1_000:
        return f"R$ {fmt_number(value / 1_000, 0)} mil"
    return fmt_money(value, 0)


def esc(text: object) -> str:
    return escape(str(text if text is not None else ""))


# ---------------------------------------------------------------- pequenas peças


class Dot(Flowable):
    def __init__(self, tone: str, radius: float = 2.6, height: float = 10.6):
        super().__init__()
        self.tone, self.radius, self.h = tone, radius, height

    def wrap(self, aw, ah):
        return self.radius * 2, self.h

    def draw(self):
        self.canv.setFillColor(tone_color(self.tone))
        self.canv.circle(self.radius, self.h - 5.6, self.radius, stroke=0, fill=1)


class StatusLabel(Flowable):
    """Bolinha colorida + texto curto. A cor nunca é a única pista: o texto diz a situação."""

    def __init__(self, text: str, tone: str, size: float = 7.9, *, emphasis: bool = False):
        super().__init__()
        self.text, self.tone, self.size, self.emphasis = text, tone, size, emphasis

    def wrap(self, aw, ah):
        self.width = min(aw, 9 + stringWidth(self.text, fonts().medium, self.size))
        return self.width, 10.6

    def draw(self):
        c = self.canv
        c.setFillColor(tone_color(self.tone))
        c.circle(2.6, 5.0, 2.6, stroke=0, fill=1)
        c.setFillColor(tone_color(self.tone) if self.emphasis else PALETTE.ink)
        c.setFont(fonts().bold if self.emphasis else fonts().medium, self.size)
        c.drawString(9, 2.2, self.text)


class MiniBar(Flowable):
    """Barra curta de proporção (ex.: saldo em relação ao mínimo)."""

    def __init__(self, ratio: float, tone: str = "brand", caption: str = "", width: float | None = None):
        super().__init__()
        self.ratio = max(0.0, min(1.0, ratio))
        self.tone, self.caption, self.fixed = tone, caption, width

    def wrap(self, aw, ah):
        self.width = self.fixed or aw
        return self.width, 10.6

    def draw(self):
        c = self.canv
        bar_w = self.width if not self.caption else self.width - 30
        c.setFillColor(PALETTE.line_soft)
        c.roundRect(0, 3.4, bar_w, 4.2, 2.1, stroke=0, fill=1)
        if self.ratio > 0:
            c.setFillColor(tone_color(self.tone))
            c.roundRect(0, 3.4, max(4.2, bar_w * self.ratio), 4.2, 2.1, stroke=0, fill=1)
        if self.caption:
            c.setFont(fonts().regular, 7.2)
            c.setFillColor(PALETTE.ink_2)
            c.drawRightString(self.width, 2.4, self.caption)


class CheckBox(Flowable):
    """Quadradinho para marcar à mão no papel (mesmo desenho do checkbox do sistema)."""

    def __init__(self, size: float = 10):
        super().__init__()
        self.size = size

    def wrap(self, aw, ah):
        return self.size, self.size

    def draw(self):
        self.canv.setStrokeColor(PALETTE.rule)
        self.canv.setLineWidth(0.8)
        self.canv.roundRect(0, 0, self.size, self.size, 2.6, stroke=1, fill=0)


class WriteIn(Flowable):
    """Campo em branco para preencher à mão: só um fio de base, sem caixa."""

    def __init__(self, height: float = 14):
        super().__init__()
        self.h = height

    def wrap(self, aw, ah):
        self.width = aw
        return aw, self.h

    def draw(self):
        self.canv.setStrokeColor(PALETTE.rule)
        self.canv.setLineWidth(0.6)
        self.canv.line(0, 0, self.width, 0)


def signature_lines(labels: list[str], width: float, gap: float = 28) -> Table:
    """Linhas de assinatura/visto para documentos conferidos no papel."""
    s = styles()
    blocks = [[Spacer(1, 30), WriteIn(1), Spacer(1, 4), Paragraph(esc(lbl), s["small"])] for lbl in labels]
    return side_by_side(blocks, width, gap=gap)


# ---------------------------------------------------------------- abertura do documento


def title_block(eyebrow: str, title: str, subtitle: str = "", *, compact: bool = False) -> list:
    """Abertura do documento. `compact` para relatórios simples (lista, conferência)."""
    s = styles()
    items = [Paragraph(esc(eyebrow).upper(), s["eyebrow"]),
             Paragraph(esc(title), s["title_compact" if compact else "title"])]
    if subtitle:
        items.append(Paragraph(esc(subtitle), s["subtitle"]))
    items.append(Spacer(1, 12 if compact else 18))
    return items


@dataclass
class Meta:
    label: str
    value: str
    detail: str = ""


def meta_strip(items: list[Meta], width: float) -> Table:
    """Propriedade, responsável, período e emissão — lidos numa linha só, entre dois fios."""
    s = styles()
    cells = []
    for m in items:
        cell = [Paragraph(esc(m.label).upper(), s["label"]), Spacer(1, 3), Paragraph(esc(m.value), s["meta_value"])]
        if m.detail:
            cell.append(Paragraph(esc(m.detail), s["meta_sub"]))
        cells.append(cell)
    table = Table([cells], colWidths=[width / len(items)] * len(items), hAlign="LEFT")
    table.setStyle(TableStyle([
        ("LINEABOVE", (0, 0), (-1, 0), 0.6, PALETTE.line),
        ("LINEBELOW", (0, 0), (-1, 0), 0.6, PALETTE.line),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("LEFTPADDING", (1, 0), (-1, -1), 12),
        ("RIGHTPADDING", (0, 0), (-1, -1), 8),
        ("TOPPADDING", (0, 0), (-1, -1), 10),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 11),
    ]))
    return table


@dataclass
class Kpi:
    label: str
    value: str
    note: str = ""
    tone: str | None = None  # quando definido, a nota ganha bolinha colorida
    prefix: str = ""  # ex.: "R$" desenhado menor antes do número


class KpiRow(Flowable):
    """Faixa de indicadores. Cartões suaves, sem borda; o número é o protagonista."""

    def __init__(self, kpis: list[Kpi], width: float, height: float = 72, gap: float = 8):
        super().__init__()
        self.kpis, self.width, self.height, self.gap = kpis, width, height, gap

    def wrap(self, aw, ah):
        return self.width, self.height

    def draw(self):
        c, p, f = self.canv, PALETTE, fonts()
        n = len(self.kpis)
        card_w = (self.width - self.gap * (n - 1)) / n
        pad = 12
        for i, k in enumerate(self.kpis):
            x = i * (card_w + self.gap)
            c.setFillColor(p.soft)
            c.roundRect(x, 0, card_w, self.height, 9, stroke=0, fill=1)
            c.setFont(f.bold, 6.6)
            c.setFillColor(p.muted)
            c.drawString(x + pad, self.height - 19, k.label.upper())
            # número: reduz o corpo até caber
            room = card_w - 2 * pad
            size = 17.0
            pre_size = 9.0
            while size > 10:
                pre_w = (stringWidth(k.prefix, f.bold, pre_size * size / 17) + 2.5) if k.prefix else 0
                if pre_w + stringWidth(k.value, f.bold, size) <= room:
                    break
                size -= 0.5
            vx, vy = x + pad, self.height - 44
            if k.prefix:
                ps = pre_size * size / 17
                c.setFont(f.bold, ps)
                c.setFillColor(p.ink_2)
                c.drawString(vx, vy, k.prefix)
                vx += stringWidth(k.prefix, f.bold, ps) + 2.5
            c.setFont(f.bold, size)
            c.setFillColor(p.ink)
            c.drawString(vx, vy, k.value)
            if k.note:
                nx = x + pad
                if k.tone:
                    c.setFillColor(tone_color(k.tone))
                    c.circle(nx + 2.4, 15.2, 2.4, stroke=0, fill=1)
                    nx += 8
                note_size, room_note = 7.3, x + card_w - pad - nx
                while note_size > 6.2 and stringWidth(k.note, f.regular, note_size) > room_note:
                    note_size -= 0.1
                text = k.note
                while len(text) > 4 and stringWidth(text, f.regular, note_size) > room_note:
                    text = text[:-2].rstrip() + "…"
                c.setFont(f.regular, note_size)
                c.setFillColor(p.ink_2)
                c.drawString(nx, 13, text)


# ---------------------------------------------------------------- seções e textos


def section(title: str, intro: str = "", *, number: str = "", min_space: float = 150) -> list:
    """Título de seção. Se faltar espaço para o título e as primeiras linhas, pula de página."""
    s = styles()
    heading = f'<font color="#446A36">{esc(number)}</font>&nbsp;&nbsp;&nbsp;{esc(title)}' if number else esc(title)
    parts = [CondPageBreak(min_space), Paragraph(heading, s["h2"])]
    if intro:
        parts += [Spacer(1, 3), Paragraph(esc(intro), s["h2_intro"])]
    parts.append(Spacer(1, 10))
    return parts


def callout(title: str, lines: list[tuple[str, str]], width: float) -> Table:
    """Quadro "Em resumo": frases curtas em linguagem simples, cada uma com sua cor de situação."""
    s = styles()
    rows = [[Paragraph(esc(title), s["h3"]), ""]]
    for tone, text in lines:
        rows.append([Dot(tone, height=13), Paragraph(text, s["callout"])])
    table = Table(rows, colWidths=[24, width - 24], hAlign="LEFT")
    table.setStyle(TableStyle([
        ("SPAN", (0, 0), (1, 0)),
        ("BACKGROUND", (0, 0), (-1, -1), PALETTE.brand_light),
        ("ROUNDEDCORNERS", [9, 9, 9, 9]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 14),
        ("RIGHTPADDING", (0, 0), (0, -1), 0),
        ("LEFTPADDING", (1, 1), (1, -1), 0),
        ("RIGHTPADDING", (1, 0), (1, -1), 14),
        ("TOPPADDING", (0, 0), (-1, -1), 2.5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5),
        ("TOPPADDING", (0, 0), (-1, 0), 12),
        ("BOTTOMPADDING", (0, 0), (-1, 0), 5),
        ("BOTTOMPADDING", (0, -1), (-1, -1), 13),
    ]))
    return table


def summary_lines(lines: list[tuple[str, str]], width: float, *, box_width: float = 240) -> Table:
    """Resumo de fechamento alinhado à direita (como o pé de uma fatura). A última linha é o resultado."""
    s = styles()
    rows = [[Paragraph(esc(label), s["td_muted"]), Paragraph(esc(value), s["td_r"])] for label, value in lines[:-1]]
    label, value = lines[-1]
    rows.append([Paragraph(esc(label), s["td_strong"]), Paragraph(esc(value), s["td_strong_r"])])
    inner = Table(rows, colWidths=[box_width * 0.55, box_width * 0.45])
    inner.setStyle(TableStyle([
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 0),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
        ("LINEABOVE", (0, -1), (-1, -1), 0.9, PALETTE.ink),
        ("TOPPADDING", (0, -1), (-1, -1), 6),
    ]))
    outer = Table([["", inner]], colWidths=[width - box_width, box_width], hAlign="LEFT")
    outer.setStyle(TableStyle([("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                               ("TOPPADDING", (0, 0), (-1, -1), 0), ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
    return outer


def note(text: str) -> Paragraph:
    return Paragraph(text, styles()["small"])


def side_by_side(blocks: list[list], width: float, gap: float = 22) -> Table:
    n = len(blocks)
    col = (width - gap * (n - 1)) / n
    widths = []
    row = []
    for i, block in enumerate(blocks):
        row.append(block)
        widths.append(col)
        if i < n - 1:
            row.append("")
            widths.append(gap)
    table = Table([row], colWidths=widths, hAlign="LEFT")
    table.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 0),
        ("TOPPADDING", (0, 0), (-1, -1), 0),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 0),
    ]))
    return table


def keep(*flowables) -> KeepTogether:
    return KeepTogether(list(flowables))


# ---------------------------------------------------------------- tabelas


@dataclass
class Col:
    header: str
    weight: float = 1
    align: str = "left"  # left | right | center


@dataclass
class GroupRow:
    """Linha de agrupamento (ex.: categoria ou mês) com um resumo à direita."""
    label: str
    aside: str = ""
    detail: str = ""
    tone: str | None = None  # pinta o título do grupo (ex.: "danger" para vencidos)


@dataclass
class TotalRow:
    cells: list = field(default_factory=list)


def cell(text: object, *, align: str = "left", muted: bool = False, strong: bool = False,
         detail: str = "", tone: str | None = None) -> Paragraph:
    s = styles()
    key = "td_strong" if strong else ("td_muted" if muted else "td")
    if align == "right":
        key += "_r"
    elif align == "center":
        key += "_c"
    html = esc(text)
    if tone:
        html = f'<font color="{tone_color(tone).hexval().replace("0x", "#")}">{html}</font>'
    if detail:
        html += f'<br/><font size="7" color="#7A857E">{esc(detail)}</font>'
    return Paragraph(html, s[key])


def data_table(columns: list[Col], rows: list, width: float, *, keep_last: int = 2,
               row_padding: float = 5, row_rules: bool = True) -> Table:
    """Tabela padrão: cabeçalho discreto repetido em cada página, fios horizontais leves,
    nenhum fio vertical, números alinhados à direita, grupos e total que não se separam
    das linhas que resumem."""
    s = styles()
    p = PALETTE
    total_w = sum(c.weight for c in columns)
    widths = [width * c.weight / total_w for c in columns]
    n = len(columns)
    header = []
    for c in columns:
        key = "th_r" if c.align == "right" else ("th_c" if c.align == "center" else "th")
        header.append(Paragraph(esc(c.header).upper(), s[key]))
    data = [header]
    cmds: list = [
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 5),
        ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ("LEFTPADDING", (0, 0), (0, -1), 0),
        ("RIGHTPADDING", (-1, 0), (-1, -1), 0),
        ("TOPPADDING", (0, 0), (-1, -1), row_padding),
        ("BOTTOMPADDING", (0, 0), (-1, -1), row_padding),
        ("TOPPADDING", (0, 0), (-1, 0), 0),
        ("BOTTOMPADDING", (0, 0), (-1, 0), 6),
        ("LINEBELOW", (0, 0), (-1, 0), 0.8, p.rule),
    ]
    group_indexes = []
    for row in rows:
        i = len(data)
        if isinstance(row, GroupRow):
            label = esc(row.label)
            if row.tone:
                label = f'<font color="{tone_color(row.tone).hexval().replace("0x", "#")}">{label}</font>'
            if row.detail:
                label += f'&nbsp;&nbsp;<font name="{fonts().regular}" size="7.6" color="#7A857E">{esc(row.detail)}</font>'
            data.append([Paragraph(label, s["group"])] + [""] * (n - 2) + [Paragraph(esc(row.aside), s["group_r"])])
            cmds += [
                ("SPAN", (0, i), (n - 2, i)),
                ("TOPPADDING", (0, i), (-1, i), 13 if i > 1 else 8),
                ("BOTTOMPADDING", (0, i), (-1, i), 5),
                ("LINEBELOW", (0, i), (-1, i), 0.6, p.line),
            ]
            group_indexes.append(i)
        elif isinstance(row, TotalRow):
            data.append(row.cells)
            cmds += [
                ("LINEABOVE", (0, i), (-1, i), 0.9, p.ink),
                ("TOPPADDING", (0, i), (-1, i), 7),
            ]
        else:
            data.append(row)
            if row_rules:  # sem fios quando as linhas já têm campos para escrever
                cmds.append(("LINEBELOW", (0, i), (-1, i), 0.4, p.line_soft))
    last = len(data) - 1
    for gi in group_indexes:  # grupo nunca fica sozinho no pé da página
        if gi + 1 <= last:
            cmds.append(("NOSPLIT", (0, gi), (-1, min(gi + 2, last))))
    if last - keep_last >= 1:  # total final acompanhado das últimas linhas
        cmds.append(("NOSPLIT", (0, last - keep_last), (-1, last)))
    table = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT")
    table.setStyle(TableStyle(cmds))
    return table
