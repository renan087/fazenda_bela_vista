"""Gráficos vetoriais leves (desenhados direto no PDF, sem imagens)."""
from __future__ import annotations

import math
from dataclasses import dataclass

from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.platypus import Flowable

from .theme import PALETTE, fonts


def _nice_ceiling(value: float) -> float:
    if value <= 0:
        return 1
    exp = 10 ** math.floor(math.log10(value))
    for step in (1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10):
        if value <= step * exp:
            return step * exp
    return 10 * exp


@dataclass
class Series:
    name: str
    values: list[float]
    color: object


class ChartTitle(Flowable):
    """Título curto + subtítulo de um gráfico."""

    def __init__(self, title: str, subtitle: str = ""):
        super().__init__()
        self.title, self.subtitle = title, subtitle

    def wrap(self, aw, ah):
        self.width = aw
        return aw, 28 if self.subtitle else 16

    def draw(self):
        c, f = self.canv, fonts()
        h = 28 if self.subtitle else 16
        c.setFont(f.bold, 9)
        c.setFillColor(PALETTE.ink)
        c.drawString(0, h - 9, self.title)
        if self.subtitle:
            c.setFont(f.regular, 7.4)
            c.setFillColor(PALETTE.muted)
            c.drawString(0, h - 21, self.subtitle)


class ColumnChart(Flowable):
    """Colunas agrupadas por período (ex.: entradas × saídas por mês)."""

    def __init__(self, categories: list[str], series: list[Series], width: float, height: float = 150,
                 axis_format=None):
        super().__init__()
        self.categories, self.series = categories, series
        self.width, self.height = width, height
        self.axis_format = axis_format or (lambda v: f"{v:,.0f}")

    def wrap(self, aw, ah):
        return self.width, self.height

    def draw(self):
        c, p, f = self.canv, PALETTE, fonts()
        legend_h, bottom_h = 16, 15
        top = self.height - legend_h
        max_v = _nice_ceiling(max((max(s.values) for s in self.series), default=1))
        labels = [self.axis_format(max_v * i / 4) for i in range(5)]
        axis_w = max(stringWidth(t, f.regular, 6.6) for t in labels) + 6
        plot_x, plot_w = axis_w, self.width - axis_w
        plot_y, plot_h = bottom_h, top - bottom_h - 4
        # legenda
        lx = plot_x
        for s in self.series:
            c.setFillColor(s.color)
            c.roundRect(lx, self.height - 8, 7, 7, 1.5, stroke=0, fill=1)
            c.setFont(f.regular, 7.2)
            c.setFillColor(p.ink_2)
            c.drawString(lx + 10, self.height - 7, s.name)
            lx += 10 + stringWidth(s.name, f.regular, 7.2) + 14
        # grade e eixo
        c.setLineWidth(0.4)
        for i, text in enumerate(labels):
            y = plot_y + plot_h * i / 4
            c.setStrokeColor(p.line if i == 0 else p.line_soft)
            c.line(plot_x, y, plot_x + plot_w, y)
            c.setFont(f.regular, 6.6)
            c.setFillColor(p.muted)
            c.drawRightString(plot_x - 6, y - 2.2, text)
        # colunas
        n, m = len(self.categories), len(self.series)
        group_w = plot_w / n
        bar_w = min(13.0, group_w * 0.62 / m)
        inner_gap = 2.0
        for gi, label in enumerate(self.categories):
            gx = plot_x + gi * group_w + (group_w - (bar_w * m + inner_gap * (m - 1))) / 2
            for si, s in enumerate(self.series):
                v = s.values[gi]
                h = plot_h * v / max_v if max_v else 0
                if h > 0:
                    c.setFillColor(s.color)
                    r = min(2.0, h / 2)
                    c.roundRect(gx + si * (bar_w + inner_gap), plot_y, bar_w, h, r, stroke=0, fill=1)
            c.setFont(f.regular, 6.8)
            c.setFillColor(p.ink_2)
            c.drawCentredString(plot_x + gi * group_w + group_w / 2, 3, label)


class HBarChart(Flowable):
    """Barras horizontais com rótulo, valor e participação (ex.: valor por categoria)."""

    def __init__(self, items: list[tuple[str, float, str]], width: float, row_h: float = 25,
                 color=None, show_share: bool = True):
        super().__init__()
        self.items, self.width, self.row_h = items, width, row_h
        self.color = color or PALETTE.brand
        self.show_share = show_share
        self.height = row_h * len(items)

    def wrap(self, aw, ah):
        return self.width, self.height

    def draw(self):
        c, p, f = self.canv, PALETTE, fonts()
        total = sum(v for _, v, _ in self.items) or 1
        max_v = max((v for _, v, _ in self.items), default=1) or 1
        for i, (label, value, display) in enumerate(self.items):
            y = self.height - (i + 1) * self.row_h
            c.setFont(f.medium, 7.8)
            c.setFillColor(p.ink)
            c.drawString(0, y + 12, label)
            c.setFont(f.bold, 7.8)
            right_text = display
            c.drawRightString(self.width, y + 12, right_text)
            if self.show_share:
                share = f"{value / total * 100:.0f}%".replace(".", ",")
                c.setFont(f.regular, 7.2)
                c.setFillColor(p.muted)
                c.drawRightString(self.width - stringWidth(right_text, f.bold, 7.8) - 7, y + 12, share)
            c.setFillColor(p.line_soft)
            c.roundRect(0, y + 3, self.width, 4.6, 2.3, stroke=0, fill=1)
            c.setFillColor(self.color)
            c.roundRect(0, y + 3, max(4.6, self.width * value / max_v), 4.6, 2.3, stroke=0, fill=1)


class ProportionBar(Flowable):
    """Uma barra dividida (ex.: itens por situação) com legenda logo abaixo."""

    def __init__(self, segments: list[tuple[str, float, object]], width: float):
        super().__init__()
        self.segments, self.width, self.height = segments, width, 30

    def wrap(self, aw, ah):
        return self.width, self.height

    def draw(self):
        c, p, f = self.canv, PALETTE, fonts()
        total = sum(v for _, v, _ in self.segments) or 1
        gap = 2.0
        active = [s for s in self.segments if s[1] > 0]
        usable = self.width - gap * (len(active) - 1)
        x = 0.0
        for _, value, color in active:
            w = usable * value / total
            c.setFillColor(color)
            c.roundRect(x, self.height - 7, w, 7, 2.5, stroke=0, fill=1)
            x += w + gap
        x = 0.0
        for label, value, color in self.segments:
            c.setFillColor(color)
            c.circle(x + 2.6, 5.4, 2.6, stroke=0, fill=1)
            c.setFont(f.bold, 7.6)
            c.setFillColor(p.ink)
            num = f"{value:.0f}"
            c.drawString(x + 8, 3, num)
            nw = stringWidth(num, f.bold, 7.6)
            c.setFont(f.regular, 7.6)
            c.setFillColor(p.ink_2)
            c.drawString(x + 8 + nw + 3, 3, label)
            x += 8 + nw + 3 + stringWidth(label, f.regular, 7.6) + 16
