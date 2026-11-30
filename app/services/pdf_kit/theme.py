"""Tokens visuais dos documentos PDF do SiSFarm (cores, tipografia, medidas).

Tudo que define a aparência dos relatórios mora aqui: mudar um valor muda
todos os documentos gerados com o pdf_kit.
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT, TA_RIGHT
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont

FONTS_DIR = Path(__file__).resolve().parents[2] / "static" / "fonts"


def _c(hex_value: str) -> colors.Color:
    return colors.HexColor(hex_value)


@dataclass(frozen=True)
class Palette:
    ink: colors.Color = _c("#16201A")
    ink_2: colors.Color = _c("#5B6660")
    muted: colors.Color = _c("#7A857E")
    faint: colors.Color = _c("#A7B0A9")
    rule: colors.Color = _c("#C9D2C6")
    line: colors.Color = _c("#E3E8E2")
    line_soft: colors.Color = _c("#EEF1ED")
    soft: colors.Color = _c("#F6F8F5")
    white: colors.Color = colors.white
    brand: colors.Color = _c("#446A36")
    brand_dark: colors.Color = _c("#294127")
    brand_deep: colors.Color = _c("#1B2C1D")
    brand_light: colors.Color = _c("#EEF3EB")
    brand_mid: colors.Color = _c("#A9C79A")
    accent: colors.Color = _c("#9BCB6B")
    sun: colors.Color = _c("#F2B53A")
    pale: colors.Color = _c("#DCEBD3")
    ok: colors.Color = _c("#1F7A3A")
    ok_bg: colors.Color = _c("#E6F4E2")
    warn: colors.Color = _c("#B87700")
    warn_dot: colors.Color = _c("#D18A00")
    warn_bg: colors.Color = _c("#FFF6E5")
    danger: colors.Color = _c("#B42318")
    danger_bg: colors.Color = _c("#FDECEA")
    info: colors.Color = _c("#1F5FA8")
    info_bg: colors.Color = _c("#E8F1FB")
    neutral_bar: colors.Color = _c("#B9C3BB")


PALETTE = Palette()

TONES = {
    "ok": (PALETTE.ok, PALETTE.ok_bg),
    "warn": (PALETTE.warn_dot, PALETTE.warn_bg),
    "danger": (PALETTE.danger, PALETTE.danger_bg),
    "info": (PALETTE.info, PALETTE.info_bg),
    "neutral": (PALETTE.muted, PALETTE.soft),
    "brand": (PALETTE.brand, PALETTE.brand_light),
}


def tone_color(tone: str | None) -> colors.Color:
    return TONES.get(tone or "neutral", TONES["neutral"])[0]


@dataclass(frozen=True)
class Fonts:
    regular: str
    medium: str
    bold: str


@lru_cache(maxsize=1)
def fonts() -> Fonts:
    """Usa Inter quando os arquivos .ttf estão em app/static/fonts; senão Helvetica.

    Helvetica é uma fonte-padrão do PDF (não é embutida), o que deixa o arquivo
    menor. Inter é embutida só com os caracteres usados (subconjunto).
    """
    files = {
        "SF-Regular": FONTS_DIR / "Inter-Regular.ttf",
        "SF-Medium": FONTS_DIR / "Inter-Medium.ttf",
        "SF-Bold": FONTS_DIR / "Inter-SemiBold.ttf",
    }
    if all(path.exists() for path in files.values()):
        try:
            for name, path in files.items():
                if name not in pdfmetrics.getRegisteredFontNames():
                    pdfmetrics.registerFont(TTFont(name, str(path)))
            return Fonts("SF-Regular", "SF-Medium", "SF-Bold")
        except Exception:  # fonte corrompida: segue com a padrão
            pass
    return Fonts("Helvetica", "Helvetica", "Helvetica-Bold")


@dataclass(frozen=True)
class PageSpec:
    size: tuple[float, float]
    margin_x: float = 46
    margin_top: float = 70
    margin_bottom: float = 58
    header_y: float = 34  # distância do topo até a linha de base do cabeçalho
    footer_y: float = 30  # distância da base até a linha de base do rodapé

    @property
    def width(self) -> float:
        return self.size[0]

    @property
    def height(self) -> float:
        return self.size[1]

    @property
    def content_width(self) -> float:
        return self.width - 2 * self.margin_x


PORTRAIT = PageSpec(size=A4)
LANDSCAPE = PageSpec(size=landscape(A4), margin_x=40, margin_top=64, margin_bottom=52)


@lru_cache(maxsize=1)
def styles() -> dict[str, ParagraphStyle]:
    f = fonts()
    p = PALETTE
    base = ParagraphStyle("sf-base", fontName=f.regular, fontSize=9, leading=13, textColor=p.ink)
    s = {
        "eyebrow": ParagraphStyle("sf-eyebrow", parent=base, fontName=f.bold, fontSize=7.4, leading=10,
                                  textColor=p.brand, spaceAfter=6),
        "title": ParagraphStyle("sf-title", parent=base, fontName=f.bold, fontSize=25, leading=29,
                                textColor=p.ink, spaceAfter=4),
        "title_compact": ParagraphStyle("sf-title-compact", parent=base, fontName=f.bold, fontSize=19, leading=23,
                                        textColor=p.ink, spaceAfter=3),
        "subtitle": ParagraphStyle("sf-subtitle", parent=base, fontSize=10.5, leading=15, textColor=p.ink_2),
        "h2": ParagraphStyle("sf-h2", parent=base, fontName=f.bold, fontSize=13, leading=17, textColor=p.ink,
                             spaceBefore=24),  # some no topo da página
        "h2_intro": ParagraphStyle("sf-h2-intro", parent=base, fontSize=8.6, leading=12.5, textColor=p.ink_2),
        "h3": ParagraphStyle("sf-h3", parent=base, fontName=f.bold, fontSize=9, leading=12, textColor=p.ink),
        "body": base,
        "body_muted": ParagraphStyle("sf-body-muted", parent=base, textColor=p.ink_2),
        "small": ParagraphStyle("sf-small", parent=base, fontSize=7.6, leading=10.5, textColor=p.ink_2),
        "label": ParagraphStyle("sf-label", parent=base, fontName=f.bold, fontSize=6.6, leading=9,
                                textColor=p.muted),
        "meta_value": ParagraphStyle("sf-meta-value", parent=base, fontName=f.bold, fontSize=9, leading=12),
        "meta_sub": ParagraphStyle("sf-meta-sub", parent=base, fontSize=7.8, leading=10.5, textColor=p.muted),
        "th": ParagraphStyle("sf-th", parent=base, fontName=f.bold, fontSize=6.6, leading=8.5, textColor=p.muted),
        "td": ParagraphStyle("sf-td", parent=base, fontSize=8.1, leading=10.6),
        "td_muted": ParagraphStyle("sf-td-muted", parent=base, fontSize=8.1, leading=10.6, textColor=p.ink_2),
        "td_strong": ParagraphStyle("sf-td-strong", parent=base, fontName=f.bold, fontSize=8.1, leading=10.6),
        "group": ParagraphStyle("sf-group", parent=base, fontName=f.bold, fontSize=8.4, leading=11),
        "callout": ParagraphStyle("sf-callout", parent=base, fontSize=8.8, leading=13, textColor=p.ink),
    }
    for key in list(s):
        if key in {"th", "td", "td_muted", "td_strong", "group"}:
            s[f"{key}_r"] = ParagraphStyle(f"{s[key].name}-r", parent=s[key], alignment=TA_RIGHT)
            s[f"{key}_c"] = ParagraphStyle(f"{s[key].name}-c", parent=s[key], alignment=TA_CENTER)
    s["td_l"] = ParagraphStyle("sf-td-l", parent=s["td"], alignment=TA_LEFT)
    return s
