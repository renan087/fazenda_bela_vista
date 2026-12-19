"""Desenha o fundo da janela do instalador do Mac (.dmg): título, seta do ícone para Aplicativos e uma dica.

Gera scanner_agent/assets/dmg-fundo.png (660x400) e dmg-fundo@2x.png (tela Retina). Rodar no Mac só quando mudar o
desenho: python scanner_agent/build/fundo_dmg.py. As posições dos ícones ficam em dmg_settings.py (precisam bater)."""
from __future__ import annotations

import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFilter, ImageFont

W, H = 660, 400
APP_X, APPS_X, ICON_Y = 170, 490, 215  # centro dos ícones (pontos), igual ao dmg_settings.py
ASSETS = Path(__file__).resolve().parents[1] / "assets"
FONTE = "/System/Library/Fonts/SFNS.ttf"


def fonte(tamanho: int, peso: int) -> ImageFont.FreeTypeFont:
    f = ImageFont.truetype(FONTE, tamanho)
    try:
        f.set_variation_by_axes([100, min(96, max(17, tamanho)), 400, peso])  # largura, tamanho ótico, grade, peso
    except Exception:  # fonte sem eixo de peso: fica a normal
        pass
    return f


def _scanner(d: ImageDraw.ImageDraw, x: float, y: float, u: float, cor, luz) -> None:
    """Scanner de mesa em traço (tampa aberta, folha, vidro com a luz da leitura); u = tamanho de uma unidade."""
    w = max(1, round(u * 0.9))
    d.polygon([(x + 4 * u, y + 8 * u), (x + 40 * u, y + 8 * u), (x + 44 * u, y - 6 * u), (x + 8 * u, y - 6 * u)], outline=cor, width=w)  # tampa
    d.polygon([(x + 14 * u, y + 8 * u), (x + 17 * u, y - 2 * u), (x + 31 * u, y - 2 * u), (x + 28 * u, y + 8 * u)], outline=cor, width=w)  # folha
    d.rounded_rectangle((x, y + 8 * u, x + 48 * u, y + 22 * u), radius=4 * u, outline=cor, width=w)  # corpo
    d.line((x + 5 * u, y + 15 * u, x + 36 * u, y + 15 * u), fill=luz, width=max(1, round(u * 1.4)))  # luz da leitura
    d.ellipse((x + 40 * u, y + 13 * u, x + 44 * u, y + 17 * u), outline=cor, width=w)  # botão


def _folha(d: ImageDraw.ImageDraw, x: float, y: float, u: float, cor) -> None:
    """Folhinha em traço (forma de lente inclinada, com a nervura do meio)."""
    w = max(1, round(u * 0.9))
    ang = math.radians(-40)
    gira = lambda px, py: (x + px * math.cos(ang) - py * math.sin(ang), y + 20 * u + px * math.sin(ang) + py * math.cos(ang))  # noqa: E731
    n, comp, larg = 24, 30 * u, 8 * u
    contorno = [gira(comp * i / n, -math.sin(math.pi * i / n) * larg) for i in range(n + 1)]
    contorno += [gira(comp * i / n, math.sin(math.pi * i / n) * larg) for i in range(n, -1, -1)]
    d.line(contorno, fill=cor, width=w, joint="curve")
    d.line((gira(-4 * u, 0), gira(comp * 0.8, 0)), fill=cor, width=w)


def marca_dagua(escala: int) -> Image.Image:
    """Papel de parede: scanners e folhinhas em traço, bem claros, repetidos em fileiras desencontradas."""
    s = escala
    cam = Image.new("RGBA", (W * s, H * s), (68, 106, 54, 0))
    d = ImageDraw.Draw(cam)
    cor, luz, folha = (68, 106, 54, 22), (155, 203, 107, 60), (68, 106, 54, 16)
    u = 1.1 * s
    for linha, y in enumerate(range(-10, H + 40, 74)):
        for coluna, x in enumerate(range(-40 + (linha % 2) * 62, W + 40, 124)):
            if (linha + coluna) % 3 == 2:
                _folha(d, (x + 14) * s, (y + 2) * s, u, folha)
            else:
                _scanner(d, x * s, (y + 8) * s, u, cor, luz)
    return cam


def desenha(escala: int) -> Image.Image:
    s = escala
    img = Image.new("RGBA", (W * s, H * s), "#F6F8F5")
    # luz suave verde-clara atrás do centro
    halo = Image.new("RGBA", img.size, (246, 248, 245, 0))
    ImageDraw.Draw(halo).ellipse((60 * s, 10 * s, (W - 60) * s, (H - 10) * s), fill=(246, 248, 245, 235))  # clareia o centro: o papel de parede some atrás do texto
    img.alpha_composite(marca_dagua(s))
    img.alpha_composite(halo.filter(ImageFilter.GaussianBlur(50 * s)))
    d = ImageDraw.Draw(img)
    d.text((W * s / 2, 46 * s), "Instale o SiSFarm Scanner", font=fonte(24 * s, 700), fill="#16201A", anchor="mm")
    d.text((W * s / 2, 76 * s), "Arraste o ícone do SiSFarm Scanner para a pasta Aplicativos", font=fonte(14 * s, 400), fill="#5B6660", anchor="mm")
    # cartões brancos de cantos arredondados atrás dos ícones, com folga para o nome embaixo
    sombra = Image.new("RGBA", img.size, (22, 32, 26, 0))
    for x in (APP_X, APPS_X):
        ImageDraw.Draw(sombra).rounded_rectangle(((x - 90) * s, 136 * s, (x + 90) * s, 316 * s), radius=26 * s, fill=(22, 32, 26, 22))
    img.alpha_composite(sombra.filter(ImageFilter.GaussianBlur(8 * s)), (0, 3 * s))
    d = ImageDraw.Draw(img)
    for x in (APP_X, APPS_X):
        d.rounded_rectangle(((x - 90) * s, 132 * s, (x + 90) * s, 312 * s), radius=26 * s, fill="#FFFFFF", outline="#E3E8E2", width=s)
    # seta verde em arco, do programa para Aplicativos
    x0, x1, y = (APP_X + 100) * s, (APPS_X - 106) * s, (ICON_Y - 4) * s
    pts = [(x0 + (x1 - x0) * i / 60, y - math.sin(math.pi * i / 60) * 30 * s) for i in range(61)]
    d.line(pts, fill="#446A36", width=5 * s, joint="curve")
    for p in (pts[0], pts[-1]):
        d.ellipse((p[0] - 2.5 * s, p[1] - 2.5 * s, p[0] + 2.5 * s, p[1] + 2.5 * s), fill="#446A36")
    ang = math.atan2(pts[-1][1] - pts[-6][1], pts[-1][0] - pts[-6][0])
    tip = (x1 + 4 * s * math.cos(ang), y + 4 * s * math.sin(ang))
    abas = [(tip[0] + 18 * s * math.cos(ang + math.pi + l * 0.5), tip[1] + 18 * s * math.sin(ang + math.pi + l * 0.5)) for l in (-1, 1)]
    d.polygon([tip, *abas], fill="#446A36")
    # dica no rodapé
    d.rounded_rectangle((150 * s, 336 * s, (W - 150) * s, 370 * s), radius=10 * s, fill="#EEF3EB")
    d.text((W * s / 2, 353 * s), "Depois, abra o SiSFarm Scanner pela pasta Aplicativos.",
           font=fonte(12 * s, 500), fill="#294127", anchor="mm")
    return img


if __name__ == "__main__":
    grande = desenha(4)  # desenha grande e reduz: curvas sem serrilhado
    grande.resize((W, H), Image.LANCZOS).convert("RGB").save(ASSETS / "dmg-fundo.png", optimize=True)
    grande.resize((W * 2, H * 2), Image.LANCZOS).convert("RGB").save(ASSETS / "dmg-fundo@2x.png", optimize=True)
    print("Fundo do .dmg gerado em", ASSETS)
