"""Desenha o fundo da janela do instalador do Mac (.dmg): título, seta do ícone para Aplicativos e uma dica.

Gera scanner_agent/assets/dmg-fundo.png (660x400) e dmg-fundo@2x.png (tela Retina). Rodar no Mac só quando mudar o
desenho: python scanner_agent/build/fundo_dmg.py. As posições dos ícones ficam em dmg_settings.py (precisam bater)."""
from __future__ import annotations

import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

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


def desenha(escala: int) -> Image.Image:
    s = escala
    img = Image.new("RGB", (W * s, H * s), "#F6F8F5")
    d = ImageDraw.Draw(img)
    # faixa de cima com o título
    d.text((W * s / 2, 46 * s), "Instale o SiSFarm Scanner", font=fonte(24 * s, 700), fill="#16201A", anchor="mm")
    d.text((W * s / 2, 76 * s), "Arraste o ícone do SiSFarm Scanner para a pasta Aplicativos", font=fonte(14 * s, 400), fill="#5B6660", anchor="mm")
    # círculos claros atrás dos dois ícones
    for x in (APP_X, APPS_X):
        r, cy = 86 * s, (ICON_Y + 12) * s  # o círculo abraça o ícone e o nome embaixo dele
        d.ellipse((x * s - r, cy - r, x * s + r, cy + r), fill="#FFFFFF", outline="#E3E8E2", width=s)
    # seta verde em arco, do programa para Aplicativos
    x0, x1, y = (APP_X + 94) * s, (APPS_X - 100) * s, (ICON_Y - 4) * s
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
    grande.resize((W, H), Image.LANCZOS).save(ASSETS / "dmg-fundo.png", optimize=True)
    grande.resize((W * 2, H * 2), Image.LANCZOS).save(ASSETS / "dmg-fundo@2x.png", optimize=True)
    print("Fundo do .dmg gerado em", ASSETS)
