"""Monta o fundo da janela do instalador do Mac (.dmg): a arte (scanner_agent/assets/dmg-arte.png, 1320x800, cartões
vazios, seta, ondas e scanner) + logotipo, título, subtítulo e o texto da dica, escritos com a fonte do Mac para ficarem nítidos.

Gera scanner_agent/assets/dmg-fundo.png (660x400) e dmg-fundo@2x.png (tela Retina). Rodar no Mac só quando mudar a arte
ou os textos: python scanner_agent/build/fundo_dmg.py. Os ícones de verdade o Finder põe por cima, nos cartões
(posições em dmg_settings.py: centro dos cartões da arte)."""
from __future__ import annotations

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H = 660, 400
ASSETS = Path(__file__).resolve().parents[1] / "assets"
FONTE = "/System/Library/Fonts/SFNS.ttf"
TITULO = "Instale o SiSFarm Scanner"
SUBTITULO = "Arraste o ícone do SiSFarm Scanner para a pasta Aplicativos"
DICA = "Depois, abra o SiSFarm Scanner pela pasta Aplicativos."
DICA_X, DICA_Y = 158, 313  # logo depois do "i" da faixa da arte (pontos)


def fonte(tamanho: float, peso: int, s: int) -> ImageFont.FreeTypeFont:
    f = ImageFont.truetype(FONTE, round(tamanho * s))
    try:
        f.set_variation_by_axes([100, min(96, max(17, tamanho)), 400, peso])  # largura, tamanho ótico, grade, peso
    except Exception:  # fonte sem eixo de peso: fica a normal
        pass
    return f


def logotipo(lado: int) -> Image.Image:
    """Ícone do SiSFarm sem a margem transparente do .png do Mac."""
    im = Image.open(ASSETS / "icone-mac.png").convert("RGBA")
    return im.crop(im.getchannel("A").getbbox()).resize((lado, lado), Image.LANCZOS)


def monta(s: int) -> Image.Image:
    img = Image.open(ASSETS / "dmg-arte.png").convert("RGBA").resize((W * s, H * s), Image.LANCZOS)
    d = ImageDraw.Draw(img)
    f = fonte(26, 760, s)
    largura = d.textlength(TITULO, font=f) / s
    logo, vao = 38, 11
    x = (W - (logo + vao + largura)) / 2
    img.alpha_composite(logotipo(logo * s), (round(x * s), round((44 - logo / 2) * s)))
    d.text(((x + logo + vao) * s, 44 * s), TITULO, font=f, fill=(15, 45, 20, 255), anchor="lm")
    d.text((W / 2 * s, 82 * s), SUBTITULO, font=fonte(14, 420, s), fill=(91, 102, 96, 255), anchor="mm")
    d.text((DICA_X * s, DICA_Y * s), DICA, font=fonte(13, 480, s), fill=(28, 52, 30, 255), anchor="lm")
    return img


if __name__ == "__main__":
    monta(1).convert("RGB").save(ASSETS / "dmg-fundo.png", optimize=True)
    monta(2).convert("RGB").save(ASSETS / "dmg-fundo@2x.png", optimize=True)
    print("Fundo do .dmg gerado em", ASSETS)
