"""Passa a limpo a marca a ferro: da foto de um desenho no papel sai só o traço, preto no branco e recortado.

Tudo é feito aqui no servidor, sem IA: tira a sombra do papel, separa a caneta do fundo, descarta mesa, pauta e sujeira,
alisa o contorno e engrossa o traço fino para ele aparecer no quadro do documento."""

from __future__ import annotations

import numpy as np
from PIL import Image, ImageChops, ImageFilter, ImageOps

WORK = 720  # lado maior em que a foto é lida
FINAL = 960  # lado maior do desenho pronto
MAX_PARTS = 24  # mais pedaços que isso é textura, não marca
MIN_STROKE = 0.045  # espessura mínima do traço em relação ao lado maior da marca


def digitize(photo: Image.Image, turns: int = 0) -> Image.Image | None:
    """Desenho limpo, ou None quando não dá para separar um traço do fundo. `turns` gira de 90 em 90 graus."""
    ink = _ink(*_read(photo))
    if ink is None:
        return None
    rows, cols = np.flatnonzero(ink.any(1)), np.flatnonzero(ink.any(0))
    drawing = ink[rows[0]:rows[-1] + 1, cols[0]:cols[-1] + 1]
    return _finish(np.rot90(drawing, -turns % 4))


def _read(photo: Image.Image) -> tuple[np.ndarray, np.ndarray, float]:
    """Tons de cinza para achar o traço as cores para reconhecer a folha e a caneta, e quanto a foto foi aumentada."""
    image = ImageOps.exif_transpose(photo).convert("RGBA")
    scale = WORK / max(image.size)  # recorte pequeno também é aumentado, para o traço fino não sumir
    image = image.resize((max(1, round(image.width * scale)), max(1, round(image.height * scale))), Image.Resampling.LANCZOS)
    alpha = image.getchannel("A")
    if alpha.getextrema()[0] < 128 and np.asarray(image.convert("L"))[np.asarray(alpha) > 128].mean() > 160:
        gray = 255 - np.asarray(alpha, dtype=float)  # desenho claro em fundo transparente
        return gray, np.repeat(gray[..., None], 3, axis=2), max(1.0, scale)
    paper = Image.new("RGB", image.size, "white")
    paper.paste(image, mask=alpha)
    # o canal mais escuro de cada ponto: caneta azul ou vermelha conta tanto quanto a preta
    red, green, blue = paper.split()
    darkest = ImageChops.darker(ImageChops.darker(red, green), blue).filter(ImageFilter.MedianFilter(3))
    if scale > 2:
        darkest = darkest.filter(ImageFilter.GaussianBlur(scale * 0.45))
    return np.asarray(darkest, dtype=float), np.asarray(paper, dtype=float), max(1.0, scale)


def _ink(gray: np.ndarray, color: np.ndarray, zoom: float) -> np.ndarray | None:
    side = max(gray.shape)
    if _is_board(gray):
        gray, paper, shade = 255 - gray, None, False
    else:
        paper, shade = _paper(gray, color)
    if paper is not None:
        gray = np.where(paper, gray, np.median(gray[paper]))
    # quanto cada ponto é mais escuro que o papel em volta: assim a sombra não vira traço
    light = _grow(gray, side // 14, back=True) if shade else _blur(_grow(gray, side // 14), side // 20)
    if paper is not None:
        light = np.where(paper, light, gray)
    dark = 1 - np.clip(gray / np.maximum(light, 1), 0, 1)
    cut = _otsu(dark[dark > 0.06]) if (dark > 0.06).sum() > 50 else 1.0
    cut = min(max(cut, 0.16), 0.34)
    if (dark > cut).sum() < side * 0.6:
        return None
    seeds, weak = dark > cut, dark > cut * 0.72
    if (pen := _pen(color, dark, seeds, zoom)) is not None:
        seeds, weak = seeds & pen, weak & pen
    labels, count = _pieces(weak)
    if not count:
        return None
    size = np.bincount(labels.ravel(), minlength=count + 1)
    size[0] = 0
    strong = np.bincount(labels[seeds], minlength=count + 1) > 0
    edge = set(np.unique(np.concatenate([labels[:2].ravel(), labels[-2:].ravel(), labels[:, :2].ravel(), labels[:, -2:].ravel()])))
    inside = np.array([n not in edge for n in range(count + 1)])
    keep = strong & (size > 0) & inside
    if not keep.any() or size[keep].max() < size.max() * 0.08:
        keep = strong & (size > 0)  # o próprio desenho encosta na beira da foto
    keep &= size >= max(size[keep].max() * 0.03, 12)
    ink = keep[labels]
    share = ink.mean()
    return ink if 0.0008 < share < 0.45 and keep.sum() <= MAX_PARTS else None


def _pen(color: np.ndarray, dark: np.ndarray, seeds: np.ndarray, zoom: float) -> np.ndarray | None:
    """Marca feita a caneta colorida sobre linha ou letra impressa em preto: fica só a caneta."""
    tone = np.stack([_blur(color[..., n], zoom * 0.6) for n in range(3)], axis=2)
    paper = np.median(tone[~seeds], axis=0)
    tone = tone / np.maximum(paper, 1)  # papel amarelado ou luz quente não conta como cor
    vivid = (tone.max(2) - tone.min(2)) / np.maximum(1 - tone.min(2), 0.12)
    pen = seeds & (vivid > 0.42)
    plain = seeds & (vivid < 0.25)
    if pen.sum() < seeds.sum() * 0.12 or plain.sum() < seeds.sum() * 0.12 or np.median(dark[pen]) < np.median(dark[plain]) * 0.6:
        return None
    # onde a linha impressa cruza a caneta fica um vão estreito: ele volta a ser traço
    gap = round(4 * zoom ** 0.6) * 2 + 1
    near = Image.fromarray(pen).convert("L").filter(ImageFilter.MaxFilter(gap)).filter(ImageFilter.MinFilter(gap))
    return (vivid > 0.33) | (np.asarray(near) > 0)


def _is_board(gray: np.ndarray) -> bool:
    """Desenho claro em fundo escuro (giz, adesivo): a parte clara é só risco, não uma folha."""
    border = np.concatenate([gray[0], gray[-1], gray[:, 0], gray[:, -1]])
    if np.median(border) > 110 or np.median(gray) > 110:
        return False
    bright = Image.fromarray(gray > (np.median(gray) + gray.max()) / 2).convert("L")
    return np.asarray(bright.filter(ImageFilter.MinFilter(max(gray.shape) // 60 * 2 + 1))).mean() < 255 * 0.02


def _paper(gray: np.ndarray, color: np.ndarray) -> tuple[np.ndarray | None, bool]:
    """Onde está a folha, quando a foto pegou a mesa em volta (None se não pegou), e se há sombra dura no papel."""
    side = max(gray.shape)
    soft = _blur(_grow(gray, side // 40), side // 60)
    cut = _otsu(soft)
    bright = soft > cut
    if not 0.12 < bright.mean() < 0.97 or soft[bright].mean() < soft[~bright].mean() * 1.45:
        return None, False
    if _same_sheet(gray, color, bright):
        return None, True
    labels, count = _pieces(bright)
    size = np.bincount(labels.ravel(), minlength=count + 1)
    size[0] = 0
    sheet = labels == size.argmax()
    if sheet.mean() < 0.12:
        return None, False
    # o que está cercado pela folha também é folha (traço grosso, letra cheia)
    outside, n = _pieces(~sheet)
    border = np.unique(np.concatenate([outside[0], outside[-1], outside[:, 0], outside[:, -1]]))
    sheet = ~np.isin(outside, border[border > 0])
    rim = side // 40 + side // 60 + 4  # afasta da beirada, que costuma ter sombra
    return np.asarray(Image.fromarray(np.pad(sheet, 1, mode="edge")).convert("L").filter(ImageFilter.BoxBlur(rim)))[1:-1, 1:-1] > 250, False


def _same_sheet(gray: np.ndarray, color: np.ndarray, bright: np.ndarray) -> bool:
    """A parte escura é só sombra na própria folha: mesma cor, mesma textura lisa e não tão escura."""
    lit, dim = np.median(color[bright], axis=0), np.median(color[~bright], axis=0)
    tint = np.abs(lit / max(lit.sum(), 1) - dim / max(dim.sum(), 1)).max()
    grain = np.abs(gray - _blur(gray, 4))
    return tint < 0.025 and dim.mean() > lit.mean() * 0.35 and np.median(grain[~bright]) < np.median(grain[bright]) * 2 + 2


def _finish(ink: np.ndarray) -> Image.Image:
    scale = FINAL / max(ink.shape)
    pad = round(FINAL * 0.06)
    big = Image.fromarray(ink).convert("L")
    big = big.resize((max(1, round(ink.shape[1] * scale)), max(1, round(ink.shape[0] * scale))), Image.Resampling.BICUBIC)
    big = ImageOps.expand(big, pad, 0)
    smooth = big.filter(ImageFilter.GaussianBlur(max(3.0, scale * 1.3)))
    solid = np.asarray(smooth) > 118
    if not solid.any():
        solid = np.asarray(big) > 118
    thick = 2 * solid.sum() / max(1, _outline(solid))
    missing = int((FINAL * MIN_STROKE - thick) / 2)
    holes = _pieces(~solid)[1]
    while missing > 0:  # engrossa só até onde nenhum vão do desenho se fecha
        wider = np.asarray(Image.fromarray(solid).convert("L").filter(ImageFilter.GaussianBlur(missing * 0.75))) > 24
        if _pieces(~wider)[1] == holes:
            solid = wider
            break
        missing = missing * 2 // 3
    soft = np.asarray(Image.fromarray(solid).convert("L").filter(ImageFilter.GaussianBlur(2.2)), dtype=float)
    line = np.clip((soft - 127) * 1.9 + 127, 0, 255)  # beirada macia, sem serrilhado
    out = Image.fromarray((255 - line).astype("uint8"))
    box = ImageOps.invert(out).getbbox()
    return ImageOps.expand(out.crop(box), 6, 255)


def _outline(mask: np.ndarray) -> float:
    return int((mask[1:] != mask[:-1]).sum() + (mask[:, 1:] != mask[:, :-1]).sum()) * 0.79


def _blur(values: np.ndarray, radius: float) -> np.ndarray:
    return np.asarray(Image.fromarray(np.clip(values, 0, 255).astype("uint8")).filter(ImageFilter.GaussianBlur(max(1, radius))), dtype=float)


def _grow(values: np.ndarray, radius: int, back: bool = False) -> np.ndarray:
    """Maior valor em volta: apaga o traço e deixa só a luz do papel. Com `back`, acompanha a beirada da sombra."""
    image = Image.fromarray(np.clip(values, 0, 255).astype("uint8"))
    small = image.resize((max(1, image.width // 4), max(1, image.height // 4)), Image.Resampling.BOX)
    window = max(3, radius // 4 * 2 + 1)
    small = small.filter(ImageFilter.MaxFilter(window))
    if back:
        small = small.filter(ImageFilter.MinFilter(window))
    return np.asarray(small.resize(image.size, Image.Resampling.BILINEAR), dtype=float)


def _otsu(values: np.ndarray) -> float:
    counts, edges = np.histogram(values, 128)
    mids = (edges[:-1] + edges[1:]) / 2
    below, total = np.cumsum(counts), counts.sum()
    mass = np.cumsum(counts * mids)
    above = total - below
    with np.errstate(divide="ignore", invalid="ignore"):
        spread = below * above * (mass / below - (mass[-1] - mass) / above) ** 2
    return float(mids[int(np.nanargmax(np.where(np.isfinite(spread), spread, -1)))])


def _pieces(mask: np.ndarray) -> tuple[np.ndarray, int]:
    """Numera cada mancha separada (vizinhança de 8), juntando os trechos de cada linha."""
    height, width = mask.shape
    step = np.diff(np.pad(mask, ((0, 0), (1, 1))).astype(np.int8), axis=1)
    row, start = np.nonzero(step == 1)
    end = np.nonzero(step == -1)[1]
    parent = list(range(len(row)))

    def root(n: int) -> int:
        while parent[n] != n:
            parent[n] = parent[parent[n]]
            n = parent[n]
        return n

    first = np.searchsorted(row, np.arange(height + 1))
    starts, ends = start.tolist(), end.tolist()
    for y in range(1, height):
        a, b = int(first[y - 1]), int(first[y])
        stop_a, stop_b = b, int(first[y + 1])
        while a < stop_a and b < stop_b:
            if starts[a] <= ends[b] and starts[b] <= ends[a]:
                parent[root(b)] = root(a)
            if ends[a] < ends[b]:
                a += 1
            else:
                b += 1
    names = {}
    number = np.array([names.setdefault(root(n), len(names) + 1) for n in range(len(parent))], dtype=np.int32)
    labels = np.zeros((height, width + 1), dtype=np.int32)
    labels[row, start] += number
    np.subtract.at(labels, (row, end), number)
    return np.cumsum(labels, axis=1)[:, :width], len(names)
