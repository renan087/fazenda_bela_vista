"""Valor em reais por extenso, para laudos e contratos (ex.: 820.480,35 → "oitocentos e vinte mil quatrocentos e oitenta
reais e trinta e cinco centavos")."""

from __future__ import annotations

_UNI = ["", "um", "dois", "três", "quatro", "cinco", "seis", "sete", "oito", "nove", "dez", "onze", "doze", "treze", "quatorze",
        "quinze", "dezesseis", "dezessete", "dezoito", "dezenove"]
_DEZ = ["", "", "vinte", "trinta", "quarenta", "cinquenta", "sessenta", "setenta", "oitenta", "noventa"]
_CEM = ["", "cento", "duzentos", "trezentos", "quatrocentos", "quinhentos", "seiscentos", "setecentos", "oitocentos", "novecentos"]
_GRUPOS = [("", ""), ("mil", "mil"), ("milhão", "milhões"), ("bilhão", "bilhões"), ("trilhão", "trilhões")]


def _ate_mil(n: int) -> str:
    if n == 100:
        return "cem"
    c, r = divmod(n, 100)
    partes = [_CEM[c]] if c else []
    if r < 20:
        if r:
            partes.append(_UNI[r])
    else:
        d, u = divmod(r, 10)
        partes.append(_DEZ[d] + (f" e {_UNI[u]}" if u else ""))
    return " e ".join(partes)


def inteiro(n: int) -> str:
    """Número inteiro por extenso (0 → "zero")."""
    if n == 0:
        return "zero"
    grupos = []
    i = 0
    while n:
        n, g = divmod(n, 1000)
        grupos.append((i, g))
        i += 1
    partes: list[tuple[int, str]] = []
    for i, g in reversed(grupos):
        if not g:
            continue
        sing, plur = _GRUPOS[i]
        if i == 1:
            txt = "mil" if g == 1 else f"{_ate_mil(g)} mil"
        elif i:
            txt = f"{_ate_mil(g)} {sing if g == 1 else plur}"
        else:
            txt = _ate_mil(g)
        partes.append((g, txt))
    out = partes[0][1]
    for g, txt in partes[1:]:
        out += (" e " if g < 100 or g % 100 == 0 else " ") + txt
    return out


def reais(valor: float) -> str:
    """Valor em reais e centavos por extenso."""
    centavos_total = int(round(abs(float(valor or 0)) * 100))
    r, c = divmod(centavos_total, 100)
    partes = []
    if r:
        txt = inteiro(r)
        milhao_redondo = r >= 1_000_000 and r % 1_000_000 == 0
        partes.append(f"{txt}{' de' if milhao_redondo else ''} {'real' if r == 1 else 'reais'}")
    if c:
        partes.append(f"{inteiro(c)} {'centavo' if c == 1 else 'centavos'}")
    return " e ".join(partes) if partes else "zero real"
