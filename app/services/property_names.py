"""Nome de imóvel rural padronizado: como aparece na tela e no laudo, e a chave para ordenar e procurar.

`fAzenDa  bELa vIsta` vira `Fazenda Bela Vista` (exibição) e `FAZENDA BELA VISTA` (chave sem acento nem pontuação).
A mesma regra existe na tela (`nome` em static/js/sisgeo_imovel.js); um teste compara as duas."""

from __future__ import annotations

import re
import unicodedata
from typing import Any

_LOWER = {"de", "da", "do", "das", "dos", "e", "em", "na", "no", "nas", "nos", "a", "o", "as", "os", "ao", "à", "com", "para", "por", "ou"}
_SHORT = {"sr", "dr", "jr", "st", "km", "mr", "prof"}  # abreviações sem vogal que não são siglas
_ROMAN = re.compile(r"x{0,3}(?:ix|iv|v?i{0,3})")
_VOWELS = re.compile(r"[aeiouyáàâãéêíóôõúü]")


def _word(word: str, edge: bool) -> str:
    """edge: primeira ou última palavra do nome, que nunca fica minúscula ("Gleba A")."""
    if word in _LOWER and not edge:
        return word
    if any(ch.isdigit() for ch in word) or _ROMAN.fullmatch(word):
        return word.upper()
    if len(word) <= 4 and word not in _SHORT and not _VOWELS.search(word):
        return word.upper()  # sigla: JBS, GR
    return word[:1].upper() + word[1:]


def format_name(value: Any, limit: int = 160) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip()[:limit].strip()
    text = unicodedata.normalize("NFC", text).lower().replace("’", "'").replace("`", "'")
    words = list(re.finditer(r"[^\W_]+", text))
    out, last = [], 0
    for i, m in enumerate(words):
        out.append(text[last:m.start()])
        last = m.end()
        after = text[last:last + 1]
        if m[0] == "d" and after == "'":  # Olho d'Água
            out.append("d" if i else "D")
        elif m[0] == "s" and text[last - 2:last - 1] == "'":
            out.append("s")
        else:
            out.append(_word(m[0], i in (0, len(words) - 1)))
    return "".join(out) + text[last:]


def name_key(value: Any, limit: int = 160) -> str:
    plain = unicodedata.normalize("NFKD", str(value or "")).encode("ascii", "ignore").decode().upper()
    return " ".join(re.sub(r"[^A-Z0-9]+", " ", plain.replace("'", "")).split())[:limit]
