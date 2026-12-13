"""Consulta local instantânea ao cadastro de serventias extrajudiciais do CNJ (por código CNS).

Usa a tabela compacta `app/data/cartorios_cns.tsv.gz` (~272 KB, ~16,2 mil cartórios do Brasil inteiro,
derivada do Justiça Aberta / CNJ), carregada sob demanda em memória sem chamadas de rede.
"""

from __future__ import annotations

import gzip
import re
from functools import lru_cache
from pathlib import Path
from typing import Any

DATA_PATH = Path(__file__).resolve().parents[1] / "data" / "cartorios_cns.tsv.gz"
CNS_SOURCE = "Justiça Aberta / CNJ (serventias extrajudiciais)"

_SMALL_WORDS = {"de", "da", "do", "das", "dos", "e", "em", "a", "o", "as", "os", "com", "para", "por"}
_UFS = {
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT",
    "PA", "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
}
_ROMAN = {"I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X"}


def normalize_cns(raw: Any) -> str:
    """Extrai os 6 dígitos do CNS (ex.: `'00.745-0'` -> `'007450'`)."""
    digits = re.sub(r"\D+", "", str(raw or ""))
    if not digits or len(digits) > 6:
        return ""
    return digits.zfill(6)


def format_cns(raw: Any) -> str:
    """Formata o CNS de 6 dígitos como `00.000-0`."""
    digits = normalize_cns(raw)
    if len(digits) == 6:
        return f"{digits[0:2]}.{digits[2:5]}-{digits[5]}"
    return str(raw or "").strip()


def _title_pt(text: str) -> str:
    """Converte CAIXA ALTA do CNJ para capitalização legível preservando UFs, romanos e preposições."""
    s = " ".join(str(text or "").split())
    if not s:
        return ""
    if not s.isupper():
        return s

    def _fix_token(tok: str, idx: int) -> str:
        # Trata tokens com barra ou hífen (ex.: "CARINHANHA-BA", "GUANAMBI/BA")
        if "/" in tok:
            return "/".join(_fix_token(p, idx + i) for i, p in enumerate(tok.split("/")))
        if "-" in tok and len(tok) > 1:
            return "-".join(_fix_token(p, idx + i) for i, p in enumerate(tok.split("-")))
        clean = tok.strip(".,;:()")
        if clean in _UFS or clean in _ROMAN or clean in {"CNS", "CNJ", "RGI", "RCPN", "RTD"}:
            return tok.upper()
        low = tok.lower()
        if idx > 0 and low in _SMALL_WORDS:
            return low
        return low.capitalize()

    return " ".join(_fix_token(tok, i) for i, tok in enumerate(s.split()))


@lru_cache(maxsize=2)
def _load_table(path_str: str = str(DATA_PATH)) -> dict[str, tuple[str, str, str, str]]:
    p = Path(path_str)
    if not p.is_file():
        return {}
    raw = gzip.decompress(p.read_bytes()).decode("utf-8", errors="replace")
    table: dict[str, tuple[str, str, str, str]] = {}
    for line in raw.splitlines():
        parts = line.split("\t")
        if len(parts) < 4:
            continue
        cns = parts[0].strip()
        denom = parts[1].strip()
        mun = parts[2].strip()
        uf = parts[3].strip()
        comarca = parts[4].strip() if len(parts) > 4 else ""
        if len(cns) == 6:
            table[cns] = (denom, mun, uf, comarca)
    return table


def lookup_cns(raw: Any, *, data_path: Path | None = None) -> dict[str, str] | None:
    """Retorna os dados do cartório para o CNS informado ou `None` se não encontrado."""
    digits = normalize_cns(raw)
    if not digits:
        return None
    table = _load_table(str(data_path) if data_path is not None else str(DATA_PATH))
    row = table.get(digits)
    if not row:
        return None
    denom_raw, mun, uf, comarca = row
    nome = _title_pt(denom_raw)
    cns_fmt = format_cns(digits)
    place = f"{mun}, {uf}" if (mun and uf) else (mun or uf)
    # Só acrescenta município/UF se o município ainda não estiver no nome oficial da serventia
    if place and (not mun or mun.lower() not in nome.lower()):
        label = f"{nome} — {place} (CNS {cns_fmt})"
    else:
        label = f"{nome} (CNS {cns_fmt})"
    return {
        "cns": cns_fmt,
        "cns_digits": digits,
        "nome": nome,
        "municipio": mun,
        "uf": uf,
        "comarca": comarca,
        "label": label,
    }


def format_registry_list(cns_codes: list[str], *, limit: int = 180, data_path: Path | None = None) -> str:
    """Formata um ou mais códigos CNS para o campo de cartório, resolvendo nome e município quando disponíveis."""
    clean = [str(c or "").strip() for c in cns_codes if str(c or "").strip()]
    if not clean:
        return ""
    if len(clean) == 1:
        info = lookup_cns(clean[0], data_path=data_path)
        if not info:
            return f"CNS {clean[0]}"[:limit]
        if len(info["label"]) <= limit:
            return info["label"]
        # Versão compacta preservando município/UF e CNS quando o nome oficial é muito longo
        cns_tag = f" (CNS {info['cns']})"
        place_tag = f" — {info['municipio']}, {info['uf']}" if (info["municipio"] and info["uf"] and info["municipio"].lower() not in info["nome"].lower()) else ""
        avail = max(20, limit - len(cns_tag) - len(place_tag) - 1)
        return f"{info['nome'][:avail].rstrip(' ,;-')}…{place_tag}{cns_tag}"

    # Múltiplos cartórios: prioriza formato conciso "Município/UF (CNS ...)"
    items = []
    for code in clean:
        info = lookup_cns(code, data_path=data_path)
        if info and info["municipio"] and info["uf"]:
            items.append(f"{info['municipio']}/{info['uf']} (CNS {info['cns']})")
        else:
            items.append(f"CNS {code}")
    for n in range(len(items), 0, -1):
        text = "; ".join(items[:n]) + (f" e mais {len(items) - n}" if n < len(items) else "")
        if len(text) <= limit:
            return text
    return f"CNS {clean[0]}"[:limit]
