"""Proteção de dados pessoais (PII) em textos de laudos antes do envio à IA."""
from __future__ import annotations

import re

_CPF_RE = re.compile(r"\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b")
_CNPJ_RE = re.compile(r"\b\d{2}\.?\d{3}\.?\d{3}/?\d{4}-?\d{2}\b")
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_PHONE_RE = re.compile(
    r"(?:(?:\+?55\s*)?(?:\(?\d{2}\)?\s*)?(?:9\d{4}|\d{4})[-\s–]\d{4})\b"
)
# Rótulos típicos de pessoa física/contato no cabeçalho de laudos brasileiros.
# Não mascara Propriedade/Fazenda/Talhão/Amostra/Laboratório/Município (úteis para associação).
_PERSON_LABEL_RE = re.compile(
    r"(?im)^(\s*(?:propriet[áa]rio|produtor|cliente|solicitante|interessado|respons[áa]vel\s+pela\s+coleta|"
    r"cpf\s*/?\s*cnpj|cpf|cnpj|endere[çc]o|contato|fone|telefone|celular|whatsapp)\s*[:：]\s*)(.+?)(?=\s+(?:data\b|munic[íi]pio\b|propriedade\b|amostra|local\b|talh[ãa]o\b|fazenda\b|\|)|$)"
)


def redact_pii(text: str) -> tuple[str, int]:
    """Remove/mascara dados pessoais comuns no texto de um laudo de solo.

    Retorna ``(texto_protegido, total_de_mascaramentos)``.
    """
    if not text:
        return "", 0
    count = 0

    def _sub(pattern: re.Pattern[str], repl, src: str) -> str:
        nonlocal count
        result, n = pattern.subn(repl, src)
        count += n
        return result

    out = text
    out = _sub(_EMAIL_RE, "[EMAIL_OMITIDO]", out)
    out = _sub(_CNPJ_RE, "[CNPJ_OMITIDO]", out)
    out = _sub(_CPF_RE, "[CPF_OMITIDO]", out)
    out = _sub(_PHONE_RE, "[TELEFONE_OMITIDO]", out)

    def _mask_person(match: re.Match[str]) -> str:
        prefix, value = match.group(1), match.group(2).strip()
        if not value or value.startswith("["):
            return match.group(0)
        return f"{prefix}[DADO_PESSOAL_OMITIDO]"

    out = _sub(_PERSON_LABEL_RE, _mask_person, out)
    return out, count
