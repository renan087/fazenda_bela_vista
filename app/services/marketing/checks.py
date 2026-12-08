"""Conferência dos textos antes de qualquer envio: o que a IA (ou a pessoa) escreveu respeita os limites fixos?

Os mesmos limites valem para réguas, campanhas e textos escritos pela IA. Se algo falhar, a mensagem não sai
sozinha: volta para aprovação com o motivo.
"""

from __future__ import annotations

import re

PLACEHOLDERS = ("{nome}", "{cidade}", "{fazenda}")
_PRICE = re.compile(
    r"r\$\s*\d|\d+\s*%\s*(de\s+)?(off|desconto)|\bdesconto|\bpromo[çc][ãa]o|\bgr[áa]tis para sempre"
    r"|\bgaranti(mos|do|a)\b|\bpre[çc]o\s+(d[oa]s?\s+)?(plano|assinatura|sisfarm|sistema)\b|\boferta rel[âa]mpago",
    re.IGNORECASE,
)
_BRACES = re.compile(r"\{[^}]*\}")
LIMITS = {"email": (20, 2000), "whatsapp": (20, 700)}

PROMISES = (
    "Sem preço, desconto ou promessa no texto",
    "Fala só do que o SiSFarm tem hoje",
    "Respeita o limite de mensagens por semana e o horário de envio",
)


def problems(subject: str | None, body: str | None, channel: str, *, template: bool = False) -> list[str]:
    """Lista o que impede o envio. `template=True` aceita {nome}, {cidade} e {fazenda} (trocados por pessoa)."""
    found: list[str] = []
    subject, body = (subject or "").strip(), (body or "").strip()
    text = f"{subject}\n{body}"
    if channel == "email":
        if len(subject) < 4:
            found.append("Falta o assunto do e-mail.")
        elif len(subject) > 120:
            found.append("O assunto passou de 120 letras.")
    low, high = LIMITS.get(channel, (10, 2000))
    if len(body) < low:
        found.append("O texto ficou curto demais.")
    elif len(body) > high:
        found.append(f"O texto passou de {high} letras.")
    if _PRICE.search(text):
        found.append("Fala de preço, desconto ou promessa — tire essa parte.")
    leftovers = [m for m in _BRACES.findall(text) if not (template and m in PLACEHOLDERS)]
    if leftovers:
        found.append(f"Sobrou um campo sem trocar: {leftovers[0]}.")
    return found


def checklist(channel: str) -> list[str]:
    extra = "Link para sair da lista no fim do e-mail" if channel == "email" else "Para na hora se a pessoa responder"
    return [*PROMISES, extra]
