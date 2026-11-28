"""Formatacao leve das respostas do assistente: **negrito** e listas com '- ' ou '1. '.

O texto é escapado. Links dos tutoriais e de seus destinos são validados pelo catálogo.
"""

from __future__ import annotations

import re

from markupsafe import Markup, escape

from app.services.asaas_environment import app_public_base
from app.services.help_center import articles

_BOLD = re.compile(r"\*\*(?=\S)(.+?)(?<=\S)\*\*")
_BULLET = re.compile(r"^\s*[-•*]\s+(.*)$")
_NUMBERED = re.compile(r"^\s*\d{1,2}[.)]\s+(.*)$")
_LINK = re.compile(r"\[([^\]\n]+)\]\((https?://[^\s()]+)\)|(https?://[^\s<>()\[\]]+)")
_HEADING = re.compile(r"^\s*#{1,6}\s+(.*)$")


_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[\"'(*]*[A-ZÁÂÃÉÊÍÓÔÕÚÇ0-9])")
LONG_BLOCK = 240
SENTENCES_PER_PARAGRAPH = 2


def paragraphs(text: str | None) -> str:
    """Bloco longo sem nenhuma quebra vira paragrafos de 2 frases (valores como 1.250,00 nao quebram)."""
    text = (text or "").strip()
    if "\n" in text or len(text) < LONG_BLOCK:
        return text
    sentences = _SENTENCE_END.split(text)
    if len(sentences) < 3:
        return text
    return "\n\n".join(" ".join(sentences[i:i + SENTENCES_PER_PARAGRAPH])
                       for i in range(0, len(sentences), SENTENCES_PER_PARAGRAPH))


def _format_links(text: str, *, html: bool) -> str:
    def literal(value):
        return _BOLD.sub(lambda m: f"<strong>{m.group(1)}</strong>", str(escape(value))) if html else value

    if "://" not in text:
        return literal(text)
    base = app_public_base().rstrip("/")
    known = {}
    for a in articles():
        for path in (a["url"], a["path"]):
            known[base + path] = path
        for old_slug in a.get("redirect_from") or ():
            known[f"{base}/ajuda/artigos/{old_slug}"] = a["url"]
    known[f"{base}/ajuda"] = "/ajuda"
    parts, start = [], 0
    for match in _LINK.finditer(text):
        raw = match[2] or match[3]
        url = raw.rstrip(".,;:!?")
        if url not in known:
            continue
        parts.append(literal(text[start:match.start()]))
        label = match[1] or url
        if html:
            parts.append(f'<a class="chat-help-link" href="{escape(known[url])}">{escape(label)}</a>')
        else:
            parts.append(f"{label} — {url}" if match[1] else url)
        parts.append(literal(raw[len(url):]))
        start = match.end()
    parts.append(literal(text[start:]))
    return "".join(parts)


def _inline(text: str) -> str:
    return _format_links(text, html=True)


def to_html(text: str | None) -> Markup:
    """Markdown minimo para HTML seguro (as quebras de linha ficam por conta do CSS pre-wrap)."""
    out, kind, items = [], None, []

    def flush():
        nonlocal kind, items
        if kind:
            out.append(f"<{kind}>" + "".join(f"<li>{_inline(i)}</li>" for i in items) + f"</{kind}>")
        kind, items = None, []

    plain: list[str] = []

    def flush_plain():
        if plain:
            out.append(_inline("\n".join(plain)))
            plain.clear()

    for line in paragraphs(text).splitlines():
        bullet, numbered = _BULLET.match(line), _NUMBERED.match(line)
        match, tag = (bullet, "ul") if bullet else (numbered, "ol") if numbered else (None, None)
        if match:
            flush_plain()
            if kind != tag:
                flush()
                kind = tag
            items.append(match.group(1))
            continue
        flush()
        heading = _HEADING.match(line)
        plain.append(f"**{heading.group(1)}**" if heading else line)
    flush()
    flush_plain()
    return Markup("".join(out))


def to_whatsapp(text: str | None) -> str:
    """WhatsApp usa *negrito* com um asterisco e nao tem titulos; listas viram '• '."""
    lines = []
    for line in paragraphs(text).splitlines():
        heading = _HEADING.match(line)
        if heading:
            line = f"**{heading.group(1)}**"
        bullet = _BULLET.match(line)
        if bullet:
            line = f"• {bullet.group(1)}"
        lines.append(_BOLD.sub(lambda m: f"*{m.group(1)}*", _format_links(line, html=False)))
    return "\n".join(lines).strip()
