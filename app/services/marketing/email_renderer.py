"""Renderizador visual de e-mails de Marketing (HTML compatível com Gmail/Outlook/Apple Mail + texto puro)."""

from __future__ import annotations

import re
from html import escape

from app.services.marketing.library import DEFAULT_MOBILE, normalize_mobile

CARD_TONES = {
    "brand": {"bg": "#F6F8F5", "border": "#DCE6D8", "accent": "#446A36", "title": "#16201A", "text": "#5B6660", "eyebrow": "#446A36", "icon_bg": "#EEF3EB"},
    "warm":  {"bg": "#FFF9EE", "border": "#F0D9A6", "accent": "#D18A00", "title": "#16201A", "text": "#634A1A", "eyebrow": "#996300", "icon_bg": "#FDECC8"},
    "info":  {"bg": "#F1F7FD", "border": "#C7DCF5", "accent": "#1F5FA8", "title": "#16201A", "text": "#365273", "eyebrow": "#1F5FA8", "icon_bg": "#E1EEF9"},
    "dark":  {"bg": "#16201A", "border": "#294127", "accent": "#9BCB6B", "title": "#FFFFFF", "text": "#D0D8D2", "eyebrow": "#9BCB6B", "icon_bg": "#294127"},
}

BADGE_HTML = {
    "[check]": '<span style="display:inline-block;background:#E6F4E2;color:#1F7A3A;font-size:11px;font-weight:700;padding:1px 7px;border-radius:99px;vertical-align:1px">&#10003; Confirmado</span>',
    "[estrela]": '<span style="display:inline-block;background:#FFF6E5;color:#996300;font-size:11px;font-weight:700;padding:1px 7px;border-radius:99px;vertical-align:1px">&#9733; Destaque</span>',
    "[raio]": '<span style="display:inline-block;background:#EEF3EB;color:#294127;font-size:11px;font-weight:700;padding:1px 7px;border-radius:99px;vertical-align:1px">&#9889; Rápido</span>',
    "[info]": '<span style="display:inline-block;background:#E8F1FB;color:#1F5FA8;font-size:11px;font-weight:700;padding:1px 7px;border-radius:99px;vertical-align:1px">&#8505; Dica</span>',
    "[novo]": '<span style="display:inline-block;background:#294127;color:#FFFFFF;font-size:11px;font-weight:700;padding:1px 7px;border-radius:99px;vertical-align:1px">NOVO</span>',
}

BADGE_PLAIN = {
    "[check]": "[Confirmado]",
    "[estrela]": "[Destaque]",
    "[raio]": "[Rápido]",
    "[info]": "[Dica]",
    "[novo]": "[NOVO]",
}


# Cores do editor (só as da marca, para o e-mail ficar sempre bonito) e marca-textos.
TEXT_COLORS = {"preto": "#16201A", "verde": "#446A36", "ambar": "#A86B00", "âmbar": "#A86B00", "azul": "#1F5FA8",
               "vermelho": "#B42318", "cinza": "#5B6660"}
MARK_COLORS = {"verde": "#E6F4E2", "amarelo": "#FFF0C7", "azul": "#E1EEF9"}
_LINK = re.compile(r"\[([^\]\n]+?)\]\(((?:https?://|mailto:)[^\s)]+)( sem-sublinhado)?\)")
_COLOR = re.compile(r"\[cor=([a-zâ]+)\](.+?)\[/cor\]")
_MARK = re.compile(r"\[marca=([a-z]+)\](.+?)\[/marca\]")
_BLOCK_PREFIX = re.compile(r"^(-> )?(# |## |\^ )?")


def _link_html(m: re.Match) -> str:
    deco = "none" if m.group(3) else "underline"
    return (f'<a href="{m.group(2)}" style="color:#446A36;text-decoration:{deco};'
            f'text-underline-offset:3px;font-weight:600">{m.group(1)}</a>')


def _color_html(m: re.Match) -> str:
    color = TEXT_COLORS.get(m.group(1), "#16201A")
    inner = m.group(2).replace("color:#16201A;", f"color:{color};")
    return f'<span style="color:{color}">{inner}</span>'


_ESCAPED = re.compile(r"\\(.)")
_SLOT = re.compile("\ue000(\\d+)\ue001")


def _protect(text: str) -> tuple[str, list[str]]:
    """Guarda os caracteres escritos ao pé da letra (\\*, \\[ ...) para não virarem formatação."""
    kept: list[str] = []

    def keep(m: re.Match) -> str:
        kept.append(m.group(1))
        return f"\ue000{len(kept) - 1}\ue001"
    return _ESCAPED.sub(keep, text), kept


def _restore(text: str, kept: list[str], html: bool) -> str:
    return _SLOT.sub(lambda m: escape(kept[int(m.group(1))]) if html else kept[int(m.group(1))], text)


def render_inline_html(line: str) -> str:
    """Escapa HTML cru e aplica formatação segura (negrito, itálico, sublinhado, tachado, destaque, cor, link e badges)."""
    line, kept = _protect(line or "")
    text = escape(line)
    for token, html in BADGE_HTML.items():
        text = text.replace(token, html)
    text = _LINK.sub(_link_html, text)
    text = re.sub(r"==(.+?)==", r'<mark style="background:#E6F4E2;color:#16201A;padding:1px 5px;border-radius:4px;font-weight:600">\1</mark>', text)
    text = re.sub(r"\*\*(.+?)\*\*", r'<strong style="color:#16201A;font-weight:700">\1</strong>', text)
    text = re.sub(r"__(.+?)__", r'<u style="text-decoration-color:#446A36;text-underline-offset:3px">\1</u>', text)
    text = re.sub(r"~~(.+?)~~", r'<s style="color:#7A857E">\1</s>', text)
    text = re.sub(r"\*(.+?)\*", r'<em style="font-style:italic">\1</em>', text)
    for _ in range(3):  # cor e marca podem vir uma dentro da outra; a cor também vale para o negrito de dentro
        text = _COLOR.sub(_color_html, text)
        text = _MARK.sub(lambda m: f'<span style="background:{MARK_COLORS.get(m.group(1), "#E6F4E2")};'
                                   f'padding:1px 4px;border-radius:4px">{m.group(2)}</span>', text)
    return _restore(text, kept, True)


def render_rich_body_html(body: str) -> str:
    """Converte o corpo da mensagem em blocos HTML com tabelas compatíveis com clientes de e-mail."""
    blocks = [b.strip() for b in re.split(r"\n\s*\n", body or "") if b.strip()]
    rendered: list[str] = []
    for block in blocks:
        lines = [line.strip() for line in block.split("\n") if line.strip()]
        ul_buf: list[str] = []
        ol_buf: list[str] = []
        p_buf: list[str] = []
        parts: list[str] = []

        def flush_p():
            if p_buf:
                inner = "<br>".join(render_inline_html(x) for x in p_buf)
                parts.append(f'<p style="margin:0 0 11px 0;line-height:1.65;color:#2C3630;">{inner}</p>')
                p_buf.clear()

        def flush_ul():
            flush_p()
            if not ul_buf:
                return
            rows = []
            for item in ul_buf:
                rows.append(
                    '<tr>'
                    '<td width="26" valign="top" style="padding:2px 0 8px 0;">'
                    '<span style="display:inline-block;width:18px;height:18px;line-height:18px;text-align:center;'
                    'border-radius:99px;background:#EEF3EB;color:#446A36;font-size:11px;font-weight:700;">&#10003;</span>'
                    '</td>'
                    f'<td valign="top" style="padding:0 0 8px 0;font-size:inherit;line-height:1.6;color:#2C3630;">{render_inline_html(item)}</td>'
                    '</tr>'
                )
            parts.append('<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin:6px 0 12px 0;">' + "".join(rows) + '</table>')
            ul_buf.clear()

        def flush_ol():
            flush_p()
            if not ol_buf:
                return
            rows = []
            for idx, item in enumerate(ol_buf, start=1):
                rows.append(
                    '<tr>'
                    '<td width="28" valign="top" style="padding:1px 0 8px 0;">'
                    '<span style="display:inline-block;width:20px;height:20px;line-height:20px;text-align:center;'
                    f'border-radius:99px;background:#294127;color:#FFFFFF;font-size:11px;font-weight:700;">{idx}</span>'
                    '</td>'
                    f'<td valign="top" style="padding:0 0 8px 0;font-size:inherit;line-height:1.6;color:#2C3630;">{render_inline_html(item)}</td>'
                    '</tr>'
                )
            parts.append('<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin:6px 0 12px 0;">' + "".join(rows) + '</table>')
            ol_buf.clear()

        for line in lines:
            if line == "---":
                flush_ul()
                flush_ol()
                parts.append('<hr style="border:0;border-top:1px solid #E3E8E2;margin:16px 0;">')
            elif re.match(r"^(-> )?(# |## |\^ )", line) or line.startswith("-> "):
                flush_ul()
                flush_ol()
                m = _BLOCK_PREFIX.match(line)
                center, kind, rest = bool(m.group(1)), m.group(2), line[m.end():]
                align = "text-align:center;" if center else ""
                inner = render_inline_html(rest)
                if kind == "# ":
                    parts.append(f'<h2 style="margin:6px 0 10px 0;font-size:21px;line-height:1.3;font-weight:700;color:#16201A;{align}">{inner}</h2>')
                elif kind == "## ":
                    parts.append(f'<h3 style="margin:14px 0 8px 0;font-size:15px;font-weight:700;color:#16201A;{align}">{inner}</h3>')
                elif kind == "^ ":
                    parts.append(f'<p style="margin:0 0 10px 0;font-size:12.5px;line-height:1.5;color:#5B6660;{align}">{inner}</p>')
                else:
                    parts.append(f'<p style="margin:0 0 11px 0;line-height:1.65;color:#2C3630;{align}">{inner}</p>')
            elif line.startswith("> "):
                flush_ul()
                flush_ol()
                parts.append(
                    '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin:12px 0;">'
                    '<tr><td style="padding:10px 14px;border-left:3px solid #9BCB6B;background:#F6F8F5;'
                    f'border-radius:0 10px 10px 0;color:#435048;font-size:13px;line-height:1.55;">{render_inline_html(line[2:])}</td></tr>'
                    '</table>'
                )
            elif re.match(r"^[-•]\s+", line):
                flush_ol()
                ul_buf.append(re.sub(r"^[-•]\s+", "", line))
            elif re.match(r"^\d+\.\s+", line):
                flush_ul()
                ol_buf.append(re.sub(r"^\d+\.\s+", "", line))
            else:
                if ul_buf or ol_buf:
                    flush_ul()
                    flush_ol()
                p_buf.append(line)
        flush_ul()
        flush_ol()
        rendered.append("".join(parts))
    return "".join(rendered)


def render_plain_text(body: str, *, card: dict | None = None) -> str:
    """Gera versão em texto puro limpa (sem marcações) para envio multipart e melhor entregabilidade."""
    text, kept = _protect(body or "")
    for token, replacement in BADGE_PLAIN.items():
        text = text.replace(token, replacement)
    text = re.sub(r"==(.+?)==", r"\1", text)
    text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    text = re.sub(r"__(.+?)__", r"\1", text)
    text = re.sub(r"~~(.+?)~~", r"\1", text)
    text = re.sub(r"\*(.+?)\*", r"\1", text)
    text = _LINK.sub(lambda m: f"{m.group(1)} ({m.group(2)})", text)
    for _ in range(3):
        text = _COLOR.sub(r"\2", text)
        text = _MARK.sub(r"\2", text)
    text = re.sub(r"^(-> )?(#{1,2} |\^ )?", "", text, flags=re.MULTILINE)
    text = re.sub(r"^>\s+", "", text, flags=re.MULTILINE)
    text = re.sub(r"^---\s*$", "—", text, flags=re.MULTILINE)
    text = _restore(text, kept, False).replace("\u200b", "")
    if card and (card.get("title") or card.get("body")):
        card_body = render_plain_text(str(card.get("body") or ""))
        card_title = str(card.get("title") or "").strip()
        block = f"\n\n{card_title}\n{card_body}".strip()
        text = f"{text.strip()}\n\n{block}" if text.strip() else block
    return text.strip()


def render_card_html(card: dict | None) -> str:
    """Renderiza o Cartão de Destaque reutilizável em tabela compatível com clientes de e-mail."""
    if not card or not (card.get("title") or card.get("body")):
        return ""
    t = CARD_TONES.get(card.get("tone") or "brand", CARD_TONES["brand"])
    icon = escape(str(card.get("icon") or "").strip())
    eyebrow = escape(str(card.get("eyebrow") or "").strip())
    title = render_inline_html(str(card.get("title") or ""))
    body = render_inline_html(str(card.get("body") or ""))
    icon_td = (
        f'<td width="48" valign="top" style="padding:0 12px 0 0;">'
        f'<div style="width:36px;height:36px;line-height:36px;text-align:center;border-radius:10px;'
        f'background:{t["icon_bg"]};font-size:18px;">{icon}</div></td>'
        if icon else ""
    )
    eyebrow_html = (
        f'<div style="font-size:10px;font-weight:700;letter-spacing:0.06em;text-transform:uppercase;'
        f'color:{t["eyebrow"]};margin:0 0 3px 0;">{eyebrow}</div>'
        if eyebrow else ""
    )
    return (
        f'<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" '
        f'style="margin:16px 0 20px 0;background:{t["bg"]};border:1px solid {t["border"]};'
        f'border-left:4px solid {t["accent"]};border-radius:12px;">'
        f'<tr><td style="padding:14px 16px;">'
        f'<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0"><tr>'
        f'{icon_td}'
        f'<td valign="top">'
        f'{eyebrow_html}'
        f'<div style="font-size:14px;font-weight:700;color:{t["title"]};line-height:1.35;margin:0 0 4px 0;">{title}</div>'
        f'<div style="font-size:13px;line-height:1.5;color:{t["text"]};">{body}</div>'
        f'</td></tr></table></td></tr></table>'
    )


def render_banner_html(banner: dict | None, base_url: str = "") -> str:
    """Renderiza o banner (com texto editável sobre cor/foto ou imagem pura)."""
    if not banner:
        return ""
    base = (base_url or "").rstrip("/")
    image_url = banner.get("image_url") or (f"{base}/m/img/{banner['image_token']}" if banner.get("image_token") and base else "")
    kind = banner.get("kind") or "text"
    if kind == "image" and image_url:
        alt = escape(str(banner.get("name") or "SiSFarm"))
        return (
            '<div class="mk-em-banner" style="background:#EEF3EB;overflow:hidden;">'
            f'<img class="mk-em-banner-img" src="{escape(image_url)}" alt="{alt}" width="600" '
            'style="display:block;width:100%;max-height:210px;object-fit:cover;border:0;">'
            '</div>'
        )
    theme = banner.get("theme") or "green"
    eyebrow = escape(str(banner.get("eyebrow") or "").strip())
    title = escape(str(banner.get("title") or banner.get("name") or "").strip())
    icon = escape(str(banner.get("icon") or "").strip())
    r_label = escape(str(banner.get("right_label") or "").strip())
    r_value = escape(str(banner.get("right_value") or "").strip())

    bg = "background:#294127;background-image:linear-gradient(135deg,#21361F 0%,#446A36 100%);color:#FFFFFF;"
    eye_color = "#CBE8A8"
    title_color = "#FFFFFF"
    box_style = "background:rgba(255,255,255,0.12);border:1px solid rgba(255,255,255,0.22);color:#FFFFFF;"

    if theme == "soft":
        bg = "background:#EEF3EB;background-image:linear-gradient(135deg,#EEF3EB 0%,#E1ECD9 100%);border-bottom:1px solid #D6DDD5;color:#16201A;"
        eye_color = "#446A36"
        title_color = "#16201A"
        box_style = "background:#FFFFFF;border:1px solid #D6DDD5;color:#16201A;"
    elif theme == "coffee":
        bg = "background:#3D2516;background-image:linear-gradient(135deg,#332014 0%,#5B3822 100%);color:#FFFFFF;"
        eye_color = "#F2C57C"
    elif theme == "dark":
        bg = "background:#16201A;background-image:linear-gradient(135deg,#0F1513 0%,#24332A 100%);color:#FFFFFF;"
        eye_color = "#9BCB6B"
    elif theme == "photo" and image_url:
        bg = (
            f"background:#16201A;background-image:linear-gradient(rgba(15,21,19,0.68),rgba(15,21,19,0.68)),"
            f"url('{escape(image_url)}');background-size:cover;background-position:center;color:#FFFFFF;"
        )
        eye_color = "#CBE8A8"

    right_td = ""
    if r_label or r_value:
        right_td = (
            '<td class="mk-em-banner-side" valign="middle" align="right" style="padding-left:14px;">'
            f'<div style="{box_style}border-radius:12px;padding:9px 12px;min-width:92px;text-align:center;display:inline-block;">'
            + (f'<div style="font-size:10px;color:{eye_color};font-weight:600;">{r_label}</div>' if r_label else "")
            + (f'<div style="font-size:14px;font-weight:700;margin-top:2px;">{r_value}</div>' if r_value else "")
            + '</div></td>'
        )
    elif icon:
        right_td = f'<td class="mk-em-banner-icon" valign="middle" align="right" style="padding-left:12px;font-size:30px;line-height:1;">{icon}</td>'

    eyebrow_html = (
        f'<div style="font-size:10px;font-weight:700;letter-spacing:0.06em;text-transform:uppercase;color:{eye_color};margin:0 0 4px 0;">{eyebrow}</div>'
        if eyebrow else ""
    )
    return (
        f'<table role="presentation" class="mk-em-banner" width="100%" cellspacing="0" cellpadding="0" border="0" style="{bg}">'
        '<tr><td class="mk-em-banner-pad" style="padding:20px 24px;">'
        '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0"><tr>'
        f'<td valign="middle">{eyebrow_html}'
        f'<div class="mk-em-banner-title" style="font-size:17px;font-weight:700;line-height:1.28;color:{title_color};">{title}</div>'
        f'</td>{right_td}</tr></table></td></tr></table>'
    )


def _mobile_css(mobile: dict) -> str:
    rules = ["@media only screen and (max-width: 600px) {"]
    rules.append(".mk-em-shell{padding:12px 8px !important;}")
    if mobile.get("banner") == "hide":
        rules.append(".mk-em-banner{display:none !important;max-height:0 !important;overflow:hidden !important;}")
    elif mobile.get("banner") == "compact":
        rules.append(".mk-em-banner-pad{padding:12px 16px !important;}")
        rules.append(".mk-em-banner-title{font-size:14px !important;}")
        rules.append(".mk-em-banner-side{display:none !important;}")
        rules.append(".mk-em-banner-img{max-height:120px !important;}")
    if mobile.get("font") == "large":
        rules.append(".mk-em-body{font-size:15.5px !important;}")
        rules.append(".mk-em-title{font-size:20px !important;}")
    elif mobile.get("font") == "compact":
        rules.append(".mk-em-body{font-size:13px !important;}")
        rules.append(".mk-em-title{font-size:17px !important;}")
    if mobile.get("cta") == "full":
        rules.append(".mk-em-cta{display:block !important;width:100% !important;box-sizing:border-box !important;text-align:center !important;}")
    if mobile.get("pad") == "compact":
        rules.append(".mk-em-head{padding:12px 16px !important;}")
        rules.append(".mk-em-body{padding:16px 16px 16px 16px !important;}")
    rules.append("}")
    return "".join(rules)


def render_marketing_email_html(
    *,
    subject: str,
    body: str,
    base_url: str,
    cta_label: str | None = None,
    cta_url: str | None = None,
    unsubscribe_url: str | None = None,
    open_pixel_url: str | None = None,
    design: dict | None = None,
    force_mobile: bool = False,
    fluid_preview: bool = False,
) -> str:
    """Monta o HTML final completo do e-mail de Marketing (responsivo e compatível com Gmail/Outlook/Apple Mail)."""
    d = design if isinstance(design, dict) else {}
    mobile = normalize_mobile(d.get("mobile") or DEFAULT_MOBILE)
    preheader = str(d.get("preheader") or "").strip()
    badge = escape(str(d.get("badge") or "SISFARM").strip().upper())
    banner_html = render_banner_html(d.get("banner"), base_url)
    card_html = render_card_html(d.get("card"))
    body_html = render_rich_body_html(body)
    safe_subject = escape(subject or "SiSFarm")
    base = (base_url or "").rstrip("/")
    public_host = re.sub(r"^https?://", "", base) or "app.sisfarm.com.br"

    # Modo força-mobile opcional (usado apenas na prévia de celular dentro do painel)
    extra_css = ""
    if force_mobile:
        extra_css = _mobile_css(mobile).replace("@media only screen and (max-width: 600px) {", "").rstrip("}")

    preheader_html = (
        f'<div style="display:none;max-height:0;overflow:hidden;mso-hide:all;font-size:1px;line-height:1px;color:#F3F5F2;">'
        f'{escape(preheader)}{"&nbsp;&zwnj;" * 24}</div>'
        if preheader else ""
    )

    cta_html = ""
    if cta_label and cta_url:
        cta_style = (
            "display:inline-block;background:#446A36;color:#FFFFFF;"
            "text-decoration:none;font-weight:600;font-size:14px;padding:12px 22px;border-radius:11px;"
        )
        if cta_url == "#":
            cta_html = f'<div style="margin:22px 0 8px 0;"><span class="mk-em-cta" style="{cta_style}">{escape(cta_label)} &rarr;</span></div>'
        else:
            cta_html = f'<div style="margin:22px 0 8px 0;"><a class="mk-em-cta" href="{escape(cta_url)}" style="{cta_style}">{escape(cta_label)} &rarr;</a></div>'

    unsub_html = ""
    if unsubscribe_url:
        if unsubscribe_url == "#":
            unsub_link = '<span style="color:#446A36;text-decoration:underline;">Sair da lista</span>'
        else:
            unsub_link = f'<a href="{escape(unsubscribe_url)}" style="color:#446A36;text-decoration:underline;">Sair da lista</a>'
        unsub_html = (
            '<p style="margin:20px 0 0 0;padding-top:14px;border-top:1px solid #EEF1ED;font-size:12px;color:#5B6660;">'
            f'Não quer mais receber novidades? {unsub_link}.</p>'
        )

    pixel_html = (
        f'<img src="{escape(open_pixel_url)}" width="1" height="1" alt="" style="display:block;border:0;">'
        if open_pixel_url else ""
    )

    shell_pad = "12px" if fluid_preview else "24px 12px"
    card_max_w = "100%" if fluid_preview else "640px"

    return (
        '<!doctype html><html lang="pt-BR"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<meta name="color-scheme" content="light only">'
        '<meta name="supported-color-schemes" content="light only">'
        f'<title>{safe_subject}</title>'
        f'<style>:root{{color-scheme:light only;supported-color-schemes:light only;}}{_mobile_css(mobile)}{extra_css}</style></head>'
        '<body bgcolor="#F3F5F2" style="margin:0;padding:0;background-color:#F3F5F2;color-scheme:light only;font-family:-apple-system,BlinkMacSystemFont,\'Segoe UI\',Inter,Roboto,Helvetica,Arial,sans-serif;color:#16201A;">'
        f'{preheader_html}'
        '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#F3F5F2" style="background-color:#F3F5F2;">'
        f'<tr><td class="mk-em-shell" align="center" style="padding:{shell_pad};">'
        '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#FFFFFF" '
        f'style="max-width:{card_max_w};background-color:#FFFFFF;border:1px solid #E3E8E2;border-radius:16px;overflow:hidden;">'
        '<tr><td style="height:4px;background:#446A36;font-size:0;line-height:0;">&nbsp;</td></tr>'
        '<tr><td class="mk-em-head" style="padding:15px 24px;border-bottom:1px solid #EEF1ED;">'
        '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0"><tr>'
        '<td valign="middle" style="font-weight:700;font-size:15px;color:#16201A;">'
        '<span style="display:inline-block;width:26px;height:26px;line-height:26px;text-align:center;border-radius:7px;'
        'background:#294127;color:#9BCB6B;font-size:14px;vertical-align:middle;margin-right:8px;">&#127793;</span>'
        '<span style="vertical-align:middle;"><span style="color:#446A36;">SiS</span>Farm</span>'
        '</td>'
        f'<td valign="middle" align="right"><span style="display:inline-block;font-size:11px;font-weight:600;'
        f'color:#294127;background:#EEF3EB;padding:4px 10px;border-radius:99px;letter-spacing:0.03em;">{badge}</span></td>'
        '</tr></table></td></tr>'
        + (f'<tr><td style="padding:0;">{banner_html}</td></tr>' if banner_html else "")
        + f'<tr><td class="mk-em-body" style="padding:24px 24px 20px 24px;font-size:14px;line-height:1.65;color:#2C3630;">'
        f'<h1 class="mk-em-title" style="margin:0 0 14px 0;font-size:19px;line-height:1.3;font-weight:700;color:#16201A;">{safe_subject}</h1>'
        f'{body_html}'
        f'{card_html}'
        f'{cta_html}'
        f'{unsub_html}'
        '</td></tr></table>'
        f'<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="max-width:{card_max_w};">'
        '<tr><td align="center" style="padding:16px 12px 8px 12px;font-size:12px;line-height:1.5;color:#5B6660;">'
        '<strong style="color:#16201A;">SiSFarm</strong> &middot; Gestão agrícola inteligente<br>'
        f'<span style="color:#446A36;font-weight:600;">{escape(public_host)}</span>'
        '</td></tr></table>'
        '</td></tr></table>'
        f'{pixel_html}</body></html>'
    )
