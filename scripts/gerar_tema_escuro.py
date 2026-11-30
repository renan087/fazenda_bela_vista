"""Gera app/static/css/dark.css (modo escuro do Painel) a partir de styles.css.

Lê as regras do Painel (dt-, db-, sf-), do cabeçalho (hd-) e da casca da
página e reescreve cada cor clara na versão escura aprovada no canvas de
design. Rodar sempre que mudar o visual dessas partes:

    python scripts/gerar_tema_escuro.py
"""
from __future__ import annotations

import colorsys
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "app/static/css/styles.css"
OUT = ROOT / "app/static/css/dark.css"
SCOPE = 'html[data-sf-theme="dark"]'
SELECTOR_RE = re.compile(r"\.(dt|db|sf|hd|pf|nf|pzw|ctx)-|\.(hd|pf|nf)\b|\.erp-header-session-flyout|\.stock-page-shell|\.stock-action-button")

# Paleta do modo escuro
CARD, SOFT, RAISED, PAGE = "#121916", "#1A231F", "#1F2924", "#0B100E"
LINE, LINE_STRONG, CHECK_LINE = "#222C27", "#2A3530", "#3A4740"
INK, MUTED, FAINT = "#E8EDE9", "#A3ADA6", "#8C978F"
BRAND, BRAND_HOVER, BRAND_TEXT, BRAND_SOFT = "#4E7A3E", "#5A8A48", "#9BCB6B", "#1D2A1D"
OK, OK_BG = "#7FD69B", "#12261A"
WARN, WARN_BG = "#F2BD5C", "#2A2110"
ERR, ERR_BG = "#F4A097", "#2C1715"
INFO, INFO_BG = "#8DBEF2", "#12202F"

BG_MAP = {
    **dict.fromkeys(["#fff", "#ffffff", "white", "#fafbf9", "#fafcf9"], CARD),
    **dict.fromkeys(["#f6f8f5", "#f3f5f2", "#f4f8f1", "#f0f3ef", "#f2f6ef", "#e9ede8", "#eceeec", "#eef1ed"], SOFT),
    **dict.fromkeys(["#e3e8e2", "#d6ddd5", "#dde3dc", "#d5dcd3"], LINE_STRONG),
    **dict.fromkeys(["#eef3eb", "#eef7ed", "#e3f1df", "#e6f4e2", "#e8f5e9", "#f1f7ee", "#e2eeda", "#cfe2c3"], BRAND_SOFT),
    **dict.fromkeys(["#fff6e5", "#fff1dc", "#fff4e8", "#fff1e3", "#fff8e6", "#fff4d6", "#fbf7ea", "#fff8f4", "#fff0e8"], WARN_BG),
    **dict.fromkeys(["#fdecea", "#fef3f2", "#fbdad7", "#f7c7c3"], ERR_BG),
    **dict.fromkeys(["#e8f1fb", "#e6eef8", "#f4f8fd", "#e4eef8"], INFO_BG),
    "#446a36": BRAND,
    "#3a5c2e": BRAND_HOVER,
}
TEXT_MAP = {
    **dict.fromkeys(["#16201a", "#18201c", "#26302b", "#2a332e", "#3c4741", "#3e4a43", "#4a524d"], INK),
    **dict.fromkeys(["#5b6660", "#66726b"], MUTED),
    **dict.fromkeys(["#7a857e", "#7f8b84", "#8a948e", "#8e9a93"], FAINT),
    **dict.fromkeys(["#446a36", "#3a5c2e", "#294127", "#2e7d32", "#1f5a22"], BRAND_TEXT),
    "#1f7a3a": OK,
    **dict.fromkeys(["#b42318", "#912018"], ERR),
    **dict.fromkeys(["#8a5b00", "#8a5a00", "#8a4b00", "#8a6d1f", "#7a5d12", "#b4590e", "#b45309", "#8a4a0e", "#c76a12", "#b43c0b", "#d18a00"], WARN),
    **dict.fromkeys(["#1f5fa8", "#3b7bc8", "#1f4e86", "#2f66a8", "#2f5f95"], INFO),
}
LINE_MAP = {
    **dict.fromkeys(["#e3e8e2", "#eef1ed", "#eceeec", "#e9ede8", "#f0f3ef"], LINE),
    **dict.fromkeys(["#d6ddd5", "#dde3dc", "#d5dcd3", "#b9c9b3", "#bfd6b6", "#c9d6c4", "#b9cdb0", "#b9c2bc", "#c9d2cc", "#c9d2c7"], LINE_STRONG),
    "#c9d2c6": CHECK_LINE,
    "#fff": CARD, "#ffffff": CARD, "white": CARD,
}
# Variáveis usadas como fundo / como texto
VAR_BG = {"--sf-brand-dark": BRAND_HOVER, "--sf-brand": BRAND, "--sf-brand-soft": BRAND_SOFT, "--sf-soft": SOFT}
VAR_TEXT = {"--sf-brand-dark": "#B7DC90", "--sf-brand": BRAND_TEXT}
# Fundos vivos que pedem texto escuro: nesses blocos o texto não muda
VIVID = {"#9bcb6b", "#c3e3a3", "#e59a4c", "#f08c2e", "#e8892b", "#d18a00", "#5b8fcb", "#e2a84b", "#f5b83d"}

COLOR_RE = re.compile(r"#[0-9a-fA-F]{3,8}\b|\bwhite\b")
SHADOW_RE = re.compile(r"rgba\(\s*(22|15)\s*,\s*(32|21)\s*,\s*(26|19)\s*,\s*([.\d]+)\s*\)")
WHITE_RGBA_RE = re.compile(r"rgba\(\s*255\s*,\s*255\s*,\s*255\s*,\s*([.\d]+)\s*\)")
VAR_RE = re.compile(r"var\((--sf-[a-z-]+)(?:\s*,\s*[^)]*)?\)")

BG_PROPS = {"background", "background-color", "fill"}
TEXT_PROPS = {"color", "stroke", "caret-color", "text-decoration-color", "accent-color"}
LINE_PROPS = {"border", "border-color", "border-top", "border-bottom", "border-left", "border-right",
              "border-top-color", "border-bottom-color", "border-left-color", "border-right-color",
              "outline", "outline-color", "column-rule"}


def _hls(color: str) -> tuple[float, float, float] | None:
    c = color.lower().lstrip("#")
    if c == "white":
        c = "ffffff"
    if len(c) == 3:
        c = "".join(ch * 2 for ch in c)
    if len(c) != 6:
        return None
    r, g, b = (int(c[i:i + 2], 16) / 255 for i in (0, 2, 4))
    h, l, s = colorsys.rgb_to_hls(r, g, b)
    return h * 360, l, s


def _family(h: float, s: float) -> str:
    if s < 0.18:
        return "neutral"
    if 70 <= h < 170:
        return "green"
    if 170 <= h < 260:
        return "blue"
    if 25 <= h < 70:
        return "amber"
    return "red"


def _fallback(kind: str, color: str) -> str | None:
    """Cores fora das listas: decide pela claridade e pelo tom."""
    hls = _hls(color)
    if not hls:
        return None
    h, l, s = hls
    fam = _family(h, s)
    if kind == "bg":
        if l >= 0.86:
            if fam == "neutral":
                return CARD if l >= 0.985 else SOFT
            return {"green": BRAND_SOFT, "blue": INFO_BG, "amber": WARN_BG, "red": ERR_BG}[fam]
        if l >= 0.72 and fam == "neutral":
            return LINE_STRONG
        return None
    if kind == "text":
        if fam == "neutral":
            if l < 0.3:
                return INK
            return MUTED if l < 0.45 else (FAINT if l < 0.6 else None)
        if l < 0.62:
            return {"green": BRAND_TEXT, "blue": INFO, "amber": WARN, "red": ERR}[fam]
        return None
    if kind == "line" and l >= 0.7:
        if fam == "neutral":
            return LINE if l >= 0.88 else LINE_STRONG
        return {"green": "#2A4626", "blue": "#1D3550", "amber": "#47371A", "red": "#4A2420"}[fam]
    return None


def _swap_colors(value: str, mapping: dict[str, str], kind: str = "") -> str:
    def repl(m: re.Match) -> str:
        key = m.group(0).lower()
        if key in mapping:
            return mapping[key]
        return (_fallback(kind, key) if kind else None) or m.group(0)
    return COLOR_RE.sub(repl, value)


def _swap_vars(value: str, mapping: dict[str, str]) -> str:
    return VAR_RE.sub(lambda m: mapping.get(m.group(1), m.group(0)), value)


def convert_declaration(prop: str, value: str, vivid_block: bool) -> str | None:
    prop = prop.strip().lower()
    new = value
    if prop in BG_PROPS or prop.startswith("background"):
        new = _swap_vars(_swap_colors(value, BG_MAP, "bg"), VAR_BG)
        new = WHITE_RGBA_RE.sub(lambda m: f"rgba(11, 16, 14, {m.group(1)})" if float(m.group(1)) >= .6 else m.group(0), new)
    elif prop in TEXT_PROPS:
        if vivid_block:
            return None
        new = _swap_vars(_swap_colors(value, TEXT_MAP, "text"), VAR_TEXT)
    elif prop in LINE_PROPS:
        new = _swap_colors(value, LINE_MAP, "line")
    elif prop == "box-shadow":
        new = _swap_colors(value, LINE_MAP)
        new = SHADOW_RE.sub(lambda m: f"rgba(0, 0, 0, {min(float(m.group(4)) * 2.2, .6):.2f})", new)
    else:
        return None
    return new if new != value else None


def scope_selector(selector: str) -> str:
    parts = []
    for sel in selector.split(","):
        sel = sel.strip()
        if not sel:
            continue
        if sel.startswith(":root"):
            parts.append(SCOPE + sel[len(":root"):])
        elif sel.startswith("html"):
            parts.append(SCOPE + sel[4:])
        else:
            parts.append(f"{SCOPE} {sel}")
    return ", ".join(parts)


def convert_block(selector: str, body: str) -> str | None:
    if not SELECTOR_RE.search(selector):
        return None
    decls = [d for d in body.split(";") if ":" in d]
    bg_values = " ".join(v.lower() for p, v in (d.split(":", 1) for d in decls) if p.strip().startswith("background"))
    vivid = any(c in bg_values for c in VIVID)
    out = []
    for d in decls:
        prop, value = d.split(":", 1)
        if prop.strip().startswith("--"):
            continue
        new = convert_declaration(prop, value.strip(), vivid)
        if new is not None:
            out.append(f"{prop.strip()}: {new}")
    if not out:
        return None
    return f"{scope_selector(selector)} {{ {'; '.join(out)}; }}"


def walk(css: str) -> list[str]:
    """Percorre o CSS mantendo @media/@supports; ignora @keyframes."""
    out: list[str] = []
    i, n = 0, len(css)
    while i < n:
        j = css.find("{", i)
        if j < 0:
            break
        head = css[i:j].strip().rsplit("}", 1)[-1].strip()
        depth, k = 1, j + 1
        while k < n and depth:
            if css[k] == "{":
                depth += 1
            elif css[k] == "}":
                depth -= 1
            k += 1
        body = css[j + 1:k - 1]
        if head.startswith("@media") or head.startswith("@supports"):
            inner = walk(body)
            if inner:
                out.append(head + " {\n" + "\n".join("  " + r for r in inner) + "\n}")
        elif not head.startswith("@"):
            rule = convert_block(head, body)
            if rule:
                out.append(rule)
        i = k
    return out


BASE = f"""/* Modo escuro do Painel — gerado por scripts/gerar_tema_escuro.py. Não editar à mão. */
{SCOPE} {{ color-scheme: dark; --sf-ink: {INK}; --sf-muted: {MUTED}; --sf-line: {LINE}; --sf-line-strong: {LINE_STRONG}; --sf-soft: {SOFT}; --sf-brand: {BRAND}; --sf-brand-dark: #B7DC90; --sf-brand-soft: {BRAND_SOFT}; }}
{SCOPE} body, {SCOPE} .erp-main-shell, {SCOPE} main.bg-slate-100 {{ background: {PAGE} !important; color: {INK}; }}
{SCOPE} .erp-main-shell > footer {{ background: {PAGE} !important; border-color: {LINE} !important; }}
{SCOPE} .erp-main-shell > footer * {{ color: {FAINT} !important; }}
{SCOPE} .stock-page-shell, {SCOPE} .sf-page {{ --sf-ink: {INK}; --sf-muted: {MUTED}; --sf-line: {LINE}; --sf-line-strong: {LINE_STRONG}; --sf-soft: {SOFT}; --sf-brand: {BRAND}; --sf-brand-dark: #B7DC90; --sf-brand-soft: {BRAND_SOFT}; color: {INK}; }}
{SCOPE} #erp-header-notifications-flyout, {SCOPE} #erp-header-session-flyout {{ background: {CARD} !important; border-color: {LINE_STRONG} !important; box-shadow: 0 18px 48px rgba(0, 0, 0, .55) !important; color: {INK}; }}
{SCOPE} .erp-main-shell .bg-rose-50 {{ background: {ERR_BG} !important; border-color: #4A2420 !important; color: #F8C3BC !important; }}
{SCOPE} .erp-main-shell .bg-amber-50 {{ background: {WARN_BG} !important; border-color: #47371A !important; color: #F7D594 !important; }}
{SCOPE} .erp-main-shell .bg-sky-50 {{ background: {INFO_BG} !important; border-color: #1D3550 !important; color: #B9D7F7 !important; }}
{SCOPE} .erp-main-shell .bg-emerald-50 {{ background: {OK_BG} !important; border-color: #1E4029 !important; color: #A9E6BC !important; }}
{SCOPE} .erp-main-shell .bg-rose-600 {{ background: #C2412F !important; }}
{SCOPE} .erp-main-shell .bg-rose-600:hover {{ background: #D2503D !important; }}
{SCOPE} .ctx-option:has(input:checked) {{ border-color: #2A4626 !important; }}
{SCOPE} .db-page .text-slate-900 {{ color: {INK} !important; }}
{SCOPE} .db-page .text-emerald-700 {{ color: {OK} !important; }}
{SCOPE} .sf-btn-primary:hover, {SCOPE} .stock-action-button-primary:hover {{ background: {BRAND_HOVER}; border-color: {BRAND_HOVER}; color: #fff; }}
{SCOPE} .db-page :focus-visible {{ outline-color: {BRAND_TEXT}; }}
{SCOPE} .db-page input::placeholder, {SCOPE} .db-page textarea::placeholder {{ color: #6E7A73; }}
{SCOPE} .db-page input:not([type=checkbox]):not([type=radio]):not([type=range]), {SCOPE} .db-page select, {SCOPE} .db-page textarea {{ background-color: #0E1412; color: {INK}; border-color: {LINE_STRONG}; }}
"""


def build() -> str:
    css = re.sub(r"/\*.*?\*/", "", SRC.read_text(encoding="utf-8"), flags=re.S)
    return BASE + "\n".join(walk(css)) + "\n"


if __name__ == "__main__":
    OUT.write_text(build(), encoding="utf-8")
    print(f"{OUT.relative_to(ROOT)} gerado")
