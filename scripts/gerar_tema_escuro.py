"""Gera app/static/css/dark.css (modo escuro do SiSFarm) a partir de styles.css.

Reescreve cada cor clara de styles.css (e das classes de cor do Tailwind)
na versão escura aprovada no canvas de design. Seletores com "leaflet",
"print" ou a classe .no-dark ficam de fora. Rodar sempre que mudar o visual dessas partes:

    python scripts/gerar_tema_escuro.py
"""
from __future__ import annotations

import colorsys
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSS_DIR = ROOT / "app/static/css"
TEMPLATES = ROOT / "app/templates"
# páginas públicas, sem modo escuro, e o modal da busca pelo CAR, que traz o próprio
SKIP_FILES = {"dark.css", "landing.css", "sisgeo_entrar.css", "sisgeo_busca.css"}
OUT = ROOT / "app/static/css/dark.css"
SCOPE = 'html[data-sf-theme="dark"]'
# Partes que devem continuar como estão (mapas, impressão)
# Ilustrações que ficam como papel claro também no escuro (folha da nota na leitura de NF-e)
SKIP_SELECTOR_RE = re.compile(r"leaflet|\bprint\b|\.no-dark\b|sidebar(?!-submenu-flyout)|\.nfi-doc\b")

# Paleta do modo escuro
CARD, SOFT, RAISED, PAGE = "#121916", "#1A231F", "#1F2924", "#0B100E"
LINE, LINE_STRONG, CHECK_LINE = "#222C27", "#2A3530", "#3A4740"
INK, MUTED, FAINT = "#E8EDE9", "#A3ADA6", "#8C978F"
BRAND, BRAND_HOVER, BRAND_TEXT, BRAND_SOFT = "#4E7A3E", "#5A8A48", "#9BCB6B", "#1D2A1D"
OK, OK_BG = "#7FD69B", "#12261A"
WARN, WARN_BG = "#F2BD5C", "#2A2110"
ERR, ERR_BG = "#F4A097", "#2C1715"
INFO, INFO_BG = "#8DBEF2", "#12202F"
PURPLE, PURPLE_BG = "#C9B6F5", "#221A33"
# Selecionado (chips, abas, filtros): no claro é fundo "tinta" ou verde-escuro
SEL_BG, SEL_LINE = "#294127", "#3A5C2E"
BRAND_LITERALS = {"#446a36", "#3a5c2e", "#294127"}
INK_LITERALS = {"#16201a", "#18201c", "#26302b", "#294127"}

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
VAR_BG = {"--sf-brand-dark": SEL_BG, "--sf-brand": BRAND, "--sf-brand-soft": BRAND_SOFT, "--sf-soft": SOFT}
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


def _is_vivid(color: str) -> bool:
    """Fundo colorido e claro (verde-limão, âmbar...): o texto escuro por cima continua escuro."""
    hls = _hls(color)
    return bool(hls) and 0.5 <= hls[1] < 0.86 and hls[2] >= 0.35


def _family(h: float, s: float) -> str:
    if s < 0.18:
        return "neutral"
    if 70 <= h < 170:
        return "green"
    if 170 <= h < 260:
        return "blue"
    if 25 <= h < 70:
        return "amber"
    if 255 <= h < 330:
        return "purple"
    return "red"


def _fallback(kind: str, color: str, force_family: str | None = None) -> str | None:
    """Cores fora das listas: decide pela claridade e pelo tom."""
    hls = _hls(color)
    if not hls:
        return None
    h, l, s = hls
    c = color.lower().lstrip("#")
    c = "ffffff" if c == "white" else (c if len(c) == 6 else "".join(ch * 2 for ch in c))
    chroma = (max(int(c[i:i + 2], 16) for i in (0, 2, 4)) - min(int(c[i:i + 2], 16) for i in (0, 2, 4))) / 255
    fam = force_family or ("neutral" if chroma < 0.03 else _family(h, s))
    if kind == "bg":
        if l >= 0.86:
            if fam == "neutral":
                return CARD if l >= 0.985 else SOFT
            return {"green": BRAND_SOFT, "blue": INFO_BG, "amber": WARN_BG, "red": ERR_BG, "purple": PURPLE_BG}[fam]
        if l >= 0.72 and fam == "neutral":
            return LINE_STRONG
        return None
    if kind == "text":
        if fam == "neutral":
            if l < 0.3:
                return INK
            return MUTED if l < 0.45 else (FAINT if l < 0.6 else None)
        if l < 0.62:
            return {"green": BRAND_TEXT, "blue": INFO, "amber": WARN, "red": ERR, "purple": PURPLE}[fam]
        return None
    if kind == "line" and l >= 0.7:
        if fam == "neutral":
            return LINE if l >= 0.88 else LINE_STRONG
        return {"green": "#2A4626", "blue": "#1D3550", "amber": "#47371A", "red": "#4A2420", "purple": "#3A2D57"}[fam]
    if kind == "line" and l >= 0.55 and fam != "neutral":
        # Borda de destaque clara (âmbar #F0C46B, verde #9BCB6B...): tom médio, visível sem ofuscar
        return {"green": "#3F6634", "blue": "#2F5680", "amber": "#7A5A1E", "red": "#7A3A33", "purple": "#5A4785"}[fam]
    return None


def _swap_colors(value: str, mapping: dict[str, str], kind: str = "") -> str:
    def repl(m: re.Match) -> str:
        key = m.group(0).lower()
        if key in mapping:
            return mapping[key]
        return (_fallback(kind, key) if kind else None) or m.group(0)
    return COLOR_RE.sub(repl, value)


RGBA_RE = re.compile(r"rgba\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*([.\d]+)\s*\)")


def _swap_light_rgba(value: str, kind: str) -> str:
    """rgba(248, 250, 252, .88) e afins: troca a cor e mantém a transparência."""
    def repl(m: re.Match) -> str:
        r, g, b, a = int(m.group(1)), int(m.group(2)), int(m.group(3)), float(m.group(4))
        if a < 0.5 or (r, g, b) == (255, 255, 255) and kind == "bg":
            return m.group(0)
        hx = f"#{r:02x}{g:02x}{b:02x}"
        new = _fallback(kind, hx)
        return _rgba(new, a) if new else m.group(0)
    return RGBA_RE.sub(repl, value)


def _swap_vars(value: str, mapping: dict[str, str]) -> str:
    return VAR_RE.sub(lambda m: mapping.get(m.group(1), m.group(0)), value)


def convert_declaration(prop: str, value: str, vivid_block: bool, pseudo: bool = False) -> str | None:
    prop = prop.strip().lower()
    new = value
    if pseudo and (prop in BG_PROPS or prop.startswith("background")) and re.fullmatch(r"\s*(#fff|#ffffff|white)\s*(!important)?\s*", value.lower()):
        return None  # bolinhas de chave, marcadores: continuam brancos
    if prop in BG_PROPS or prop.startswith("background"):
        new = _swap_vars(_swap_colors(value, BG_MAP, "bg"), VAR_BG)
        new = VAR_BRAND_DARK_RE.sub(SEL_BG, new)
        new = VAR_INK_RE.sub(SEL_BG, new)
        new = COLOR_RE.sub(lambda m: SEL_BG if m.group(0).lower() in INK_LITERALS else m.group(0), new)
        new = WHITE_RGBA_RE.sub(lambda m: f"rgba(11, 16, 14, {m.group(1)})" if float(m.group(1)) >= .6 else m.group(0), new)
        new = _swap_light_rgba(new, "bg")
    elif prop in TEXT_PROPS:
        if vivid_block:
            return None
        new = _swap_vars(_swap_colors(value, TEXT_MAP, "text"), VAR_TEXT)
        new = VAR_BRAND_RE.sub(BRAND_TEXT, new)
    elif prop in LINE_PROPS:
        new = _swap_light_rgba(_swap_colors(value, LINE_MAP, "line"), "line")
        new = VAR_INK_RE.sub(SEL_LINE, new)
        new = VAR_BRAND_DARK_RE.sub(SEL_LINE, new)
        new = COLOR_RE.sub(lambda m: SEL_LINE if m.group(0).lower() in INK_LITERALS else m.group(0), new)
    elif prop == "box-shadow":
        new = _swap_light_rgba(_swap_colors(value, LINE_MAP, "line"), "line")
        new = SHADOW_RE.sub(lambda m: f"rgba(0, 0, 0, {min(float(m.group(4)) * 2.2, .6):.2f})", new)
    else:
        return None
    return new if new != value else None


BG_LONGHANDS = {"background-size", "background-position", "background-repeat", "background-origin",
                "background-attachment", "background-clip", "-webkit-background-clip"}
KEEP_PROPS = {"background", "background-color", "background-image", "color", "border-color", "fill", "stroke"}
TOKEN_TEXT_RE = re.compile(r"ink|text|fg|muted|title|label|heading|subtle")
TOKEN_LINE_RE = re.compile(r"line|border|rule|divider|stroke|edge")
TOKEN_BG_RE = re.compile(r"bg|surface|card|soft|panel|page|paper|fill|tint|wash|base|white|back")


def convert_token(name: str, value: str) -> str | None:
    """Variáveis de cor de cada página (--pd-ink, --lv-line...): decide pelo nome."""
    n = name.lower()
    if not COLOR_RE.search(value):
        return None
    colors = {c.lower() for c in COLOR_RE.findall(value)}
    if colors <= BRAND_LITERALS and not TOKEN_TEXT_RE.search(n):
        # Verde da marca em variável (--io-green, --pw-forest...): é fundo de botão, nunca texto
        new = _swap_colors(value, {"#446a36": BRAND, "#3a5c2e": BRAND_HOVER})
        return new if new != value else None
    if re.search(r"(green|brand|primary)-?(d|dark|deep|ink|strong|h|hover)$", n):
        return None  # verde-escuro: usado como fundo de selecionado/hover; texto é tratado na declaração
    elif re.search(r"brand|accent|primary|green|forest|leaf", n) and not TOKEN_TEXT_RE.search(n):
        new = _swap_colors(value, BG_MAP, "bg")
    elif TOKEN_TEXT_RE.search(n):
        new = _swap_colors(value, TEXT_MAP, "text")
    elif TOKEN_LINE_RE.search(n):
        new = _swap_colors(value, LINE_MAP, "line")
    elif TOKEN_BG_RE.search(n):
        new = _swap_colors(value, BG_MAP, "bg")
    else:
        hls = _hls(COLOR_RE.search(value).group(0))
        if not hls:
            return None
        kind = "bg" if hls[1] >= 0.86 else ("text" if hls[1] < 0.5 else "")
        if not kind:
            return None
        new = _swap_colors(value, BG_MAP if kind == "bg" else TEXT_MAP, kind)
    return new if new != value else None


VAR_BRAND_DARK_RE = re.compile(r"var\(--[a-z0-9-]*(?:brand|green|primary)-?(?:dark|ink|deep|strong|d)(?:\s*,[^)]*)?\)")
VAR_BRAND_RE = re.compile(r"var\(--[a-z0-9-]*(?:brand|green|primary)(?:-?(?:dark|ink|deep|strong|d|h|hover))?(?:\s*,[^)]*)?\)")
VAR_INK_RE = re.compile(r"var\(--[a-z0-9-]*ink(?:\s*,[^)]*)?\)")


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
    if SKIP_SELECTOR_RE.search(selector):
        # Fica como no claro, mas repetido aqui para não perder prioridade
        # para regras escurecidas de mesmo nome (ex.: .nfi-doc .hd x .hd do cabeçalho)
        keep = [f"{p.strip()}: {v.strip()}" for p, v in (d.split(":", 1) for d in body.split(";") if ":" in d)
                if p.strip().lower() in KEEP_PROPS | BG_LONGHANDS]
        return f"{scope_selector(selector)} {{ {'; '.join(keep)}; }}" if keep else None
    pseudo = "::after" in selector or "::before" in selector or ":after" in selector or ":before" in selector
    decls = [d for d in body.split(";") if ":" in d]
    bg_values = " ".join(v.lower() for p, v in (d.split(":", 1) for d in decls) if p.strip().startswith("background"))
    vivid = any(c in bg_values for c in VIVID) or any(_is_vivid(c) for c in COLOR_RE.findall(bg_values))
    clip_text = bool(re.search(r"background-clip\s*:\s*text", body))
    out = []
    changed = False
    for d in decls:
        prop, value = d.split(":", 1)
        if prop.strip().startswith("--"):
            tok = convert_token(prop.strip(), value.strip())
            if tok is not None:
                out.append(f"{prop.strip()}: {tok}")
                changed = True
            continue
        if clip_text and prop.strip().lower() in ("background", "background-image"):
            # Texto com degradê: as cores do degradê são cor de texto
            new = _swap_colors(value.strip(), TEXT_MAP, "text")
            new = None if new == value.strip() else new
        else:
            new = convert_declaration(prop, value.strip(), vivid, pseudo)
        if new is not None:
            out.append(f"{prop.strip()}: {new}")
            changed = True
        elif prop.strip().lower() in KEEP_PROPS:
            # Cor que não muda: copiada assim mesmo, para manter a ordem de
            # prioridade entre regras (ex.: .btn.is-primary vence .btn).
            out.append(f"{prop.strip()}: {value.strip()}")
    if not out:
        return None
    if any(o.lower().startswith("background:") for o in out):
        # "background:" zera recorte/tamanho/posição: repete os do bloco logo depois
        for d in decls:
            prop, value = d.split(":", 1)
            if prop.strip().lower() in BG_LONGHANDS:
                out.append(f"{prop.strip()}: {value.strip()}")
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
        if head.startswith("@media") and "print" in head and "screen" not in head:
            pass
        elif head.startswith("@media") or head.startswith("@supports"):
            inner = walk(body)
            if inner:
                out.append(head + " {\n" + "\n".join("  " + r for r in inner) + "\n}")
        elif not head.startswith("@"):
            rule = convert_block(head, body)
            if rule:
                out.append(rule)
        i = k
    return out


TW = {
    "slate": "f8fafc f1f5f9 e2e8f0 cbd5e1 94a3b8 64748b 475569 334155 1e293b 0f172a",
    "gray": "f9fafb f3f4f6 e5e7eb d1d5db 9ca3af 6b7280 4b5563 374151 1f2937 111827",
    "emerald": "ecfdf5 d1fae5 a7f3d0 6ee7b7 34d399 10b981 059669 047857 065f46 064e3b",
    "green": "f0fdf4 dcfce7 bbf7d0 86efac 4ade80 22c55e 16a34a 15803d 166534 14532d",
    "rose": "fff1f2 ffe4e6 fecdd3 fda4af fb7185 f43f5e e11d48 be123c 9f1239 881337",
    "red": "fef2f2 fee2e2 fecaca fca5a5 f87171 ef4444 dc2626 b91c1c 991b1b 7f1d1d",
    "amber": "fffbeb fef3c7 fde68a fcd34d fbbf24 f59e0b d97706 b45309 92400e 78350f",
    "sky": "f0f9ff e0f2fe bae6fd 7dd3fc 38bdf8 0ea5e9 0284c7 0369a1 075985 0c4a6e",
    "violet": "f5f3ff ede9fe ddd6fe c4b5fd a78bfa 8b5cf6 7c3aed 6d28d9 5b21b6 4c1d95",
}
SHADES = ["50", "100", "200", "300", "400", "500", "600", "700", "800", "900"]
TW_VARIANTS = {
    "": "{c}",
    "hover:": "{c}:hover",
    "disabled:": "{c}:disabled",
    "even:": "{c}:nth-child(even)",
    "aria-selected:": '{c}[aria-selected="true"]',
    "peer-checked:": ".peer:checked ~ {c}",
    "placeholder:": "{c}::placeholder",
    "file:": "{c}::file-selector-button",
    "hover:file:": "{c}::file-selector-button:hover",
}


def _rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    return f"rgba({int(h[0:2], 16)}, {int(h[2:4], 16)}, {int(h[4:6], 16)}, {alpha})"


def tailwind_layer() -> list[str]:
    colors = {"white": "#ffffff"}
    colors.update({"brand-50": "#eef7ed", "brand-100": "#d9ecd4", "brand-500": "#446a36", "brand-700": "#294127",
                   "brand-900": "#162115", "ink": "#0f172a", "mist": "#eef3f1"})  # tailwind.config do base.html
    raised = {"#e2e8f0", "#e5e7eb"}  # slate-200 / gray-200: um degrau acima do suave
    for fam, row in TW.items():
        for shade, hx in zip(SHADES, row.split()):
            colors[f"{fam}-{shade}"] = "#" + hx
    out = []
    for name, hx in colors.items():
        for util, kind in (("bg", "bg"), ("text", "text"), ("border", "line"), ("divide", "line"), ("ring", "line"),
                           ("from", "bg"), ("via", "bg"), ("to", "bg")):
            mapping = {"bg": BG_MAP, "text": TEXT_MAP, "line": LINE_MAP}[kind]
            new = mapping.get(hx) or (_fallback(kind, hx, {"slate": "neutral", "gray": "neutral", "white": "neutral", "ink": "neutral", "mist": "neutral", "violet": "purple"}.get(name.split("-")[0])) if not (kind == "bg" and name == "white" and util in ("from", "via", "to")) else CARD)
            if kind == "bg" and hx in raised:
                new = RAISED
            # Botões/marcadores quase pretos (bg-slate-900...): verde-escuro do selecionado
            solid_dark = util == "bg" and name in ("slate-700", "slate-800", "slate-900", "gray-800", "gray-900", "ink")
            if not new and not solid_dark:
                continue
            for prefix, pattern in TW_VARIANTS.items():
                if prefix and util in ("from", "via", "to", "divide", "ring"):
                    continue
                cls = re.sub(r"([:/])", r"\\\1", f"{prefix}{util}-{name}")
                sel = pattern.format(c="." + cls)
                if util == "bg" and solid_dark:
                    out.append(f"{SCOPE} {sel} {{ background-color: {SEL_LINE if prefix == 'hover:' else SEL_BG}; }}")
                    continue  # versões translúcidas (/55: fundo de janela) ficam como estão
                if util == "bg":
                    decl = f"background-color: {new}"
                elif util == "text":
                    decl = f"color: {new}"
                elif util == "border":
                    decl = f"border-color: {new}"
                elif util == "divide":
                    sel = f".{cls} > :not([hidden]) ~ :not([hidden])"
                    decl = f"border-color: {new}"
                elif util == "ring":
                    decl = f"--tw-ring-color: {new}"
                elif util == "from":
                    decl = f"--tw-gradient-from: {new}; --tw-gradient-to: {_rgba(new, 0)}; --tw-gradient-stops: var(--tw-gradient-from), var(--tw-gradient-to)"
                elif util == "via":
                    decl = f"--tw-gradient-stops: var(--tw-gradient-from), {new}, var(--tw-gradient-to)"
                else:
                    decl = f"--tw-gradient-to: {new}"
                out.append(f"{SCOPE} {sel} {{ {decl}; }}")
                if util == "bg" and prefix in ("", "hover:"):
                    for a in (50, 60, 70, 80, 90, 95):
                        cls_a = re.sub(r"([:/])", r"\\\1", f"{prefix}bg-{name}/{a}")
                        out.append(f"{SCOPE} {pattern.format(c='.' + cls_a)} {{ background-color: {_rgba(new, a / 100)}; }}")
    return out


BASE = f"""/* Modo escuro do SiSFarm — gerado por scripts/gerar_tema_escuro.py. Não editar à mão. */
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
# Campos de digitação ficam fora: o Tailwind forms deixa o contorno deles transparente de propósito
# (o foco aparece na caixa em volta); pintar esse contorno desenhava uma linha dentro das buscas.
{SCOPE} :focus-visible:not(input, textarea, select) {{ outline-color: {BRAND_TEXT}; }}
{SCOPE} :where(input, textarea)::placeholder {{ color: #6E7A73; }}
{SCOPE} :where(input:not([type=checkbox], [type=radio], [type=range], [type=color], [type=file], [type=submit], [type=button]), select, textarea) {{ background-color: #0E1412; color: {INK}; border-color: {LINE_STRONG}; }}
{SCOPE} :where(input[type=radio], input[type=checkbox], input[type=range], progress) {{ accent-color: {BRAND}; }}
{SCOPE} :where(table) {{ border-color: {LINE}; }}
{SCOPE} .leaflet-container {{ background: {PAGE}; }}
{SCOPE} .leaflet-bar {{ border: 1px solid {LINE_STRONG} !important; box-shadow: 0 6px 18px rgba(0, 0, 0, .45) !important; }}
{SCOPE} .leaflet-bar a, {SCOPE} .leaflet-bar a:hover, {SCOPE} .leaflet-bar a:focus {{ background-color: {CARD}; color: {INK}; border-bottom-color: {LINE}; }}
{SCOPE} .leaflet-bar a:hover {{ background-color: {RAISED}; }}
{SCOPE} .leaflet-bar a.leaflet-disabled {{ background-color: {SOFT}; color: #56625B; }}
{SCOPE} .leaflet-control-layers, {SCOPE} .leaflet-control-layers-expanded {{ background: {CARD}; color: {INK}; border: 1px solid {LINE_STRONG}; box-shadow: 0 6px 18px rgba(0, 0, 0, .45); }}
{SCOPE} .leaflet-control-attribution {{ background: rgba(18, 25, 22, .85) !important; color: {FAINT}; }}
{SCOPE} .leaflet-control-attribution a {{ color: {BRAND_TEXT}; }}
{SCOPE} .aa {{ --aa-glass: rgba(18, 25, 22, .92); --aa-line: {LINE_STRONG}; }}
{SCOPE} .leaflet-popup-content-wrapper, {SCOPE} .leaflet-popup-tip {{ background: {CARD}; color: {INK}; box-shadow: 0 10px 28px rgba(0, 0, 0, .5); }}
{SCOPE} .leaflet-tooltip {{ background: {CARD}; color: {INK}; border-color: {LINE_STRONG}; }}
{SCOPE} .gm-style .gm-control-active, {SCOPE} .gm-style .gm-style-mtc > button, {SCOPE} .gm-style .gm-svpc {{ background-color: {CARD} !important; color: {INK} !important; }}
{SCOPE} .gm-style .gm-control-active:hover, {SCOPE} .gm-style .gm-style-mtc > button:hover {{ background-color: {RAISED} !important; }}
{SCOPE} .gm-style .gm-control-active > img {{ filter: invert(1) brightness(1.6); }}
{SCOPE} .gm-style .gm-style-mtc ul {{ background-color: {CARD} !important; }}
{SCOPE} .gm-style .gm-style-mtc li {{ background-color: {CARD} !important; color: {INK} !important; }}
{SCOPE} .gm-style .gmnoprint > div {{ background-color: {CARD} !important; }}
{SCOPE} .pzw-fab {{ filter: none; }}
{SCOPE} .pzw-fab::before {{ content: ""; position: absolute; inset: -18% -45% -4%; background: radial-gradient(closest-side at 50% 58%, rgba(155, 203, 107, .2), rgba(155, 203, 107, .07) 60%, transparent); pointer-events: none; }}
{SCOPE} .pzw-fab img, {SCOPE} .pzw-peek .pk-svg {{ position: relative; filter: drop-shadow(1px 0 0 rgba(155, 203, 107, .55)) drop-shadow(-1px 0 0 rgba(155, 203, 107, .55)) drop-shadow(0 1px 0 rgba(155, 203, 107, .55)) drop-shadow(0 -1px 0 rgba(155, 203, 107, .55)) drop-shadow(0 6px 10px rgba(0, 0, 0, .5)); }}
{SCOPE} :where(hr) {{ border-color: {LINE}; }}
{SCOPE} :where(dialog) {{ color: {INK}; }}
"""


def sources() -> list[tuple[str, str]]:
    out = [("styles.css", (CSS_DIR / "styles.css").read_text(encoding="utf-8"))]
    for f in sorted(CSS_DIR.glob("*.css")):
        if f.name not in SKIP_FILES and f.name != "styles.css":
            out.append((f.name, f.read_text(encoding="utf-8")))
    for f in sorted(TEMPLATES.rglob("*.html")):
        text = f.read_text(encoding="utf-8")
        logged_in = (f in (TEMPLATES / "base.html", TEMPLATES / "area_analysis_layout.html") or f.parent.name == "partials"
                     or 'extends "base.html"' in text or 'extends "area_analysis_layout.html"' in text)
        if not logged_in:
            continue  # páginas públicas e e-mails não têm modo escuro
        for block in re.findall(r"<style[^>]*>(.*?)</style>", text, flags=re.S):
            if "{{" in block or "{%" in block:
                continue
            out.append((str(f.relative_to(TEMPLATES)), block))
    return out


def build() -> str:
    parts = [BASE, *tailwind_layer()]
    for name, text in sources():
        rules = walk(re.sub(r"/\*.*?\*/", "", text, flags=re.S))
        if rules:
            parts.append(f"/* {name} */")
            parts.extend(rules)
    return "\n".join(parts) + "\n"


if __name__ == "__main__":
    OUT.write_text(build(), encoding="utf-8")
    print(f"{OUT.relative_to(ROOT)} gerado")
