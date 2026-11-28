"""Extração local de texto e tabelas de PDFs e pré-processamento de imagens para leitura multimodal."""
from __future__ import annotations

import base64
import io
import logging
import re
from dataclasses import dataclass, field

from PIL import Image, ImageOps

logger = logging.getLogger(__name__)

MAX_PDF_PAGES = 15
MAX_TEXT_CHARS = 32000
MAX_IMAGE_EDGE = 2048
MIN_IMAGE_EDGE = 180

# Palavras-chave típicas de laudos de análise de solo brasileiros (químicos e físicos)
_SOIL_KEYWORDS = (
    "ph", "solo", "amostra", "cmolc", "mmolc", "mg/dm", "mg dm", "g/dm", "g dm", "g/kg", "g kg",
    "ctc", "h+al", "h + al", "al", "ca", "mg", "k", "p", "v%", "m%", "sb", "s.b", "m.o", "c.o",
    "argila", "silte", "areia", "granulom", "textur", "mehlich", "resina", "pipeta", "densimetro",
    "densímetro", "bouyoucos", "p-rem", "prem", "enxofre", "boro", "zinco", "cobre", "manganes",
    "manganês", "ferro", "smp", "kcl", "cacl", "t.f.s.a", "tfsa", "laborat",
)

_NUMBER_RE = re.compile(r"\b\d+(?:[.,]\d+)?\b")


@dataclass
class ExtractedPage:
    page_number: int
    text: str
    tables: list[list[list[str]]] = field(default_factory=list)
    has_images: bool = False


@dataclass
class LocalPdfExtraction:
    pages: list[ExtractedPage]
    full_text: str
    page_count: int
    text_sufficient: bool
    quality_score: float
    extractor_used: str
    keyword_hits: int
    number_hits: int
    has_scanned_pages: bool
    reason: str = ""


@dataclass
class PreparedImage:
    media_type: str
    base64_data: str
    width: int
    height: int
    warnings: list[str] = field(default_factory=list)


# ------------------------------------------------------------------ Pré-processamento de imagem

def prepare_image_for_vision(raw_bytes: bytes, content_type: str = "") -> PreparedImage:
    """Corrige orientação EXIF, redimensiona mantendo nitidez de tabelas e codifica em base64."""
    try:
        img = Image.open(io.BytesIO(raw_bytes))
        img = ImageOps.exif_transpose(img)
    except Exception as exc:
        raise ValueError("Não foi possível abrir esta imagem. Envie um JPG, PNG ou WEBP válido.") from exc

    warnings: list[str] = []
    w, h = img.size
    if min(w, h) < MIN_IMAGE_EDGE:
        warnings.append(
            "A imagem tem baixa resolução e alguns números podem ficar difíceis de ler. "
            "Confira cada valor com atenção ou envie uma foto mais nítida."
        )

    if max(w, h) > MAX_IMAGE_EDGE:
        img.thumbnail((MAX_IMAGE_EDGE, MAX_IMAGE_EDGE), Image.Resampling.LANCZOS)
        w, h = img.size

    if img.mode not in ("RGB", "L"):
        background = Image.new("RGB", img.size, (255, 255, 255))
        if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
            rgba = img.convert("RGBA")
            background.paste(rgba, mask=rgba.split()[-1])
            img = background
        else:
            img = img.convert("RGB")
    elif img.mode == "L":
        img = img.convert("RGB")

    buf = io.BytesIO()
    use_png = "png" in (content_type or "").lower() and len(raw_bytes) <= 1_200_000
    if use_png:
        img.save(buf, format="PNG", optimize=True)
        out_media = "image/png"
    else:
        img.save(buf, format="JPEG", quality=88, optimize=True)
        out_media = "image/jpeg"

    encoded = base64.b64encode(buf.getvalue()).decode("ascii")
    return PreparedImage(
        media_type=out_media,
        base64_data=encoded,
        width=w,
        height=h,
        warnings=warnings,
    )


# ------------------------------------------------------------------ Avaliação de qualidade textual

def _evaluate_text_quality(pages: list[ExtractedPage]) -> tuple[bool, float, int, int, bool, str]:
    full = "\n\n".join(p.text for p in pages if p.text).strip()
    if not full:
        return False, 0.0, 0, 0, any(p.has_images for p in pages), "PDF sem camada de texto legível (provável documento digitalizado)."

    printable = sum(1 for ch in full if ch.isprintable() or ch in "\n\r\t")
    printable_ratio = printable / max(1, len(full))
    # Verifica presença de caracteres de substituição/lixo típico de CMap quebrado
    garbled = full.count("\ufffd") + sum(1 for ch in full if ord(ch) < 32 and ch not in "\n\r\t")
    garbled_ratio = garbled / max(1, len(full))

    lower = full.casefold()
    keyword_hits = sum(1 for kw in _SOIL_KEYWORDS if kw in lower)
    number_hits = len(_NUMBER_RE.findall(full))
    has_scanned = any(p.has_images and len((p.text or "").strip()) < 60 for p in pages)

    score = 0.0
    if len(full) >= 120:
        score += 0.30
    elif len(full) >= 50:
        score += 0.15
    if printable_ratio >= 0.94 and garbled_ratio < 0.03:
        score += 0.25
    if keyword_hits >= 5:
        score += 0.25
    elif keyword_hits >= 2:
        score += 0.12
    if number_hits >= 8:
        score += 0.20
    elif number_hits >= 3:
        score += 0.10
    if has_scanned:
        score *= 0.65

    sufficient = (
        len(full) >= 80
        and printable_ratio >= 0.92
        and garbled_ratio < 0.04
        and keyword_hits >= 3
        and number_hits >= 4
        and not has_scanned
    )
    reason = ""
    if not sufficient:
        if has_scanned:
            reason = "Uma ou mais páginas parecem escaneadas como imagem."
        elif garbled_ratio >= 0.04 or printable_ratio < 0.92:
            reason = "Codificação de fonte do PDF gerou caracteres ilegíveis."
        elif keyword_hits < 3 or number_hits < 4:
            reason = "Poucos parâmetros técnicos identificados na extração textual local."
        else:
            reason = "Texto local insuficiente para leitura segura."
    return sufficient, round(score, 2), keyword_hits, number_hits, has_scanned, reason


# ------------------------------------------------------------------ Extrator via pdfplumber / pypdf (se instalados)

def _try_pdfplumber(raw_bytes: bytes) -> tuple[list[ExtractedPage], int] | None:
    try:
        import pdfplumber  # type: ignore
    except ImportError:
        return None
    pages: list[ExtractedPage] = []
    with pdfplumber.open(io.BytesIO(raw_bytes)) as pdf:
        total = len(pdf.pages)
        for idx, page in enumerate(pdf.pages[:MAX_PDF_PAGES], start=1):
            tables = page.extract_tables() or []
            clean_tables: list[list[list[str]]] = []
            lines: list[str] = []
            text = (page.extract_text(layout=True) or "").strip()
            if text:
                lines.append(text)
            for table in tables:
                clean_rows = [[(cell or "").replace("\n", " ").strip() for cell in row] for row in table if row]
                if clean_rows:
                    clean_tables.append(clean_rows)
                    formatted = "\n".join(" | ".join(r) for r in clean_rows)
                    if formatted and formatted not in text:
                        lines.append("[TABELA EXTRAÍDA]\n" + formatted)
            pages.append(
                ExtractedPage(
                    page_number=idx,
                    text="\n".join(lines).strip(),
                    tables=clean_tables,
                    has_images=bool(getattr(page, "images", None)),
                )
            )
    return pages, total


def _try_pypdf(raw_bytes: bytes) -> tuple[list[ExtractedPage], int] | None:
    try:
        from pypdf import PdfReader  # type: ignore
    except ImportError:
        return None
    reader = PdfReader(io.BytesIO(raw_bytes))
    if getattr(reader, "is_encrypted", False):
        raise ValueError("Este PDF está protegido por senha. Envie uma versão sem senha ou uma foto do laudo.")
    total = len(reader.pages)
    pages: list[ExtractedPage] = []
    for idx, page in enumerate(reader.pages[:MAX_PDF_PAGES], start=1):
        try:
            text = (page.extract_text(extraction_mode="layout") or "").strip()
        except TypeError:
            text = (page.extract_text() or "").strip()
        has_img = False
        try:
            has_img = bool(page.images)
        except Exception:
            has_img = False
        pages.append(ExtractedPage(page_number=idx, text=text, has_images=has_img))
    return pages, total


# ------------------------------------------------------------------ Extrator nativo em Python puro com pyHanko

_GLYPH_NAME_MAP = {
    "space": " ", "exclam": "!", "quotedbl": '"', "numbersign": "#", "dollar": "$", "percent": "%",
    "ampersand": "&", "quotesingle": "'", "parenleft": "(", "parenright": ")", "asterisk": "*",
    "plus": "+", "comma": ",", "hyphen": "-", "minus": "-", "period": ".", "slash": "/",
    "colon": ":", "semicolon": ";", "less": "<", "equal": "=", "greater": ">", "question": "?",
    "at": "@", "bracketleft": "[", "backslash": "\\", "bracketright": "]", "underscore": "_",
    "endash": "–", "emdash": "—", "degree": "°", "plusminus": "±", "twosuperior": "²",
    "threesuperior": "³", "onesuperior": "¹", "mu": "µ", "micro": "µ", "middot": "·",
    "bullet": "•", "aacute": "á", "acircumflex": "â", "atilde": "ã", "agrave": "à",
    "eacute": "é", "ecircumflex": "ê", "iacute": "í", "oacute": "ó", "ocircumflex": "ô",
    "otilde": "õ", "uacute": "ú", "ccedilla": "ç", "Aacute": "Á", "Acircumflex": "Â",
    "Atilde": "Ã", "Agrave": "À", "Eacute": "É", "Ecircumflex": "Ê", "Iacute": "Í",
    "Oacute": "Ó", "Ocircumflex": "Ô", "Otilde": "Õ", "Uacute": "Ú", "Ccedilla": "Ç",
    "ordmasculine": "º", "ordfeminine": "ª",
}


def _parse_tounicode_cmap(data: bytes) -> dict[int, str]:
    text = data.decode("latin-1", errors="ignore")
    mapping: dict[int, str] = {}
    for block in re.findall(r"beginbfchar(.*?)endbfchar", text, re.S):
        for src_hex, dst_hex in re.findall(r"<([0-9A-Fa-f]+)>\s*<([0-9A-Fa-f]+)>", block):
            try:
                code = int(src_hex, 16)
                raw = bytes.fromhex(dst_hex)
                mapping[code] = raw.decode("utf-16-be", errors="ignore")
            except Exception:
                continue
    for block in re.findall(r"beginbfrange(.*?)endbfrange", text, re.S):
        for start_hex, end_hex, target in re.findall(
            r"<([0-9A-Fa-f]+)>\s*<([0-9A-Fa-f]+)>\s*(<[0-9A-Fa-f]+>|\[[^\]]+\])", block
        ):
            try:
                start_code = int(start_hex, 16)
                end_code = int(end_hex, 16)
                if end_code - start_code > 2048:
                    continue
                if target.startswith("["):
                    hex_items = re.findall(r"<([0-9A-Fa-f]+)>", target)
                    for offset, dst_hex in enumerate(hex_items):
                        if start_code + offset > end_code:
                            break
                        mapping[start_code + offset] = bytes.fromhex(dst_hex).decode("utf-16-be", errors="ignore")
                else:
                    base_hex = target.strip("<>")
                    base_val = int(base_hex, 16)
                    byte_len = max(2, len(base_hex) // 2)
                    for offset in range(end_code - start_code + 1):
                        raw = (base_val + offset).to_bytes(byte_len, "big", signed=False)
                        mapping[start_code + offset] = raw.decode("utf-16-be", errors="ignore")
            except Exception:
                continue
    return mapping


def _extract_font_maps(resources) -> dict[str, tuple[dict[int, str], int, str]]:
    """Retorna {font_name: (code_to_unicode_map, code_bytes, fallback_encoding)}."""
    fonts_out: dict[str, tuple[dict[int, str], int, str]] = {}
    if not resources:
        return fonts_out
    try:
        res_obj = resources.get_object() if hasattr(resources, "get_object") else resources
        font_dict = res_obj.get("/Font")
        if not font_dict:
            return fonts_out
        font_dict = font_dict.get_object() if hasattr(font_dict, "get_object") else font_dict
    except Exception:
        return fonts_out

    for name, ref in font_dict.items():
        try:
            fobj = ref.get_object() if hasattr(ref, "get_object") else ref
            cmap: dict[int, str] = {}
            code_bytes = 1
            encoding = "cp1252"
            subtype = str(fobj.get("/Subtype") or "")
            if "/Type0" in subtype:
                code_bytes = 2
            tounicode = fobj.get("/ToUnicode")
            if tounicode is not None:
                stream = tounicode.get_object() if hasattr(tounicode, "get_object") else tounicode
                cmap = _parse_tounicode_cmap(getattr(stream, "data", b"") or b"")
                if cmap and max(cmap.keys(), default=0) > 255:
                    code_bytes = 2
            enc_obj = fobj.get("/Encoding")
            if enc_obj is not None:
                enc_val = enc_obj.get_object() if hasattr(enc_obj, "get_object") else enc_obj
                if str(enc_val) == "/MacRomanEncoding":
                    encoding = "mac_roman"
                elif isinstance(enc_val, dict):
                    base_enc = str(enc_val.get("/BaseEncoding") or "")
                    if "MacRoman" in base_enc:
                        encoding = "mac_roman"
                    diffs = enc_val.get("/Differences")
                    if diffs is not None:
                        diffs_val = diffs.get_object() if hasattr(diffs, "get_object") else diffs
                        cur_code = 0
                        for item in diffs_val:
                            if isinstance(item, int):
                                cur_code = item
                            else:
                                gname = str(item).lstrip("/")
                                if gname in _GLYPH_NAME_MAP:
                                    cmap.setdefault(cur_code, _GLYPH_NAME_MAP[gname])
                                elif len(gname) == 1:
                                    cmap.setdefault(cur_code, gname)
                                cur_code += 1
            fonts_out[str(name)] = (cmap, code_bytes, encoding)
        except Exception:
            continue
    return fonts_out


def _decode_pdf_bytes(raw: bytes, font_info: tuple[dict[int, str], int, str] | None) -> str:
    if not raw:
        return ""
    if font_info:
        cmap, code_bytes, encoding = font_info
        if cmap:
            chars: list[str] = []
            if code_bytes == 2 and len(raw) % 2 == 0:
                for i in range(0, len(raw), 2):
                    code = (raw[i] << 8) | raw[i + 1]
                    if code in cmap:
                        chars.append(cmap[code])
                    elif 32 <= code <= 126:
                        chars.append(chr(code))
                return "".join(chars)
            for b in raw:
                if b in cmap:
                    chars.append(cmap[b])
                else:
                    chars.append(bytes([b]).decode(encoding, errors="ignore"))
            return "".join(chars)
        return raw.decode(encoding, errors="ignore")
    return raw.decode("cp1252", errors="ignore")


def _unescape_literal(raw: bytes) -> bytes:
    out = bytearray()
    i = 0
    n = len(raw)
    escapes = {ord("n"): 10, ord("r"): 13, ord("t"): 9, ord("b"): 8, ord("f"): 12}
    while i < n:
        ch = raw[i]
        if ch == ord("\\") and i + 1 < n:
            nxt = raw[i + 1]
            if nxt in escapes:
                out.append(escapes[nxt])
                i += 2
            elif nxt in (ord("("), ord(")"), ord("\\")):
                out.append(nxt)
                i += 2
            elif nxt in (10, 13):
                i += 2
                if nxt == 13 and i < n and raw[i] == 10:
                    i += 1
            elif ord("0") <= nxt <= ord("7"):
                oct_digits = bytes([nxt])
                j = i + 2
                while j < n and len(oct_digits) < 3 and ord("0") <= raw[j] <= ord("7"):
                    oct_digits += bytes([raw[j]])
                    j += 1
                out.append(int(oct_digits, 8) & 0xFF)
                i = j
            else:
                out.append(nxt)
                i += 2
        else:
            out.append(ch)
            i += 1
    return bytes(out)


def _tokenize_content_stream(data: bytes) -> list[tuple[str, object]]:
    """Tokenizador leve de operadores e operandos de content stream PDF."""
    tokens: list[tuple[str, object]] = []
    n = len(data)
    i = 0
    ws = b" \t\r\n\x00\x0c"
    delims = b" \t\r\n\x00\x0c()<>[]{}/%"

    while i < n:
        ch = data[i]
        if ch in ws:
            i += 1
            continue
        if ch == ord("%"):
            while i < n and data[i] not in (10, 13):
                i += 1
            continue
        if ch == ord("("):
            depth = 1
            i += 1
            start = i
            while i < n and depth > 0:
                c = data[i]
                if c == ord("\\"):
                    i += 2
                    continue
                if c == ord("("):
                    depth += 1
                elif c == ord(")"):
                    depth -= 1
                i += 1
            tokens.append(("str", _unescape_literal(data[start : i - 1])))
            continue
        if ch == ord("<"):
            if i + 1 < n and data[i + 1] == ord("<"):
                tokens.append(("op", "<<"))
                i += 2
                continue
            i += 1
            start = i
            while i < n and data[i] != ord(">"):
                i += 1
            hex_clean = re.sub(rb"\s+", b"", data[start:i])
            if len(hex_clean) % 2 == 1:
                hex_clean += b"0"
            try:
                tokens.append(("str", bytes.fromhex(hex_clean.decode("ascii"))))
            except Exception:
                tokens.append(("str", b""))
            i += 1
            continue
        if ch == ord(">") and i + 1 < n and data[i + 1] == ord(">"):
            tokens.append(("op", ">>"))
            i += 2
            continue
        if ch in (ord("["), ord("]")):
            tokens.append(("arr", chr(ch)))
            i += 1
            continue
        if ch == ord("/"):
            start = i
            i += 1
            while i < n and data[i] not in delims:
                i += 1
            tokens.append(("name", data[start:i].decode("latin-1", errors="ignore")))
            continue
        start = i
        while i < n and data[i] not in delims:
            i += 1
        word = data[start:i].decode("latin-1", errors="ignore")
        try:
            tokens.append(("num", float(word)))
        except ValueError:
            tokens.append(("op", word))
    return tokens


def _mat_mul(a: tuple[float, ...], b: tuple[float, ...]) -> tuple[float, ...]:
    a0, a1, a2, a3, a4, a5 = a
    b0, b1, b2, b3, b4, b5 = b
    return (
        a0 * b0 + a1 * b2,
        a0 * b1 + a1 * b3,
        a2 * b0 + a3 * b2,
        a2 * b1 + a3 * b3,
        a4 * b0 + a5 * b2 + b4,
        a4 * b1 + a5 * b3 + b5,
    )


def _extract_spans_from_stream(
    stream_bytes: bytes,
    fonts: dict[str, tuple[dict[int, str], int, str]],
    xobjects,
    depth: int = 0,
) -> list[tuple[float, float, str]]:
    if depth > 4 or not stream_bytes:
        return []
    tokens = _tokenize_content_stream(stream_bytes)
    spans: list[tuple[float, float, str]] = []
    operands: list[tuple[str, object]] = []
    ctm = (1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
    ctm_stack: list[tuple[float, ...]] = []
    tm = (1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
    tlm = (1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
    leading = 0.0
    cur_font: tuple[dict[int, str], int, str] | None = None
    in_array = False
    arr_items: list[tuple[str, object]] = []

    def _emit(text: str) -> None:
        clean = text.replace("\x00", "")
        if not clean.strip():
            return
        tx, ty = tm[4], tm[5]
        x = ctm[0] * tx + ctm[2] * ty + ctm[4]
        y = ctm[1] * tx + ctm[3] * ty + ctm[5]
        spans.append((round(x, 1), round(y, 1), clean))

    for kind, val in tokens:
        if kind == "arr":
            if val == "[":
                in_array = True
                arr_items = []
            else:
                in_array = False
                operands.append(("array", arr_items))
            continue
        if in_array:
            arr_items.append((kind, val))
            continue
        if kind != "op":
            operands.append((kind, val))
            continue

        op = str(val)
        if op == "q":
            ctm_stack.append(ctm)
        elif op == "Q" and ctm_stack:
            ctm = ctm_stack.pop()
        elif op == "cm" and len(operands) >= 6:
            nums = [float(x[1]) for x in operands[-6:] if x[0] == "num"]
            if len(nums) == 6:
                ctm = _mat_mul(tuple(nums), ctm)
        elif op == "BT":
            tm = (1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
            tlm = tm
        elif op == "ET":
            pass
        elif op == "Tf" and len(operands) >= 2:
            fname = str(operands[-2][1])
            cur_font = fonts.get(fname)
        elif op == "TL" and operands and operands[-1][0] == "num":
            leading = float(operands[-1][1])
        elif op == "Tm" and len(operands) >= 6:
            nums = [float(x[1]) for x in operands[-6:] if x[0] == "num"]
            if len(nums) == 6:
                tm = tuple(nums)
                tlm = tm
        elif op in ("Td", "TD") and len(operands) >= 2:
            nums = [float(x[1]) for x in operands[-2:] if x[0] == "num"]
            if len(nums) == 2:
                tx, ty = nums
                if op == "TD":
                    leading = -ty
                tlm = _mat_mul((1.0, 0.0, 0.0, 1.0, tx, ty), tlm)
                tm = tlm
        elif op == "T*":
            tlm = _mat_mul((1.0, 0.0, 0.0, 1.0, 0.0, -leading), tlm)
            tm = tlm
        elif op == "Tj" and operands and operands[-1][0] == "str":
            _emit(_decode_pdf_bytes(operands[-1][1], cur_font))  # type: ignore[arg-type]
        elif op == "'" and operands and operands[-1][0] == "str":
            tlm = _mat_mul((1.0, 0.0, 0.0, 1.0, 0.0, -leading), tlm)
            tm = tlm
            _emit(_decode_pdf_bytes(operands[-1][1], cur_font))  # type: ignore[arg-type]
        elif op == '"' and len(operands) >= 3 and operands[-1][0] == "str":
            tlm = _mat_mul((1.0, 0.0, 0.0, 1.0, 0.0, -leading), tlm)
            tm = tlm
            _emit(_decode_pdf_bytes(operands[-1][1], cur_font))  # type: ignore[arg-type]
        elif op == "TJ" and operands and operands[-1][0] == "array":
            parts: list[str] = []
            for ik, iv in operands[-1][1]:  # type: ignore[union-attr]
                if ik == "str":
                    parts.append(_decode_pdf_bytes(iv, cur_font))
                elif ik == "num" and float(iv) < -180:
                    parts.append(" ")
            _emit("".join(parts))
        elif op == "Do" and operands and operands[-1][0] == "name" and xobjects:
            xname = str(operands[-1][1])
            try:
                xobj_ref = xobjects.get(xname)
                if xobj_ref is not None:
                    xobj = xobj_ref.get_object() if hasattr(xobj_ref, "get_object") else xobj_ref
                    if str(xobj.get("/Subtype") or "") == "/Form":
                        sub_res = xobj.get("/Resources")
                        sub_fonts = {**fonts, **_extract_font_maps(sub_res)}
                        sub_xobjs = None
                        if sub_res:
                            sr = sub_res.get_object() if hasattr(sub_res, "get_object") else sub_res
                            xo = sr.get("/XObject")
                            sub_xobjs = xo.get_object() if hasattr(xo, "get_object") else xo
                        spans.extend(
                            _extract_spans_from_stream(
                                getattr(xobj, "data", b"") or b"",
                                sub_fonts,
                                sub_xobjs,
                                depth + 1,
                            )
                        )
            except Exception:
                pass
        operands.clear()

    return spans


def _spans_to_structured_text(spans: list[tuple[float, float, str]]) -> str:
    """Agrupa spans por coordenada Y e ordena por X preservando colunas tabulares."""
    if not spans:
        return ""
    # PDF cresce Y de baixo para cima: ordenamos por Y decrescente, agrupando dentro de tolerância de 3.5 pt
    sorted_spans = sorted(spans, key=lambda s: (-s[1], s[0]))
    rows: list[list[tuple[float, float, str]]] = []
    for sp in sorted_spans:
        if not rows or abs(rows[-1][0][1] - sp[1]) > 3.5:
            rows.append([sp])
        else:
            rows[-1].append(sp)

    lines: list[str] = []
    for row in rows:
        row.sort(key=lambda s: s[0])
        # Separa colunas quando há salto horizontal perceptível
        cells: list[str] = []
        last_x: float | None = None
        last_len = 0
        for x, _y, txt in row:
            clean = " ".join(txt.split())
            if not clean:
                continue
            if last_x is None:
                cells.append(clean)
            else:
                gap = x - (last_x + last_len * 4.5)
                if gap > 14:
                    cells.append(clean)
                else:
                    cells[-1] = f"{cells[-1]} {clean}".strip()
            last_x = x
            last_len = len(clean)
        if len(cells) >= 3:
            lines.append(" | ".join(cells))
        elif cells:
            lines.append("  ".join(cells))
    return "\n".join(lines).strip()


def _collect_pages(node, out: list) -> None:
    obj = node.get_object() if hasattr(node, "get_object") else node
    ntype = str(obj.get("/Type") or "")
    if ntype == "/Pages":
        for kid in obj.get("/Kids") or []:
            _collect_pages(kid, out)
    elif ntype == "/Page":
        out.append(obj)


def _extract_with_pyhanko(raw_bytes: bytes) -> tuple[list[ExtractedPage], int]:
    from pyhanko.pdf_utils.reader import PdfFileReader

    try:
        reader = PdfFileReader(io.BytesIO(raw_bytes), strict=False)
    except Exception as exc:
        raise ValueError("Não foi possível ler este PDF. Verifique se o arquivo não está corrompido.") from exc

    if getattr(reader, "encrypted", False):
        raise ValueError("Este PDF está protegido por senha. Envie uma versão sem senha ou uma foto do laudo.")

    page_objs: list = []
    try:
        _collect_pages(reader.root["/Pages"], page_objs)
    except Exception as exc:
        raise ValueError("Não foi possível identificar as páginas deste PDF.") from exc

    total = len(page_objs)
    extracted: list[ExtractedPage] = []
    for idx, page in enumerate(page_objs[:MAX_PDF_PAGES], start=1):
        resources = page.get("/Resources")
        fonts = _extract_font_maps(resources)
        xobjects = None
        has_images = False
        if resources:
            try:
                res_obj = resources.get_object() if hasattr(resources, "get_object") else resources
                xo = res_obj.get("/XObject")
                if xo is not None:
                    xobjects = xo.get_object() if hasattr(xo, "get_object") else xo
                    for _k, v in xobjects.items():
                        vobj = v.get_object() if hasattr(v, "get_object") else v
                        if str(vobj.get("/Subtype") or "") == "/Image":
                            has_images = True
                            break
            except Exception:
                pass

        contents = page.get("/Contents")
        streams: list[bytes] = []
        if contents is not None:
            cobj = contents.get_object() if hasattr(contents, "get_object") else contents
            if isinstance(cobj, list):
                for item in cobj:
                    sobj = item.get_object() if hasattr(item, "get_object") else item
                    streams.append(getattr(sobj, "data", b"") or b"")
            else:
                streams.append(getattr(cobj, "data", b"") or b"")

        all_spans: list[tuple[float, float, str]] = []
        for sdata in streams:
            all_spans.extend(_extract_spans_from_stream(sdata, fonts, xobjects))
        text = _spans_to_structured_text(all_spans)
        extracted.append(ExtractedPage(page_number=idx, text=text, has_images=has_images))

    return extracted, total


def extract_pdf_locally(raw_bytes: bytes) -> LocalPdfExtraction:
    """Extrai texto e estrutura tabular do PDF localmente (pdfplumber → pypdf → pyHanko nativo)."""
    if not raw_bytes or not raw_bytes.lstrip().startswith(b"%PDF"):
        raise ValueError("O arquivo enviado não parece ser um PDF válido.")

    pages: list[ExtractedPage] | None = None
    total = 0
    used = "pyhanko_native"

    for name, fn in (("pdfplumber", _try_pdfplumber), ("pypdf", _try_pypdf)):
        try:
            res = fn(raw_bytes)
        except ValueError:
            raise
        except Exception as exc:
            logger.debug("Extrator %s falhou: %s", name, exc)
            res = None
        if res is not None:
            pages, total = res
            used = name
            break

    if pages is None:
        pages, total = _extract_with_pyhanko(raw_bytes)
        used = "pyhanko_native"

    sufficient, score, kw_hits, num_hits, has_scanned, reason = _evaluate_text_quality(pages)
    combined_parts = [f"--- Página {p.page_number} ---\n{p.text}" for p in pages if p.text]
    full_text = "\n\n".join(combined_parts)[:MAX_TEXT_CHARS]

    return LocalPdfExtraction(
        pages=pages,
        full_text=full_text,
        page_count=total,
        text_sufficient=sufficient,
        quality_score=score,
        extractor_used=used,
        keyword_hits=kw_hits,
        number_hits=num_hits,
        has_scanned_pages=has_scanned,
        reason=reason,
    )
