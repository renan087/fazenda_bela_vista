"""Leitura detalhada da certidão de inteiro teor (matrícula) para o Dados do laudo.

Motor do SiSGeo: texto do PDF (por `document_reader.pdf_text`) com regras locais. Quando a certidão veio escaneada (PDF
imagem) ou em foto, a Haiku transcreve as páginas — não há como mascarar antes de ler —; sem a IA, o OCR da máquina
(Tesseract ou, no Mac, o leitor do macOS). As regras entendem os formatos dos cartórios — abertura em parágrafo ou em
blocos com rótulo, atos R-n/AV-n com grafias diferentes, baixas que citam o registro errado, aditivos, penhor de safra, moedas antigas,
alienação fiduciária sem grau e o fecho que resume os ônus. Só o trecho de um ônus que o motor não entendeu vai ao
Haiku como texto, e antes disso nomes, CPF, CNPJ, RG e endereços viram marcadores. O que foi lido só preenche e confere campos:
quem confirma é a pessoa. Nada daqui é guardado como cópia da certidão.
"""
from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import unicodedata
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

logger = logging.getLogger(__name__)

F = re.IGNORECASE | re.DOTALL
MAX_PAGES = 15
MESES = {"janeiro": 1, "fevereiro": 2, "marco": 3, "abril": 4, "maio": 5, "junho": 6, "julho": 7, "agosto": 8, "setembro": 9,
         "outubro": 10, "novembro": 11, "dezembro": 12}
BANCOS_RAW = [
    ("Banco do Brasil", r"banco do brasil"), ("Banco do Nordeste", r"banco do nordeste|\bbnb\b"), ("Banco da Amazônia", r"banco da amazonia|\bbasa\b"),
    ("Caixa Econômica Federal", r"caixa economica"), ("Bradesco", r"bradesco"), ("Santander", r"santander"), ("Itaú", r"\bitau\b"),
    ("Sicoob", r"sicoob"), ("Sicredi", r"sicredi"), ("Cresol", r"cresol"), ("Unicred", r"unicred"), ("Rabobank", r"rabobank"),
    ("BNDES", r"\bbndes\b"), ("Banco John Deere", r"john deere"), ("Banco CNH Industrial", r"cnh industrial|banco cnh"),
    ("Banco Safra", r"banco safra"), ("Banrisul", r"banrisul"), ("BRB", r"\bbrb\b"), ("Banco Votorantim", r"votorantim"),
    ("Banco Sicredi", r"banco cooperativo sicredi"),
]
BANCOS = [(n, rx.replace(" ", r"\s*")) for n, rx in BANCOS_RAW]
UF_RE = r"(AC|AL|AP|AM|BA|CE|DF|ES|GO|MA|MT|MS|MG|PA|PB|PR|PE|PI|RJ|RN|RS|RO|RR|SC|SP|SE|TO)"


class CertidaoError(ValueError):
    pass


# --------------------------------------------------------------------------- texto

def fold(s: str) -> str:
    """Minúsculas sem acento (para as regras)."""
    return "".join(c for c in unicodedata.normalize("NFD", (s or "").lower()) if unicodedata.category(c) != "Mn")


def _sp(s: str) -> str:
    return re.sub(r"\s+", " ", s or "").strip()


def _date(raw: str) -> date | None:
    raw = (raw or "").strip()
    m = re.match(r"(\d{1,2})\s*/\s*(\d{1,2})\s*/\s*(\d{4})", raw)
    try:
        if m:
            return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        m = re.match(r"(\d{1,2})\s*(?:º|°)?\s+de\s+(\w+)\s+de\s+(\d{4})", fold(raw))
        if m and m.group(2) in MESES:
            return date(int(m.group(3)), MESES[m.group(2)], int(m.group(1)))
    except ValueError:
        return None
    return None


DATE_RE = r"(\d{1,2}\s*/\s*\d{1,2}\s*/\s*\d{4}|\d{1,2}\s*(?:º|°)?\s+de\s+[A-Za-zçÇ]+\s+de\s+\d{4})"


def _first_date(s: str) -> date | None:
    for m in re.finditer(DATE_RE, s or "", F):
        d = _date(m.group(1))
        if d and 1900 <= d.year <= date.today().year + 40:
            return d
    return None


def br(d: date | None) -> str:
    return d.strftime("%d/%m/%Y") if d else ""


def _num(raw: str) -> float:
    try:
        return float(raw.replace(".", "").replace(",", "."))
    except (AttributeError, ValueError):
        return 0.0


def brl(v: float) -> str:
    return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _drop_repeated(pages: list[str]) -> list[str]:
    """Tira a faixa lateral e o rodapé que se repetem em toda página (selo, validade, assinatura)."""
    if len(pages) < 2:
        return pages
    count: dict[str, int] = {}
    for p in pages:
        for ln in {_sp(x) for x in p.splitlines() if len(_sp(x)) >= 12}:
            count[ln] = count.get(ln, 0) + 1
    rep = {ln for ln, n in count.items() if n >= max(2, (len(pages) + 1) // 2)}
    return ["\n".join(x for x in p.splitlines() if _sp(x) not in rep) for p in pages]


_RODAPE = re.compile(r"(?im)^[ \t*|_>-]*(?:emolumentos\b|rateio\b|daje\s*:|continua\s+n[oa]\s+(?:verso|pr[óo]xima)|selo\s+de\s+autenticidade|"
                     r"consulte\s*:|www\.tjba|documento\s+assinado\s+no\s+assinador).*$")


def _sem_rodape(pages: list[str]) -> list[str]:
    """Rodapé de custas e selo que o cartório repete em toda página ("Emolumentos R$ 57,37 - Taxa..."): na leitura pela
    imagem ele cai no meio de um ato e não pode virar valor de ônus."""
    return [_RODAPE.sub("", p) for p in pages]


def _pdf_pages(pdf: bytes) -> list[str]:
    try:
        import pypdfium2 as pdfium

        doc = pdfium.PdfDocument(pdf)
        try:
            out = []
            for i in range(min(len(doc), MAX_PAGES)):
                tp = doc[i].get_textpage()
                out.append(tp.get_text_range() or "")
            return out
        finally:
            doc.close()
    except Exception as exc:
        logger.info("Certidão: PDF sem texto legível (%s)", type(exc).__name__)
        return []


def ocr_engine() -> str:
    """Quem lê a imagem: o Tesseract (servidor, pelo Dockerfile) ou, se ele faltar, o leitor do macOS (Mac de desenvolvimento)."""
    if shutil.which("tesseract"):
        return "tesseract"
    from app.services import ocr_macos

    return "macos" if ocr_macos.available() else ""


def ocr_available() -> bool:
    return bool(ocr_engine())


def _ocr_lang() -> str:
    if not shutil.which("tesseract"):
        return "por"
    try:
        langs = subprocess.run(["tesseract", "--list-langs"], capture_output=True, text=True, timeout=10).stdout
    except Exception:
        return "eng"
    return "por" if re.search(r"^por$", langs, re.M) else "eng"


def _ocr_png(png: bytes, lang: str) -> str:
    if not shutil.which("tesseract"):
        from app.services import ocr_macos

        return ocr_macos.ocr_png(png)
    try:
        r = subprocess.run(["tesseract", "stdin", "stdout", "-l", lang, "--psm", "4"], input=png, capture_output=True, timeout=90)
        return r.stdout.decode("utf-8", "ignore")
    except Exception as exc:
        logger.info("Certidão: OCR falhou (%s)", type(exc).__name__)
        return ""


def _ocr_pdf(pdf: bytes) -> list[str]:
    import io

    import pypdfium2 as pdfium

    lang = _ocr_lang()
    out = []
    doc = pdfium.PdfDocument(pdf)
    try:
        for i in range(min(len(doc), MAX_PAGES)):
            img = doc[i].render(scale=2.8, grayscale=True).to_pil()
            buf = io.BytesIO()
            img.save(buf, "PNG")
            out.append(_ocr_png(buf.getvalue(), lang))
    finally:
        doc.close()
    return out


def _ocr_image(data: bytes) -> list[str]:
    import io

    from PIL import Image, ImageOps

    img = ImageOps.exif_transpose(Image.open(io.BytesIO(data))).convert("L")
    if max(img.size) < 2200:
        k = 2200 / max(img.size)
        img = img.resize((int(img.width * k), int(img.height * k)))
    buf = io.BytesIO()
    img.save(buf, "PNG")
    return [_ocr_png(buf.getvalue(), _ocr_lang())]


def _page_images(data: bytes, is_pdf: bool) -> list[bytes]:
    """Cada página (ou a foto) vira um JPEG cinza de até 2000 px: legível para a IA e leve na memória do servidor."""
    import io

    from PIL import Image, ImageOps

    def jpeg(img: Image.Image) -> bytes:
        img = img.convert("L")
        if max(img.size) > 2000:
            img.thumbnail((2000, 2000))
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=82)
        return buf.getvalue()

    if not is_pdf:
        try:
            return [jpeg(ImageOps.exif_transpose(Image.open(io.BytesIO(data))))]
        except Exception as exc:
            raise CertidaoError("Não consegui abrir esta foto. Envie a certidão em PDF ou numa foto JPG ou PNG.") from exc
    import pypdfium2 as pdfium

    out = []
    doc = pdfium.PdfDocument(data)
    try:
        for i in range(min(len(doc), MAX_PAGES)):
            out.append(jpeg(doc[i].render(scale=2.0, grayscale=True).to_pil()))
    finally:
        doc.close()
    return out


_SYSTEM_PAGINA = ("Você transcreve uma página de certidão de matrícula de imóvel do Brasil (cartório de registro de imóveis). "
                  "Copie o texto exatamente como está, linha por linha e na ordem de leitura, inclusive trechos manuscritos, "
                  "carimbos e anotações na margem. Não resuma, não corrija e não complete nada. Mantenha números, datas, "
                  "valores e grafias como aparecem. Palavra ou trecho que não der para ler: escreva [ilegível]. "
                  "Responda só com o texto da página, sem comentários e sem formatação (nada de negrito, títulos ou tabelas).")


def _haiku_ready() -> bool:
    return bool((os.getenv("ANTHROPIC_API_KEY") or "").strip())


def _haiku_pagina(jpg: bytes) -> str:
    """Transcreve uma página escaneada. Só para PDF imagem ou foto: PDF com texto nunca vem para cá."""
    import base64

    from app.services import ai_models

    model = (os.getenv("SISGEO_VISION_FAST_MODEL") or ai_models.ANTHROPIC_FAST_DEFAULT).strip()
    if "haiku" not in model:
        model = ai_models.ANTHROPIC_FAST_DEFAULT
    import anthropic

    client = anthropic.Anthropic(api_key=(os.getenv("ANTHROPIC_API_KEY") or "").strip(), timeout=120.0, max_retries=2)
    resp = client.messages.create(
        model=model, max_tokens=8000, output_config={"effort": "low"}, system=_SYSTEM_PAGINA,
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": base64.standard_b64encode(jpg).decode()}},
            {"type": "text", "text": "Transcreva esta página."}]}])
    return "\n".join(getattr(b, "text", "") for b in getattr(resp, "content", []) or [] if getattr(b, "type", "") == "text")


Avanco = Callable[[dict[str, Any]], None]


def _avisa(progress: Avanco | None, **ev: Any) -> None:
    if progress:
        try:
            progress(ev)
        except Exception:  # quem acompanha a leitura nunca derruba a leitura
            logger.info("Certidão: aviso de avanço falhou")


def _transcreve(images: list[bytes], reader: Callable[[bytes], str], progress: Avanco | None = None) -> list[str]:
    """Várias páginas ao mesmo tempo (até 4); página que falhar fica vazia e vira aviso. Cada página pronta é avisada
    (feitas de total), para a tela mostrar o avanço de verdade."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    feitas = [0]
    trava = threading.Lock()

    def one(jpg: bytes) -> str:
        try:
            return re.sub(r"\*\*|__|^#{1,6}\s*", "", reader(jpg) or "", flags=re.M)  # a IA às vezes marca negrito e títulos
        except Exception as exc:
            logger.info("Certidão: IA não leu uma página (%s)", type(exc).__name__)
            return ""
        finally:
            with trava:
                feitas[0] += 1
                n = feitas[0]
            _avisa(progress, fase="paginas", feitas=n, total=len(images))

    with ThreadPoolExecutor(max_workers=min(4, len(images) or 1)) as pool:
        return list(pool.map(one, images))


def text_pages(data: bytes, content_type: str = "", *, image_reader: Callable[[bytes], str] | None = None,
               progress: Avanco | None = None) -> tuple[list[str], str]:
    """Páginas de texto e como foram lidas: "" (PDF com texto, só regras locais), "ia" (PDF imagem ou foto, pela Haiku)
    ou "ocr" (leitor de imagem da máquina, quando a IA não está configurada ou falhou)."""
    is_pdf = data[:5] == b"%PDF-"
    if not is_pdf and not re.match(r"image/(jpe?g|png|webp)", content_type or "") and data[:3] != b"\xff\xd8\xff" and data[:8] != b"\x89PNG\r\n\x1a\n":
        raise CertidaoError("Envie a certidão em PDF ou numa foto JPG ou PNG.")
    pages = _drop_repeated(_pdf_pages(data)) if is_pdf else []
    if pages and sum(len(_sp(p)) for p in pages) >= 300 * len(pages):  # só rodapé e assinatura repetidos = escaneada
        return pages, ""
    reader = image_reader or (_haiku_pagina if _haiku_ready() else None)
    if reader:
        images = _page_images(data, is_pdf)
        _avisa(progress, fase="paginas", feitas=0, total=len(images))
        pages = _transcreve(images, reader, progress)
        if sum(len(_sp(p)) for p in pages) >= 200:
            return _drop_repeated(_sem_rodape(pages)), "ia"
    if ocr_available():
        _avisa(progress, fase="ocr")
        pages = _ocr_pdf(data) if is_pdf else _ocr_image(data)
        if sum(len(_sp(p)) for p in pages) >= 200:
            return _drop_repeated(_sem_rodape(pages)), "ocr"
        raise CertidaoError("Não consegui ler o texto desta certidão. Tente um PDF melhor ou uma foto reta e com boa luz.")
    if reader:
        raise CertidaoError("Não consegui ler esta certidão escaneada agora. Tente de novo em alguns minutos, envie uma foto reta "
                            "e com boa luz ou siga em frente e digite os dados nos próximos passos.")
    logger.warning("Certidão: sem leitura de imagem (falta ANTHROPIC_API_KEY no servidor)")
    raise CertidaoError("Esta certidão veio escaneada (é uma imagem) e a leitura de imagem não está configurada neste servidor. "
                        "Siga em frente e digite os dados nos próximos passos; o laudo sai do mesmo jeito.")


# --------------------------------------------------------------------------- dados pessoais fora (para a IA)

_KEEP = re.compile(r"(?i)\b(banco|caixa|cooperativa|sicoob|sicredi|cresol|fazenda|s[íi]tio|ch[áa]cara|gleba|rio|c[óo]rrego|ribeir[ãa]o|estrada|rodovia|"
                   r"munic[íi]pio|comarca|estado|cart[óo]rio|registro|c[ée]dula|cr[ée]dito|rural|hipotec|pignorat|aliena|fiduci|penhor|credor|devedor|"
                   r"emitente|of[íi]cio|oficial|livro|matr[íi]cula|averba|incra|ccir|car|bahia|minas|goi[áa]s|nordeste|brasil|federal|nacional)")


# nome logo depois destas palavras é lugar ou imóvel, não pessoa: fica visível para a IA
_LUGAR = (r"(?:munic[íi]pio|comarca|cidade|distrito|povoado|localidade|lugar|regi[ãa]o|im[óo]veis)\s+d[aeo]s?\s*$|"
          r"(?:conhecid[oa]s?|denominad[oa]s?|chamad[oa]s?)\s+(?:como|por|de)?\s*[\"“']?\s*$|Estado\s+d[aeo]\s*$")


def mask(text: str) -> str:
    """Troca dados pessoais por marcadores: CPF, CNPJ, RG, endereço, estado civil e nomes de pessoas."""
    s = re.sub(r"\b\d{3}\.?\d{3}\.?\d{3}\s*-\s*\d{2}\b", "[CPF]", text)
    s = re.sub(r"\b\d{2}\.?\d{3}\.?\d{3}\s*/\s*\d{4}\s*-\s*\d{2}\b", "[CNPJ]", s)
    s = re.sub(r"(?i)\b(RG|C\.?I\.?|identidade|carteira de identidade)\s*(n[º°o.]*)?\s*:?\s*[\dX.\-/ ]{5,20}(\s*[A-Z]{2,6}\s*/\s*[A-Z]{2})?", "[RG]", s)
    s = re.sub(r"(?i)(residente|domiciliad[oa]s?|com endere[çc]o|morador[a]?)\b[^;\n]{0,160}?(?=,\s*(?:credor|devedor|emitente|avalista|interveniente|CPF|RG|na\s+qualidade)|[;.\n]|$)", "[ENDEREÇO]", s)
    s = re.sub(r"(?i)\b(casad[oa]s?|solteir[oa]s?|vi[úu]v[oa]s?|divorciad[oa]s?|separad[oa]s?)\b[^,;.\n]{0,120}?(?=[,;.\n])", "[ESTADO CIVIL]", s)
    s = re.sub(r"(?i)\b(filh[oa] de|nascid[oa] em)\b[^,;.\n]{0,120}", "[FILIAÇÃO]", s)

    def name(m: re.Match[str]) -> str:
        antes = m.string[max(0, m.start() - 32):m.start()]
        if _KEEP.search(m.group(0)) or re.search(_LUGAR, antes, re.I):
            return m.group(0)
        return "[NOME]"
    word = r"[A-ZÀ-Ú][A-Za-zÀ-ú']+"
    s = re.sub(rf"\b{word}(?:\s+(?:d[aeo]s?|e)?\s*{word}){{1,5}}\b", name, s)
    s = re.sub(r"\b[A-ZÀ-Ú]{2,}(?:\s+(?:D[AEO]S?|E)?\s*[A-ZÀ-Ú]{2,}){1,5}\b", name, s)
    return s


# --------------------------------------------------------------------------- atos

ACT_RE = re.compile(r"(?<![A-Za-z0-9])(R|AV|Av)\s*[.\-–]?\s*0*(\d{1,3})(?:\s*[-/–.]\s*(?:M\s*[-.]?\s*)?(\d[\d. ]{0,8}\d|\d))?(?=[\s:.\-–,—])")


def _acts(text: str, matricula: str) -> list[dict[str, Any]]:
    mat = re.sub(r"\D", "", matricula)
    heads = []
    seen = set()
    for m in ACT_RE.finditer(text):
        kind, n, suf = ("AV" if m.group(1).upper().startswith("A") else "R"), int(m.group(2)), re.sub(r"\D", "", m.group(3) or "")
        line_start = m.start() == 0 or text[max(0, m.start() - 2):m.start()].strip(" \t") in ("", "\n") or "\n" in text[max(0, m.start() - 3):m.start()]
        after = text[m.end():m.end() + 4]
        by_suffix = bool(suf) and (not mat or suf == mat or mat.endswith(suf) or suf.endswith(mat))
        by_line = line_start and re.match(r"\s*[-–—:.]", after) is not None
        if not (by_suffix or by_line) or (kind, n) in seen:
            continue
        seen.add((kind, n))
        heads.append((m.start(), m.end(), kind, n))
    acts = []
    for i, (st, en, kind, n) in enumerate(heads):
        body = text[en:heads[i + 1][0] if i + 1 < len(heads) else len(text)]
        acts.append({"ref": f"{kind}-{n}", "kind": kind, "n": n, "start": st, "text": body.strip()})
    return acts


_CARTORIO_RE = r"(?:registro|oficio|oficial|cartorio)[^.;\n]{0,40}?(?:de\s+)?imoveis\s*(?:,|e)?\s*(?:de\s+)?hipotecas|registro\s+de\s+hipotecas|hipotecas\s+e\s+(?:anexos|registros)"
_CONTRATO_RE = r"arrendamento|comodato|parceria\s+(?:agricola|rural|pecuaria)"
_CONTRATOS = ("Arrendamento", "Comodato", "Parceria rural")


def _sem_cartorio(s: str) -> str:
    """Tira o nome do cartório ('Registro de Imóveis e Hipotecas'), que não é hipoteca nenhuma."""
    return re.sub(_CARTORIO_RE, " cartorio ", fold(s))


_NOVO_NOME = r"(?:passou|passa|passara)\s+a\s+(?:se\s+)?denomin|passou\s+a\s+ser\s+denominad|denominar-se|alterac\w*\s+d[ae]\s+denominac"


def _classify(body: str) -> str:
    f = _sem_cartorio(body)
    head = _sem_cartorio(body[:300])
    if re.search(r"liberac\w*\s+parcial|parcialmente\s+liberad|libera\w*\s+(?:da\s+hipoteca\s+)?(?:somente\s+|apenas\s+)?(?:uma\s+)?(?:parte|area\s+de)", head) \
            and not re.search(r"\btotal", head):
        return "parcial"
    if re.search(r"retificac\w*\s+(?:d[ae]\s+)?area|area\s+(?:do\s+imovel\s+)?(?:fica\s+)?retificad", head):
        return "area"
    if re.search(r"aditiv|re-?ratific|prorrogac", head) and not re.search(r"cancelament|\bbaixa\b|quitac|cancela-se", head):
        return "aditivo"
    if re.search(r"cancelament|\bbaixa\b|quitac|fica[mr]? cancelad|cancela-se|extinc|liberac", head) or (
            re.search(r"cancelament|fica[mr]? cancelad|cancela-se", f) and re.search(r"hipotec|cedula|alienac|penhor|garantia|onus", f)
            and not re.search(r"hipoteca cedular de|constituic", head)):
        return "baixa"
    if re.search(r"aditiv|re-?ratific|prorrogac|retificac", head):
        return "aditivo"
    if "localizacao de penhor" in head or re.search(r"abertura\s+de\s+credito", head):
        return "onus"
    if re.search(_CONTRATO_RE, head) and not re.search(r"hipoteca cedular|alienacao fiduciaria|cedula rural", head):
        return "onus"
    if re.search(r"alienacao fiduciaria|hipotec|penhor\b|penhor |penhora|indisponibilidade|usufruto|arresto|sequestro", head) or (
            re.search(r"\bcedula\b", head) and re.search(r"hipotec|penhor|alienac|garantia", f)):
        return "onus"
    if re.search(r"compra e venda|doacao|partilha|permuta|adjudicac|usucapi|dacao em pagamento|integralizac|arrematac|transmiss|transmitente", head):
        return "transmissao"
    if "reserva legal" in f:
        return "reserva"
    if re.search(r"georreferenc|sigef|certificac\w* .{0,40}incra", f):
        return "geo"
    if (re.search(r"denominac", head) and re.search(r"alter|passa", head)) or re.search(_NOVO_NOME, f):
        return "denominacao"
    if re.search(r"hipotec|alienacao fiduciaria|penhor", f) and re.search(r"\bcedula\b|credor", f):
        return "onus"
    return "outro"


def _bank(body: str) -> str:
    f = _sp(fold(body))
    hits = [(m.start(), nome) for nome, rx in BANCOS for m in [re.search(rx, f)] if m]
    if hits:
        cred = re.search(r"\bcredor[a]?\b", f)
        if cred:
            after = [h for h in hits if h[0] >= cred.start()]
            if after:
                return min(after)[1]
        return min(hits)[1]
    m = re.search(r"credor[a]?\s*:?\s*([^,;\n]{3,80})", body, re.I)
    if m and re.search(r"(?i)banco|cooperativa|s\.?/?a\b|ltda", m.group(1)):
        return _sp(m.group(1))[:60]
    return ""


def _cedula(body: str) -> tuple[str, str]:
    m = re.search(r"(c[ée]dula\s+(?:rural\s+)?(?:pignorat[íi]cia\s+e\s+hipotec[áa]ria|pignorat[íi]cia|hipotec[áa]ria|de\s+cr[ée]dito\s+\w+)?)"
                  r"[^n]{0,40}?\bn(?:[º°o]\.?|\.\s*[º°o]?|[uú]mero)\s*:?\s*(?=[\w./\-]*\d)([A-Z0-9][\w./\-]{1,30}[\w])", body, F)
    if m:
        label = _sp(m.group(1))
        label = " ".join(w if w.lower() in ("de", "e") else w[:1].upper() + w[1:].lower() for w in label.split())
        return f"{label} nº {m.group(2)}", re.sub(r"\W", "", m.group(2)).lower()
    m = re.search(r"\bcontrato\s+(?:de\s+[\w\s]{3,40}?\s+)?n(?:[º°o]\.?|\.\s*[º°o]?|[uú]mero)\s*:?\s*(?=[\w./\-]*\d)([A-Z0-9][\w./\-]{1,30}[\w])", body, F)
    if m:
        return f"Contrato nº {m.group(1)}", re.sub(r"\W", "", m.group(1)).lower()
    m = re.search(r"\bcontrato\s+(\d[\d./\-]{4,24}\d)", body, F)
    if m:
        return f"Contrato nº {m.group(1)}", re.sub(r"\W", "", m.group(1)).lower()
    return "", ""


def _money(body: str) -> tuple[str, float, bool]:
    f = body
    custas = re.compile(r"(?:emolumentos|taxa\s+de\s+fiscal|fecom|def\.?\s*p[úu]blica|\bpge\b|daje|custas|itbi|selo|funrej|iss)\W{0,12}$", re.I)
    m = re.search(r"valor\s+da\s+d[íi]vida[^R$C\d]{0,30}(R\$|Cz\$|Cr\$|NCz\$|CR\$)\s*([\d.]+,\d{2})", f, F) or \
        next((x for x in re.finditer(r"(R\$|Cz\$|Cr\$|NCz\$|CR\$|Cr\s?\$)\s*([\d.]+,\d{2})", f, F) if not custas.search(f[max(0, x.start() - 40):x.start()])), None)
    if not m:
        return "", 0.0, False
    cur = m.group(1).replace(" ", "")
    old = cur.upper() != "R$"
    return f"{cur} {m.group(2)}", (0.0 if old else _num(m.group(2))), old


_NUM = {"um": 1, "primeiro": 1, "dois": 2, "tres": 3, "quatro": 4, "cinco": 5, "seis": 6, "sete": 7, "oito": 8, "nove": 9, "dez": 10,
        "onze": 11, "doze": 12, "treze": 13, "quatorze": 14, "catorze": 14, "quinze": 15, "dezesseis": 16, "dezessete": 17,
        "dezoito": 18, "dezenove": 19, "vinte": 20, "trinta": 30, "quarenta": 40, "cinquenta": 50, "sessenta": 60, "setenta": 70,
        "oitenta": 80, "noventa": 90, "cem": 100, "novecentos": 900, "mil": 1000}
_NUM_RE = "|".join(sorted(_NUM, key=len, reverse=True))
_EXT_RE = re.compile(rf"\b((?:(?:{_NUM_RE})(?:\s+e\s+|\s+)?)+?)\s*(?:\(\s*\d{{1,2}}\s*\)\s*)?(?:dias?\s+)?(?:do\s+mes\s+)?de\s+({'|'.join(MESES)})\s+"
                     rf"(?:do\s+ano\s+)?de\s+((?:(?:{_NUM_RE})(?:\s+e\s+|\s+)?)+)")


def _words_num(w: str) -> int:
    total = 0
    for t in re.findall(_NUM_RE, w):
        total = total * 1000 if t == "mil" and total else total + _NUM[t] if t != "mil" else 1000
    return total


def _norm_dates(text: str) -> str:
    """Põe as datas num formato só (dd/mm/aaaa): sem acento, '2.022', '01.11.2022', '1º' e datas por extenso."""
    t = fold(text)
    t = re.sub(r"\b(\d{1,2})\s*[º°o]?\s*[./-]\s*(\d{1,2})\s*[./-]\s*(\d)\.?(\d{3})\b", r"\1/\2/\3\4", t)
    t = re.sub(r"\b(\d{1,2})\s*[º°o]?\s+de\s+(%s)\s+de\s+(\d)\.?(\d{3})\b" % "|".join(MESES),
               lambda m: f"{m.group(1)}/{MESES[m.group(2)]}/{m.group(3)}{m.group(4)}", t)

    def ext(m: re.Match) -> str:
        d, y = _words_num(m.group(1)), _words_num(m.group(3))
        return f"{d}/{MESES[m.group(2)]}/{y} " if 1 <= d <= 31 and 1900 <= y <= 2100 else m.group(0)
    return _EXT_RE.sub(ext, t)


_D = r"(?<![\d/.])(\d{1,2}/\d{1,2}/\d{4})(?![\d/])"
_NAO_VENC = r"emitid|formaliz|datad|celebrad|registr|protocol|apresentad|assinad|lavrad|expedid|em\s+data\s+de|certific|dou\s+fe|nascid|matrimonio|casament"
_VENC = r"\bvenc|\bprorrog"


def _due(body: str, after: date | None = None, aditivo: bool = False) -> date | None:
    """Vencimento final do ônus. Junta as datas ligadas a vencimento e fica com a última (a parcela final);
    num aditivo, a data nova ('para ...', 'passando a ...'). Nunca antes da formalização."""
    t = _norm_dates(body)
    cands: list[tuple[int, date]] = []  # (prioridade, data)
    prev_end, prev_ok = 0, False
    for m in re.finditer(_D, t):
        d = _date(m.group(1))
        ctx = t[max(prev_end, m.start() - 110):m.start()]
        seguida = prev_ok and re.fullmatch(r"[\s,;e]*(?:e\s+(?:a|o)\s+|ate\s+)?", t[prev_end:m.start()]) is not None
        prev_end = m.end()
        prev_ok = False
        if not d or not 1950 <= d.year <= date.today().year + 45 or (after and d < after):
            continue
        if re.search(_NAO_VENC, ctx) and not re.search(_VENC, ctx[-50:]):
            continue
        pri = 0
        if re.search(r"\bvenc|\bpagave|\bresgat|\bliquid|\bamortiz|\bparcela|\bprestac|\btermin|\bfind\w+\s+em|\bvigor\w*\s+ate|\bvigencia\s+ate|\bate\s+o\s+dia", ctx) or seguida:
            pri = 1
        if re.search(r"final|ultim|derradeir", ctx):
            pri = 2
        if aditivo and re.search(r"\b(?:para|passando|passa\s+a|novo|nova|prorrog\w*\s+(?:ate|para))\b[^/]{0,60}$", ctx):
            pri = 3
        if aditivo and re.search(r"\bde\s*$|anterior|original|antig", ctx[-40:]) and pri < 3:
            pri = min(pri, 1) - 1 if pri else pri
        if pri > 0:
            cands.append((pri, d))
            prev_ok = True
    if not cands:
        return None
    top = max(p for p, _ in cands)
    return max(d for p, d in cands if p == top)


def _formaliz(body: str) -> date | None:
    """Data da cédula: a que vem com 'emitida/formalizada/datada' ou, sem isso, a primeira antes de falar em vencimento."""
    t = _norm_dates(body)
    for m in re.finditer(r"(?:emitid\w*|formalizad\w*|datad\w*|celebrad\w*|firmad\w*|de\s+emissao)(?:\s*\(a\))?([^/]{0,40}?)" + _D, t):
        antes = t[max(0, m.start() - 160):m.start()]
        perto = t[max(0, m.start() - 50):m.start()] + m.group(1)
        if re.search(r"cedula|contrato|titulo|instrumento|escritura|nota\s+de\s+credito|\bccb\b", antes) and \
                not re.search(r"identidade|\bssp\b|\bsds\b|detran|\brg\b|\bcpf\b|nascid|matrimonio|casament|certidao|\bpor\s+[a-z]{2,6}\s+[a-z]{2}\b", perto):
            return _date(m.group(2))
    return _first_date(re.split(r"\bvenc", t)[0])


def _confere_datas(o: dict[str, Any], avisos: list[str]) -> None:
    """Vencimento antes da formalização não existe: tira e avisa (o Haiku ou a pessoa completam)."""
    d, v = _date(o.get("data") or ""), _date(o.get("vencimento") or "")
    if d and v and v < d:
        avisos.append(f"No {o['ref']} o vencimento lido ({o['vencimento']}) é antes da formalização ({o['data']}). Confira na certidão (p. {o.get('pg') or '?'}).")
        o["vencimento"] = ""


_GRAUS = {"primeiro": 1, "primeira": 1, "segundo": 2, "segunda": 2, "terceiro": 3, "terceira": 3, "quarto": 4, "quarta": 4, "quinto": 5,
          "quinta": 5, "sexto": 6, "sexta": 6, "setimo": 7, "setima": 7, "oitavo": 8, "oitava": 8}
_GRAU_RE = r"(?:(\d{1,2})\s*\.?\s*(?:º|°|ª|o|a)?\.?\s*(?:\([a-z ]{3,14}\)\s*)?|(" + "|".join(_GRAUS) + r")\s+)grau"


def _grau(body: str) -> str:
    f = fold(body)
    m = re.search(r"hipotec\w*(?:\s+cedular)?\s+(?:de\s+|em\s+)?" + _GRAU_RE, f) or re.search(_GRAU_RE, f)
    if not m:
        return ""
    return f"{int(m.group(1)) if m.group(1) else _GRAUS[m.group(2)]}º grau"


def _onus_type(body: str) -> tuple[str, bool]:
    f = _sem_cartorio(body)
    if "localizacao de penhor" in f[:260]:
        return "Localização de penhor", True
    if re.search(r"abertura\s+de\s+credito", f[:300]) and "hipotec" not in f[:300]:
        return "Abertura de crédito com garantia", False
    mc = re.search(_CONTRATO_RE, f[:300])
    if mc and not re.search(r"hipoteca cedular|alienacao fiduciaria|cedula rural", f[:300]):
        return {"a": "Arrendamento", "c": "Comodato", "p": "Parceria rural"}[mc.group(0)[0]], False
    if "alienacao fiduciaria" in f:
        return "Alienação fiduciária", False
    if re.search(r"\bpenhora\b", f):
        return "Penhora judicial", False
    if "indisponibilidade" in f:
        return "Indisponibilidade", False
    if "usufruto" in f:
        return "Usufruto", False
    hip = "hipotec" in f
    pen = re.search(r"\bpenhor\b|pignorat", f) is not None
    if not hip and pen:
        safra = re.search(r"safra|colheita|lavoura|produtos agricolas|cafe|soja|milho|gado|semovente", f) is not None
        return ("Penhor de safra" if safra else "Penhor"), True
    grau = _grau(body)
    t = "Hipoteca cedular" if re.search(r"\bcedula\b", f) else "Hipoteca"
    return (f"{t} de {grau}" if grau else t), False


def _refs(body: str, own: str, mat: str = "") -> list[str]:
    out = []
    for m in re.finditer(r"(?<![A-Za-z])(R|AV|Av)\s*[.\-–]?\s*0*(\d{1,3})(?!\d)(\s*/\s*M?\s*[-.]?\s*(\d[\d.]*\d|\d))?", body):
        r = f"{'AV' if m.group(1).upper().startswith('A') else 'R'}-{int(m.group(2))}"
        if mat and m.group(4) and re.sub(r"\D", "", m.group(4)) != mat:
            continue  # registro de outra matrícula (a de origem)
        if r != own and r not in out:
            out.append(r)
    for m in re.finditer(r"registrad[oa]s?\s+sob\s+(?:o\s+)?n(?:[º°o]\.?|\.\s*[º°o]?|[uú]mero)\s*0*(\d{1,3})(?![\d./-])", body, re.I):
        r = f"R-{int(m.group(1))}"
        if r != own and r not in out:
            out.append(r)
    return out


# --------------------------------------------------------------------------- abertura

_N = r"(?<![\w.,])([\dO]{1,3}(?:\.[\dO]{3})*(?:,[\dO]+)?|[\dO]+(?:,[\dO]+)?)"  # número (o OCR troca zero por O)
_UN = [  # unidade → (fator para ha, aviso)
    (r"(?:ha\b|h[áa]s?\b|hectares?)", 1.0, ""),
    (r"(?:m2|m²|metros?\s+quadrados)", 0.0001, ""),
    (r"tarefas?(?:\s+baianas?)?", 0.4356, "A área veio em tarefas; o SiSGeo usou a tarefa baiana (4.356 m²). Confira."),
    (r"alqueires?\s+paulistas?", 2.42, "A área veio em alqueires paulistas (2,42 ha cada). Confira."),
    (r"alqueires?\s+baianos?", 9.68, "A área veio em alqueires baianos (9,68 ha cada). Confira."),
    (r"alqueires?(?:\s+(?:mineiros?|goianos?|geom[ée]tricos?))?", 4.84, "A área veio em alqueires; o SiSGeo usou o alqueire mineiro (4,84 ha). Confira."),
]
_NAO_AREA = r"(?:reserva|preserva|APP\b|constru|casa|galp|benfeit|curral|sede|remanescente\s+de\s+outr|desmembrad|desmembramento\s+de)"


def _numero(raw: str) -> float:
    return _num(raw.replace("O", "0")) if re.search(r"\d", raw) else 0.0


_UNID = {"um": 1, "uma": 1, "dois": 2, "duas": 2, "tres": 3, "quatro": 4, "cinco": 5, "seis": 6, "sete": 7, "oito": 8, "nove": 9, "dez": 10,
         "onze": 11, "doze": 12, "treze": 13, "quatorze": 14, "catorze": 14, "quinze": 15, "dezesseis": 16, "dezessete": 17, "dezoito": 18,
         "dezenove": 19, "vinte": 20, "trinta": 30, "quarenta": 40, "cinquenta": 50, "sessenta": 60, "setenta": 70, "oitenta": 80, "noventa": 90,
         "cem": 100, "cento": 100, "duzentos": 200, "duzentas": 200, "trezentos": 300, "trezentas": 300, "quatrocentos": 400, "quatrocentas": 400,
         "quinhentos": 500, "quinhentas": 500, "seiscentos": 600, "seiscentas": 600, "setecentos": 700, "setecentas": 700,
         "oitocentos": 800, "oitocentas": 800, "novecentos": 900, "novecentas": 900}


def _extenso(s: str) -> str:
    """'cento e vinte hectares e cinquenta ares' → '120 hectares e 50 ares' (só para achar a área escrita por extenso)."""
    pal = r"(?:" + "|".join(sorted(_UNID, key=len, reverse=True)) + r"|mil)"
    def conta(m: re.Match) -> str:
        total, parte = 0, 0
        for w in re.findall(pal, fold(m.group(0))):
            if w == "mil":
                total += (parte or 1) * 1000
                parte = 0
            else:
                parte += _UNID[w]
        return str(total + parte)
    return re.sub(r"\b" + pal + r"(?:\s+(?:e\s+)?" + pal + r")*\b", conta, fold(s))


def _area(s: str) -> tuple[float, str]:
    v, aviso = _area_num(s)
    if not v and re.search(r"hectare|tarefa|alqueire|metros\s+quadrados", s, re.I):
        v, aviso = _area_num(_extenso(s))
    return v, aviso


def _area_num(s: str) -> tuple[float, str]:
    """Área do imóvel em ha, e um aviso quando veio noutra medida. Prefere 'área total'; pula reserva, casa sede etc."""
    cands: list[tuple[int, float, str]] = []
    for m in re.finditer(r"(?<![\w.,])(\d{1,6})\s*(?:ha\b|h[áa]\b)?\s*[,.]?\s*(\d{1,2})\s*a(?:res)?\b\s*[,.]?\s*(\d{1,2}(?:,\d+)?)\s*ca\b", s, F):
        cands.append((m.start(), int(m.group(1)) + int(m.group(2)) / 100 + _num(m.group(3)) / 10000, ""))
    for m in re.finditer(r"(?<![\w.,])(\d{1,6})\s*(?:ha\b|h[áa]\b|hectares?)\s*[,.]?\s*(?:e\s+)?(\d{1,2})\s*(?:a|ares)\b(?!\s*[,.]?\s*(?:e\s+)?\d)", s, F):
        cands.append((m.start(), int(m.group(1)) + int(m.group(2)) / 100, ""))
    for m in re.finditer(r"(?<![\w.,])(\d{1,6})[.,](\d{2})[.,](\d{2})\s*(?:ha\b|h[áa]s?\b|hectares?)", s, F):
        cands.append((m.start(), int(m.group(1)) + int(m.group(2)) / 100 + int(m.group(3)) / 10000, ""))
    for rx, fator, aviso in _UN:
        for m in re.finditer(_N + r"\s*(?:\([^)]{1,80}\)\s*)?(?:de\s+terras?\s+)?" + rx, s, F):
            if any(abs(m.start() - c[0]) < 12 for c in cands):
                continue
            v = _numero(m.group(1)) * fator
            if v:
                cands.append((m.start(), v, aviso))
    if not cands:
        return 0.0, ""
    cands.sort()
    # área do cadastro do INCRA (área total, fração mínima, módulos) citada na abertura não é a área da matrícula
    cad = r"(?:incra|ccir|cadastrad|cadastro|m[óo]dulos?|fra[çc][ãa]o)[^;]{0,60}$"
    cands = [c for c in cands if not re.search(cad, s[max(0, c[0] - 90):c[0]], F)] or cands
    total = [c for c in cands if re.search(r"(?:total|perfazendo|perfaz|totalizando)\D{0,25}$", s[max(0, c[0] - 40):c[0]], F)]
    boas = [c for c in cands if not re.search(_NAO_AREA + r"[^;\d]{0,30}$", s[max(0, c[0] - 45):c[0]], F)
            and not re.match(r"[^;.]{0,25}" + r"(?:de\s+reserva|de\s+APP|de\s+constru)", s[c[0]:c[0] + 60], F)]
    _, v, aviso = (total or boas or cands)[0]
    return v, aviso


def _area_ha(s: str) -> float:
    return _area(s)[0]


_MINUSC = {"de", "da", "do", "das", "dos", "e", "d'"}


def _titulo(s: str) -> str:
    """'FAZENDA SÃO JOÃO DO MATO' → 'Fazenda São João do Mato' (só quando veio todo em maiúsculas)."""
    if not s or s != s.upper() or not re.search(r"[A-ZÀ-Ú]{3}", s):
        return s
    pal = s.lower().split(" ")
    return " ".join(p if (i and p in _MINUSC) else p[:1].upper() + p[1:] for i, p in enumerate(pal))


def _denominacao(s: str) -> str:
    m = re.search(r"denominad[ao]s?\s+(?:de\s+)?[\"“'«]?((?:Fazenda|S[íi]tio|Ch[áa]cara|Gleba|Est[âa]ncia|Retiro|Granja|Lote|Recanto)\s+[^,;\"”»\n(]{2,60})", s, F) or \
        re.search(r"IM[ÓO]VEL\s*:\s*((?:Fazenda|S[íi]tio|Ch[áa]cara|Gleba|Est[âa]ncia|Retiro|Granja|Lote|Recanto)\s+[^,;\n(]{2,60})", s, F) or \
        re.search(r"\b((?:Fazenda|S[íi]tio|Ch[áa]cara|Gleba|Est[âa]ncia|Retiro|Granja)\s+[A-ZÀ-Ú][\wÀ-ú' ]{2,50}?)(?=\s*[,;.(]|\s+(?:situad|localizad|no munic|com |neste|nesta))", s, F)
    if not m:
        m = re.search(r"denominad[ao]s?\s+(?:de\s+)?[\"“'«]([^\"”'»\n]{3,60})[\"”'»]", s, F)
    if not m:
        return ""
    nome = re.split(r"\s+(?:situad|localizad|no munic|com a [aá]rea|com [aá]rea|neste|nesta|tamb[ée]m)", _sp(m.group(1)), flags=re.I)[0]
    return _titulo(nome.strip(" .-–"))[:80]


def _municipio(s: str) -> str:
    m = re.search(r"munic[íi]pio\s+(?:e\s+comarca\s+)?de\s+([A-ZÀ-Ú][A-Za-zÀ-ú' ]{1,40}?)(?:\s*[-/–]\s*" + UF_RE + r"\b|\s*\(\s*" + UF_RE + r"\s*\)|(?=\s*[,.;(]|\s+(?:Estado|neste|nesta|deste|desta|comarca)))", s, F)
    if not m:
        return ""
    uf = m.group(2) or m.group(3) or ""
    if not uf:
        mu = re.search(r"Estado\s+d[aoe]\s+([A-ZÀ-Ú][A-Za-zÀ-ú ]+?)(?=[,.;]|$)", s[m.end():m.end() + 60])
        uf = _UF_NOME.get(fold(mu.group(1)).strip(), "") if mu else ""
    nome = _titulo(_sp(m.group(1)))
    return f"{nome} ({uf})" if uf else nome


def _municipio_do_cartorio(text: str) -> str:
    """'situada neste município': vale a cidade da comarca do cartório, no cabeçalho."""
    rx = r"\s+D[AEO]S?\s+([A-ZÀ-Ú][A-Za-zÀ-ú' ]{1,40}?)\s*(?:[-/–]\s*|\(\s*)" + UF_RE + r"\b"
    m = re.search(r"COMARCA" + rx, text[:1500], F) or re.search(r"REGISTRO\s+DE\s+IM[ÓO]VEIS" + rx, text[:1500], F)
    return f"{_titulo(_sp(m.group(1)))} ({m.group(2).upper()})" if m else ""


_UF_NOME = {"acre": "AC", "alagoas": "AL", "amapa": "AP", "amazonas": "AM", "bahia": "BA", "ceara": "CE", "distrito federal": "DF", "espirito santo": "ES",
            "goias": "GO", "maranhao": "MA", "mato grosso": "MT", "mato grosso do sul": "MS", "minas gerais": "MG", "para": "PA", "paraiba": "PB",
            "parana": "PR", "pernambuco": "PE", "piaui": "PI", "rio de janeiro": "RJ", "rio grande do norte": "RN", "rio grande do sul": "RS",
            "rondonia": "RO", "roraima": "RR", "santa catarina": "SC", "sao paulo": "SP", "sergipe": "SE", "tocantins": "TO"}


_DIST = r"(?:dist[âa]ncia\s+de|dist\.?\s*:?)\s*(\d{1,3}(?:\.\d{3})*,\d+|\d+(?:,\d+)?)\s*(?:m\b|metros)"
_CONF = (r"(?:confronta\w*\s+com|confrontante\s*:|divisando\s+com|divisa\s+com|limitando-se\s+com|lindeiro\s+a)\s*:?\s*"
         r"(.{2,220}?)(?=,?\s+(?:com\s+azimute|e\s+dist[âa]ncia|com\s+dist[âa]ncia|at[ée]\s+(?:o|ao)\s+v[ée]rtice|segue)\b|,\s*(?:az|dist)\b|\s*[;]|(?<!Mat)(?<!MAT)(?<!Faz)(?<!FAZ)(?<!n[º°o])\.\s+(?=[A-ZÀ-Ú][a-zà-ú])|\.?$)")
_MARGEM = r"pela\s+margem\s+(?:direita|esquerda)?\s*(?:d[oa]\s+)?((?:rio|c[óo]rrego|riacho|ribeir[ãa]o|vereda)\s+[^,;]{2,60}?)(?=,|\s+com\s|\s+at[ée]\s|;|$)"
_ABREV = {"faz": "Fazenda", "fzd": "Fazenda", "sit": "Sítio", "est": "Estrada", "rod": "Rodovia", "chac": "Chácara"}


def _mat_fmt(raw: str) -> str:
    d = re.sub(r"\D", "", raw or "")
    return f"{int(d):,}".replace(",", ".") if d else ""


def _nome_vizinho(raw: str) -> tuple[str, str]:
    """Do texto do vizinho tira matrícula, CNS, CPF e o proprietário; devolve (nome, matrícula)."""
    mat = re.search(r"Mat(?:r[íi]cula)?\.?\s*(?:n[º°o.]*)?\s*:?\s*(\d{1,3}(?:\.\d{3})+|\d{1,7})\b", raw, re.I)
    den = re.search(r"denominad[oa]\s+(?:de\s+)?[\"“]?([^,;\"”]{3,80})", raw, re.I)
    if den:
        nome = den.group(1)
    else:
        nome = re.sub(r"(?i)CNS\s*:?\s*[\d.\-]+|Mat(?:r[íi]cula)?\.?\s*(?:n[º°o.]*)?\s*:?\s*[\d.]+|,?\s*CPF\s*:?\s*[\d.\-/]+|\(\s*\)", "", raw)
        nome = re.split(r"\s*[|/]\s*|\s*,\s*", nome.strip(" |,()"))
        nome = next((x for x in nome if len(x.strip(" .-–()")) >= 3), "")
    nome = re.sub(r"(?i)^(?:(?:o|a|os|as)\s+)?(?:(?:faixa\s+de\s+dom[íi]nio|margem|leito)\s+d[aoe]s?\s+)?", "", _sp(nome)).strip(" ,.-–()")
    nome = re.sub(r"(?i)^(faz|fzd|sit|est|rod|chac)\.\s*", lambda m: _ABREV[m.group(1).lower()] + " ", nome)
    nome = _titulo(nome)
    if nome and nome[0].islower():
        nome = nome[0].upper() + nome[1:]
    if re.match(r"(?i)im[óo]vel\b|objeto\b", nome) and mat:
        nome = f"Imóvel da matrícula {_mat_fmt(mat.group(1))}"
    return nome[:80], (_mat_fmt(mat.group(1)) if mat else "")


def _memorial(s: str) -> tuple[list[dict[str, Any]], float]:
    """Lê o memorial trecho a trecho (de vértice a vértice): quem faz divisa e quantos metros. Trecho sem vizinho escrito
    continua o anterior. Devolve os vizinhos (o mesmo vizinho, pela matrícula ou pelo nome, vira um só) e a soma dos trechos."""
    linhas = re.findall(r"(?m)^\s*([A-Z0-9]{1,4}-?[MPV]?-?\d{1,5})\s+([A-Z0-9]{1,4}-?[MPV]?-?\d{1,5})\s+\d{1,3}°[^\s]*\s+(\d{1,3}(?:\.\d{3})*,\d+)\s+(.{3,160}?)\s*$", s)
    if len(linhas) >= 2:  # memorial em tabela: uma linha por trecho
        s = "; ".join(f"do vértice {a} ao {b}: dist. {d} m, confrontando com {c}" for a, b, d, c in linhas)
    s = _sp(s)
    partes = re.split(r"(?i);|\bdeste\s*,|\bdo\s+v[ée]rtice\b|\bda[íi]\s*,", s)
    out: dict[str, dict[str, Any]] = {}
    ultimo, soma = None, 0.0
    for p in partes:
        dm = re.search(_DIST, p, re.I)
        cm = re.search(_CONF, p, re.I) or re.search(_MARGEM, p, re.I)
        if not dm and not (cm and re.search(r"v[ée]rtice", p, re.I)):
            continue
        metros = _num(dm.group(1)) if dm else 0.0
        soma += metros
        if cm:
            nome, mat = _nome_vizinho(cm.group(1))
            if len(nome) < 3:
                continue
            key = re.sub(r"\D", "", mat) if mat else fold(nome)
            ultimo = out.setdefault(key, {"nome": nome, "mat": mat, "trechos": 0, "metros": 0.0})
            ultimo["trechos"] += 1
        elif ultimo is not None:
            ultimo["trechos"] += 1
        else:
            continue
        ultimo["metros"] = round(ultimo["metros"] + metros, 2)
    return list(out.values())[:40], round(soma, 2)


def _confrontantes(s: str) -> list[dict[str, Any]]:
    return _memorial(s)[0]


def _lados(s: str) -> dict[str, str]:
    out: dict[str, str] = {}
    lado = r"(norte|sul|leste|oeste|nascente|poente)"
    for m in re.finditer(r"(?:\bao|\bpelo|\bpela\s+parte|\blado|\bfrente)\s+" + lado + r"\s*[,:]?\s*(?:com|confronta\w*\s+com|limita\w*\s+com|divide\s+com|por)\s+(.{3,140}?)(?=[;.]|,?\s+(?:e\s+)?(?:ao|pelo|lado)\s+" + lado + r"|$)", s, F):
        k = {"nascente": "leste", "poente": "oeste"}.get(fold(m.group(1)), fold(m.group(1)))
        v = _sp(re.sub(r"(?i)^(?:(?:o|a|os|as)\s+)?(?:(?:terras|propriedade|im[óo]vel)\s+(?:de|do|da|dos|das|pertencente\s+a)\s+)?", "", m.group(2))).strip(" ,.")
        v = v[:1].upper() + v[1:]
        if k not in out and len(v) >= 3:
            out[k] = v[:120]
    for m in re.finditer(r"\b(NORTE|SUL|LESTE|OESTE|NASCENTE|POENTE)\s*:\s*([^;\n]{3,120}?)(?=;|\.\s|\.?$|\n)", s):
        k = {"nascente": "leste", "poente": "oeste"}.get(fold(m.group(1)), fold(m.group(1)))
        out.setdefault(k, _sp(m.group(2)).strip(" ,.")[:120])
    return out


# --------------------------------------------------------------------------- leitura

def _ocr_digitos(s: str) -> str:
    """OCR troca zero por 'O' em datas ('1O/O2/2O24'): conserta só onde a data tem algarismo de verdade, sem mexer no tamanho do texto."""
    def fix(m: re.Match) -> str:
        return m.group(0).replace("O", "0") if re.search(r"\d", m.group(0)) else m.group(0)
    return re.sub(r"(?<![\w/])[\dO]{1,2}/[\dO]{1,2}/[\dO]{4}(?![\w/])", fix, s)


def _sem_faixa(pages: list[str]) -> list[str]:
    """Tira as linhas que se repetem iguais em todas as páginas (faixa lateral do PDF assinado, rodapé)."""
    if len(pages) < 2:
        return pages
    linhas = [{_sp(x) for x in p.splitlines() if len(_sp(x)) >= 20} for p in pages]
    rep = set.intersection(*linhas)
    if not rep:
        return pages
    return ["\n".join(x for x in p.splitlines() if _sp(x) not in rep) for p in pages]


def _matricula(text: str) -> str:
    """Número da matrícula: entre os citados, o que os atos repetem (R-1/M-4.321); sem nenhum citado que bata, o número
    que os atos repetem (a matrícula de um vizinho, "Mat. 2.508 | Fazenda...", nunca ganha dos atos); senão o primeiro.
    O cabeçalho pode trazer o número na linha de baixo e entre traços ("MATRÍCULA\n- 2750 -")."""
    cands = [m.group(1) for m in re.finditer(r"(?:MATR[IÍl1]CULA|\bMat\.)\s*(?:N[ºo°.]*|n[uú]mero)?\s*:?[\s\-–—]*(\d{1,3}(?:\.\d{3})+|\d{1,7})\b", text, F)]
    atos = [re.sub(r"\D", "", x) for x in re.findall(r"\b(?:R|AV)\s*[-.]?\s*\d{1,3}\s*[-/]\s*M?\s*[-.]?\s*(\d{1,3}(?:\.\d{3})+|\d{3,7})", text, re.I)]
    nos_atos = set(atos)
    achado = next((c for c in cands if re.sub(r"\D", "", c) in nos_atos), "")
    if achado:
        return achado
    if atos:
        mais = max(nos_atos, key=atos.count)
        if atos.count(mais) >= 2 or not cands:
            return _mat_fmt(mais)
    return cands[0] if cands else ""


def parse(pages: list[str], *, today: date | None = None) -> dict[str, Any]:
    """Interpreta o texto das páginas. Não chama rede: a IA entra depois, só para os ônus incompletos."""
    today = today or date.today()
    pages = _sem_faixa(_sem_rodape([_ocr_digitos(p) for p in pages]))
    text = "\n\f\n".join(pages)
    offsets, pos = [], 0
    for p in pages:
        offsets.append(pos)
        pos += len(p) + 3

    def page_of(i: int) -> int:
        return max(1, sum(1 for o in offsets if o <= i))

    mat = _matricula(text)
    acts = _acts(text, mat)
    abertura = text[:acts[0]["start"]] if acts else text[:6000]
    out: dict[str, Any] = {
        "matricula": mat,
        "cnm": "",
        "denominacao": _denominacao(abertura), "municipio": _municipio(abertura), "area_ha": 0.0,
        "cartorio": "", "livro_folha": "", "livro": "", "folha": "", "aberta_em": "", "ccir": "", "car": "", "certificacao": "",
        "georreferenciada": False, "vertices": 0, "confrontantes": [], "lados": {},
        "transmissao": None, "onus": [], "fecho": None, "avisos": [], "rl": None, "geo": None, "atos": len(acts), "pages": len(pages),
    }
    area, aviso_area = _area(abertura)
    out["area_ha"] = round(area, 4)
    if aviso_area:
        out["avisos"].append(aviso_area)
    if not out["municipio"] and re.search(r"\b(?:n|d)?es(?:te|se)\s+munic|\b(?:n|d)?es(?:ta|sa)\s+(?:cidade|comarca)", fold(abertura)):
        out["municipio"] = _municipio_do_cartorio(text)
    cnm = re.search(r"\bCNM\s*:?\s*([\d.\-]{12,})", text)
    out["cnm"] = cnm.group(1).strip(".- ") if cnm else ""
    of = re.search(r"((?:CART[OÓ]RIO|OF[IÍ]CIO|SERVI[CÇ]O|SERVENTIA)[^\n]{0,80}?REGISTRO\s+DE\s+IM[OÓ]VEIS[^\n]{0,60})", text, F)
    out["cartorio"] = _sp(of.group(1))[:160] if of else ""
    lv = re.search(r"\bLIVRO\s*(?:N[º°o.]*)?\s*:?\s*(\d{1,2}(?:\s*-\s*(?-i:[A-Z]{1,3})\b)?)", abertura, F)
    fl = re.search(r"\b(FICHA|FOLHAS?|FLS?\.?)\s*(?:N[º°o.]*)?\s*:?\s*(\d{1,4}(?:\s*v)?)\b", abertura, F)
    if lv or fl:
        parts = ([f"Livro {_sp(lv.group(1)).replace(' ', '')}"] if lv else []) + ([f"{'ficha' if fl.group(1).upper().startswith('FI') else 'fl.'} {fl.group(2)}"] if fl else [])
        out["livro_folha"] = " · ".join(parts)
        out["livro"] = _sp(lv.group(1)).replace(" ", "") if lv else ""
        out["folha"] = fl.group(2) if fl else ""
    ab = re.search(r"(?:DATA\s+DA\s+ABERTURA|aberta\s+em|matr[íi]cula\s+aberta[^\d]{0,20})\s*:?\s*" + DATE_RE, text, F)
    out["aberta_em"] = br(_date(ab.group(1)) if ab else _first_date(abertura))
    ccirs = [(m.start(), m.group(1)) for m in re.finditer(r"(?<!\d)(\d{3}\.\d{3}\.\d{3}\.\d{3}-\d)(?!\d)", text)]
    ccirs += [(m.start(1), f"{m.group(1)[:3]}.{m.group(1)[3:6]}.{m.group(1)[6:9]}.{m.group(1)[9:12]}-{m.group(1)[12]}")
              for m in re.finditer(r"(?:CCIR|INCRA|c[óo]digo\s+do\s+im[óo]vel)\D{0,30}?(?<![\d.])(\d{13})(?!\d)", text, F)]
    out["ccir"] = max(ccirs)[1] if ccirs else ""
    car = re.findall(r"\b([A-Z]{2}-\d{7}-[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4}\.?[0-9A-F]{4})\b", text, re.I)
    out["car"] = car[-1].upper().replace(".", "") if car else ""
    cert = re.findall(r"\b([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\b", text, re.I)
    out["certificacao"] = cert[-1].lower() if cert else ""
    vert = set(re.findall(r"\b[A-Z0-9]{4}-[MPV]-\d{3,5}\b", text)) or set(re.findall(r"(?i)v[ée]rtice\s+([A-Z]{1,3}-?\d{1,4})\b", text))
    out["vertices"] = len(vert)
    vizinhos, soma = _memorial(abertura)
    out["georreferenciada"] = bool(cert) or (len(vert) >= 3 and len(vizinhos) >= 2)
    out["confrontantes"] = vizinhos if out["georreferenciada"] else []
    out["lados"] = {} if out["confrontantes"] else _lados(abertura)
    memorial_geo = ""

    onus: list[dict[str, Any]] = []
    pend: list[tuple[str, dict[str, Any]]] = []
    for a in acts:
        body = a["text"]
        kind = _classify(body)
        a["tipo"] = kind
        ad = _first_date(body)
        if kind == "transmissao":
            out["transmissao"] = {"ref": a["ref"], "data": br(ad), "pg": page_of(a["start"])}
        elif kind == "reserva":
            out["rl"] = {"ref": a["ref"], "ano": ad.year if ad else None, "pg": page_of(a["start"])}
        elif kind == "geo":
            out["geo"] = {"ref": a["ref"], "ano": ad.year if ad else None, "pg": page_of(a["start"])}
            memorial_geo = body
            area = _area_ha(body)
            if area:
                out["area_ha"] = round(area, 4)
        elif kind == "area":
            area, _ = _area(re.split(r"(?i)retifica\w*\s+para", body, maxsplit=1)[-1])
            if area:
                out["area_ha"] = round(area, 4)
        elif kind == "denominacao":
            novo = re.search(r"(?:(?:passou|passa|passar[áa])\s+a\s+(?:se\s+)?denominar(?:-se)?|denominar-se|passou\s+a\s+ser\s+denominad[oa]|"
                             r"denomina\w*\s+(?:para))\s*(?:de\s+|como\s+)?[\"“'«]?([^\"”'»;\n]{3,80})", body, F)
            cru = re.split(r"\.(?:\s|$)|[,;]", _sp(novo.group(1)) + " ")[0].strip(" .-–") if novo else ""
            nome = (_denominacao(f"denominada {cru}") or _titulo(cru)[:80]) if cru else ""
            nome = nome or _denominacao(body)
            if nome:
                out["denominacao"] = nome
        elif kind == "onus":
            tipo, so_safra = _onus_type(body)
            ced, ced_key = _cedula(body)
            valor, vnum, old = _money(body)
            leilao = re.search(r"leil[ãa]o.{0,80}?R\$\s*([\d.]+,\d{2})", body, F)  # "(art. 24, VI, da Lei 9.514/97): R$ ..." no meio
            item = {"ref": a["ref"], "n": a["n"], "tipo": tipo, "credor": _bank(body), "cedula": ced, "valor": valor, "valor_num": vnum, "moeda_antiga": old,
                    "data": br(_formaliz(body) or ad), "vencimento": "", "situacao": "vigor",
                    "baixa": "", "aditivos": [], "safra": so_safra, "leilao": f"R$ {leilao.group(1)}" if leilao else "", "ia": False,
                    "pg": page_of(a["start"]), "_key": ced_key}
            item["vencimento"] = br(_due(body, _date(item["data"])))
            if item["data"] and item["data"] == item["vencimento"] and not _formaliz(body):
                item["data"] = ""  # a única data do ato é o vencimento: a da cédula não está escrita
            if not item["vencimento"] and _date(item["data"]):
                mv = re.search(r"\bvenc\w*[^/]{0,40}?" + _D, _norm_dates(body))
                vv = _date(mv.group(1)) if mv else None
                if vv and vv < _date(item["data"]):
                    out["avisos"].append(f"No {a['ref']} o vencimento escrito ({br(vv)}) é antes da formalização ({item['data']}): parece erro do cartório. "
                                         f"Confira na certidão (p. {item['pg']}).")
            onus.append(item)
        elif kind in ("baixa", "aditivo", "parcial"):
            pend.append((kind, a))

    mat_d = re.sub(r"\D", "", mat)
    for kind, a in pend:
        body = re.sub(r"(\d)\s*-\s*\n\s*(\d)", r"\1-\2", a["text"])
        _, ced_key = _cedula(body)
        keys = {ced_key} | {re.sub(r"\W", "", x).lower() for x in re.findall(r"\b\d{2,4}/\d{3,6}-?\d?\b", body)}
        keys.discard("")
        corrido = re.sub(r"\W", "", fold(body))
        refs = _refs(body, a["ref"], mat_d)
        cited = [r for r in refs if r.startswith("R-")]
        abertos = [o for o in onus if o["situacao"] != "baixada"]
        by_ced = next((o for o in onus if o["_key"] and o["_key"] in keys), None) or \
            next((o for o in onus if len(o["_key"]) >= 6 and o["_key"] in corrido), None)  # "FIR 96/1098" = "FIR-96/109-8"
        by_ref = [o for o in onus if o["ref"] in refs] or [o for o in onus if f"R-{o['n']}" in cited]
        targets = [by_ced] if by_ced else by_ref[:1] if kind != "baixa" else by_ref
        if not targets and kind == "baixa":
            valores = {_num(v) for v in re.findall(r"R\$\s*([\d.]+,\d{2})", body)}
            mesmo = [o for o in abertos if o["valor_num"] and o["valor_num"] in valores]
            banco = _bank(body)
            if len(mesmo) > 1 and banco:
                mesmo = [o for o in mesmo if o["credor"] == banco]
            if len(mesmo) == 1:
                targets = mesmo
                out["avisos"].append(f"A baixa {a['ref']} não cita registro nem cédula; o SiSGeo ligou ao {mesmo[0]['ref']} pelo valor{' e pelo banco' if banco else ''}. Confira.")
        if not targets:
            if kind == "baixa":
                out["avisos"].append(f"A baixa {a['ref']} não casou com nenhum ônus lido. Confira na certidão (p. {page_of(a['start'])}).")
            continue
        cita_errado = bool(by_ced and cited and by_ced["ref"] not in cited)
        if cita_errado:
            out["avisos"].append(f"A {'baixa' if kind == 'baixa' else 'averbação'} {a['ref']} cita o {cited[0]}, mas a cédula é do {by_ced['ref']}. O SiSGeo ligou pela cédula.")
        d = _first_date(body)
        for target in targets:
            if kind == "baixa":
                target["situacao"] = "baixada"
                target["baixa"] = f"{a['ref']}{f' em {d.year}' if d else ''}"
                fb = fold(body)
                motivo = ("por quitação" if re.search(r"quitac|liquidac|pagamento", fb) else "por mandado judicial" if re.search(r"mandado|judicial|sentenca", fb)
                          else "por falecimento" if "falecimento" in fb else "por cancelamento" if "cancel" in fb else "")
                target.update({"baixa_ref": a["ref"], "baixa_pg": page_of(a["start"]), "baixa_data": br(d), "baixa_motivo": motivo,
                               "baixa_aviso": f"A {a['ref']} cita o {cited[0]}; a cédula é do {target['ref']}" if cita_errado else ""})
            elif kind == "parcial":
                target["aditivos"].append(a["ref"])
                out["avisos"].append(f"A {a['ref']} libera só parte do imóvel da garantia do {target['ref']}; o ônus continua sobre o restante.")
            else:
                target["aditivos"].append(a["ref"])
                nv = _due(body, _date(target["data"]), aditivo=True)
                atual = _date(target["vencimento"]) if target["vencimento"] else None
                if nv and (not atual or nv > atual or re.search(r"(?i)antecip|reduz", body)):
                    target["vencimento"] = br(nv)

    for o in onus:
        _confere_datas(o, out["avisos"])
        if o["situacao"] != "baixada":
            v = _date(o["vencimento"]) if o["vencimento"] else None
            if v and v < today:
                o["situacao"] = "vencida"
            elif not v and o["moeda_antiga"]:
                o["situacao"] = "vencida"
    out["onus"] = onus
    if not out["confrontantes"] and memorial_geo:
        vizinhos, soma = _memorial(memorial_geo)
        if len(vizinhos) >= 2:
            out["confrontantes"], out["georreferenciada"], out["lados"] = vizinhos, True, {}
    if out["confrontantes"] and soma:
        pm = re.search(r"per[íi]metro\s*(?:total\s*)?(?:de|:|=)?\s*(\d{1,3}(?:\.\d{3})*,\d+|\d+(?:,\d+)?)\s*(?:m\b|metros)", memorial_geo or abertura, re.I)
        dec = _num(pm.group(1)) if pm else 0.0
        if dec and abs(dec - soma) > max(1.0, dec * 0.01):
            out["avisos"].append(f"O perímetro escrito na certidão ({dec:,.2f} m) não bate com a soma dos trechos do memorial ({soma:,.2f} m). "
                                 "Confira o memorial: pode faltar um trecho ou haver erro do cartório.".replace(",", "X").replace(".", ",").replace("X", "."))

    tail = text[-2500:]
    tf = fold(tail)
    if re.search(r"(nao|nada)\s+(ha|consta|existe|constam)[^.]{0,60}onus|livre\s+e\s+desembaracad|inexist\w+\s+de\s+onus|negativa\s+de\s+onus", tf):
        out["fecho"] = {"nada": True, "refs": []}
    else:
        fm = re.search(r"[ôo]nus[^.]{0,400}", tail, re.I)
        if fm:
            refs = [r for r in _refs(fm.group(0), "") if r.startswith("R-")]
            if refs:
                out["fecho"] = {"nada": False, "refs": refs}
    return out


def fecho_check(r: dict[str, Any]) -> dict[str, Any] | None:
    f = r.get("fecho")
    if not f:
        return None
    ativos = sorted((o["ref"] for o in r.get("onus") or [] if o.get("situacao") != "baixada" and not o.get("safra")), key=lambda x: int(x[2:]))
    if f.get("nada"):
        return {"ok": not ativos, "texto": "O fecho da certidão diz que não há ônus" + (" · confere com a lista" if not ativos else f", mas a leitura achou {len(ativos)} sem baixa. Confira.")}
    refs = sorted(set(f["refs"]), key=lambda x: int(x[2:]))
    ok = set(refs) == set(ativos)
    lista = ", ".join(refs[:-1]) + (f" e {refs[-1]}" if len(refs) > 1 else refs[0])
    return {"ok": ok, "texto": f"O fecho da certidão cita {len(refs)} {'ônus' if len(refs) != 1 else 'ônus'} ({lista})" + (" · confere com a lista" if ok else " · não bate com a lista lida. Confira.")}


# --------------------------------------------------------------------------- IA só no que faltou

_TOOL = {
    "name": "ler_onus",
    "description": "Devolve os dados de cada ato de ônus (hipoteca, alienação fiduciária, penhor) do trecho de certidão e, no trecho ABERTURA, o nome, o município e a área do imóvel.",
    "input_schema": {"type": "object", "properties": {"atos": {"type": "array", "items": {"type": "object", "properties": {
        "ref": {"type": "string", "description": "Número do ato, como R-24"},
        "tipo": {"type": "string", "description": "Hipoteca cedular de 1º grau, Hipoteca, Alienação fiduciária, Penhor de safra, Penhora judicial..."},
        "credor": {"type": "string", "description": "Banco ou cooperativa credora; vazio se for pessoa"},
        "cedula": {"type": "string", "description": "Tipo e número da cédula ou contrato"},
        "valor": {"type": "string", "description": "Valor com a moeda, como R$ 292.000,00"},
        "data": {"type": "string", "description": "Data da cédula dd/mm/aaaa"},
        "vencimento": {"type": "string", "description": "Vencimento final dd/mm/aaaa"},
        "denominacao": {"type": "string", "description": "Só no trecho ABERTURA: nome do imóvel, como Fazenda Lagoa do Boi"},
        "municipio": {"type": "string", "description": "Só no trecho ABERTURA: município e UF, como Serra Azul (BA)"},
        "area": {"type": "string", "description": "Só no trecho ABERTURA: área total do imóvel em algarismos, com todas as partes e a unidade escrita, como 120,5 ha (cento e vinte hectares e cinquenta ares) ou 50 tarefas"},
    }, "required": ["ref"]}}}, "required": ["atos"]},
}
_SYSTEM = ("Você lê trechos de certidão de matrícula de imóvel rural do Brasil. Os dados pessoais foram trocados por marcadores como [NOME] e [CPF]: "
           "não tente adivinhá-los. Responda só com a ferramenta, sem inventar: campo que não estiver no trecho fica vazio.")


def _haiku(snippet: str) -> list[dict[str, Any]]:
    key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if not key:
        return []
    from app.services import ai_models

    model = (os.getenv("SISGEO_VISION_FAST_MODEL") or ai_models.ANTHROPIC_FAST_DEFAULT).strip()
    if "haiku" not in model:
        model = ai_models.ANTHROPIC_FAST_DEFAULT
    import anthropic

    client = anthropic.Anthropic(api_key=key, timeout=30.0, max_retries=1)
    resp = client.messages.create(model=model, max_tokens=3000, output_config={"effort": "low"}, system=_SYSTEM, tools=[_TOOL],
                                  tool_choice=ai_models.anthropic_tool_choice(model, "ler_onus"),
                                  messages=[{"role": "user", "content": snippet}])
    for block in getattr(resp, "content", []) or []:
        if getattr(block, "type", "") == "tool_use" and getattr(block, "name", "") == "ler_onus":
            return list((getattr(block, "input", None) or {}).get("atos") or [])
    return []


def _abertura_da_ia(r: dict[str, Any], g: dict[str, Any], falta: list[str]) -> int:
    """O que a IA leu da abertura só preenche campo vazio; a área passa pelas mesmas contas das regras (tarefa, alqueire)."""
    feito = []
    nome = _sp(str(g.get("denominacao") or ""))[:80]
    if "denominacao" in falta and nome and "[" not in nome:
        r["denominacao"] = _titulo(nome)
        feito.append("o nome")
    mun = _sp(str(g.get("municipio") or ""))[:60]
    if "municipio" in falta and mun and "[" not in mun:
        mu = re.match(r"(.+?)\s*(?:[-/(,]\s*" + UF_RE + r"\)?)?$", mun)
        r["municipio"] = f"{_titulo(mu.group(1))} ({mu.group(2)})" if mu and mu.group(2) else _titulo(mun)
        feito.append("o município")
    if "area_ha" in falta and g.get("area"):
        area, aviso = _area(str(g["area"]))
        if area:
            r["area_ha"] = round(area, 4)
            feito.append("a área")
            if aviso:
                r["avisos"].append(aviso)
    if feito:
        r.setdefault("abertura_ia", []).extend(feito)
        r["avisos"].append(f"A IA leu {' e '.join(feito)} da abertura, que as regras não entenderam. Confira na certidão.")
    return 1 if feito else 0


def fill_with_ai(r: dict[str, Any], pages: list[str], caller: Callable[[str], list[dict[str, Any]]] | None = None,
                 progress: Avanco | None = None) -> int:
    """Manda ao Haiku só os ônus sem valor, credor ou cédula, com os dados pessoais escondidos. Devolve quantos completou."""
    sem_prazo = ("Penhora judicial", "Indisponibilidade", "Usufruto")
    faltam = [o for o in r.get("onus") or [] if o.get("situacao") != "baixada" and o.get("tipo") not in _CONTRATOS and (not o.get("valor") or not o.get("credor") or not o.get("cedula")
              or (not o.get("vencimento") and o.get("tipo") not in sem_prazo))]
    falta_abertura = [k for k in ("denominacao", "municipio", "area_ha") if not r.get(k)]
    if not faltam and not falta_abertura:
        return 0
    text = "\n\f\n".join(_sem_faixa(pages))
    lista = _acts(text, r.get("matricula", ""))
    acts = {a["ref"]: a["text"] for a in lista}
    trechos = [f"### {o['ref']}\n{mask(acts.get(o['ref'], ''))[:2500]}" for o in faltam[:6] if acts.get(o["ref"])]
    if falta_abertura:
        abertura = text[:lista[0]["start"]] if lista else text[:6000]
        trechos.insert(0, f"### ABERTURA (falta: {', '.join(falta_abertura).replace('area_ha', 'area')})\n{mask(abertura)[-3000:]}")
    if not trechos:
        return 0
    try:
        _avisa(progress, fase="ia", trechos=len(trechos))
        got = (caller or _haiku)("\n\n".join(trechos))
    except Exception as exc:
        logger.info("Certidão: IA indisponível (%s)", type(exc).__name__)
        return 0
    done = 0
    by_ref = {o["ref"]: o for o in faltam}
    for g in got or []:
        if str(g.get("ref") or "").upper().startswith("ABERTURA"):
            done += _abertura_da_ia(r, g, falta_abertura)
            continue
        o = by_ref.get(str(g.get("ref") or "").upper().replace(" ", ""))
        if not o:
            continue
        changed = False
        for k in ("credor", "cedula", "valor", "data", "vencimento"):
            val = _sp(str(g.get(k) or ""))[:120]
            if val and "[" not in val and not o.get(k):
                if k in ("data", "vencimento") and not _date(val):
                    continue
                if k == "vencimento" and _date(o.get("data") or "") and _date(val) < _date(o["data"]):
                    continue
                if k == "data" and _date(val) == _date(o.get("vencimento") or g.get("vencimento") or ""):
                    continue  # a data da cédula não é a do vencimento
                o[k] = br(_date(val)) if k in ("data", "vencimento") else val
                changed = True
        if g.get("tipo") and o["tipo"] in ("Hipoteca", "Hipoteca cedular"):
            o["tipo"] = _sp(str(g["tipo"]))[:60]
            changed = True
        if o.get("valor") and not o.get("valor_num"):
            mv = re.search(r"R\$\s*([\d.]+,\d{2})", o["valor"])
            o["valor_num"] = _num(mv.group(1)) if mv else 0.0
        if changed:
            o["ia"] = True
            done += 1
            v = _date(o["vencimento"]) if o.get("vencimento") else None
            if o["situacao"] == "vigor" and v and v < date.today():
                o["situacao"] = "vencida"
    return done


def read_certidao(data: bytes, content_type: str = "", *, ai: bool = True, caller: Callable[[str], list[dict[str, Any]]] | None = None,
                  image_reader: Callable[[bytes], str] | None = None, progress: Avanco | None = None) -> dict[str, Any]:
    """Lê a certidão inteira. PDF com texto: regras locais e, se faltar algo num ônus, o Haiku só no trecho, com dados
    mascarados. PDF imagem ou foto: a Haiku transcreve as páginas (não há como mascarar antes de ler) e as mesmas regras
    interpretam o texto."""
    pages, via = text_pages(data, content_type, image_reader=image_reader, progress=progress)
    _avisa(progress, fase="regras", paginas=len(pages), imagem=bool(via))
    r = parse(pages)
    if not r["matricula"] and not r["atos"] and not r["area_ha"]:
        raise CertidaoError("Não parece uma certidão de inteiro teor. Confira o arquivo.")
    r["ocr"] = bool(via)
    r["leitura_imagem"] = via
    if via:
        vazias = [str(i + 1) for i, p in enumerate(pages) if len(_sp(p)) < 40]
        if vazias:
            r["avisos"].append(f"Não consegui ler a página {', '.join(vazias)} da certidão. Confira nela os dados que faltarem.")
        if via == "ia":
            r["avisos"].append("A certidão veio escaneada e foi lida pela IA a partir da imagem. Confira os dados, principalmente os trechos à mão.")
    r["ia_trechos"] = fill_with_ai(r, pages, caller, progress) if ai else 0
    r["fecho_check"] = fecho_check(r)
    for o in r["onus"]:
        o.pop("_key", None)
        o.pop("n", None)
    r["lida_em"] = datetime.now().strftime("%d/%m/%Y %H:%M")
    return json.loads(json.dumps(r, default=str))
