"""Digitalização: as páginas que o agente local trouxe do scanner viram um PDF, o leitor de documentos preenche e a pessoa confere.

Fluxo (nada é gravado sem a pessoa confirmar):
    create_scan(páginas)  → rascunho com o PDF e o que foi lido
    scan_preview(id)      → a tela mostra a prévia e os campos
    confirm_scan(id, campos conferidos) → confirmado; o módulo que pediu (SiSGeo, SiSFarm) guarda o arquivo

As páginas JPEG entram no PDF sem recomprimir (pypdfium2), uma por vez, para não pesar na memória do servidor.
"""
from __future__ import annotations

import io
import json
import logging
import uuid
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy.orm import Session

from app.models.scanner_scan import ScannerScan
from app.services.scanner_catalog import PROTOCOLS, find_model

logger = logging.getLogger(__name__)

MAX_PAGES = 80
MAX_PAGE_BYTES = 15 * 1024 * 1024
MAX_TOTAL_BYTES = 80 * 1024 * 1024
READ_PAGES = 6  # para reconhecer o documento bastam as primeiras páginas
DRAFT_TTL = timedelta(minutes=20)  # digitalização não guardada nem excluída some 20 min depois de criada
PURGE_INTERVAL_SECONDS = 60
_JPEG = b"\xff\xd8\xff"
_PNG = b"\x89PNG\r\n\x1a\n"
_TIFF = (b"II*\x00", b"MM\x00*")


class ScanError(ValueError):
    pass


@dataclass(frozen=True)
class Page:
    data: bytes
    content_type: str = ""
    filename: str = ""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _kind_of(data: bytes) -> str:
    if data[:5] == b"%PDF-":
        return "pdf"
    if data[:3] == _JPEG:
        return "jpeg"
    if data[:8] == _PNG:
        return "png"
    if data[:4] in _TIFF:
        return "tiff"
    return ""


# --------------------------------------------------------------------------- páginas

def is_blank(img) -> bool:
    """Página em branco (verso vazio do frente e verso): quase nenhum ponto bem mais escuro que o papel."""
    from PIL import ImageOps

    gray = ImageOps.grayscale(img)
    gray.thumbnail((600, 600))
    hist = gray.histogram()
    total = sum(hist) or 1
    acc, paper = 0, 255
    for level in range(255, -1, -1):  # cor do papel: o tom que cobre metade da página, vindo do claro
        acc += hist[level]
        if acc >= total / 2:
            paper = level
            break
    dark = sum(hist[: max(0, paper - 60)])
    return dark / total < 0.002


def _prepare(page: Page, dpi: int) -> tuple[bytes, tuple[int, int], tuple[float, float], bool]:
    """JPEG pronto para o PDF, tamanho em pixels, DPI e se está em branco."""
    from PIL import Image, ImageOps

    try:
        img = Image.open(io.BytesIO(page.data))
        img.load()
    except Exception as exc:
        raise ScanError(f"Não consegui abrir a página {page.filename or ''}. Escaneie de novo.".replace("  ", " ")) from exc
    raw_dpi = img.info.get("dpi") or (dpi, dpi)
    page_dpi = tuple(float(v) if 72 <= float(v or 0) <= 1200 else float(dpi) for v in raw_dpi[:2])
    blank = is_blank(img)
    upright = img.getexif().get(0x0112, 1) in (0, 1)  # sem giro na marcação EXIF
    if _kind_of(page.data) == "jpeg" and upright and img.mode in {"L", "RGB"}:
        return page.data, img.size, page_dpi, blank  # entra no PDF como veio, sem perder qualidade
    rotated = ImageOps.exif_transpose(img)
    img = rotated.convert("L" if rotated.mode in {"1", "L", "LA", "I", "I;16"} else "RGB")
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=85, dpi=page_dpi)
    return buf.getvalue(), img.size, page_dpi, blank


def build_pdf(pages: list[Page], dpi: int = 300, remove_blank: bool = True) -> tuple[bytes, int, int]:
    """PDF com as páginas; devolve (pdf, páginas, brancas tiradas). Um PDF sozinho (o agente já juntou) passa como está."""
    import pypdfium2 as pdfium

    if not pages:
        raise ScanError("Nenhuma página chegou do scanner. Coloque o documento e escaneie de novo.")
    if len(pages) > MAX_PAGES:
        raise ScanError(f"São {len(pages)} páginas; o limite é {MAX_PAGES} por vez. Divida o documento.")
    total = 0
    for page in pages:
        total += len(page.data)
        if len(page.data) > MAX_PAGE_BYTES:
            raise ScanError("Uma página ficou grande demais. Escaneie com 300 DPI, em cinza ou preto e branco.")
        if not _kind_of(page.data):
            raise ScanError("Formato de página não aceito. O scanner deve mandar JPG, PNG, TIFF ou PDF.")
    if total > MAX_TOTAL_BYTES:
        raise ScanError("O documento ficou grande demais. Escaneie com 300 DPI, em cinza ou preto e branco.")
    kinds = {_kind_of(p.data) for p in pages}
    if "pdf" in kinds:
        if len(pages) > 1:
            raise ScanError("Mande um PDF só ou as páginas em imagem, não os dois juntos.")
        try:
            count = len(pdfium.PdfDocument(pages[0].data))
        except Exception as exc:
            raise ScanError("O PDF do scanner não abre. Escaneie de novo.") from exc
        return pages[0].data, count, 0

    pdf = pdfium.PdfDocument.new()
    keep: list[io.BytesIO] = []  # o pdfium lê as imagens só ao salvar
    blanks = 0
    for page in pages:
        jpeg, (w, h), (dx, dy), blank = _prepare(page, dpi)
        if blank and remove_blank:
            blanks += 1
            continue
        buf = io.BytesIO(jpeg)
        keep.append(buf)
        width, height = w / dx * 72, h / dy * 72
        image = pdfium.PdfImage.new(pdf)
        image.load_jpeg(buf, inline=False)
        image.set_matrix(pdfium.PdfMatrix().scale(width, height))
        new_page = pdf.new_page(width, height)
        new_page.insert_obj(image)
        new_page.gen_content()
    if not len(pdf):
        raise ScanError("Todas as páginas saíram em branco. Confira se o documento está virado para o lado certo do scanner.")
    out = io.BytesIO()
    pdf.save(out)
    return out.getvalue(), len(pdf), blanks


COLORS = {"cor", "cinza", "pb"}
# compressão do JPEG das páginas do scanner (passo 3): "normal" lê melhor, "menor" deixa o arquivo bem menor
COMPRESSIONS = {"normal": 85, "menor": 60}
THUMB_WIDTH = 240


def _open_pdf(data: bytes):
    import pypdfium2 as pdfium

    try:
        return pdfium.PdfDocument(data)
    except Exception as exc:
        raise ScanError("Este PDF não abre. Ele pode estar com senha ou corrompido; baixe de novo e tente.") from exc


def pdf_thumbs(data: bytes, width: int = THUMB_WIDTH, only: int | None = None) -> list[str]:
    """Miniaturas (JPEG em base64) de cada página de um PDF enviado, para a pessoa separar e arrumar na tela.
    Com `only`, só aquela página (a visualização ampliada pede uma maior)."""
    import base64

    if _kind_of(data) != "pdf":
        raise ScanError("Este arquivo não é PDF. Envie um arquivo PDF.")
    if len(data) > MAX_TOTAL_BYTES:
        raise ScanError("O PDF passa de 80 MB. Envie um arquivo menor.")
    doc = _open_pdf(data)
    if len(doc) > MAX_PAGES:
        raise ScanError(f"O PDF tem {len(doc)} páginas; o limite é {MAX_PAGES} por vez. Divida o documento.")
    width = min(max(int(width or THUMB_WIDTH), 80), 1400)
    if only is not None and not 0 <= only < len(doc):
        raise ScanError("Essa página não existe no PDF.")
    out = []
    for number, page in enumerate(doc):
        if only is not None and number != only:
            continue
        img = page.render(scale=width / (page.get_width() or 595)).to_pil().convert("RGB")
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=70)
        out.append("data:image/jpeg;base64," + base64.b64encode(buf.getvalue()).decode())
    return out


def _image_page(page: Page, rotation: int, color: str, dpi: int, max_dpi: int | None,
                quality: int = 85) -> tuple[bytes, tuple[int, int], tuple[float, float]]:
    """Página de imagem pronta para o PDF: giro, cor e qualidade escolhidos. Sem mudança, o JPEG entra como veio."""
    from PIL import Image, ImageOps

    jpeg, size, page_dpi, _ = _prepare(page, dpi)
    keep_color = color in ("", "cor")
    if not rotation and keep_color and quality >= 85 and (not max_dpi or max(page_dpi) <= max_dpi):
        return jpeg, size, page_dpi
    img = Image.open(io.BytesIO(jpeg))
    if rotation:
        img = img.rotate(-rotation, expand=True)  # giro no sentido do relógio, como na tela
    if color == "cinza":
        img = ImageOps.grayscale(img)
    elif img.mode not in ("L", "RGB"):
        img = img.convert("RGB")
    if max_dpi and max(page_dpi) > max_dpi:
        k = max_dpi / max(page_dpi)
        img = img.resize((max(1, round(img.width * k)), max(1, round(img.height * k))))
        page_dpi = (page_dpi[0] * k, page_dpi[1] * k)
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=quality, dpi=page_dpi)
    return buf.getvalue(), img.size, page_dpi


def _bw_page(page: Page, rotation: int, dpi: int, max_dpi: int | None) -> bytes:
    """Página em preto e branco de verdade: 1 bit por ponto, gravada como o fax (CCITT G4), não em JPEG.
    O corte acompanha o fundo do papel em volta de cada ponto (papel amarelado, sombra e fundo de segurança
    somem; letra fraca, carimbo e assinatura ficam). Sai bem menor que a colorida."""
    import numpy as np
    from PIL import Image, ImageFilter, ImageOps

    jpeg, _size, page_dpi, _ = _prepare(page, dpi)
    img = ImageOps.grayscale(Image.open(io.BytesIO(jpeg)))
    if rotation:
        img = img.rotate(-rotation, expand=True, fillcolor=255)
    if max_dpi and max(page_dpi) > max_dpi:
        k = max_dpi / max(page_dpi)
        img = img.resize((max(1, round(img.width * k)), max(1, round(img.height * k))), Image.Resampling.LANCZOS)
        page_dpi = (page_dpi[0] * k, page_dpi[1] * k)
    gray = np.asarray(img, dtype=np.float32)
    paper = np.asarray(img.filter(ImageFilter.GaussianBlur(max(4.0, 12 * page_dpi[0] / 200))), dtype=np.float32)
    ink = (gray < paper * BW_CUT) & (gray < 215)  # bem mais escuro que o papel em volta
    bw = Image.fromarray(np.where(ink, 0, 255).astype(np.uint8)).convert("1", dither=Image.Dither.NONE)
    buf = io.BytesIO()
    bw.save(buf, "PDF", resolution=float(page_dpi[0]))
    return buf.getvalue()


BW_CUT = 0.85  # ponto vira tinta se for 15% mais escuro que o papel em volta


def build_from_plan(files: list[Page], plan: list[dict], *, dpi: int = 300, color: str = "", max_dpi: int | None = None,
                    compression: str = "normal") -> tuple[bytes, int]:
    """PDF na ordem que a pessoa arrumou: cada item é {"f": arquivo, "p": página do PDF (ou nada, se for imagem), "r": giro}.
    Páginas do scanner e de PDFs enviados podem vir misturadas; cor e qualidade valem só para as do scanner."""
    import pypdfium2 as pdfium

    if not plan:
        raise ScanError("Nenhuma página para guardar. Digitalize ou envie um PDF.")
    if len(plan) > MAX_PAGES:
        raise ScanError(f"São {len(plan)} páginas; o limite é {MAX_PAGES} por vez. Divida o documento.")
    color = color if color in COLORS else ""
    out = pdfium.PdfDocument.new()
    keep: list[Any] = []
    sources: dict[int, Any] = {}
    for item in plan:
        try:
            f, p, r = int(item.get("f", -1)), item.get("p"), int(item.get("r") or 0) % 360
        except (TypeError, ValueError, AttributeError) as exc:
            raise ScanError("A ordem das páginas chegou com erro. Tente de novo.") from exc
        if not 0 <= f < len(files) or r % 90:
            raise ScanError("A ordem das páginas chegou com erro. Tente de novo.")
        page = files[f]
        kind = _kind_of(page.data)
        if kind == "pdf":
            if f not in sources:
                sources[f] = _open_pdf(page.data)
            src = sources[f]
            try:
                index = int(p)
            except (TypeError, ValueError) as exc:
                raise ScanError("A ordem das páginas chegou com erro. Tente de novo.") from exc
            if not 0 <= index < len(src):
                raise ScanError("Uma das páginas não existe mais no PDF enviado. Envie o PDF de novo.")
            out.import_pages(src, [index])
            if r:
                new = out[len(out) - 1]
                new.set_rotation((new.get_rotation() + r) % 360)
            continue
        if not kind:
            raise ScanError("Formato de página não aceito. Use JPG, PNG, TIFF ou PDF.")
        if color == "pb":
            single = pdfium.PdfDocument(_bw_page(page, r, dpi, max_dpi))
            keep.append(single)
            out.import_pages(single, [0])
            continue
        jpeg, (w, h), (dx, dy) = _image_page(page, r, color, dpi, max_dpi, COMPRESSIONS.get(compression, 85))
        buf = io.BytesIO(jpeg)
        keep.append(buf)
        width, height = w / dx * 72, h / dy * 72
        image = pdfium.PdfImage.new(out)
        image.load_jpeg(buf, inline=False)
        image.set_matrix(pdfium.PdfMatrix().scale(width, height))
        new_page = out.new_page(width, height)
        new_page.insert_obj(image)
        new_page.gen_content()
    buf = io.BytesIO()
    out.save(buf)
    return buf.getvalue(), len(out)


# --------------------------------------------------------------------------- leitura

def _first_pages(pdf_bytes: bytes, count: int) -> bytes:
    import pypdfium2 as pdfium

    doc = pdfium.PdfDocument(pdf_bytes)
    if len(doc) <= count:
        return pdf_bytes
    part = pdfium.PdfDocument.new()
    part.import_pages(doc, list(range(count)))
    out = io.BytesIO()
    part.save(out)
    return out.getvalue()


def _json_ready(value: Any) -> Any:
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _json_ready(v) for k, v in value.items()}
    return value


def read_scan(pdf_bytes: bytes, kind: str | None = None) -> tuple[dict[str, Any], str, str]:
    """(campos lidos, como leu: texto|ia|ocr|"", aviso). Escaneado não tem texto: passa pela mesma leitura de imagem
    das certidões (Haiku, ou o leitor de imagem da máquina). Não ler nunca impede de guardar o documento."""
    from app.services.certidao_reader import CertidaoError, text_pages
    from app.services.document_reader import read_text

    try:
        pages, how = text_pages(_first_pages(pdf_bytes, READ_PAGES), "application/pdf")
    except CertidaoError:
        return {}, "", "Não deu para ler o texto deste documento. Confira a imagem e preencha os campos."
    except Exception as exc:  # leitura é ajuda: falha vira aviso, nunca erro
        logger.warning("Leitura do escaneado falhou: %s", type(exc).__name__)
        return {}, "", "Não deu para ler o texto deste documento agora. Preencha os campos."
    reading = read_text("\n".join(pages), kind)
    method = how or "texto"
    if not reading:
        return {}, method, "Não reconheci o tipo deste documento. Confira a imagem e preencha os campos."
    out = _json_ready(asdict(reading))
    parts = document_parts(pages)
    if len(parts) > 1:
        out["parts"] = parts
    return out, method, ""


def document_parts(pages: list[str]) -> list[dict[str, Any]]:
    """Quando um arquivo junta documentos diferentes (escritura + CCIR...): de que página a que página vai cada um.
    A página que não abre um documento novo (continuação, sem título) fica com o anterior."""
    from app.services.document_reader import read_text

    parts: list[dict[str, Any]] = []
    for number, text in enumerate(pages, start=1):
        found = read_text(text)
        if found and (not parts or parts[-1]["kind"] != found.kind):
            parts.append({"kind": found.kind, "title": found.title, "first": number, "last": number})
        elif parts:
            parts[-1]["last"] = number
    return parts


# --------------------------------------------------------------------------- rascunho → confirmado

def _expired(scan: ScannerScan) -> bool:
    created = scan.created_at
    if created is not None and created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return scan.status == "rascunho" and created is not None and created < _now() - DRAFT_TTL


async def purge_loop() -> None:
    """Apaga sozinho, a cada minuto, as digitalizações não guardadas com mais de 20 minutos."""
    import asyncio
    import logging

    from app.db.session import SessionLocal

    def run() -> int:
        with SessionLocal() as db:
            count = purge_old(db)
            db.commit()
            return count

    while True:
        try:
            await asyncio.to_thread(run)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.getLogger(__name__).exception("Falha ao apagar digitalizações vencidas")
        await asyncio.sleep(PURGE_INTERVAL_SECONDS)


def purge_old(db: Session) -> int:
    limit = _now() - DRAFT_TTL
    count = (db.query(ScannerScan)
             .filter(ScannerScan.status.in_(("rascunho", "descartado")), ScannerScan.created_at < limit)
             .delete(synchronize_session=False))
    return int(count or 0)


def create_scan(db: Session, *, organization_id: int | None, user_id: int, pages: list[Page], scanner_model_id: str = "",
                scanner_name: str = "", source: str = "", destination: str = "", kind: str | None = None, dpi: int = 300,
                remove_blank: bool = True, plan: list[dict] | None = None, color: str = "", max_dpi: int | None = None,
                compression: str = "normal") -> ScannerScan:
    source = (source or "").strip().lower()
    if source and source not in PROTOCOLS | {"arquivo"}:
        raise ScanError("Origem do escaneamento não reconhecida.")
    if scanner_model_id and not find_model(scanner_model_id):
        raise ScanError("Modelo de scanner não está no catálogo.")
    if plan is not None:
        pdf, count = build_from_plan(pages, plan, dpi=dpi, color=color, max_dpi=max_dpi, compression=compression)
        blanks = 0
    else:
        pdf, count, blanks = build_pdf(pages, dpi=dpi, remove_blank=remove_blank)
    reading, method, warning = read_scan(pdf, kind or None)
    purge_old(db)
    scan = ScannerScan(
        id=uuid.uuid4().hex, organization_id=organization_id, user_id=user_id, status="rascunho",
        destination=(destination or "")[:40], scanner_model_id=scanner_model_id or "", scanner_name=(scanner_name or "")[:200],
        source=source, page_count=count, blank_pages_removed=blanks, pdf=pdf, pdf_size=len(pdf),
        kind=str(reading.get("kind") or ""), read_method=method,
        reading_json=json.dumps({"fields": reading, "warning": warning}, ensure_ascii=False), created_at=_now(),
    )
    db.add(scan)
    db.commit()
    return scan


def get_scan(db: Session, scan_id: str, *, organization_id: int | None, user_id: int) -> ScannerScan:
    scan = db.get(ScannerScan, str(scan_id or "")[:32])
    if not scan or scan.user_id != user_id or scan.organization_id != organization_id or scan.status == "descartado":
        raise LookupError("Digitalização não encontrada.")
    if _expired(scan):
        raise LookupError("Esta digitalização passou de 20 minutos sem ser guardada e foi apagada. Digitalize de novo.")
    return scan


def scan_preview(scan: ScannerScan) -> dict[str, Any]:
    stored = json.loads(scan.reading_json or "{}")
    found = find_model(scan.scanner_model_id) if scan.scanner_model_id else None
    return {
        "id": scan.id, "status": scan.status, "destination": scan.destination,
        "scanner": {"model_id": scan.scanner_model_id, "label": f"{found[0].name} {found[1].name}" if found else "",
                    "name": scan.scanner_name, "source": scan.source},
        "pages": scan.page_count, "blank_pages_removed": scan.blank_pages_removed, "pdf_size": scan.pdf_size,
        "pdf_url": f"/api/scanner/digitalizacoes/{scan.id}/pdf",
        "kind": scan.kind, "read_method": scan.read_method,
        "reading": stored.get("fields") or {}, "warning": stored.get("warning") or "",
        "confirmed": json.loads(scan.confirmed_json) if scan.confirmed_json else None,
        "created_at": scan.created_at.isoformat() if scan.created_at else None,
        "expires_at": (scan.created_at.replace(tzinfo=scan.created_at.tzinfo or timezone.utc) + DRAFT_TTL).isoformat()
        if scan.created_at and scan.status == "rascunho" else None,
        "confirmed_at": scan.confirmed_at.isoformat() if scan.confirmed_at else None,
    }


def confirm_scan(db: Session, scan: ScannerScan, fields: dict[str, Any]) -> ScannerScan:
    if scan.status != "rascunho":
        raise ScanError("Esta digitalização já foi confirmada.")
    if not isinstance(fields, dict):
        raise ScanError("Campos conferidos inválidos.")
    clean = {str(k)[:60]: (v if isinstance(v, (str, int, float, bool)) or v is None else str(v))
             for k, v in list(fields.items())[:60]}
    scan.confirmed_json = json.dumps(clean, ensure_ascii=False)
    scan.status = "confirmado"
    scan.confirmed_at = _now()
    db.commit()
    return scan


def discard_scan(db: Session, scan: ScannerScan) -> None:
    if scan.status == "confirmado":
        raise ScanError("Documento já confirmado não se descarta por aqui.")
    scan.status = "descartado"
    scan.pdf = None
    db.commit()
