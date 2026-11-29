"""Leitura local de anexos em um subprocesso com orçamento fixo."""

from contextlib import closing
from io import BytesIO
import json
import logging
import os
import re
import signal
import subprocess
import sys
from threading import BoundedSemaphore
from time import monotonic

from app.services.nfe_key_checksum import calculate_check_digit

MAX_IMAGE_PIXELS = 16_000_000
MAX_PDF_TEXT = 32_000
MAX_TEXT_PAGES = 15
MAX_RASTER_PAGES = 2
MAX_RASTER_EDGE = 2100
_KEY = re.compile(r"(?<![0-9])(?:[0-9]{4}[ \t.\-\r\n]{0,5}){10}[0-9]{4}(?![0-9])")
# O OCR e a leitura integral não acumulam buffers no mesmo processo web.
heavy_work_slot = BoundedSemaphore(1)
logger = logging.getLogger(__name__)


def _keys(text: str) -> set[str]:
    candidates = set()
    for match in _KEY.finditer(text):
        key = re.sub(r"[^0-9]", "", match.group())
        if key[20:22] == "55" and calculate_check_digit(key[:43]) == key[43]:
            candidates.add(key)
    return candidates


def _barcode_keys(image):
    import zxingcpp

    codes = zxingcpp.read_barcodes(image, formats=zxingcpp.BarcodeFormat.Code128)
    return {key for code in codes for key in _keys(code.text)}


def _photo_barcode_keys(image):
    from PIL import Image

    keys = _barcode_keys(image)
    if keys:
        return keys

    # Capturas pequenas podem ter barras estreitas demais na escala original.
    # Amplia só a faixa superior do DANFE, dentro do limite de rasterização.
    width = min(image.width * 3, MAX_RASTER_EDGE)
    if width == image.width:
        return keys
    with image.crop((0, 0, image.width, max(1, image.height // 4))) as header:
        height = max(1, round(header.height * width / header.width))
        with header.resize((width, min(height, MAX_RASTER_EDGE)), Image.Resampling.BICUBIC) as enlarged:
            return _barcode_keys(enlarged)


def _ocr_keys(image):
    from PIL import ImageOps

    with ImageOps.autocontrast(image) as readable, BytesIO() as png:
        readable.save(png, format="PNG")
        result = subprocess.run(
            ["tesseract", "stdin", "stdout", "-l", "eng", "--psm", "6",
             "-c", "tessedit_char_whitelist=0123456789 "],
            input=png.getvalue(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=2.5, check=True,
        )
    return _keys(result.stdout.decode("utf-8", errors="ignore"))


def _scan(raw: bytes, is_pdf: bool) -> dict:
    from PIL import Image, ImageOps

    stages = []
    pages = []
    keys = set()

    def measure(mechanism, read):
        started = monotonic()
        try:
            found = read()
            outcome = "found" if found else "miss"
        except (OSError, RuntimeError, subprocess.SubprocessError):
            found, outcome = set(), "error"
        stages.append((mechanism, outcome, round((monotonic() - started) * 1000)))
        return found

    if is_pdf:
        import pypdfium2 as pdfium

        try:
            document = pdfium.PdfDocument(raw)
        except pdfium.PdfiumError:
            return {"error": "Não foi possível abrir o PDF. Envie um arquivo válido e sem senha."}
        with closing(document):
            def read_text():
                budget = MAX_PDF_TEXT
                for index in range(min(len(document), MAX_TEXT_PAGES)):
                    with closing(document[index]) as page, closing(page.get_textpage()) as text_page:
                        count = min(text_page.count_chars(), budget)
                        text = text_page.get_text_range(0, count)[:budget] if count else ""
                        pages.append(text)
                        budget -= len(text)
                if len(document) > MAX_TEXT_PAGES:
                    pages.append("")
                return {key for page_text in pages for key in _keys(page_text)}

            def read_raster(indices, read, header_only=False):
                found = set()
                for index in indices:
                    with closing(document[index]) as page:
                        width, height = page.get_size()
                        if min(width, height) <= 0:
                            continue
                        with closing(page.render(
                            scale=min(3.0, MAX_RASTER_EDGE / max(width, height)), grayscale=True,
                            crop=(0, height * .55, 0, 0) if header_only else (0, 0, 0, 0),
                        )) as bitmap, bitmap.to_pil() as image:
                            found.update(read(image))
                return found

            keys = measure("pdf_text", read_text)
            candidates = list(range(min(len(document), MAX_RASTER_PAGES)))
            if keys:
                candidates = [index for index in candidates if index < len(pages) and not pages[index].strip()]
            if len(keys) < 2 and candidates:
                barcodes = measure("barcode", lambda: read_raster(candidates, _barcode_keys))
                keys.update(barcodes)
                if not barcodes:
                    keys.update(measure("ocr", lambda: read_raster(candidates, _ocr_keys, header_only=True)))
    else:
        try:
            with Image.open(BytesIO(raw), formats=["JPEG", "PNG", "WEBP"]) as original:
                if original.width * original.height > MAX_IMAGE_PIXELS:
                    return {"error": "A foto tem resolução muito alta. Envie uma versão menor."}
                original.draft("L", (MAX_RASTER_EDGE, MAX_RASTER_EDGE))
                with ImageOps.exif_transpose(original) as oriented:
                    oriented.thumbnail((MAX_RASTER_EDGE, MAX_RASTER_EDGE))
                    with oriented.convert("L") as image:
                        keys = measure("barcode", lambda: _photo_barcode_keys(image))
                        if not keys:
                            with image.crop((0, 0, image.width, int(image.height * .5) or 1)) as header:
                                keys = measure("ocr", lambda: _ocr_keys(header))
        except (OSError, ValueError, Image.DecompressionBombError):
            return {"error": "Não foi possível abrir a foto. Envie um JPG, PNG ou WEBP válido."}
    return {"keys": sorted(keys), "pages": pages, "stages": stages}


def scan_purchase_note(raw: bytes, is_pdf: bool) -> dict | None:
    if not heavy_work_slot.acquire(blocking=False):
        return None
    started = monotonic()
    try:
        with subprocess.Popen(
            [sys.executable, "-m", __name__, "pdf" if is_pdf else "image"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            env={"PATH": os.environ.get("PATH", os.defpath), "OMP_THREAD_LIMIT": "1"},
            start_new_session=True,
        ) as worker:
            try:
                output, _ = worker.communicate(raw, timeout=9)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(worker.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                worker.communicate()
                raise
            if worker.returncode == 0:
                return json.loads(output)
    except (OSError, ValueError, subprocess.SubprocessError):
        logger.warning("Leitura local da nota interrompida")
    finally:
        heavy_work_slot.release()
    return {"stages": [("local_scan", "error", round((monotonic() - started) * 1000))]}


if __name__ == "__main__":
    if sys.platform == "linux":
        import resource

        limit = 192 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    print(json.dumps(_scan(sys.stdin.buffer.read(), sys.argv[1] == "pdf")))
