"""OCR local do macOS (Vision), usado só quando o servidor não tem o Tesseract — na prática, no Mac de desenvolvimento.

Gratuito e sem internet: o texto é reconhecido pelo próprio sistema. Um programinha em Swift é compilado uma vez
(na pasta temporária) e recebe o caminho de uma imagem; devolve as linhas de cima para baixo. No Render (Linux)
quem lê é o Tesseract instalado pelo Dockerfile; aqui nada é usado.
"""
from __future__ import annotations

import hashlib
import logging
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

logger = logging.getLogger(__name__)

_SWIFT = r"""
import Foundation
import Vision
import AppKit

let path = CommandLine.arguments[1]
guard let img = NSImage(contentsOfFile: path),
      let cg = img.cgImage(forProposedRect: nil, context: nil, hints: nil) else { exit(2) }
let req = VNRecognizeTextRequest()
req.recognitionLevel = .accurate
req.usesLanguageCorrection = true
req.recognitionLanguages = ["pt-BR", "en-US"]
try VNImageRequestHandler(cgImage: cg, options: [:]).perform([req])
var obs: [(y: Double, x: Double, h: Double, t: String)] = []
for o in req.results ?? [] {
    if let c = o.topCandidates(1).first {
        let b = o.boundingBox
        obs.append((Double(b.midY), Double(b.minX), Double(b.height), c.string))
    }
}
obs.sort { $0.y > $1.y }
var lines: [[(y: Double, x: Double, h: Double, t: String)]] = []
for o in obs {
    if let last = lines.last, let ref = last.first, abs(ref.y - o.y) < max(ref.h, o.h) * 0.5 {
        lines[lines.count - 1].append(o)
    } else {
        lines.append([o])
    }
}
for l in lines { print(l.sorted { $0.x < $1.x }.map { $0.t }.joined(separator: " ")) }
"""


def _binary() -> Path | None:
    if sys.platform != "darwin" or os.environ.get("SISGEO_OCR_MACOS", "1") == "0":
        return None
    swiftc = shutil.which("swiftc")
    if not swiftc:
        return None
    tag = hashlib.sha1(_SWIFT.encode()).hexdigest()[:10]
    out = Path(tempfile.gettempdir()) / f"sisfarm-ocr-vision-{tag}"
    if out.exists():
        return out
    src = out.with_suffix(".swift")
    src.write_text(_SWIFT, encoding="utf-8")
    try:
        subprocess.run([swiftc, "-O", str(src), "-o", str(out)], capture_output=True, timeout=180, check=True)
    except Exception as exc:
        logger.info("OCR do macOS indisponível (%s)", type(exc).__name__)
        return None
    return out if out.exists() else None


def available() -> bool:
    return sys.platform == "darwin" and os.environ.get("SISGEO_OCR_MACOS", "1") != "0" and bool(shutil.which("swiftc"))


def ocr_png(png: bytes) -> str:
    exe = _binary()
    if not exe:
        return ""
    with tempfile.NamedTemporaryFile(suffix=".png") as f:
        f.write(png)
        f.flush()
        try:
            r = subprocess.run([str(exe), f.name], capture_output=True, timeout=120)
        except Exception as exc:
            logger.info("Certidão: OCR do macOS falhou (%s)", type(exc).__name__)
            return ""
    return r.stdout.decode("utf-8", "ignore")
