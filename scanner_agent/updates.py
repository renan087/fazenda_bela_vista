"""Aviso de versão nova: pergunta ao SiSFarm qual é a última versão e devolve o link de download para este sistema.
Não baixa nem instala sozinho: a pessoa decide pelo menu."""
from __future__ import annotations

import json
import logging
import os
import platform
import urllib.request

from scanner_agent import VERSION, config

logger = logging.getLogger(__name__)
URL = "https://sisfarm.com.br/api/scanner/agente"


def parse(version: str) -> tuple[int, ...]:
    out = []
    for part in str(version or "").strip().lstrip("v").split("."):
        digits = "".join(ch for ch in part if ch.isdigit())
        out.append(int(digits) if digits else 0)
    return tuple(out) or (0,)


def download_key(system: str | None = None, machine: str | None = None) -> str:
    system = system or config.system()
    if system == "mac":
        arch = (machine or platform.machine()).lower()
        return "mac_intel" if arch in {"x86_64", "amd64", "i386"} else "mac_apple"
    return "windows" if system == "windows" else ""


def check(url: str | None = None, timeout: float = 15) -> dict | None:
    """{"version", "url"} se houver versão mais nova; None se está em dia ou sem internet."""
    url = url or os.environ.get("SISFARM_SCANNER_UPDATE_URL") or URL
    if not url.startswith("https://") and not os.environ.get("SISFARM_SCANNER_DEV"):
        return None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": f"SiSFarmScanner/{VERSION}"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read(64 * 1024))
    except Exception as exc:
        logger.info("Sem consulta de versão: %s", type(exc).__name__)
        return None
    latest = str(data.get("version") or "")
    link = str((data.get("downloads") or {}).get(download_key()) or data.get("page") or "")
    if parse(latest) > parse(VERSION) and link.startswith("https://"):
        return {"version": latest, "url": link}
    return None
