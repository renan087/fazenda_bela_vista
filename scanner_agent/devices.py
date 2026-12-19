"""Procura em todos os caminhos do sistema ao mesmo tempo e escaneia pelo caminho que a página escolher."""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, wait
from types import ModuleType

from scanner_agent import config
from scanner_agent.backends import ScanFailed, ScanOptions

logger = logging.getLogger(__name__)
DISCOVER_TIMEOUT = 25


def _modules(system: str) -> dict[str, ModuleType]:
    from scanner_agent.backends import escl, usb

    found: dict[str, ModuleType] = {"escl": escl, "usb": usb}
    if system == "windows":
        from scanner_agent.backends import twain_win, wia_win

        found.update(twain=twain_win, wia=wia_win)
    elif system == "mac":
        from scanner_agent.backends import ica_mac

        found["ica"] = ica_mac
    return found


def discover(system: str | None = None, modules: dict[str, ModuleType] | None = None) -> list[dict[str, str]]:
    modules = modules or _modules(system or config.system())
    pool = ThreadPoolExecutor(max_workers=len(modules))
    futures = {pool.submit(mod.discover): name for name, mod in modules.items()}
    done, _ = wait(futures, timeout=DISCOVER_TIMEOUT)
    pool.shutdown(wait=False, cancel_futures=True)  # um caminho travado não segura os outros
    devices = []
    for future in done:
        try:
            devices += future.result()
        except Exception:
            logger.exception("Busca de scanner falhou em %s", futures[future])
    return devices


def scan(source: str, address: str, opts: ScanOptions, system: str | None = None,
         modules: dict[str, ModuleType] | None = None) -> list[bytes]:
    modules = modules or _modules(system or config.system())
    module = modules.get(source)
    if module is None or source == "usb":
        raise ScanFailed("Este caminho de scanner não funciona neste computador. Procure o scanner de novo.")
    if not address:
        raise ScanFailed("Escolha o scanner antes de digitalizar.")
    return module.scan(address, opts)
