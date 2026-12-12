"""Onde as análises do SiSGeo rodam. A fila (sisgeo_jobs.py) só conhece submit, poll e cancel; o fornecedor fica aqui.

SISGEO_EXECUTOR: vazio = fila desligada (a análise roda na própria requisição); "local" = processo separado nesta
máquina, só para desenvolvimento, porque divide a memória com o servidor Web.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import uuid
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol

from app.core.config import get_settings

logger = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Poll:
    state: str  # rodando | terminou | perdido
    output: Any = None  # contrato de saída, quando terminou


class Executor(Protocol):
    name: str

    def submit(self, payload: dict[str, Any], key: str) -> str:
        """Inicia a execução e devolve a referência dela. key é única por tentativa (idempotência no fornecedor)."""

    def poll(self, ref: str) -> Poll: ...

    def cancel(self, ref: str) -> None: ...


class LocalExecutor:
    """python -m sisgeo_worker em outro processo. As execuções não sobrevivem ao reinício do servidor: viram "perdido"."""

    name = "local"
    # O executor não acessa o banco nem assina sessões.
    HIDDEN = ("DATABASE_URL", "SECRET_KEY")

    def __init__(self) -> None:
        self._runs: dict[str, tuple[subprocess.Popen, Path]] = {}
        self._lock = threading.Lock()
        atexit.register(self.close)

    def submit(self, payload: dict[str, Any], key: str) -> str:
        folder = Path(tempfile.mkdtemp(prefix="sisgeo-"))
        try:
            (folder / "entrada.json").write_text(json.dumps(payload), encoding="utf-8")
            env = {k: v for k, v in os.environ.items() if k not in self.HIDDEN}
            process = subprocess.Popen(
                [sys.executable, "-m", "sisgeo_worker", str(folder / "entrada.json"), "-o", str(folder / "saida.json")],
                cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            )
        except Exception:
            shutil.rmtree(folder, ignore_errors=True)
            raise
        ref = uuid.uuid4().hex
        with self._lock:
            self._runs[ref] = (process, folder)
        return ref

    def poll(self, ref: str) -> Poll:
        with self._lock:
            run = self._runs.get(ref)
        if run is None:
            return Poll("perdido")
        process, folder = run
        if process.poll() is None:
            return Poll("rodando")
        try:
            return Poll("terminou", json.loads((folder / "saida.json").read_text(encoding="utf-8")))
        except (OSError, ValueError):
            logger.warning("SiSGeo: o executor local terminou sem resultado (código %s)", process.returncode)
            return Poll("perdido")
        finally:
            self._forget(ref)

    def cancel(self, ref: str) -> None:
        with self._lock:
            run = self._runs.get(ref)
        if run is None:
            return
        process = run[0]
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        self._forget(ref)

    def close(self) -> None:
        for ref in list(self._runs):
            self.cancel(ref)

    def _forget(self, ref: str) -> None:
        with self._lock:
            run = self._runs.pop(ref, None)
        if run:
            shutil.rmtree(run[1], ignore_errors=True)


@lru_cache(maxsize=1)
def _local() -> LocalExecutor:
    return LocalExecutor()


@lru_cache(maxsize=8)
def _warn_once(message: str) -> None:
    logger.warning(message)


def get_executor() -> Executor | None:
    """Executor escolhido em SISGEO_EXECUTOR, ou None com a fila desligada."""
    settings = get_settings()
    name = (settings.sisgeo_executor or "").strip().lower()
    if not name:
        return None
    if name == "local":
        if settings.is_production:
            _warn_once("SISGEO_EXECUTOR=local não vale em produção (dividiria a memória do servidor Web); fila do SiSGeo desligada")
            return None
        return _local()
    _warn_once(f"SISGEO_EXECUTOR desconhecido ({name[:20]!r}); fila do SiSGeo desligada")
    return None
