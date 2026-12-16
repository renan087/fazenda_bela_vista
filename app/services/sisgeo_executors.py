"""Onde as análises do SiSGeo rodam. A fila (sisgeo_jobs.py) só conhece submit, poll e cancel; o fornecedor fica aqui.

SISGEO_EXECUTOR: vazio = fila desligada (a análise roda na própria requisição); "render" = Render Workflows; "local" =
processo separado nesta máquina, só para desenvolvimento, porque divide a memória com o servidor Web.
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
import time
import uuid
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote

import httpx

from app.core.config import get_settings

logger = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Poll:
    state: str  # rodando | terminou | perdido | cancelado (por fora, no painel do fornecedor)
    output: Any = None  # contrato de saída, quando terminou


class Executor(Protocol):
    name: str
    billed: bool  # o processamento é cobrado
    poll_s: float  # intervalo entre consultas

    def submit(self, payload: dict[str, Any], key: str) -> str:
        """Inicia a execução e devolve a referência dela. key é única por tentativa (idempotência no fornecedor)."""

    def poll(self, ref: str) -> Poll: ...

    def cancel(self, ref: str) -> bool:
        """Interrompe a execução. True só quando ela comprovadamente parou; com False, a fila pede de novo."""


class LocalExecutor:
    """python -m sisgeo_worker em outro processo. As execuções não sobrevivem ao reinício do servidor: viram "perdido"."""

    name, billed, poll_s = "local", False, 2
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

    def cancel(self, ref: str) -> bool:
        with self._lock:
            run = self._runs.get(ref)
        if run is None:
            return True
        process = run[0]
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        self._forget(ref)
        return True

    def close(self) -> None:
        for ref in list(self._runs):
            self.cancel(ref)

    def _forget(self, ref: str) -> None:
        with self._lock:
            run = self._runs.pop(ref, None)
        if run:
            shutil.rmtree(run[1], ignore_errors=True)


class RenderExecutor:
    """Render Workflows pela API oficial (https://api-docs.render.com), sem carregar o SDK na memória do Web."""

    name, billed, poll_s = "render", True, 2
    URL = "https://api.render.com/v1/task-runs"
    ENDED = ("completed", "succeeded", "failed", "canceled")

    def __init__(self, token: str, task: str, transport: httpx.BaseTransport | None = None) -> None:
        self._task = task
        self._client = httpx.Client(timeout=httpx.Timeout(20, connect=5), transport=transport,
                                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"})

    def _run_url(self, ref: str) -> str:
        return f"{self.URL}/{quote(ref, safe='')}"

    def submit(self, payload: dict[str, Any], key: str) -> str:
        # A mesma chave em todas as tentativas: se a resposta se perdeu, o Render devolve a execução já criada.
        body = {"task": self._task, "input": [payload], "idempotencyKey": key}
        for wait in (1, 3, None):
            try:
                response = self._client.post(self.URL, json=body)
                if response.status_code != 429 and response.status_code < 500:
                    response.raise_for_status()
                    return str(response.json()["id"])
                error: Exception = RuntimeError(f"Render respondeu HTTP {response.status_code}")
            except httpx.TransportError as exc:
                error = exc
            if wait is None:
                raise error
            time.sleep(wait)
        raise AssertionError("inalcançável")

    def _details(self, ref: str) -> dict[str, Any] | None:
        response = self._client.get(self._run_url(ref))
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def poll(self, ref: str) -> Poll:
        run = self._details(ref)
        if run is None:
            return Poll("perdido")
        status = run.get("status")
        if status in ("completed", "succeeded"):
            results = run.get("results")
            return Poll("terminou", results[0] if isinstance(results, list) and results else None)
        if status == "canceled":
            return Poll("cancelado")
        if status == "failed":  # queda, falta de memória ou tempo esgotado: as falhas da análise vêm no contrato
            logger.warning("SiSGeo: a execução %s falhou no Render: %s", ref, str(run.get("error"))[:300])
            return Poll("perdido")
        return Poll("rodando")

    def cancel(self, ref: str) -> bool:
        response = self._client.delete(self._run_url(ref))
        if response.status_code in (401, 403, 429) or response.status_code >= 500:
            response.raise_for_status()
        # O pedido aceito não basta: confere se parou. Se já tinha terminado, o Render pode recusar o pedido.
        run = self._details(ref)
        return run is None or run.get("status") in self.ENDED


@lru_cache(maxsize=2)
def _render(token: str, task: str) -> RenderExecutor:
    return RenderExecutor(token, task)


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
    if name == "render":
        token, task = (settings.render_api_key or "").strip(), (settings.sisgeo_render_task or "").strip()
        if token and "/" in task:
            return _render(token, task)
        _warn_once("SISGEO_EXECUTOR=render precisa de RENDER_API_KEY e de SISGEO_RENDER_TASK (workflow/tarefa); fila do SiSGeo desligada")
        return None
    _warn_once(f"SISGEO_EXECUTOR desconhecido ({name[:20]!r}); fila do SiSGeo desligada")
    return None
