"""Servidor local do agente (só 127.0.0.1).

    GET  /status    → versão, sistema e se este site já foi autorizado
    POST /parear    → pergunta à pessoa numa janela do sistema; se ela permitir, devolve a chave do site
    GET  /scanners  → aparelhos achados (vai direto para /api/scanner/identificar)        [chave]
    POST /escanear  → {source, address, dpi, color, feeder, duplex} → páginas JPEG em base64 [chave]
    POST /driver    → {marca}: a pessoa escolhe o driver baixado; conferimos a assinatura e abrimos [chave]

Proteções: só responde aos endereços do SiSFarm (Origin), confere o Host (contra DNS rebinding), exige a chave do site
(cabeçalho X-Scanner-Token) e faz uma digitalização por vez.
"""
from __future__ import annotations

import base64
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

from scanner_agent import VERSION, config, devices, drivers
from scanner_agent.backends import ScanFailed, ScanOptions
from scanner_agent.pairing import Pairing

logger = logging.getLogger(__name__)
MAX_BODY = 64 * 1024


def install_driver(brand_id: str) -> drivers.Check:
    path = drivers.choose_file()
    if not path:
        return drivers.Check(False, "Nenhum arquivo escolhido.")
    check = drivers.verify(path, brand_id)
    if check.ok:
        drivers.open_installer(check.path)
    logger.info("Driver %s: %s (%s)", brand_id, "aberto" if check.ok else "recusado", check.signer or "sem assinatura")
    return check


class Agent:
    """O que o servidor usa; nos testes entra um scanner simulado."""

    def __init__(self, pairing: Pairing, discover: Callable[[], list] | None = None,
                 scan: Callable[[str, str, ScanOptions], list[bytes]] | None = None, origins: frozenset[str] | None = None,
                 driver: Callable[[str], drivers.Check] | None = None):
        self.pairing = pairing
        self.driver = driver or install_driver
        self.driver_lock = threading.Lock()
        self.discover = discover or devices.discover
        self.scan = scan or devices.scan
        self.origins = origins if origins is not None else config.allowed_origins()
        self.scan_lock = threading.Lock()


def make_handler(agent: Agent):
    class Handler(BaseHTTPRequestHandler):
        server_version = f"SiSFarmScanner/{VERSION}"
        sys_version = ""

        def log_message(self, fmt, *args):
            logger.info("%s %s", self.command, self.path)

        # ---------- respostas
        def _cors(self) -> None:
            origin = self.headers.get("Origin", "")
            if origin in agent.origins:
                self.send_header("Access-Control-Allow-Origin", origin)
                self.send_header("Vary", "Origin")

        def _json(self, status: int, data: dict[str, Any]) -> None:
            body = json.dumps(data, ensure_ascii=False).encode()
            self.send_response(status)
            self._cors()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _error(self, status: int, message: str) -> None:
            self._json(status, {"ok": False, "message": message})

        # ---------- proteções
        def _host_ok(self) -> bool:
            port = self.server.server_address[1]
            return self.headers.get("Host", "") in {f"127.0.0.1:{port}", f"localhost:{port}"}

        def _allowed(self) -> bool:
            if not self._host_ok():
                self._error(403, "Endereço não permitido.")
                return False
            if self.headers.get("Origin", "") not in agent.origins:
                self._error(403, "Este site não pode usar o scanner.")
                return False
            return True

        def _authorized(self) -> bool:
            origin = self.headers.get("Origin", "")
            if not agent.pairing.check(origin, self.headers.get("X-Scanner-Token", "")):
                self._error(401, "Autorize este site no SiSFarm Scanner antes de usar o scanner.")
                return False
            return True

        def _body(self) -> dict[str, Any] | None:
            size = int(self.headers.get("Content-Length") or 0)
            if size > MAX_BODY:
                self._error(413, "Pedido grande demais.")
                return None
            raw = self.rfile.read(size) if size else b"{}"
            try:
                data = json.loads(raw or b"{}")
            except ValueError:
                self._error(400, "Pedido inválido.")
                return None
            if not isinstance(data, dict):
                self._error(400, "Pedido inválido.")
                return None
            return data

        # ---------- métodos
        def do_OPTIONS(self):
            if not self._host_ok() or self.headers.get("Origin", "") not in agent.origins:
                self.send_response(403)
                self.end_headers()
                return
            self.send_response(204)
            self._cors()
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Scanner-Token")
            self.send_header("Access-Control-Max-Age", "600")
            if self.headers.get("Access-Control-Request-Private-Network") == "true":
                self.send_header("Access-Control-Allow-Private-Network", "true")  # site na internet → 127.0.0.1 (Chrome)
            self.end_headers()

        def do_GET(self):
            if not self._allowed():
                return
            path = self.path.split("?")[0]
            if path == "/status":
                return self._json(200, {"ok": True, "app": "sisfarm-scanner", "version": VERSION, "system": config.system(),
                                        "paired": agent.pairing.is_paired(self.headers["Origin"])})
            if path == "/scanners":
                if not self._authorized():
                    return
                return self._json(200, {"ok": True, "system": config.system(), "devices": agent.discover()})
            self._error(404, "Caminho não encontrado.")

        def do_POST(self):
            if not self._allowed():
                return
            path = self.path.split("?")[0]
            body = self._body()
            if body is None:
                return
            if path == "/parear":
                token = agent.pairing.pair(self.headers["Origin"])
                if not token:
                    return self._error(403, "O uso do scanner não foi permitido neste computador.")
                return self._json(200, {"ok": True, "token": token})
            if path == "/escanear":
                if not self._authorized():
                    return
                if not agent.scan_lock.acquire(blocking=False):
                    return self._error(409, "Já tem uma digitalização em andamento. Espere terminar.")
                try:
                    opts = ScanOptions.from_json(body)
                    pages = agent.scan(str(body.get("source") or ""), str(body.get("address") or ""), opts)
                except ScanFailed as exc:
                    return self._error(422, str(exc))
                except Exception:
                    logger.exception("Digitalização falhou")
                    return self._error(500, "O scanner parou com um erro inesperado. Desligue, ligue e tente de novo.")
                finally:
                    agent.scan_lock.release()
                return self._json(200, {"ok": True, "count": len(pages),
                                        "pages": [base64.b64encode(p).decode() for p in pages]})
            if path == "/driver":
                if not self._authorized():
                    return
                if not agent.driver_lock.acquire(blocking=False):
                    return self._error(409, "Já tem uma janela de escolher o driver aberta.")
                try:
                    check = agent.driver(str(body.get("marca") or ""))
                except Exception:
                    logger.exception("Conferência do driver falhou")
                    return self._error(500, "Não conseguimos conferir o driver. Tente de novo.")
                finally:
                    agent.driver_lock.release()
                return self._json(200 if check.ok else 422, {"ok": check.ok, "message": check.message, "signer": check.signer})
            self._error(404, "Caminho não encontrado.")

    return Handler


def make_server(agent: Agent, port: int) -> ThreadingHTTPServer:
    """port=0 escolhe uma livre (testes)."""
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(agent))
    server.daemon_threads = True
    return server
